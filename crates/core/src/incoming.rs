use std::collections::VecDeque;
use std::fmt;

use bytes::BufMut;
use sparq_wire::Segment;
use tracing::trace;

use crate::{Error, KcpResult, SequenceNumber, Timestamp};

/// Received part of a message.
struct Fragment {
    sequence_number: SequenceNumber,
    /// Fragments that follow in the same message; zero ends it.
    remaining: u8,
    data: Box<[u8]>,
}

impl From<Segment<'_>> for Fragment {
    fn from(segment: Segment<'_>) -> Self {
        Self {
            sequence_number: segment.header.sequence_number,
            remaining: segment.header.fragments_remaining,
            data: Box::from(segment.payload),
        }
    }
}

struct MessageSize {
    bytes: usize,
    fragments: usize,
}

/// Sequence number and send time echoed back to the peer in an ACK.
#[derive(Clone, Copy, Debug)]
pub(crate) struct PendingAck {
    pub(crate) sequence_number: SequenceNumber,
    pub(crate) timestamp: Timestamp,
}

/// Orders received segments and collects the ACKs owed to the peer.
pub(crate) struct Receiver {
    /// First sequence number not yet moved to `ready`.
    next: SequenceNumber,
    window: u16,
    /// Slot zero belongs to `next`. Gaps up to the last received segment
    /// are empty slots. Shrinking the window preserves acknowledged data.
    out_of_order: VecDeque<Option<Fragment>>,
    /// Contiguous segments for the application, at most `window` of them.
    ready: VecDeque<Fragment>,
    acks: Vec<PendingAck>,
}

impl fmt::Debug for Receiver {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Receiver")
            .field("next", &self.next)
            .field("window", &self.window)
            .field(
                "out_of_order.len",
                &self.out_of_order.iter().flatten().count(),
            )
            .field("ready.len", &self.ready.len())
            .field("acks.len", &self.acks.len())
            .finish()
    }
}

impl Receiver {
    /// Smallest receive window; a message has fewer fragments than this.
    pub(crate) const MIN_WINDOW: u16 = 128;

    pub(crate) fn new(next: SequenceNumber, window: u16) -> Self {
        Self {
            next,
            window,
            out_of_order: VecDeque::new(),
            ready: VecDeque::new(),
            acks: Vec::new(),
        }
    }

    pub(crate) fn next(&self) -> SequenceNumber {
        self.next
    }

    pub(crate) fn window(&self) -> u16 {
        self.window
    }

    /// Change the window and move segments that now fit into `ready`.
    pub(crate) fn set_window(&mut self, window: u16) {
        self.window = window;
        self.move_ready();
    }

    /// Free space in `ready`, advertised to the peer.
    pub(crate) fn unused_window(&self) -> u16 {
        // `ready` grows only while it holds fewer than `window` segments,
        // so its length fits in u16.
        let used = u16::try_from(self.ready.len()).unwrap_or(u16::MAX);
        self.window.saturating_sub(used)
    }

    pub(crate) fn is_full(&self) -> bool {
        self.ready.len() >= usize::from(self.window)
    }

    pub(crate) fn acks(&self) -> &[PendingAck] {
        &self.acks
    }

    pub(crate) fn clear_acks(&mut self) {
        self.acks.clear();
    }

    /// Acknowledge a PUSH inside the window and keep its data once.
    pub(crate) fn accept(&mut self, segment: Segment<'_>) {
        let sequence_number = segment.header.sequence_number;
        if !sequence_number.is_before(self.next.advance(self.window)) {
            return;
        }
        let timestamp = segment.header.timestamp;
        self.acks.push(PendingAck {
            sequence_number,
            timestamp,
        });
        if sequence_number.is_before(self.next) {
            return;
        }

        if sequence_number == self.next && self.out_of_order.is_empty() && !self.is_full() {
            self.ready.push_back(Fragment::from(segment));
            self.next = self.next.next();
            return;
        }

        // The window checks above bound the wrapping distance to less than u16::MAX.
        let Ok(offset) = usize::try_from(sequence_number.distance_from(self.next)) else {
            return;
        };
        if offset >= self.out_of_order.len() {
            self.out_of_order.resize_with(offset + 1, || None);
        }
        self.out_of_order[offset].get_or_insert_with(|| Fragment::from(segment));
        if offset == 0 {
            self.move_ready();
        }
    }

    /// Move contiguous segments into `ready` while the window has space.
    pub(crate) fn move_ready(&mut self) {
        while !self.is_full() {
            let Some(Some(fragment)) = self.out_of_order.pop_front_if(|slot| slot.is_some()) else {
                break;
            };
            self.next = self.next.next();
            self.ready.push_back(fragment);
        }
    }

    pub(crate) fn peek_size(&self) -> KcpResult<usize> {
        self.message_size().map(|size| size.bytes)
    }

    fn message_size(&self) -> KcpResult<MessageSize> {
        let mut fragments = self.ready.iter();
        let first = fragments.next().ok_or(Error::NoMessage)?;
        let mut size = MessageSize {
            bytes: first.data.len(),
            fragments: 1,
        };
        if first.remaining == 0 {
            return Ok(size);
        }
        if self.ready.len() <= usize::from(first.remaining) {
            return Err(Error::IncompleteMessage);
        }

        // Inconsistent counts still end at the first zero or the queue end.
        for fragment in fragments {
            size.bytes += fragment.data.len();
            size.fragments += 1;
            if fragment.remaining == 0 {
                break;
            }
        }
        Ok(size)
    }

    /// Copy the next message into `buf`. On error `ready` stays unchanged.
    pub(crate) fn recv(&mut self, buf: &mut [u8]) -> KcpResult<usize> {
        let size = self.message_size()?;
        let Some(message) = buf.get_mut(..size.bytes) else {
            return Err(Error::BufferTooSmall {
                needed: size.bytes,
                available: buf.len(),
            });
        };

        self.copy_message(message, size.fragments);
        Ok(size.bytes)
    }

    pub(crate) fn recv_owned(&mut self) -> KcpResult<Box<[u8]>> {
        if let Some(fragment) = self.ready.pop_front_if(|first| first.remaining == 0) {
            trace!(
                sequence_number = fragment.sequence_number.get(),
                "fragment delivered"
            );
            self.move_ready();
            return Ok(fragment.data);
        }

        let size = self.message_size()?;
        let limit = isize::MAX.cast_unsigned();
        if size.bytes > limit {
            return Err(Error::MessageTooLarge {
                len: size.bytes,
                limit,
            });
        }
        let mut message = Vec::with_capacity(size.bytes);
        self.copy_message(&mut message, size.fragments);
        let data = message.into_boxed_slice();
        Ok(data)
    }

    // Both callers reserve enough space for the entire message.
    fn copy_message(&mut self, mut message: impl BufMut, count: usize) {
        for fragment in self.ready.drain(..count) {
            message.put_slice(&fragment.data);
            trace!(
                sequence_number = fragment.sequence_number.get(),
                "fragment delivered"
            );
        }

        self.move_ready();
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use assert2::check;
    use proptest::prelude::{any, prop_assert, prop_assert_eq, prop_oneof, proptest, Just};
    use sparq_wire::{Command, ConversationId, Header, Segment, SequenceNumber, Timestamp};

    use super::Receiver;

    fn push(number: u32, payload: &[u8]) -> Segment<'_> {
        Segment {
            header: Header {
                conversation_id: ConversationId::new(7),
                command: Command::Push,
                fragments_remaining: 0,
                receive_window: 128,
                timestamp: Timestamp::default(),
                sequence_number: SequenceNumber::from(number),
                next_expected_sequence_number: SequenceNumber::default(),
            },
            payload,
        }
    }

    #[test]
    fn closing_a_gap_across_zero_delivers_the_first_copy_of_each_fragment() {
        let mut sut = Receiver::new(SequenceNumber::from(u32::MAX - 1), 128);
        sut.accept(push(1, b"d"));
        sut.accept(push(0, b"c"));
        sut.accept(push(u32::MAX - 1, b"a"));
        sut.accept(push(0, b"duplicate"));

        sut.accept(push(u32::MAX, b"b"));

        check!(sut.next() == SequenceNumber::from(2));
        check!(sut.acks().len() == 5);
        let messages = [(); 4].map(|()| sut.recv_owned().unwrap());
        check!(messages == [b"a", b"b", b"c", b"d"].map(|bytes| Box::from(&bytes[..])));
        check!(let Err(crate::Error::NoMessage) = sut.recv_owned());
    }

    #[test]
    fn shrinking_the_window_keeps_an_acknowledged_segment_beyond_the_new_edge() {
        let mut sut = Receiver::new(SequenceNumber::from(0), 129);
        sut.accept(push(128, b"received"));
        sut.set_window(128);
        sut.accept(push(128, b"beyond the new edge"));
        for number in 0..128 {
            sut.accept(push(number, b""));
        }

        let first = sut.recv_owned().unwrap();

        check!(first.is_empty());
        check!(sut.next() == SequenceNumber::from(129));
        check!(sut.acks().len() == 129);

        for _ in 1..128 {
            sut.recv(&mut []).unwrap();
        }
        check!(&*sut.recv_owned().unwrap() == b"received");
        check!(let Err(crate::Error::NoMessage) = sut.recv_owned());
    }

    proptest! {
        #[test]
        fn a_sliding_window_delivers_the_first_payload_for_each_number_in_order(
            arrivals in proptest::collection::vec(
                (prop_oneof![4 => Just(0u8), 2 => 1u8..5, 1 => any::<u8>()], any::<u8>()),
                160..320,
            )
        ) {
            const FIRST: u32 = u32::MAX - 60;
            let mut sut = Receiver::new(SequenceNumber::from(FIRST), 256);
            let mut expected = BTreeMap::new();
            let mut next = 0u32;

            for (offset, payload) in arrivals {
                let number = next + u32::from(offset);
                expected.entry(number).or_insert(payload);
                sut.accept(push(FIRST.wrapping_add(number), &[payload]));

                while let Some(payload) = expected.remove(&next) {
                    let message = sut.recv_owned().unwrap();
                    prop_assert_eq!(&*message, &[payload]);
                    next += 1;
                }
                prop_assert!(matches!(sut.recv_owned(), Err(crate::Error::NoMessage)));
                prop_assert_eq!(sut.next(), SequenceNumber::from(FIRST.wrapping_add(next)));
            }
        }
    }
}
