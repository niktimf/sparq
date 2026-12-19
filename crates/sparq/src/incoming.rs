use std::collections::VecDeque;
use std::fmt;

use bytes::BufMut;
use sparq_wire::Segment;
use tracing::trace;

use crate::{QueueStats, ReceiveError, SequenceNumber, WouldBlock};

mod acks;
mod fragment;
use fragment::Fragment;

use acks::Acks;
pub(crate) use acks::PendingAck;

struct MessageSize {
    bytes: usize,
    fragments: usize,
}

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct ReceiveStats {
    pub(crate) duplicates: u64,
    pub(crate) reordered: u64,

    pub(crate) ready: QueueStats,
    pub(crate) deferred: QueueStats,
}

/// Orders received segments and collects the ACKs owed to the peer.
pub(crate) struct Receiver {
    /// First sequence number not yet moved to `ready`.
    next: SequenceNumber,
    window: u16,
    /// First missing number, even when the ready queue is full.
    missing: SequenceNumber,
    readable: usize,
    /// Consumed prefix of the front fragment, retained until the last byte.
    offset: usize,
    /// Slot zero belongs to `next`. Gaps up to the last received segment
    /// are empty slots. Shrinking the window preserves acknowledged data.
    out_of_order: VecDeque<Option<Fragment>>,
    /// Existing ready data can exceed a newly reduced receive window.
    ready: VecDeque<Fragment>,
    acks: Acks,
    stats: ReceiveStats,
}

impl fmt::Debug for Receiver {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Receiver")
            .field("next", &self.next)
            .field("window", &self.window)
            .field("out_of_order.len", &self.stats.deferred.segments)
            .field("ready.len", &self.ready.len())
            .field("acks.len", &self.acks.pending.len())
            .finish()
    }
}

impl Receiver {
    pub(crate) fn new(next: SequenceNumber, window: u16) -> Self {
        Self {
            next,
            window,
            missing: next,
            readable: 0,
            offset: 0,
            out_of_order: VecDeque::new(),
            ready: VecDeque::new(),
            acks: Acks::default(),
            stats: ReceiveStats::default(),
        }
    }

    pub(crate) fn stats(&self) -> ReceiveStats {
        self.stats
    }

    pub(crate) fn next(&self) -> SequenceNumber {
        self.next
    }

    pub(crate) fn has_data(&self) -> bool {
        !self.ready.is_empty() || !self.out_of_order.is_empty()
    }

    pub(crate) fn readable_bytes(&self) -> usize {
        self.readable
    }

    pub(crate) fn read(&mut self, mut buf: &mut [u8]) -> Result<usize, WouldBlock> {
        let len = buf.len().min(self.readable);
        if len == 0 && !buf.is_empty() {
            return Err(WouldBlock);
        }
        while !buf.is_empty() {
            let Some(first) = self.ready.front() else {
                break;
            };
            let rest = &first.data[self.offset..];
            let take = rest.len().min(buf.len());
            buf.put_slice(&rest[..take]);
            self.stats.ready.bytes -= take;
            if take < rest.len() {
                self.offset += take;
                break;
            }
            self.offset = 0;
            self.ready.pop_front();
            self.stats.ready.segments -= 1;
            self.move_ready();
        }
        self.readable -= len;
        Ok(len)
    }

    /// Change the window and move segments that now fit into `ready`.
    pub(crate) fn set_window(&mut self, window: u16) {
        self.window = window;
        self.acks.trim(window);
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

    pub(crate) fn acks(&self) -> &VecDeque<PendingAck> {
        &self.acks.pending
    }

    pub(crate) fn sent_acks(&mut self, count: usize) {
        self.acks.pending.drain(..count);
    }

    pub(crate) fn evicted_acks(&self) -> u64 {
        self.acks.evicted
    }

    /// Acknowledge a data segment inside the window and keep its data once.
    pub(crate) fn accept(&mut self, segment: Segment<'_>) {
        let sequence_number = segment.header.sequence_number;
        if !sequence_number.is_before(self.next.advance(self.window)) {
            return;
        }
        let timestamp = segment.header.timestamp;
        self.acks.enqueue(
            PendingAck {
                sequence_number,
                timestamp,
            },
            self.window,
        );
        if sequence_number.is_before(self.next) {
            self.stats.duplicates = self.stats.duplicates.saturating_add(1);
            return;
        }

        if sequence_number == self.next && self.out_of_order.is_empty() && !self.is_full() {
            self.readable += segment.payload.len();
            self.stats.ready.add(segment.payload.len());
            self.missing = self.missing.next();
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
        if self.out_of_order[offset].is_some() {
            self.stats.duplicates = self.stats.duplicates.saturating_add(1);
            return;
        }
        if sequence_number.is_after(self.missing) {
            self.stats.reordered = self.stats.reordered.saturating_add(1);
        }
        self.stats.deferred.add(segment.payload.len());
        self.out_of_order[offset] = Some(Fragment::from(segment));
        if sequence_number == self.missing {
            // Each fragment enters this prefix only once, including those
            // blocked on a full application queue.
            for fragment in self.out_of_order.range(offset..).map_while(Option::as_ref) {
                self.readable += fragment.data.len();
                self.missing = self.missing.next();
            }
        }
        if offset == 0 {
            self.move_ready();
        }
    }

    /// Move contiguous segments into `ready` while the window has space.
    fn move_ready(&mut self) {
        while !self.is_full() {
            let Some(Some(fragment)) = self.out_of_order.pop_front_if(|slot| slot.is_some()) else {
                break;
            };
            self.next = self.next.next();
            self.stats.deferred.remove(fragment.data.len());
            self.stats.ready.add(fragment.data.len());
            self.ready.push_back(fragment);
        }
    }

    pub(crate) fn peek_size(&self) -> Result<usize, ReceiveError> {
        self.message_size().map(|size| size.bytes)
    }

    fn message_size(&self) -> Result<MessageSize, ReceiveError> {
        let first = self.ready.front().ok_or(ReceiveError::NoMessage)?;
        let fragments = usize::from(first.remaining) + 1;
        let bytes =
            (0..=first.remaining)
                .rev()
                .enumerate()
                .try_fold(0, |bytes, (index, expected)| {
                    let fragment = self
                        .ready
                        .get(index)
                        .ok_or(ReceiveError::IncompleteMessage)?;
                    if fragment.remaining != expected {
                        return Err(ReceiveError::InvalidFragments);
                    }
                    let total = bytes + fragment.data.len();
                    Ok(total)
                })?;
        Ok(MessageSize { bytes, fragments })
    }

    /// Copy the next message into `buf`. On error `ready` stays unchanged.
    pub(crate) fn recv(&mut self, buf: &mut [u8]) -> Result<usize, ReceiveError> {
        let size = self.message_size()?;
        let Some(message) = buf.get_mut(..size.bytes) else {
            return Err(ReceiveError::BufferTooSmall {
                needed: size.bytes,
                available: buf.len(),
            });
        };

        self.copy_message(message, size.fragments);
        Ok(size.bytes)
    }

    pub(crate) fn recv_owned(&mut self) -> Result<Box<[u8]>, ReceiveError> {
        if let Some(fragment) = self.ready.pop_front_if(|first| first.remaining == 0) {
            trace!(
                sequence_number = fragment.sequence_number.get(),
                "fragment delivered"
            );
            self.move_ready();
            self.stats.ready.remove(fragment.data.len());
            self.readable -= fragment.data.len();
            return Ok(fragment.data);
        }

        let size = self.message_size()?;
        let mut message = Vec::with_capacity(size.bytes);
        self.copy_message(&mut message, size.fragments);
        let data = message.into_boxed_slice();
        Ok(data)
    }

    // Both callers reserve enough space for the entire message.
    fn copy_message(&mut self, mut message: impl BufMut, count: usize) {
        for fragment in self.ready.drain(..count) {
            self.stats.ready.remove(fragment.data.len());
            self.readable -= fragment.data.len();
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
                command: Command::Data,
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
        check!(let Err(crate::ReceiveError::NoMessage) = sut.recv_owned());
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
        check!(let Err(crate::ReceiveError::NoMessage) = sut.recv_owned());
    }

    #[test]
    fn closing_a_gap_exposes_the_whole_prefix_even_when_the_window_is_full() {
        let mut sut = Receiver::new(SequenceNumber::from(0), 128);
        for number in 0..128 {
            sut.accept(push(number, b"a"));
        }
        let mut buf = [0; 127];
        sut.read(&mut buf).unwrap();
        sut.accept(push(129, b"cd"));

        sut.accept(push(128, b"b"));

        check!(sut.readable_bytes() == 4);
        let mut bytes = [0; 3];
        check!(sut.read(&mut bytes) == Ok(3));
        check!(bytes == *b"abc");
        check!(sut.readable_bytes() == 1);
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
                prop_assert!(matches!(sut.recv_owned(), Err(crate::ReceiveError::NoMessage)));
                prop_assert_eq!(sut.next(), SequenceNumber::from(FIRST.wrapping_add(next)));
            }
        }
    }
}
