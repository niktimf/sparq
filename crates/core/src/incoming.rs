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
    /// Segments after a gap, ordered by sequence number. All of them lie
    /// less than a `u16` window past `next`.
    out_of_order: VecDeque<Fragment>,
    /// Contiguous segments for the application, at most `window` of them.
    ready: VecDeque<Fragment>,
    acks: Vec<PendingAck>,
}

impl fmt::Debug for Receiver {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Receiver")
            .field("next", &self.next)
            .field("window", &self.window)
            .field("out_of_order.len", &self.out_of_order.len())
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

        // Offsets from `next` keep the order of the numbers.
        let next = self.next;
        let place = self
            .out_of_order
            .binary_search_by_key(&sequence_number.distance_from(next), |fragment| {
                fragment.sequence_number.distance_from(next)
            });
        if let Err(index) = place {
            self.out_of_order.insert(index, Fragment::from(segment));
        }
        self.move_ready();
    }

    /// Move contiguous segments into `ready` while the window has space.
    pub(crate) fn move_ready(&mut self) {
        while !self.is_full() {
            let next = self.next;
            let Some(fragment) = self
                .out_of_order
                .pop_front_if(|fragment| fragment.sequence_number == next)
            else {
                break;
            };
            self.next = next.next();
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
