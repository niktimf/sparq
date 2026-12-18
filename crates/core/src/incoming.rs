use std::collections::VecDeque;
use std::fmt;

use bytes::BytesMut;
use log::{debug, trace};
use sparq_wire::Segment;

use crate::serial::{SequenceNumber, Timestamp};
use crate::{Error, KcpResult};

/// Received part of a message.
struct Fragment {
    sn: SequenceNumber,
    /// Fragments that follow in the same message; zero ends it.
    remaining: u8,
    data: BytesMut,
}

/// Sequence number and send time echoed back to the peer in an ACK.
#[derive(Clone, Copy, Debug)]
pub(crate) struct PendingAck {
    pub(crate) sn: SequenceNumber,
    pub(crate) ts: Timestamp,
}

/// Orders received segments and collects the ACKs owed to the peer.
pub(crate) struct Receiver {
    /// First sequence number not yet moved to `ready`.
    next: SequenceNumber,
    window: u16,
    /// Segments after a gap, ordered by sequence number.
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

    pub(crate) fn set_window(&mut self, window: u16) {
        self.window = window;
    }

    /// Free space in `ready`, advertised to the peer.
    pub(crate) fn unused_window(&self) -> u16 {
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
        let sn = SequenceNumber::from(segment.header.sn);
        if !sn.is_before(self.next.advance(self.window)) {
            return;
        }
        let ts = Timestamp::from_millis(segment.header.ts);
        self.acks.push(PendingAck { sn, ts });
        if sn.is_before(self.next) {
            return;
        }

        // The last fragment not after `sn` is either a duplicate or the
        // one to insert behind.
        let found = self
            .out_of_order
            .iter()
            .rposition(|fragment| !sn.is_before(fragment.sn));
        let duplicate = found
            .and_then(|index| self.out_of_order.get(index))
            .is_some_and(|fragment| fragment.sn == sn);
        if !duplicate {
            let index = found.map_or(0, |index| index + 1);
            let data = BytesMut::from(segment.payload);
            let fragment = Fragment {
                sn,
                remaining: segment.header.frg,
                data,
            };
            self.out_of_order.insert(index, fragment);
        }
        self.move_ready();
    }

    /// Move contiguous segments into `ready` while the window has space.
    pub(crate) fn move_ready(&mut self) {
        while !self.is_full() {
            let next = self.next;
            let Some(fragment) = self
                .out_of_order
                .pop_front_if(|fragment| fragment.sn == next)
            else {
                break;
            };
            self.next = next.next();
            self.ready.push_back(fragment);
        }
    }

    pub(crate) fn peek_size(&self) -> KcpResult<usize> {
        let first = self.ready.front().ok_or(Error::RecvQueueEmpty)?;
        if self.ready.len() <= usize::from(first.remaining) {
            return Err(Error::ExpectingFragment);
        }

        let size = self
            .ready
            .iter()
            .take(self.message_fragments())
            .map(|fragment| fragment.data.len())
            .sum();
        Ok(size)
    }

    /// Copy the next message into `buf`. On error `ready` stays unchanged.
    pub(crate) fn recv(&mut self, buf: &mut [u8]) -> KcpResult<usize> {
        let size = self.peek_size()?;
        let Some(message) = buf.get_mut(..size) else {
            debug!("recv peeksize={} bufsize={} too small", size, buf.len());
            return Err(Error::UserBufTooSmall);
        };

        let count = self.message_fragments();
        let mut rest = message;
        for fragment in self.ready.drain(..count) {
            // peek_size summed the lengths of these fragments.
            let (part, tail) = rest.split_at_mut(fragment.data.len());
            part.copy_from_slice(&fragment.data);
            rest = tail;
            trace!("recv sn={}", fragment.sn.get());
        }

        self.move_ready();
        Ok(size)
    }

    // A message ends at the first fragment with nothing remaining. A peer
    // may send inconsistent counts, so the queue end also ends it.
    fn message_fragments(&self) -> usize {
        self.ready
            .iter()
            .position(|fragment| fragment.remaining == 0)
            .map_or(self.ready.len(), |last| last + 1)
    }
}
