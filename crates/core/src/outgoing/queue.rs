use std::collections::VecDeque;
use std::fmt;

use bytes::BytesMut;
use log::{debug, trace};
use sparq_wire::{Command, Header};

use super::segment::OutgoingSegment;
use crate::incoming::Receiver;
use crate::serial::{SequenceNumber, Timestamp};
use crate::settings::Mode;
use crate::{Error, KcpResult};

/// Part of a message that waits for a sequence number.
struct Queued {
    /// Fragments that follow in the same message; zero ends it.
    remaining: u8,
    data: BytesMut,
}

/// Queues outgoing data and tracks segments until the peer acknowledges
/// them.
pub(crate) struct Sender {
    queue: VecDeque<Queued>,
    in_flight: VecDeque<OutgoingSegment>,
    /// Oldest unacknowledged sequence number.
    unacknowledged: SequenceNumber,
    /// Number for the next segment taken from `queue`.
    next: SequenceNumber,
    window: u16,
    /// Receive window last advertised by the peer.
    remote_window: u16,
}

impl fmt::Debug for Sender {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Sender")
            .field("queue.len", &self.queue.len())
            .field("in_flight.len", &self.in_flight.len())
            .field("unacknowledged", &self.unacknowledged)
            .field("next", &self.next)
            .field("window", &self.window)
            .field("remote_window", &self.remote_window)
            .finish()
    }
}

impl Sender {
    pub(crate) fn new(next: SequenceNumber, window: u16, remote_window: u16) -> Self {
        Self {
            queue: VecDeque::new(),
            in_flight: VecDeque::new(),
            unacknowledged: next,
            next,
            window,
            remote_window,
        }
    }

    pub(crate) fn window(&self) -> u16 {
        self.window
    }

    pub(crate) fn set_window(&mut self, window: u16) {
        self.window = window;
    }

    pub(crate) fn remote_window(&self) -> u16 {
        self.remote_window
    }

    pub(crate) fn set_remote_window(&mut self, window: u16) {
        self.remote_window = window;
    }

    /// Queued and unacknowledged segments.
    pub(crate) fn waiting(&self) -> usize {
        self.queue.len() + self.in_flight.len()
    }

    pub(crate) fn unacknowledged(&self) -> SequenceNumber {
        self.unacknowledged
    }

    /// Segments numbered but not yet acknowledged.
    pub(crate) fn in_flight_count(&self) -> u16 {
        // `admit` numbers segments only up to a u16 window past the oldest
        // unacknowledged one, and that one never moves back, so the count
        // fits in u16.
        let count = self.next.distance_from(self.unacknowledged);
        u16::try_from(count).unwrap_or(u16::MAX)
    }

    pub(crate) fn get(&self, index: usize) -> Option<&OutgoingSegment> {
        self.in_flight.get(index)
    }

    pub(crate) fn segments(&self) -> impl Iterator<Item = &OutgoingSegment> {
        self.in_flight.iter()
    }

    pub(crate) fn segments_mut(&mut self) -> impl Iterator<Item = &mut OutgoingSegment> {
        self.in_flight.iter_mut()
    }

    /// Split `data` into segments of at most `mss` bytes and return the
    /// number of bytes accepted.
    ///
    /// A message must fit in the peer's minimum receive window. A stream
    /// first fills the last queued segment; if the rest does not fit, only
    /// those bytes are accepted.
    pub(crate) fn enqueue(&mut self, data: &[u8], mss: usize, mode: Mode) -> KcpResult<usize> {
        let (filled, rest) = match mode {
            Mode::Message => (0, data),
            Mode::Stream => self.fill_last(data, mss),
        };
        if mode == Mode::Stream && rest.is_empty() {
            return Ok(filled);
        }

        // An empty message still has a PUSH header.
        let count = rest.len().div_ceil(mss).max(1);
        let Some(count) = u8::try_from(count)
            .ok()
            .filter(|&count| u16::from(count) < Receiver::MIN_WINDOW)
        else {
            if filled > 0 {
                return Ok(filled);
            }
            debug!("send bufsize={} mss={} too large", rest.len(), mss);
            return Err(Error::UserBufTooBig);
        };

        let parts = rest.chunks(mss).chain(rest.is_empty().then_some(rest));
        let queued = (0..count).rev().zip(parts).map(|(remaining, part)| Queued {
            remaining: mode.fragment_count(remaining),
            data: BytesMut::from(part),
        });
        self.queue.extend(queued);
        Ok(filled + rest.len())
    }

    /// Number queued segments while they fit in `window` segments counted
    /// from the oldest unacknowledged one.
    pub(crate) fn admit(&mut self, window: u16, conv: u32) {
        let end = self.unacknowledged.advance(window);
        while self.next.is_before(end) {
            let Some(queued) = self.queue.pop_front() else {
                break;
            };
            let header = Header {
                conv,
                cmd: Command::Push,
                frg: queued.remaining,
                wnd: 0,
                ts: 0,
                sn: self.next.get(),
                una: 0,
            };
            self.in_flight
                .push_back(OutgoingSegment::new(header, queued.data));
            self.next = self.next.next();
        }
    }

    /// Drop segments before `una`, which the peer has received.
    pub(crate) fn acknowledge_through(&mut self, una: SequenceNumber) {
        while self
            .in_flight
            .pop_front_if(|segment| una.is_after(segment.sn()))
            .is_some()
        {}
        self.shrink();
    }

    pub(crate) fn acknowledge(&mut self, sn: SequenceNumber) {
        if self.is_in_flight(sn) {
            let acked = self
                .in_flight
                .iter()
                .take_while(|segment| !sn.is_before(segment.sn()))
                .position(|segment| segment.sn() == sn);
            if let Some(index) = acked {
                self.in_flight.remove(index);
            }
        }
        self.shrink();
    }

    /// Count the newest ACK of a datagram against every earlier segment.
    pub(crate) fn count_fast_acks(&mut self, sn: SequenceNumber, ts: Timestamp) {
        if !self.is_in_flight(sn) {
            return;
        }
        let earlier = self
            .in_flight
            .iter_mut()
            .take_while(|segment| !sn.is_before(segment.sn()))
            .filter(|segment| segment.sn() != sn);
        for segment in earlier {
            segment.count_fast_ack(ts);
        }
    }

    // In stream mode the last queued segment grows up to the MSS first.
    fn fill_last<'a>(&mut self, data: &'a [u8], mss: usize) -> (usize, &'a [u8]) {
        let Some(last) = self.queue.back_mut() else {
            return (0, data);
        };
        let room = mss.saturating_sub(last.data.len());
        let (head, rest) = data.split_at(room.min(data.len()));
        trace!(
            "send stream mss={} last length={} extend={}",
            mss,
            last.data.len(),
            head.len()
        );
        last.data.extend_from_slice(head);
        (head.len(), rest)
    }

    fn is_in_flight(&self, sn: SequenceNumber) -> bool {
        !sn.is_before(self.unacknowledged) && sn.is_before(self.next)
    }

    fn shrink(&mut self) {
        self.unacknowledged = self
            .in_flight
            .front()
            .map_or(self.next, OutgoingSegment::sn);
    }
}
