use std::collections::VecDeque;
use std::fmt;
use std::mem;

use bytes::{Buf, BytesMut};
use tracing::trace;

use super::fragment::Fragment;
use super::segment::OutgoingSegment;
use crate::incoming::Receiver;
use crate::settings::Mode;
use crate::{Error, KcpResult, SequenceNumber, Timestamp};

/// Position of a segment in the in-flight list of [`Sender`].
///
/// A position is valid only until the list changes: an ACK removes a
/// segment and shifts the later ones. One flush uses its positions while
/// it holds the session, and `Datagram::retain_pending` copies the packet
/// at a position before the next input or flush.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct InFlightIndex(usize);

impl InFlightIndex {
    pub(crate) const FIRST: Self = Self(0);

    #[must_use]
    pub(crate) fn next(self) -> Self {
        Self(self.0 + 1)
    }
}

/// Queues outgoing data and tracks segments until the peer acknowledges
/// them.
pub(crate) struct Sender {
    queue: VecDeque<Fragment>,
    /// Numbered segments without an ACK, in the order of their numbers.
    in_flight: VecDeque<OutgoingSegment>,
    /// Number for the next segment taken from `queue`.
    next: SequenceNumber,
}

impl fmt::Debug for Sender {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Sender")
            .field("queue.len", &self.queue.len())
            .field("in_flight.len", &self.in_flight.len())
            .field("next", &self.next)
            .finish()
    }
}

impl Sender {
    /// A message of more segments does not fit the smallest receive window.
    const MAX_SEGMENTS: u16 = Receiver::MIN_WINDOW - 1;

    pub(crate) fn new(next: SequenceNumber) -> Self {
        Self {
            queue: VecDeque::new(),
            in_flight: VecDeque::new(),
            next,
        }
    }

    /// Queued and unacknowledged segments.
    pub(crate) fn waiting(&self) -> usize {
        self.queue.len() + self.in_flight.len()
    }

    /// The oldest number the peer has not acknowledged cumulatively.
    pub(crate) fn unacknowledged(&self) -> SequenceNumber {
        self.in_flight
            .front()
            .map_or(self.next, OutgoingSegment::sequence_number)
    }

    /// Numbers from [`Self::unacknowledged`] up to the next one, as
    /// FlightSize in RFC 5681. Segments acknowledged out of order count
    /// too.
    pub(crate) fn flight_size(&self) -> u16 {
        // `admit` numbers segments only up to a u16 window past the oldest
        // unacknowledged one, and that one never moves back, so the size
        // fits in u16.
        let size = self.next.distance_from(self.unacknowledged());
        u16::try_from(size).unwrap_or(u16::MAX)
    }

    pub(crate) fn get(&self, index: InFlightIndex) -> Option<&OutgoingSegment> {
        self.in_flight.get(index.0)
    }

    pub(crate) fn get_mut(&mut self, index: InFlightIndex) -> Option<&mut OutgoingSegment> {
        self.in_flight.get_mut(index.0)
    }

    pub(crate) fn packet(&self, index: InFlightIndex) -> &[u8] {
        self.in_flight[index.0].packet()
    }

    pub(crate) fn segments(&self) -> impl Iterator<Item = &OutgoingSegment> {
        self.in_flight.iter()
    }

    /// Segments in flight from `start` on, with their positions.
    pub(crate) fn segments_from(
        &mut self,
        start: InFlightIndex,
    ) -> impl Iterator<Item = (InFlightIndex, &mut OutgoingSegment)> {
        self.in_flight
            .iter_mut()
            .enumerate()
            .skip(start.0)
            .map(|(index, segment)| (InFlightIndex(index), segment))
    }

    /// Split `data` into segments of at most `mss` bytes and return the
    /// number of bytes accepted.
    pub(crate) fn enqueue(&mut self, mut data: &[u8], mss: usize, mode: Mode) -> KcpResult<usize> {
        self.enqueue_with(&mut data, mss, mode, |data, len, remaining| {
            let part = Fragment::copy(remaining, &data[..len], mss);
            data.advance(len);
            part
        })
    }

    pub(crate) fn enqueue_buffer(
        &mut self,
        data: &mut BytesMut,
        mss: usize,
        mode: Mode,
    ) -> KcpResult<usize> {
        self.enqueue_with(data, mss, mode, |data, len, remaining| {
            let bytes = if len == 0 {
                BytesMut::new()
            } else if len == data.len() {
                // Splitting the whole buffer would add a reference count.
                mem::take(data)
            } else {
                data.split_to(len)
            };
            Fragment::new(remaining, bytes)
        })
    }

    /// Number queued segments while the flight size stays below `window`.
    pub(crate) fn admit(&mut self, window: u16) {
        let waiting = u16::try_from(self.queue.len()).unwrap_or(u16::MAX);
        let count = window.saturating_sub(self.flight_size()).min(waiting);
        let first = self.next;
        let numbers = (0..count).map(|offset| first.advance(offset));
        let admitted = self
            .queue
            .drain(..usize::from(count))
            .zip(numbers)
            .map(|(queued, sequence_number)| OutgoingSegment::new(sequence_number, queued));
        self.in_flight.extend(admitted);
        self.next = first.advance(count);
    }

    /// Drop segments before `next_expected`, which the peer has received.
    pub(crate) fn acknowledge_through(&mut self, next_expected: SequenceNumber) {
        let received = self.count_before(next_expected);
        self.in_flight.drain(..received);
    }

    pub(crate) fn acknowledge(&mut self, sequence_number: SequenceNumber) {
        let index = self.count_before(sequence_number);
        if self
            .in_flight
            .get(index)
            .is_some_and(|segment| segment.sequence_number() == sequence_number)
        {
            self.in_flight.remove(index);
        }
    }

    /// Count the newest ACK of a datagram against every earlier segment.
    pub(crate) fn count_fast_acks(
        &mut self,
        sequence_number: SequenceNumber,
        timestamp: Timestamp,
    ) {
        if !self.is_in_flight(sequence_number) {
            return;
        }
        let earlier = self.count_before(sequence_number);
        for segment in self.in_flight.range_mut(..earlier) {
            segment.count_fast_ack(timestamp);
        }
    }

    // A stream may accept just the bytes that fill the last segment.
    // A message always needs a new segment, even when empty.
    fn enqueue_with<B: Buf + AsRef<[u8]>>(
        &mut self,
        data: &mut B,
        mss: usize,
        mode: Mode,
        take: impl Fn(&mut B, usize, u8) -> Fragment,
    ) -> KcpResult<usize> {
        let len = data.remaining();
        if mode == Mode::Stream {
            let filled = self.fill_last(data.as_ref(), mss);
            data.advance(filled);
            if !data.has_remaining() {
                return Ok(filled);
            }
        }

        let Some(count) = Self::segment_count(data.remaining(), mss) else {
            let filled = len - data.remaining();
            return if filled > 0 {
                Ok(filled)
            } else {
                Err(Self::too_large(len, mss))
            };
        };
        let queued = (0..count).rev().map(|remaining| {
            let remaining = match mode {
                Mode::Message => remaining,
                Mode::Stream => 0,
            };
            let size = data.remaining().min(mss);
            take(data, size, remaining)
        });
        self.queue.extend(queued);
        Ok(len)
    }

    /// Segments for `len` bytes, if a message of them fits the smallest
    /// receive window. Zero bytes take one segment.
    fn segment_count(len: usize, mss: usize) -> Option<u8> {
        let count = len.div_ceil(mss).max(1);
        u8::try_from(count)
            .ok()
            .filter(|&count| u16::from(count) <= Self::MAX_SEGMENTS)
    }

    fn too_large(len: usize, mss: usize) -> Error {
        let limit = usize::from(Self::MAX_SEGMENTS).saturating_mul(mss);
        Error::MessageTooLarge { len, limit }
    }

    // In stream mode the last queued segment grows up to the MSS first.
    fn fill_last(&mut self, data: &[u8], mss: usize) -> usize {
        let Some(last) = self.queue.back_mut() else {
            return 0;
        };
        let room = mss.saturating_sub(last.payload().len());
        let head = &data[..room.min(data.len())];
        trace!(
            mss,
            len = last.payload().len(),
            added = head.len(),
            "stream write extends the last segment"
        );
        last.extend(head, mss);
        head.len()
    }

    /// Whether `sequence_number` is numbered and not acknowledged
    /// cumulatively.
    fn is_in_flight(&self, sequence_number: SequenceNumber) -> bool {
        !sequence_number.is_before(self.unacknowledged()) && sequence_number.is_before(self.next)
    }

    /// Number of leading segments numbered before `sequence_number`.
    fn count_before(&self, sequence_number: SequenceNumber) -> usize {
        self.in_flight
            .iter()
            .take_while(|segment| sequence_number.is_after(segment.sequence_number()))
            .count()
    }
}

#[cfg(test)]
mod tests {
    use assert2::check;
    use rstest::rstest;

    use super::Sender;
    use crate::settings::Mode;
    use crate::SequenceNumber;

    const MSS: usize = 100;
    const WINDOW: u16 = 32;

    #[test]
    fn an_empty_message_still_takes_a_segment() {
        let mut sut = Sender::new(SequenceNumber::default());

        let accepted = sut.enqueue(&[], MSS, Mode::Message);

        check!(accepted == Ok(0));
        check!(sut.waiting() == 1);
    }

    #[rstest]
    fn the_flight_size_counts_segments_acknowledged_out_of_order(
        #[values(0, u32::MAX - 1)] first: u32,
    ) {
        let first = SequenceNumber::from(first);
        let mut sut = Sender::new(first);
        sut.enqueue(&[0; 4 * MSS], MSS, Mode::Stream).unwrap();
        sut.admit(WINDOW);

        sut.acknowledge(first.next());

        check!(sut.waiting() == 3);
        check!(sut.flight_size() == 4);
    }
}
