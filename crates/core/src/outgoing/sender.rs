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
/// A position is valid only until the list changes: the ACK of the
/// oldest segment drops it and shifts the later ones. One flush uses its
/// positions while it holds the session, and `Datagram::retain_pending`
/// copies the packet at a position before the next input or flush.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct InFlightIndex(usize);

impl InFlightIndex {
    pub(crate) const FIRST: Self = Self(0);

    #[must_use]
    pub(crate) fn next(self) -> Self {
        Self(self.0 + 1)
    }
}

/// Place of one number in the flight.
enum Slot {
    /// A segment without an ACK.
    Waiting(OutgoingSegment),
    /// The ACK came before the ACK of an earlier segment. The place stays
    /// until then, so an ACK finds its segment by the distance from the
    /// oldest one.
    Acknowledged,
}

impl Slot {
    fn waiting(&self) -> Option<&OutgoingSegment> {
        match self {
            Self::Waiting(segment) => Some(segment),
            Self::Acknowledged => None,
        }
    }

    fn waiting_mut(&mut self) -> Option<&mut OutgoingSegment> {
        match self {
            Self::Waiting(segment) => Some(segment),
            Self::Acknowledged => None,
        }
    }
}

/// Queues outgoing data and tracks segments until the peer acknowledges
/// them.
pub(crate) struct Sender {
    queue: VecDeque<Fragment>,
    /// One slot for each number from the oldest unacknowledged one up to
    /// `next`, in order. The first slot always holds a segment.
    in_flight: VecDeque<Slot>,
    /// Slots of `in_flight` that hold a segment.
    outstanding: usize,
    /// Number for the next segment taken from `queue`.
    next: SequenceNumber,
}

impl fmt::Debug for Sender {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Sender")
            .field("queue.len", &self.queue.len())
            .field("in_flight.len", &self.in_flight.len())
            .field("outstanding", &self.outstanding)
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
            outstanding: 0,
            next,
        }
    }

    /// Queued and unacknowledged segments.
    pub(crate) fn waiting(&self) -> usize {
        self.queue.len() + self.outstanding
    }

    /// The oldest number the peer has not acknowledged cumulatively.
    pub(crate) fn unacknowledged(&self) -> SequenceNumber {
        self.in_flight
            .front()
            .and_then(Slot::waiting)
            .map_or(self.next, OutgoingSegment::sequence_number)
    }

    /// Numbers from [`Self::unacknowledged`] up to the next one, as
    /// FlightSize in RFC 5681. Segments acknowledged out of order count
    /// too.
    pub(crate) fn flight_size(&self) -> u16 {
        // `admit` numbers segments only up to a u16 window past the oldest
        // unacknowledged one, and that one never moves back, so the size
        // fits in u16.
        u16::try_from(self.in_flight.len()).unwrap_or(u16::MAX)
    }

    pub(crate) fn get(&self, index: InFlightIndex) -> Option<&OutgoingSegment> {
        self.in_flight.get(index.0).and_then(Slot::waiting)
    }

    pub(crate) fn get_mut(&mut self, index: InFlightIndex) -> Option<&mut OutgoingSegment> {
        self.in_flight.get_mut(index.0).and_then(Slot::waiting_mut)
    }

    /// The packet of the segment at `index`, empty if none waits there.
    pub(crate) fn packet(&self, index: InFlightIndex) -> &[u8] {
        self.get(index).map_or(&[], OutgoingSegment::packet)
    }

    pub(crate) fn segments(&self) -> impl Iterator<Item = &OutgoingSegment> {
        self.in_flight.iter().filter_map(Slot::waiting)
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
            .filter_map(|(index, slot)| Some((InFlightIndex(index), slot.waiting_mut()?)))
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
        let room = window.saturating_sub(self.flight_size());
        for _ in 0..room {
            let Some(queued) = self.queue.pop_front() else {
                return;
            };
            let segment = OutgoingSegment::new(self.next, queued);
            self.in_flight.push_back(Slot::Waiting(segment));
            self.outstanding += 1;
            self.next = self.next.next();
        }
    }

    /// Drop segments before `next_expected`, which the peer has received.
    pub(crate) fn acknowledge_through(&mut self, next_expected: SequenceNumber) {
        if !next_expected.is_after(self.unacknowledged()) {
            return;
        }
        // A number past the last one in flight acknowledges them all.
        let all = self.in_flight.len();
        let received = self.position(next_expected).unwrap_or(all);
        for _ in 0..received {
            if let Some(Slot::Waiting(_)) = self.in_flight.pop_front() {
                self.outstanding -= 1;
            }
        }
        self.trim();
    }

    pub(crate) fn acknowledge(&mut self, sequence_number: SequenceNumber) {
        let Some(index) = self.position(sequence_number) else {
            return;
        };
        if let Some(slot @ Slot::Waiting(_)) = self.in_flight.get_mut(index) {
            *slot = Slot::Acknowledged;
            self.outstanding -= 1;
            self.trim();
        }
    }

    /// Count the newest ACK of a datagram against every earlier segment.
    pub(crate) fn count_fast_acks(
        &mut self,
        sequence_number: SequenceNumber,
        timestamp: Timestamp,
    ) {
        let Some(earlier) = self.position(sequence_number) else {
            return;
        };
        let waiting = self
            .in_flight
            .range_mut(..earlier)
            .filter_map(Slot::waiting_mut);
        for segment in waiting {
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

    /// The slot of `sequence_number`, if it is numbered and not
    /// acknowledged cumulatively.
    fn position(&self, sequence_number: SequenceNumber) -> Option<usize> {
        let distance = sequence_number.distance_from(self.unacknowledged());
        usize::try_from(distance)
            .ok()
            .filter(|&index| index < self.in_flight.len())
    }

    /// Drop the slots acknowledged ahead of the oldest waiting segment.
    fn trim(&mut self) {
        let acknowledged = |slot: &mut Slot| matches!(slot, Slot::Acknowledged);
        // Most ACKs leave no such slot: then skip the look at the front.
        while self.outstanding < self.in_flight.len()
            && self.in_flight.pop_front_if(acknowledged).is_some()
        {}
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use assert2::check;
    use proptest::collection::vec;
    use proptest::prelude::{prop_assert_eq, prop_oneof, proptest, Just, Strategy};
    use rstest::rstest;

    use super::{OutgoingSegment, Sender};
    use crate::settings::Mode;
    use crate::SequenceNumber;

    const MSS: usize = 100;
    const WINDOW: u16 = 32;

    /// One call to the sender. An ACK names its segment by the distance
    /// from two numbers before the oldest unacknowledged one, so it also
    /// hits acknowledged segments and ones not numbered yet.
    #[derive(Clone, Copy, Debug)]
    enum Op {
        /// Queue a message of this many segments.
        Enqueue(u8),
        Admit {
            window: u16,
        },
        Acknowledge {
            distance: u16,
        },
        AcknowledgeThrough {
            distance: u16,
        },
    }

    /// The flight as a set of unacknowledged numbers, counted from the
    /// first one of the session.
    #[derive(Debug, Default)]
    struct Model {
        queued: u16,
        in_flight: BTreeSet<u16>,
        next: u16,
    }

    impl Model {
        const BEFORE_OLDEST: u16 = 2;

        fn unacknowledged(&self) -> u16 {
            self.in_flight.first().copied().unwrap_or(self.next)
        }

        fn flight_size(&self) -> u16 {
            self.next - self.unacknowledged()
        }

        fn target(&self, distance: u16) -> u16 {
            (self.unacknowledged() + distance).saturating_sub(Self::BEFORE_OLDEST)
        }

        fn enqueue(&mut self, segments: u8) {
            self.queued += u16::from(segments);
        }

        fn admit(&mut self, window: u16) {
            let admitted = window.saturating_sub(self.flight_size()).min(self.queued);
            self.in_flight.extend(self.next..self.next + admitted);
            self.next += admitted;
            self.queued -= admitted;
        }

        fn acknowledge(&mut self, number: u16) {
            self.in_flight.remove(&number);
        }

        fn acknowledge_through(&mut self, next_expected: u16) {
            self.in_flight = self.in_flight.split_off(&next_expected);
        }
    }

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

    proptest! {
        #[test]
        fn the_flight_holds_the_numbers_a_set_of_unacknowledged_ones_holds(
            first in prop_oneof![Just(0), Just(u32::MAX - 20)],
            ops in vec(op(), 0..200),
        ) {
            let first = SequenceNumber::from(first);
            let mut sut = Sender::new(first);
            let mut model = Model::default();
            for op in ops {
                match op {
                    Op::Enqueue(segments) => {
                        let data = vec![0; usize::from(segments) * MSS];
                        prop_assert_eq!(sut.enqueue(&data, MSS, Mode::Message), Ok(data.len()));
                        model.enqueue(segments);
                    }
                    Op::Admit { window } => {
                        sut.admit(window);
                        model.admit(window);
                    }
                    Op::Acknowledge { distance } => {
                        let number = model.target(distance);
                        sut.acknowledge(first.advance(number));
                        model.acknowledge(number);
                    }
                    Op::AcknowledgeThrough { distance } => {
                        let next_expected = model.target(distance);
                        sut.acknowledge_through(first.advance(next_expected));
                        model.acknowledge_through(next_expected);
                    }
                }

                let numbers: Vec<_> = sut
                    .segments()
                    .map(OutgoingSegment::sequence_number)
                    .collect();
                let expected: Vec<_> = model
                    .in_flight
                    .iter()
                    .map(|&number| first.advance(number))
                    .collect();
                prop_assert_eq!(numbers, expected);
                let waiting = usize::from(model.queued) + model.in_flight.len();
                prop_assert_eq!(sut.waiting(), waiting);
                prop_assert_eq!(sut.unacknowledged(), first.advance(model.unacknowledged()));
                prop_assert_eq!(sut.flight_size(), model.flight_size());
            }
        }
    }

    fn op() -> impl Strategy<Value = Op> {
        prop_oneof![
            (1..4u8).prop_map(Op::Enqueue),
            (0..16u16).prop_map(|window| Op::Admit { window }),
            (0..20u16).prop_map(|distance| Op::Acknowledge { distance }),
            (0..20u16).prop_map(|distance| Op::AcknowledgeThrough { distance }),
        ]
    }
}
