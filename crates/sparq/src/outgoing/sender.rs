use std::collections::VecDeque;
use std::fmt;

use tracing::trace;

use super::batch::Transmission;
use super::flight::Flight;
use super::fragment::Fragment;
use super::payload::Payload;
use super::segment::{OutgoingSegment, Sent, Timing};
use super::FastAck;
use crate::settings::Config;
use crate::{SendError, SequenceNumber, Timestamp, WouldBlock};

/// Position of a segment in the in-flight list of [`Sender`].
///
/// A position is valid only until the list changes: the ACK of the
/// oldest segment drops it and shifts the later ones. One flush uses its
/// positions while it holds the session exclusively.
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
    queued_bytes: usize,
    /// The numbers from the oldest unacknowledged one up to `next`.
    flight: Flight,
    /// Number for the next segment taken from `queue`.
    next: SequenceNumber,
}

impl fmt::Debug for Sender {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Sender")
            .field("queue.len", &self.queue.len())
            .field("flight.len", &self.flight.len())
            .field("flight.waiting", &self.flight.waiting())
            .field("next", &self.next)
            .finish()
    }
}

impl Sender {
    pub(crate) fn new(next: SequenceNumber) -> Self {
        Self {
            queue: VecDeque::new(),
            queued_bytes: 0,
            flight: Flight::new(),
            next,
        }
    }

    /// Queued and unacknowledged segments.
    pub(crate) fn waiting(&self) -> usize {
        self.queue.len() + self.flight.waiting()
    }

    /// The oldest number the peer has not acknowledged cumulatively.
    pub(crate) fn unacknowledged(&self) -> SequenceNumber {
        self.get(InFlightIndex::FIRST)
            .map_or(self.next, OutgoingSegment::sequence_number)
    }

    /// Numbers from [`Self::unacknowledged`] up to the next one, as
    /// FlightSize in RFC 5681. Segments acknowledged out of order count
    /// too.
    pub(crate) fn flight_size(&self) -> u16 {
        // `admit` numbers segments only up to a u16 window past the oldest
        // unacknowledged one, and that one never moves back, so the size
        // fits in u16.
        u16::try_from(self.flight.len()).unwrap_or(u16::MAX)
    }

    pub(crate) fn get(&self, index: InFlightIndex) -> Option<&OutgoingSegment> {
        self.flight.get(index.0)
    }

    pub(crate) fn get_mut(&mut self, index: InFlightIndex) -> Option<&mut OutgoingSegment> {
        self.flight.get_mut(index.0)
    }

    /// A selective ACK shows that some data is getting through despite
    /// the gap. In that case a timeout need not imply a slower path.
    pub(super) fn has_selective_acks(&self) -> bool {
        self.flight.waiting() < self.flight.len()
    }

    pub(super) fn newer_than(&self, index: InFlightIndex) -> usize {
        self.flight.len() - index.next().0
    }

    pub(super) fn waiting_for_ack(&self, number: SequenceNumber) -> Option<&OutgoingSegment> {
        self.flight.get(self.position(number)?)
    }

    pub(super) fn queued(&mut self, offset: u16) -> Option<(SequenceNumber, &mut Fragment)> {
        let sequence_number = self.next.advance(offset);
        let fragment = self.queue.get_mut(usize::from(offset))?;
        Some((sequence_number, fragment))
    }

    /// A full-sized standalone packet always uses the first queued slot
    /// or the exact in-flight position recorded at preparation.
    pub(super) fn packet(&self, plan: Transmission) -> &[u8] {
        let fragment = match plan {
            Transmission::First => self.queue.front(),
            Transmission::Repeat { index, .. } => self.get(index).map(|segment| &segment.fragment),
        };
        fragment
            .expect("flush owns the prepared packet until advance")
            .packet()
    }

    /// The first result `visit` gives for a segment in flight from `start`
    /// on. `visit` gets each segment with its position.
    pub(crate) fn find_map_from<R>(
        &mut self,
        start: InFlightIndex,
        mut visit: impl FnMut(InFlightIndex, &mut OutgoingSegment) -> Option<R>,
    ) -> Option<R> {
        let range = start.0..self.flight.len();
        self.flight
            .find_map(range, |index, segment| visit(InFlightIndex(index), segment))
    }

    pub(crate) fn queued_stats(&self) -> crate::QueueStats {
        crate::QueueStats {
            segments: self.queue.len(),
            bytes: self.queued_bytes,
        }
    }

    pub(crate) fn flight_stats(&self) -> crate::QueueStats {
        self.flight.stats()
    }

    pub(crate) fn write_capacity(&self, config: &Config) -> usize {
        let mss = config.mtu().mss();
        let tail = self
            .queue
            .back()
            .map_or(0, |last| mss - last.payload().len());
        (config.capacity() - self.waiting()) * mss + tail
    }

    pub(crate) fn write(
        &mut self,
        mut data: Payload<'_>,
        config: &Config,
    ) -> Result<usize, WouldBlock> {
        let len = data.bytes().len();
        if len == 0 {
            return Ok(0);
        }
        let mss = config.mtu().mss();
        // Filling the tail consumes no additional slot.
        let filled = self.fill_last(data.bytes(), mss);
        self.queued_bytes += filled;
        data.skip(filled);
        if filled == len {
            return Ok(len);
        }
        let available = (config.capacity() - self.waiting()) * mss;
        let fresh = (len - filled).min(available);
        if fresh == 0 {
            return if filled == 0 {
                Err(WouldBlock)
            } else {
                Ok(filled)
            };
        }

        self.queue.extend((0..fresh).step_by(mss).map(|offset| {
            let len = (fresh - offset).min(mss);
            data.take(len, 0, mss)
        }));
        self.queued_bytes += fresh;
        let accepted = filled + fresh;
        Ok(accepted)
    }

    pub(crate) fn send_message(
        &mut self,
        mut data: Payload<'_>,
        config: &Config,
    ) -> Result<(), SendError> {
        let mss = config.mtu().mss();
        let len = data.bytes().len();
        let count = len.div_ceil(mss).max(1);
        let slots = config.capacity().min(usize::from(Config::MAX_FRAGMENTS));
        let limit = slots * mss;
        let count = u8::try_from(count).map_err(|_| SendError::MessageTooLarge { len, limit })?;
        if usize::from(count) > slots {
            return Err(SendError::MessageTooLarge { len, limit });
        }
        if usize::from(count) > config.capacity() - self.waiting() {
            return Err(SendError::WouldBlock);
        }
        self.queue.extend((0..count).rev().map(|remaining| {
            let size = data.bytes().len().min(mss);
            data.take(size, remaining, mss)
        }));
        self.queued_bytes += len;
        Ok(())
    }

    pub(crate) fn admit(&mut self, sent: Sent, timing: &Timing) {
        let queued = self
            .queue
            .pop_front()
            .expect("advance commits an existing queued segment");
        self.queued_bytes -= queued.payload().len();
        let segment = OutgoingSegment::new(self.next, queued, sent, timing);
        self.flight.push(segment);
        self.next = self.next.next();
    }

    /// Drop segments before `next_expected`, which the peer has received.
    pub(crate) fn acknowledge_through(&mut self, next_expected: SequenceNumber) {
        if !next_expected.is_after(self.unacknowledged()) || next_expected.is_after(self.next) {
            return;
        }
        // The next free number acknowledges the entire flight.
        let all = self.flight.len();
        let received = self.position(next_expected).unwrap_or(all);
        self.flight.drop_first(received);
    }

    pub(crate) fn acknowledge(&mut self, sequence_number: SequenceNumber) {
        if let Some(index) = self.position(sequence_number) {
            self.flight.acknowledge(index);
        }
    }

    pub(super) fn sample(
        &self,
        number: SequenceNumber,
        echo: Timestamp,
        now: crate::time::Moment,
    ) -> Option<std::time::Duration> {
        self.waiting_for_ack(number)?.sample(echo, now)
    }

    pub(super) fn count_fast_acks(&mut self, ack: FastAck) {
        if let Some(earlier) = self.position(ack.number) {
            self.flight.count_fast_acks(earlier, ack);
        }
    }

    pub(super) fn clear_fast_acks(&mut self) {
        self.find_map_from(InFlightIndex::FIRST, |_, segment| {
            segment.clear_fast_acks();
            None::<()>
        });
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
            .filter(|&index| index < self.flight.len())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use assert2::check;
    use proptest::collection::vec;
    use proptest::prelude::{prop_assert_eq, prop_oneof, proptest, Just, Strategy};
    use rstest::rstest;

    use super::Payload;
    use super::{InFlightIndex, OutgoingSegment, Sender};
    use crate::settings::Config;
    use crate::SequenceNumber;
    use crate::Settings;

    const MSS: usize = 100;
    const WINDOW: u16 = 32;

    fn admit(sender: &mut Sender, window: u16) {
        use super::{Sent, Timing};
        use crate::time::Moment;
        use std::time::Duration;
        let sent = Sent {
            at: Moment::START,
            timestamp: crate::Timestamp::default(),
        };
        let timing = Timing {
            timeout: Duration::from_millis(200),
            minimum: Duration::from_millis(100),
            delays: config().delays(),
        };
        let queued = sender.queued_stats().segments;
        let count = window
            .saturating_sub(sender.flight_size())
            .min(u16::try_from(queued).unwrap());
        for _ in 0..count {
            sender.admit(sent, &timing);
        }
    }

    fn config() -> Config {
        let mtu = MSS + crate::wire::HEADER_LEN;
        Config::try_from(Settings {
            mtu,
            ..Settings::default()
        })
        .unwrap()
    }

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
            if next_expected <= self.next {
                self.in_flight = self.in_flight.split_off(&next_expected);
            }
        }
    }

    #[test]
    fn an_empty_message_still_takes_a_segment() {
        let mut sut = Sender::new(SequenceNumber::default());

        let accepted = sut.send_message(Payload::Slice(&[]), &config());

        check!(accepted == Ok(()));
        check!(sut.waiting() == 1);
    }

    #[rstest]
    fn the_flight_size_counts_segments_acknowledged_out_of_order(
        #[values(0, u32::MAX - 1)] first: u32,
    ) {
        let first = SequenceNumber::from(first);
        let mut sut = Sender::new(first);
        sut.write(Payload::Slice(&[0; 4 * MSS]), &config()).unwrap();
        admit(&mut sut, WINDOW);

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
                        prop_assert_eq!(sut.send_message(Payload::Slice(&data),&config()),Ok(()));
                        model.enqueue(segments);
                    }
                    Op::Admit { window } => {
                        admit(&mut sut,window);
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

                let oldest = model.unacknowledged();
                let mut start = InFlightIndex::FIRST;
                for skipped in 0..=model.flight_size() {
                    let mut found = Vec::new();
                    sut.find_map_from(start, |index, segment| {
                        found.push((index, segment.sequence_number()));
                        None::<()>
                    });
                    let expected: Vec<_> = model
                        .in_flight
                        .iter()
                        .filter(|&&number| number - oldest >= skipped)
                        .map(|&number| first.advance(number))
                        .collect();
                    let numbers: Vec<_> = found.iter().map(|&(_, number)| number).collect();
                    prop_assert_eq!(numbers, expected);
                    for (index, number) in found {
                        let at_index = sut.get(index).map(OutgoingSegment::sequence_number);
                        prop_assert_eq!(at_index, Some(number));
                    }
                    start = start.next();
                }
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
