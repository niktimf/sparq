use std::collections::VecDeque;
use std::num::NonZeroUsize;
use std::ops::Range;

use super::segment::OutgoingSegment;
use super::FastAck;

/// Lengths that let a walk pass a run of acknowledged slots in one step.
#[derive(Clone, Copy)]
struct Run {
    /// Slots from this one to the end of its run. Exact in the first slot
    /// of a run. In a later slot it may end at a slot acknowledged since,
    /// never past a waiting one.
    ahead: NonZeroUsize,
    /// Slots from the start of the run to this one. Exact in the last
    /// slot of a run only.
    behind: NonZeroUsize,
}

/// Place of one number in the flight.
enum Slot {
    /// A segment without an ACK.
    Waiting(OutgoingSegment),
    /// The ACK came before the ACK of an earlier segment. The place stays
    /// until then, so an ACK finds its segment by the distance from the
    /// oldest one.
    Acknowledged(Run),
}

impl Slot {
    fn waiting(&self) -> Option<&OutgoingSegment> {
        match self {
            Self::Waiting(segment) => Some(segment),
            Self::Acknowledged(_) => None,
        }
    }

    fn waiting_mut(&mut self) -> Option<&mut OutgoingSegment> {
        match self {
            Self::Waiting(segment) => Some(segment),
            Self::Acknowledged(_) => None,
        }
    }

    fn run(&self) -> Option<Run> {
        match self {
            Self::Waiting(_) => None,
            Self::Acknowledged(run) => Some(*run),
        }
    }
}

/// Numbered segments by position: one slot for each number from the
/// oldest one without an ACK, in order.
pub(super) struct Flight {
    /// The first slot always holds a segment.
    slots: VecDeque<Slot>,
    /// Slots that hold a segment.
    waiting: usize,
    bytes: usize,
}

impl Flight {
    pub(super) const fn new() -> Self {
        Self {
            slots: VecDeque::new(),
            waiting: 0,
            bytes: 0,
        }
    }

    /// Slots, the acknowledged ones too.
    pub(super) fn len(&self) -> usize {
        self.slots.len()
    }

    /// Segments without an ACK.
    pub(super) fn waiting(&self) -> usize {
        self.waiting
    }

    pub(super) fn stats(&self) -> crate::QueueStats {
        crate::QueueStats {
            segments: self.waiting,
            bytes: self.bytes,
        }
    }

    pub(super) fn get(&self, index: usize) -> Option<&OutgoingSegment> {
        self.slots.get(index).and_then(Slot::waiting)
    }

    pub(super) fn get_mut(&mut self, index: usize) -> Option<&mut OutgoingSegment> {
        self.slots.get_mut(index).and_then(Slot::waiting_mut)
    }

    /// Add the segment with the next number.
    pub(super) fn push(&mut self, segment: OutgoingSegment) {
        self.bytes += segment.fragment.payload().len();
        self.slots.push_back(Slot::Waiting(segment));
        self.waiting += 1;
    }

    /// Drop the first `count` slots: the peer has received their segments.
    pub(super) fn drop_first(&mut self, count: usize) {
        for _ in 0..count {
            if let Some(Slot::Waiting(segment)) = self.slots.pop_front() {
                self.bytes -= segment.fragment.payload().len();
                self.waiting -= 1;
            }
        }
        self.trim();
    }

    /// Drop the segment at `index`, if one waits there. Its slot stays.
    pub(super) fn acknowledge(&mut self, index: usize) {
        // The runs that end before this slot and start after it join it.
        let behind = index
            .checked_sub(1)
            .and_then(|before| self.run(before))
            .map_or(0, |run| run.behind.get());
        let ahead = self.run(index + 1).map_or(0, |run| run.ahead.get());
        let Some(slot) = self.slots.get_mut(index) else {
            return;
        };
        let Slot::Waiting(segment) = slot else {
            return;
        };
        self.bytes -= segment.fragment.payload().len();
        let to_end = NonZeroUsize::MIN.saturating_add(ahead);
        let from_start = NonZeroUsize::MIN.saturating_add(behind);
        *slot = Slot::Acknowledged(Run {
            ahead: to_end,
            behind: from_start,
        });
        self.waiting -= 1;
        let length = from_start.saturating_add(ahead);
        if let Some(Slot::Acknowledged(first)) = self.slots.get_mut(index - behind) {
            first.ahead = length;
        }
        if let Some(Slot::Acknowledged(last)) = self.slots.get_mut(index + ahead) {
            last.behind = length;
        }
        self.trim();
    }

    /// Count the ACK of a later segment against every segment that waits
    /// before `end`.
    pub(super) fn count_fast_acks(&mut self, end: usize, ack: FastAck) {
        self.find_map(0..end, |_, segment| {
            segment.count_fast_ack(ack);
            None::<()>
        });
    }

    /// The first result `visit` gives for a waiting segment at a position
    /// in `range`. A run takes one step from its first slot. Starting
    /// inside a run may take several steps to reach the next segment.
    pub(super) fn find_map<R>(
        &mut self,
        range: Range<usize>,
        mut visit: impl FnMut(usize, &mut OutgoingSegment) -> Option<R>,
    ) -> Option<R> {
        let (front, back) = self.slots.as_mut_slices();
        let mut index = range.start;
        // Position of the first slot of `part`.
        let mut first = 0;
        for part in [front, back] {
            let end = range.end.min(first + part.len());
            while index < end {
                match part.get_mut(index - first)? {
                    Slot::Waiting(segment) => {
                        if let Some(found) = visit(index, segment) {
                            return Some(found);
                        }
                        index += 1;
                    }
                    Slot::Acknowledged(run) => index += run.ahead.get(),
                }
            }
            first += part.len();
        }
        None
    }

    fn run(&self, index: usize) -> Option<Run> {
        self.slots.get(index).and_then(Slot::run)
    }

    /// Drop the slots acknowledged ahead of the oldest waiting segment.
    fn trim(&mut self) {
        // Most ACKs leave no acknowledged slot: then skip the look at the
        // front.
        while self.waiting < self.slots.len() {
            let Some(Slot::Acknowledged(run)) = self.slots.front() else {
                return;
            };
            let length = run.ahead.get();
            self.slots.drain(..length);
        }
    }
}
