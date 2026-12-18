use std::time::Duration;

use crate::time::Moment;

/// Segment number that wraps to zero after `u32::MAX`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct SequenceNumber(u32);

impl From<u32> for SequenceNumber {
    fn from(value: u32) -> Self {
        Self(value)
    }
}

impl SequenceNumber {
    pub(crate) fn get(self) -> u32 {
        self.0
    }

    pub(crate) fn next(self) -> Self {
        Self(self.0.wrapping_add(1))
    }

    pub(crate) fn advance(self, count: u16) -> Self {
        Self(self.0.wrapping_add(u32::from(count)))
    }

    pub(crate) fn distance_from(self, earlier: Self) -> u32 {
        self.0.wrapping_sub(earlier.0)
    }

    pub(crate) fn is_before(self, other: Self) -> bool {
        delta(self.0, other.0) < 0
    }

    pub(crate) fn is_after(self, other: Self) -> bool {
        delta(self.0, other.0) > 0
    }
}

/// KCP's millisecond time: the caller's `current` and the header `ts`.
/// It wraps to zero after `u32::MAX`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Timestamp(u32);

impl Timestamp {
    pub(crate) fn from_millis(value: u32) -> Self {
        Self(value)
    }

    /// Header time of `moment` when the first update stamped `base`.
    pub(crate) fn of(moment: Moment, base: Self) -> Self {
        Self(base.0.wrapping_add(moment.wrapped_millis()))
    }

    pub(crate) fn as_millis(self) -> u32 {
        self.0
    }

    pub(crate) fn delta_since(self, earlier: Self) -> i32 {
        delta(self.0, earlier.0)
    }

    /// Time since `earlier`, or `None` if `earlier` lies ahead.
    pub(crate) fn elapsed_since(self, earlier: Self) -> Option<Duration> {
        let elapsed = u32::try_from(self.delta_since(earlier)).ok()?;
        Some(Duration::from_millis(u64::from(elapsed)))
    }

    pub(crate) fn is_before(self, other: Self) -> bool {
        self.delta_since(other) < 0
    }

    pub(crate) fn is_after(self, other: Self) -> bool {
        self.delta_since(other) > 0
    }
}

// KCP compares points within half a cycle by a signed wrapping difference,
// so neither sequence numbers nor timestamps have a total order.
fn delta(later: u32, earlier: u32) -> i32 {
    later.wrapping_sub(earlier).cast_signed()
}
