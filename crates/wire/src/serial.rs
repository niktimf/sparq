use std::time::Duration;

/// Segment number that wraps to zero after `u32::MAX`.
///
/// KCP compares numbers by the sign of their wrapping difference. The
/// order is meaningful only for gaps smaller than 2^31 segments. At
/// exactly 2^31, `is_before` is true and `is_after` false in both directions.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SequenceNumber(u32);

impl From<u32> for SequenceNumber {
    fn from(value: u32) -> Self {
        Self(value)
    }
}

impl SequenceNumber {
    pub fn get(self) -> u32 {
        self.0
    }

    #[must_use]
    pub fn next(self) -> Self {
        Self(self.0.wrapping_add(1))
    }

    #[must_use]
    pub fn advance(self, count: u16) -> Self {
        Self(self.0.wrapping_add(u32::from(count)))
    }

    /// Forward distance from `earlier` modulo 2^32, even across zero.
    pub fn distance_from(self, earlier: Self) -> u32 {
        self.0.wrapping_sub(earlier.0)
    }

    pub fn is_before(self, other: Self) -> bool {
        delta(self.0, other.0) < 0
    }

    pub fn is_after(self, other: Self) -> bool {
        delta(self.0, other.0) > 0
    }
}

/// KCP time in milliseconds, wrapping to zero after `u32::MAX`.
///
/// Only compare readings less than 2^31 milliseconds apart. At exactly
/// 2^31 the signed difference is `i32::MIN` in both directions, so
/// `is_before` is true and `is_after` is false in both directions.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Timestamp(u32);

impl Timestamp {
    pub fn from_millis(value: u32) -> Self {
        Self(value)
    }

    pub fn as_millis(self) -> u32 {
        self.0
    }

    /// Signed wrapping difference in milliseconds.
    pub fn delta_since(self, earlier: Self) -> i32 {
        delta(self.0, earlier.0)
    }

    /// Time since `earlier`, or `None` for a negative signed difference,
    /// including a gap of exactly 2^31 milliseconds.
    pub fn elapsed_since(self, earlier: Self) -> Option<Duration> {
        let elapsed = u32::try_from(self.delta_since(earlier)).ok()?;
        Some(Duration::from_millis(u64::from(elapsed)))
    }

    pub fn is_before(self, other: Self) -> bool {
        self.delta_since(other) < 0
    }

    pub fn is_after(self, other: Self) -> bool {
        self.delta_since(other) > 0
    }
}

// KCP compares points within half a cycle by a signed wrapping difference,
// so neither sequence numbers nor timestamps have a total order.
fn delta(later: u32, earlier: u32) -> i32 {
    later.wrapping_sub(earlier).cast_signed()
}
