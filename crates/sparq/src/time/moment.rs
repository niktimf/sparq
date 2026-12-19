use std::time::Duration;

/// Time since the creation of the session. It never decreases.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Moment(Duration);

impl Moment {
    pub(crate) const START: Self = Self(Duration::ZERO);

    pub(crate) fn after(self, delay: Duration) -> Self {
        Self(self.0.saturating_add(delay))
    }

    pub(crate) fn since(self, earlier: Self) -> Duration {
        self.0.saturating_sub(earlier.0)
    }

    /// Whole milliseconds modulo 2^32, as the header keeps them.
    pub(crate) fn wrapped_millis(self) -> u32 {
        // The header keeps the low 32 bits of the milliseconds.
        let [b0, b1, b2, b3, ..] = self.0.as_millis().to_le_bytes();
        u32::from_le_bytes([b0, b1, b2, b3])
    }
}
