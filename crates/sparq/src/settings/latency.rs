use std::num::NonZeroU32;
use std::time::Duration;

#[derive(Clone, Copy, Debug)]
enum Growth {
    AtLeastBase,
    Half,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct Delays {
    pub(super) minimum: Duration,
    growth: Growth,
    margin_divisor: Option<NonZeroU32>,
}

impl Delays {
    pub(crate) fn first_margin(self, timeout: Duration) -> Duration {
        self.margin_divisor
            .map_or(Duration::ZERO, |divisor| timeout / divisor.get())
    }

    pub(crate) fn backoff(self, segment: Duration, base: Duration) -> Duration {
        match self.growth {
            Growth::AtLeastBase => segment.max(base),
            Growth::Half => segment / 2,
        }
    }
}

/// Retransmission timing. KCP calls the low-latency mode `nodelay`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Latency {
    /// Minimum timeout of 100 ms. A timeout at least doubles the segment's
    /// timeout, and the first one waits an extra eighth.
    #[default]
    Normal,
    /// Minimum timeout of 30 ms. A timeout grows the segment's timeout by
    /// half, and the first one has no extra wait.
    Low,
}

impl Latency {
    pub(super) fn delays(self) -> Delays {
        const NORMAL: Duration = Duration::from_millis(100);
        const LOW: Duration = Duration::from_millis(30);
        const MARGIN: Option<NonZeroU32> = NonZeroU32::new(8);
        match self {
            Self::Normal => Delays {
                minimum: NORMAL,
                growth: Growth::AtLeastBase,
                margin_divisor: MARGIN,
            },
            Self::Low => Delays {
                minimum: LOW,
                growth: Growth::Half,
                margin_divisor: None,
            },
        }
    }
}
