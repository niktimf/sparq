use std::num::NonZeroU32;
use std::time::Duration;

use crate::time::{div_millis, Clock};

/// Whether each `send` call keeps its message boundary.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Mode {
    Message,
    Stream,
}

impl Mode {
    /// Fragment count written to the header; a stream has no boundaries.
    pub(crate) fn fragment_count(self, remaining: u8) -> u8 {
        match self {
            Self::Message => remaining,
            Self::Stream => 0,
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
    pub(crate) fn minimum_timeout(self) -> Duration {
        match self {
            Self::Normal => Duration::from_millis(100),
            Self::Low => Duration::from_millis(30),
        }
    }

    /// Extra delay before the first retransmission of a segment.
    pub(crate) fn first_margin(self, timeout: Duration) -> Duration {
        // KCP adds one eighth of the RTO on the first send in normal mode.
        const MARGIN_DIVISOR: u32 = 8;
        match self {
            Self::Normal => div_millis(timeout, MARGIN_DIVISOR),
            Self::Low => Duration::ZERO,
        }
    }

    /// Increase of a segment's timeout after it expired.
    pub(crate) fn backoff(self, segment_timeout: Duration, session_timeout: Duration) -> Duration {
        match self {
            Self::Normal => segment_timeout.max(session_timeout),
            Self::Low => div_millis(segment_timeout, 2),
        }
    }
}

/// Resend of a segment after ACKs for later segments, before its timeout.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum FastResend {
    #[default]
    Off,
    /// Resend after this many ACKs for later segments.
    After(NonZeroU32),
}

impl FastResend {
    // ikcp.c defines IKCP_FASTACK_CONSERVE: fast resend then counts only
    // ACKs of segments sent no earlier than the resent one.
    pub(crate) const CONSERVE: bool = cfg!(feature = "fastack-conserve");
}

impl From<u32> for FastResend {
    /// Zero turns fast resend off, as in KCP.
    fn from(acks: u32) -> Self {
        NonZeroU32::new(acks).map_or(Self::Off, Self::After)
    }
}

/// Whether the congestion window limits the send window.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum CongestionControl {
    #[default]
    Enabled,
    Disabled,
}

/// Retransmission and flush settings of a session.
///
/// [`Session::set_nodelay`](crate::Session::set_nodelay) sets the same
/// values from KCP's positional arguments.
///
/// # Examples
/// ```
/// use std::time::Duration;
///
/// use sparq_core::{CongestionControl, FastResend, Latency, Session, Settings};
///
/// let mut session = Session::new(1);
/// // The same as `session.set_nodelay(true, 20, 2, true)`.
/// session.set_settings(Settings {
///     latency: Latency::Low,
///     interval: Duration::from_millis(20),
///     fast_resend: FastResend::from(2),
///     congestion_control: CongestionControl::Disabled,
/// });
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Settings {
    pub latency: Latency,
    /// Time between flushes, clamped to 10 ms..=5 s with millisecond
    /// precision.
    pub interval: Duration,
    pub fast_resend: FastResend,
    pub congestion_control: CongestionControl,
}

impl Settings {
    /// The settings after KCP's `set_nodelay` with these arguments. A
    /// negative `resend` keeps the current fast resend threshold and a
    /// negative `interval` selects the shortest one.
    pub(crate) fn with_nodelay(self, nodelay: bool, interval: i32, resend: i32, nc: bool) -> Self {
        let latency = if nodelay {
            Latency::Low
        } else {
            Latency::Normal
        };
        let millis = u32::try_from(interval).unwrap_or_default();
        let interval = Duration::from_millis(u64::from(millis));
        let fast_resend = u32::try_from(resend).map_or(self.fast_resend, FastResend::from);
        let congestion_control = if nc {
            CongestionControl::Disabled
        } else {
            CongestionControl::Enabled
        };
        Self {
            latency,
            interval,
            fast_resend,
            congestion_control,
        }
    }
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            latency: Latency::default(),
            interval: Clock::DEFAULT_INTERVAL,
            fast_resend: FastResend::default(),
            congestion_control: CongestionControl::default(),
        }
    }
}
