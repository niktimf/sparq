use crate::{mtu::Mtu, wire::HEADER_LEN, ConfigError};
use std::num::{NonZeroU16, NonZeroU32};
use std::time::Duration;

use crate::time::Clock;

mod latency;
mod resend;

pub(crate) use latency::Delays;
pub use latency::Latency;
pub use resend::{AckPolicy, FastResend};

const MIN_WINDOW: u16 = 128;

/// Wire constraints for the selected session type.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Mode {
    Message,
    Stream,
}

/// Whether the congestion window limits the send window.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum CongestionControl {
    #[default]
    Enabled,
    Disabled,
}

/// Configuration for one session. Sizes are bytes, windows and capacity count segments.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Settings {
    /// At least 50 bytes. The payload must fit the 32-bit wire length.
    pub mtu: usize,
    /// Independent of the outgoing MTU, includes all headers.
    pub max_incoming_datagram: usize,
    pub send_window: NonZeroU16,
    /// At least 128 segments, so a complete message can fit.
    pub receive_window: NonZeroU16,
    /// Queued and unacknowledged segments combined.
    pub send_capacity: NonZeroU16,
    pub max_transmissions: NonZeroU32,
    pub latency: Latency,
    /// Whole milliseconds, 10 through 5000 inclusive.
    pub interval: Duration,
    /// Whole milliseconds, 1 through 60000 inclusive. Defaults to the latency profile.
    /// Changing the effective minimum or the update interval clears temporary
    /// backoff for new sends and preserves deadlines already assigned.
    pub minimum_timeout: Option<Duration>,
    pub fast_resend: FastResend,
    pub congestion_control: CongestionControl,
    /// Optional byte rate for datagrams containing data, including headers and
    /// retransmissions. ACK and control-only datagrams are exempt. The final
    /// datagram may exceed the four-millisecond burst budget. Idle time earns
    /// no credit. Changing the rate clears outstanding pacing delay.
    pub pacing_bytes_per_second: Option<NonZeroU32>,
}

impl Default for Settings {
    fn default() -> Self {
        const SEND: NonZeroU16 = NonZeroU16::new(32).unwrap();
        const RECEIVE: NonZeroU16 = NonZeroU16::new(MIN_WINDOW).unwrap();
        const TRANSMISSIONS: NonZeroU32 = NonZeroU32::new(20).unwrap();
        const CAPACITY: NonZeroU16 = NonZeroU16::new(1024).unwrap();
        Self {
            mtu: Mtu::DEFAULT.get(),
            max_incoming_datagram: Mtu::DEFAULT.get(),
            send_window: SEND,
            receive_window: RECEIVE,
            send_capacity: CAPACITY,
            max_transmissions: TRANSMISSIONS,
            latency: Latency::default(),
            interval: Clock::DEFAULT_INTERVAL,
            minimum_timeout: None,
            fast_resend: FastResend::default(),
            congestion_control: CongestionControl::default(),
            pacing_bytes_per_second: None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct BytesPerSecond(NonZeroU32);

impl From<NonZeroU32> for BytesPerSecond {
    fn from(rate: NonZeroU32) -> Self {
        Self(rate)
    }
}

impl BytesPerSecond {
    pub(crate) fn transmission_time(self, bytes: usize) -> Duration {
        const NANOS_PER_SECOND: u64 = 1_000_000_000;
        // Even the largest validated MTU (u32::MAX plus a header) fits
        // after scaling in u64, including on 32-bit hosts.
        let bytes = u64::try_from(bytes).unwrap_or(u64::MAX);
        let nanos = bytes
            .saturating_mul(NANOS_PER_SECOND)
            .div_ceil(u64::from(self.0.get()));
        Duration::from_nanos(nanos)
    }
}

/// Validated together, including the products that bound all byte counts.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Config {
    raw: Settings,
    mtu: Mtu,
    delays: Delays,
}

impl Config {
    pub(crate) const MIN_WINDOW: u16 = MIN_WINDOW;
    pub(crate) const MAX_FRAGMENTS: u16 = Self::MIN_WINDOW - 1;
    pub(crate) const MAX_TIMEOUT: Duration = Duration::from_secs(60);
    pub(crate) fn settings(&self) -> Settings {
        self.raw
    }

    pub(crate) fn fast_resend(&self) -> FastResend {
        self.raw.fast_resend
    }

    pub(crate) fn pacing_rate(&self) -> Option<BytesPerSecond> {
        self.raw.pacing_bytes_per_second.map(BytesPerSecond::from)
    }

    pub(crate) fn mtu(&self) -> Mtu {
        self.mtu
    }

    pub(crate) fn capacity(&self) -> usize {
        usize::from(self.raw.send_capacity.get())
    }

    pub(crate) fn minimum_timeout(&self) -> Duration {
        self.raw.minimum_timeout.unwrap_or(self.delays.minimum)
    }

    pub(crate) fn delays(&self) -> Delays {
        self.delays
    }

    fn whole_millis(value: Duration) -> bool {
        const MILLIS: Duration = Duration::from_millis(1);
        value.subsec_nanos().is_multiple_of(MILLIS.subsec_nanos())
    }
}

impl TryFrom<Settings> for Config {
    type Error = ConfigError;
    fn try_from(raw: Settings) -> Result<Self, Self::Error> {
        const MIN_INTERVAL: Duration = Duration::from_millis(10);
        const MAX_INTERVAL: Duration = Duration::from_secs(5);
        const QUEUES: usize = 2;
        let mtu = Mtu::try_from(raw.mtu)?;
        if raw.receive_window.get() < Self::MIN_WINDOW {
            return Err(ConfigError::ReceiveWindowTooSmall);
        }
        if raw.max_incoming_datagram <= HEADER_LEN {
            return Err(ConfigError::DatagramTooSmall);
        }
        let incoming = raw.max_incoming_datagram - HEADER_LEN;
        let receive_slots = QUEUES * usize::from(raw.receive_window.get());
        let limit = isize::MAX.cast_unsigned();
        if incoming > limit / receive_slots
            || mtu.mss() > limit / usize::from(raw.send_capacity.get())
        {
            return Err(ConfigError::CapacityOverflow);
        }
        if !(MIN_INTERVAL..=MAX_INTERVAL).contains(&raw.interval)
            || !Self::whole_millis(raw.interval)
        {
            return Err(ConfigError::InvalidInterval);
        }
        if raw
            .minimum_timeout
            .is_some_and(|t| t.is_zero() || t > Self::MAX_TIMEOUT || !Self::whole_millis(t))
        {
            return Err(ConfigError::InvalidMinimumTimeout);
        }
        let delays = raw.latency.delays();
        Ok(Self { raw, mtu, delays })
    }
}
