use std::time::{Duration, Instant};

use super::millis::whole_millis;
use super::moment::Moment;
use crate::Timestamp;

/// A reading of the caller's clock.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Reading {
    /// KCP's `current`, which wraps after `u32::MAX` milliseconds.
    Millis(Timestamp),
    Instant(Instant),
}

impl Reading {
    /// Time from `earlier` to this reading. A clock that went back and a
    /// reading of another clock give zero.
    fn since(self, earlier: Self) -> Duration {
        match (self, earlier) {
            (Self::Millis(now), Self::Millis(then)) => now.elapsed_since(then).unwrap_or_default(),
            (Self::Instant(now), Self::Instant(then)) => now.saturating_duration_since(then),
            (Self::Millis(_), Self::Instant(_)) | (Self::Instant(_), Self::Millis(_)) => {
                Duration::ZERO
            }
        }
    }

    /// Header time of the first update: `current` as in KCP, or zero.
    fn base(self) -> Timestamp {
        match self {
            Self::Millis(current) => current,
            Self::Instant(_) => Timestamp::default(),
        }
    }
}

/// The caller's clock tied to the session's own.
#[derive(Clone, Copy, Debug, Default)]
enum Anchor {
    #[default]
    BeforeFirstUpdate,
    Running {
        last: Reading,
        now: Moment,
        base: Timestamp,
        /// At most one interval after `now`.
        next_flush: Moment,
    },
}

/// Whether [`Clock::advance`] reached the flush deadline.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Tick {
    Flush,
    Wait,
}

/// The session's time as of the last update and the periodic flush
/// schedule.
#[derive(Debug)]
pub(crate) struct Clock {
    interval: Duration,
    anchor: Anchor,
}

impl Default for Clock {
    fn default() -> Self {
        Self {
            interval: Self::DEFAULT_INTERVAL,
            anchor: Anchor::default(),
        }
    }
}

impl Clock {
    pub(crate) const DEFAULT_INTERVAL: Duration = Duration::from_millis(100);
    const MIN_INTERVAL: Duration = Duration::from_millis(10);
    const MAX_INTERVAL: Duration = Duration::from_secs(5);

    pub(crate) fn now(&self) -> Moment {
        match self.anchor {
            Anchor::BeforeFirstUpdate => Moment::START,
            Anchor::Running { now, .. } => now,
        }
    }

    /// Header time of the last update; zero before the first, as in KCP.
    pub(crate) fn timestamp(&self) -> Timestamp {
        match self.anchor {
            Anchor::BeforeFirstUpdate => Timestamp::default(),
            Anchor::Running { now, base, .. } => {
                let millis = base.as_millis().wrapping_add(now.wrapped_millis());
                Timestamp::from_millis(millis)
            }
        }
    }

    pub(crate) fn interval(&self) -> Duration {
        self.interval
    }

    /// Clamp the flush interval to 10 ms..=5 s in whole milliseconds. A
    /// flush scheduled later than one new interval after the last update
    /// moves up to that time.
    pub(crate) fn set_interval(&mut self, interval: Duration) {
        self.interval = whole_millis(interval).clamp(Self::MIN_INTERVAL, Self::MAX_INTERVAL);
        if let Anchor::Running {
            now, next_flush, ..
        } = &mut self.anchor
        {
            let latest = now.after(self.interval);
            *next_flush = latest.min(*next_flush);
        }
    }

    pub(crate) fn is_started(&self) -> bool {
        matches!(self.anchor, Anchor::Running { .. })
    }

    /// The session's time at `reading` without updating the clock.
    pub(crate) fn moment_at(&self, reading: Reading) -> Moment {
        match self.anchor {
            Anchor::BeforeFirstUpdate => Moment::START,
            Anchor::Running { last, now, .. } => now.after(reading.since(last)),
        }
    }

    /// Time from `at` until the next flush, at most one interval, or
    /// `None` once the flush is due. Before the first update it is due at
    /// once.
    pub(crate) fn until_flush(&self, at: Moment) -> Option<Duration> {
        let deadline = match self.anchor {
            Anchor::BeforeFirstUpdate => at,
            Anchor::Running { next_flush, .. } => next_flush,
        };
        at.until(deadline)
    }

    pub(crate) fn advance(&mut self, reading: Reading) -> Tick {
        let (now, base, deadline) = match self.anchor {
            Anchor::BeforeFirstUpdate => (Moment::START, reading.base(), Moment::START),
            Anchor::Running {
                last,
                now,
                base,
                next_flush,
            } => (now.after(reading.since(last)), base, next_flush),
        };
        let (tick, next_flush) = if now < deadline {
            (Tick::Wait, deadline)
        } else {
            // A late flush skips the missed ones.
            let next = deadline.after(self.interval);
            let next = if now < next {
                next
            } else {
                now.after(self.interval)
            };
            (Tick::Flush, next)
        };
        self.anchor = Anchor::Running {
            last: reading,
            now,
            base,
            next_flush,
        };
        tick
    }
}
