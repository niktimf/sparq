use std::time::{Duration, Instant};

use super::moment::Moment;
use crate::Timestamp;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Tick {
    Flush,
    Wait,
}

/// Elapsed time stays precise until a timestamp crosses the wire.
#[derive(Debug)]
pub(crate) struct Clock {
    origin: Instant,
    last: Instant,
    current: Moment,
    next: Moment,
    interval: Duration,
}

impl Clock {
    pub(crate) const DEFAULT_INTERVAL: Duration = Duration::from_millis(100);

    pub(crate) fn new(origin: Instant, interval: Duration) -> Self {
        Self {
            origin,
            last: origin,
            current: Moment::START,
            next: Moment::START,
            interval,
        }
    }

    pub(crate) fn observe(&mut self, now: Instant) {
        if now > self.last {
            self.last = now;
            self.current = Moment::START.after(now.duration_since(self.origin));
        }
    }

    pub(crate) fn now(&self) -> Moment {
        self.current
    }

    pub(crate) fn timestamp(&self) -> Timestamp {
        Timestamp::from_millis(self.now().wrapped_millis())
    }

    pub(crate) fn set_interval(&mut self, interval: Duration) {
        self.interval = interval;
        self.next = self.next.min(self.now().after(interval));
    }

    pub(crate) fn next_update_at(&self, now: Instant, extra: Option<Moment>) -> Instant {
        let now = now.max(self.last);
        let at = Moment::START.after(now.duration_since(self.origin));
        let next = extra.map_or(self.next, |deadline| self.next.min(deadline));
        let delay = next.since(at);
        now.checked_add(delay).unwrap_or(now)
    }

    pub(crate) fn advance(&mut self, now: Instant) -> Tick {
        self.observe(now);
        let now = self.now();
        if now < self.next {
            return Tick::Wait;
        }
        // Preserve the phase unless a whole interval was missed.
        let next = self.next.after(self.interval);
        self.next = if now < next {
            next
        } else {
            now.after(self.interval)
        };
        Tick::Flush
    }
}
