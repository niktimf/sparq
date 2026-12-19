use std::fmt;
use std::num::NonZeroU32;
use std::time::Duration;

use super::fragment::Fragment;
use crate::settings::{Config, FastResend};
use crate::time::Moment;
use crate::{SequenceNumber, Timestamp};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Retry {
    Timeout,
    Fast { threshold: NonZeroU32 },
}

/// Transmission time and the earlier timestamp written into the packet.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Sent {
    pub(crate) at: Moment,
    pub(crate) timestamp: Timestamp,
}

/// Retransmissions use the base timeout captured at the start of the flush.
/// Backoff can raise the timeout for new segments during that same flush.
#[derive(Debug)]
pub(crate) struct Timing {
    pub(crate) timeout: Duration,
    pub(crate) minimum: Duration,
    pub(crate) delays: crate::settings::Delays,
}

impl Timing {
    fn clamp(&self, value: Duration) -> Duration {
        value.clamp(self.minimum, Config::MAX_TIMEOUT)
    }
}

/// A numbered segment enters the flight only after a successful write.
pub(crate) struct OutgoingSegment {
    sequence_number: SequenceNumber,
    pub(super) fragment: Fragment,
    sent: Sent,
    deadline: Moment,
    timeout: Duration,
    attempts: NonZeroU32,
    fast_acks: u32,
}

impl fmt::Debug for OutgoingSegment {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OutgoingSegment")
            .field("sequence_number", &self.sequence_number)
            .field("attempts", &self.attempts)
            .finish_non_exhaustive()
    }
}

impl OutgoingSegment {
    const FAST_RESEND_LIMIT: u32 = 5;

    pub(super) fn new(
        sequence_number: SequenceNumber,
        fragment: Fragment,
        sent: Sent,
        timing: &Timing,
    ) -> Self {
        let margin = timing.delays.first_margin(timing.timeout);
        let delay = timing.clamp(timing.timeout.saturating_add(margin));
        let deadline = sent.at.after(delay);
        Self {
            sequence_number,
            fragment,
            sent,
            deadline,
            timeout: timing.timeout,
            attempts: NonZeroU32::MIN,
            fast_acks: 0,
        }
    }

    pub(crate) fn sequence_number(&self) -> SequenceNumber {
        self.sequence_number
    }

    pub(super) fn sample(&self, echo: Timestamp, now: Moment) -> Option<Duration> {
        (self.attempts == NonZeroU32::MIN && self.sent.timestamp == echo)
            .then(|| now.since(self.sent.at))
    }

    pub(super) fn count_fast_ack(&mut self, ack: super::FastAck) {
        if ack.applies_to(self.sent.timestamp) {
            self.fast_acks = self.fast_acks.saturating_add(1);
        }
    }

    pub(super) fn clear_fast_acks(&mut self) {
        self.fast_acks = 0;
    }

    pub(super) fn due(&self, now: Moment, resend: FastResend) -> Option<Retry> {
        if now >= self.deadline {
            return Some(Retry::Timeout);
        }
        let FastResend::After { threshold, .. } = resend else {
            return None;
        };
        if self.attempts.get() > Self::FAST_RESEND_LIMIT || self.fast_acks < threshold.get() {
            return None;
        }
        Some(Retry::Fast { threshold })
    }

    pub(super) fn repeat(&mut self, retry: Retry, sent: Sent, timing: &Timing) -> NonZeroU32 {
        match retry {
            Retry::Timeout => {
                let backoff = timing.delays.backoff(self.timeout, timing.timeout);
                self.timeout = self.timeout.saturating_add(backoff);
            }
            Retry::Fast { .. } => self.fast_acks = 0,
        }
        self.sent = sent;
        self.timeout = timing.clamp(self.timeout);
        self.deadline = sent.at.after(self.timeout);
        self.attempts = self.attempts.saturating_add(1);
        self.attempts
    }
}
