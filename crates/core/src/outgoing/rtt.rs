use std::time::Duration;

use crate::settings::Latency;
use crate::time::{div_millis, Moment};

/// Retransmission timeout derived from the round trips of acknowledged
/// segments.
#[derive(Debug)]
pub(crate) struct RttEstimator {
    smoothed: Duration,
    variation: Duration,
    minimum_timeout: Duration,
    timeout: Duration,
}

impl Default for RttEstimator {
    fn default() -> Self {
        Self {
            smoothed: Duration::ZERO,
            variation: Duration::ZERO,
            minimum_timeout: Latency::Normal.minimum_timeout(),
            timeout: Self::INITIAL_TIMEOUT,
        }
    }
}

impl RttEstimator {
    pub(crate) const MAX_TIMEOUT: Duration = Duration::from_secs(60);
    const INITIAL_TIMEOUT: Duration = Duration::from_millis(200);

    pub(crate) fn timeout(&self) -> Duration {
        self.timeout
    }

    /// Applies to the next sample; the current timeout stays unchanged.
    pub(crate) fn set_minimum_timeout(&mut self, minimum: Duration) {
        self.minimum_timeout = minimum;
    }

    /// Fold in a round trip of whole milliseconds. Like KCP, the averages
    /// drop fractions of a millisecond.
    pub(crate) fn observe(&mut self, sample: Duration, interval: Duration) {
        const MIN_SMOOTHED: Duration = Duration::from_millis(1);
        if self.smoothed.is_zero() {
            self.smoothed = sample;
            self.variation = div_millis(sample, 2);
        } else {
            // KCP weights the new deviation by 1/4 and the new RTT by 1/8.
            let deviation = sample.abs_diff(self.smoothed);
            let variation = self.variation.saturating_mul(3).saturating_add(deviation);
            self.variation = div_millis(variation, 4);
            let average = self.smoothed.saturating_mul(7).saturating_add(sample);
            self.smoothed = div_millis(average, 8).max(MIN_SMOOTHED);
        }
        let margin = interval.max(self.variation.saturating_mul(4));
        let estimate = self.smoothed.saturating_add(margin);
        // The API accepts a minimum above the protocol maximum.
        self.timeout = estimate.max(self.minimum_timeout).min(Self::MAX_TIMEOUT);
    }

    pub(crate) fn first_deadline(&self, now: Moment, latency: Latency) -> Moment {
        let margin = latency.first_margin(self.timeout);
        let delay = self.timeout.saturating_add(margin).min(Self::MAX_TIMEOUT);
        now.after(delay)
    }
}
