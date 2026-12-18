use std::time::Duration;

use crate::settings::Latency;
use crate::time::{div_millis, Moment};

/// SRTT and RTTVAR of RFC 6298. Like KCP, both drop fractions of a
/// millisecond.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Smoothed {
    rtt: Duration,
    variation: Duration,
}

impl Smoothed {
    const MIN_RTT: Duration = Duration::from_millis(1);
    /// A new round trip moves SRTT by 1/8 of the difference: alpha in
    /// RFC 6298.
    const RTT_DIVISOR: u32 = 8;
    /// A new deviation moves RTTVAR by 1/4 of the difference: beta in
    /// RFC 6298.
    const VARIATION_DIVISOR: u32 = 4;
    /// Variations the timeout adds to SRTT: K in RFC 6298.
    const TIMEOUT_VARIATIONS: u32 = 4;

    /// RFC 6298 starts RTTVAR at half the first round trip.
    fn first(sample: Duration) -> Self {
        let variation = div_millis(sample, 2);
        Self {
            rtt: sample,
            variation,
        }
    }

    fn update(self, sample: Duration) -> Self {
        let deviation = sample.abs_diff(self.rtt);
        let variation = Self::blend(self.variation, deviation, Self::VARIATION_DIVISOR);
        let rtt = Self::blend(self.rtt, sample, Self::RTT_DIVISOR).max(Self::MIN_RTT);
        Self { rtt, variation }
    }

    /// SRTT plus `TIMEOUT_VARIATIONS` variations, at least `interval`.
    fn timeout(self, interval: Duration) -> Duration {
        let variations = self.variation.saturating_mul(Self::TIMEOUT_VARIATIONS);
        let margin = interval.max(variations);
        self.rtt.saturating_add(margin)
    }

    /// `old` moved toward `new` by 1/`divisor` of the difference:
    /// `(old * (divisor - 1) + new) / divisor` in whole milliseconds.
    fn blend(old: Duration, new: Duration, divisor: u32) -> Duration {
        let sum = old.saturating_mul(divisor - 1).saturating_add(new);
        div_millis(sum, divisor)
    }
}

/// Retransmission timeout derived from the round trips of acknowledged
/// segments.
#[derive(Debug)]
pub(crate) struct RttEstimator {
    /// `None` until an ACK measures the first round trip.
    smoothed: Option<Smoothed>,
    minimum_timeout: Duration,
    timeout: Duration,
}

impl Default for RttEstimator {
    fn default() -> Self {
        Self {
            smoothed: None,
            minimum_timeout: Latency::default().minimum_timeout(),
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

    /// Fold in a round trip of whole milliseconds.
    pub(crate) fn observe(&mut self, sample: Duration, interval: Duration) {
        let smoothed = self.smoothed.map_or_else(
            || Smoothed::first(sample),
            |smoothed| smoothed.update(sample),
        );
        let estimate = smoothed.timeout(interval);
        // The API accepts a minimum above the protocol maximum.
        self.timeout = estimate.max(self.minimum_timeout).min(Self::MAX_TIMEOUT);
        self.smoothed = Some(smoothed);
    }

    pub(crate) fn first_deadline(&self, now: Moment, latency: Latency) -> Moment {
        let margin = latency.first_margin(self.timeout);
        let delay = self.timeout.saturating_add(margin).min(Self::MAX_TIMEOUT);
        now.after(delay)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use assert2::check;
    use rstest::rstest;

    use super::RttEstimator;

    const INTERVAL: Duration = Duration::from_millis(100);

    // The timeout after each sample of `samples`, in milliseconds.
    fn timeouts(samples: &[u64]) -> Vec<u128> {
        let mut sut = RttEstimator::default();
        samples
            .iter()
            .map(|&sample| {
                sut.observe(Duration::from_millis(sample), INTERVAL);
                sut.timeout().as_millis()
            })
            .collect()
    }

    // 0 ms: RTT 0, variation 0, timeout 0 + 100.
    // 40 ms: RTT (0 * 7 + 40) / 8 = 5, variation (0 * 3 + 40) / 4 = 10,
    // timeout 5 + max(100, 40) = 105.
    #[rstest]
    #[case::zero_then_forty(&[0, 40], &[100, 105])]
    // 40 ms: RTT 40, variation 20, timeout 40 + max(100, 80) = 140.
    // 400 ms: RTT (280 + 400) / 8 = 85, variation (60 + 360) / 4 = 105,
    // timeout 85 + 420 = 505.
    #[case::forty_then_four_hundred(&[40, 400], &[140, 505])]
    // 1 ms: RTT 1, variation 0, timeout 1 + 100.
    // 0 ms: RTT (7 + 0) / 8 rounds down to 0 and stays at 1 ms.
    #[case::one_then_zero(&[1, 0], &[101, 101])]
    fn the_first_sample_starts_the_averages_and_later_ones_smooth_them(
        #[case] samples: &[u64],
        #[case] expected: &[u128],
    ) {
        let observed = timeouts(samples);

        check!(observed == expected);
    }
}
