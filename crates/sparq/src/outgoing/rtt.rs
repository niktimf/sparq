use std::time::Duration;

use crate::settings::Config;

/// SRTT and RTTVAR of RFC 6298.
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
        let variation = sample / 2;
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
    /// `(old * (divisor - 1) + new) / divisor`.
    fn blend(old: Duration, new: Duration, divisor: u32) -> Duration {
        if old.as_secs() == 0 && new.as_secs() == 0 {
            let sum = u64::from(old.subsec_nanos()) * u64::from(divisor - 1)
                + u64::from(new.subsec_nanos());
            return Duration::from_nanos(sum / u64::from(divisor));
        }
        // The intermediate weighted sum fits u128 even if both durations
        // are Duration::MAX. Their average still fits Duration.
        let sum = old.as_nanos() * u128::from(divisor - 1) + new.as_nanos();
        Duration::from_nanos_u128(sum / u128::from(divisor))
    }
}

/// Retransmission timeout derived from the round trips of acknowledged
/// segments.
#[derive(Debug, Default)]
pub(crate) struct RttEstimator {
    smoothed: Option<Smoothed>,
}

impl RttEstimator {
    const INITIAL_TIMEOUT: Duration = Duration::from_millis(200);

    pub(super) fn srtt(&self) -> Option<Duration> {
        self.smoothed.map(|value| value.rtt)
    }

    pub(super) fn variation(&self) -> Option<Duration> {
        self.smoothed.map(|value| value.variation)
    }

    pub(crate) fn timeout(&self, config: &Config) -> Duration {
        let base = self.smoothed.map_or(Self::INITIAL_TIMEOUT, |value| {
            value.timeout(config.settings().interval)
        });
        base.clamp(config.minimum_timeout(), Config::MAX_TIMEOUT)
    }

    #[inline]
    pub(crate) fn observe(&mut self, sample: Duration) {
        let smoothed = self.smoothed.map_or_else(
            || Smoothed::first(sample),
            |smoothed| smoothed.update(sample),
        );
        self.smoothed = Some(smoothed);
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use assert2::check;
    use rstest::rstest;

    use super::RttEstimator;

    // The timeout after each sample of `samples`, in milliseconds.
    fn timeouts(samples: &[u64]) -> Vec<u128> {
        let mut sut = RttEstimator::default();
        let config = crate::settings::Config::try_from(crate::Settings::default()).unwrap();
        samples
            .iter()
            .map(|&sample| {
                sut.observe(Duration::from_millis(sample));
                sut.timeout(&config).as_millis()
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
