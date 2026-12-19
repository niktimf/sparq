use std::time::{Duration, Instant};

use assert2::check;
use proptest::prelude::*;
use rstest::rstest;
use sparq::{wire::decode, Stats};

use crate::support::segment::Segment;
use crate::support::sessions::{low_latency, one, stream};

fn two_round_trips(first: Duration, second: Duration) -> Stats {
    let start = Instant::now();
    let mut sut = stream(low_latency(), start);
    sut.write(b"A").unwrap();
    one(sut.flush_at(start), start);
    let next = start + first;
    sut.input_at(next, &Segment::ack(0, 0).encode()).unwrap();

    sut.write(b"B").unwrap();
    let packet = one(sut.flush_at(next), next);
    let echo = decode(&packet).unwrap().0.header.timestamp.as_millis();
    sut.input_at(next + second, &Segment::ack(1, echo).encode())
        .unwrap();
    sut.stats()
}

// All five columns are in nanoseconds. The last column includes the RTO bounds.
#[rstest]
#[case::shorter(13_000_003, 10_000_000, 12_625_002, 5_625_001, 35_125_006)]
#[case::longer(2_500_000, 13_500_007, 3_875_000, 3_687_501, 30_000_000)]
#[case::just_below_a_second(999_999_999, 999_999_999, 999_999_999, 374_999_999, 2_499_999_995)]
#[case::exactly_a_second(1_000_000_000, 999_999_999, 999_999_999, 375_000_000, 2_499_999_999)]
#[case::just_above_a_second(1_000_000_001, 999_999_999, 1_000_000_000, 375_000_000, 2_500_000_000)]
#[case::second_sample_over_a_second(
    40_000_001,
    2_000_000_003,
    285_000_001,
    505_000_000,
    2_305_000_001
)]
#[case::one_second_variation(
    2_000_000_000,
    1_000_000_000,
    1_875_000_000,
    1_000_000_000,
    5_875_000_000
)]
fn two_samples_preserve_nanosecond_precision_in_the_smoothed_times_and_timeout(
    #[case] first: u64,
    #[case] second: u64,
    #[case] srtt: u64,
    #[case] variation: u64,
    #[case] timeout: u64,
) {
    let stats = two_round_trips(Duration::from_nanos(first), Duration::from_nanos(second));

    check!(stats.srtt == Some(Duration::from_nanos(srtt)));
    check!(stats.rttvar == Some(Duration::from_nanos(variation)));
    check!(stats.rto == Duration::from_nanos(timeout));
}

#[test]
fn a_long_idle_period_caps_the_timeout_without_truncating_the_averages() {
    // Seven times the first sample exceeds u64::MAX nanoseconds.
    let first = Duration::from_secs(3_000_000_000);

    let stats = two_round_trips(first, Duration::ZERO);

    check!(stats.srtt == Some(Duration::from_secs(2_625_000_000)));
    check!(stats.rttvar == Some(Duration::from_secs(1_875_000_000)));
    check!(stats.rto == Duration::from_secs(60));
}

proptest! {
    #[test]
    fn scaling_both_samples_scales_both_averages_exactly(
        first in 1_000_000u64..1_000_000_000,
        second in 1_000_000u64..1_000_000_000,
    ) {
        // Multiples of eight avoid rounding at both smoothing steps.
        let a = Duration::from_nanos(first - first % 8);
        let b = Duration::from_nanos(second - second % 8);
        let short = two_round_trips(a,b);

        const SCALE:u32 = 1_000;
        let long = two_round_trips(a*SCALE,b*SCALE);

        prop_assert_eq!(long.srtt,Some(short.srtt.unwrap()*SCALE));
        prop_assert_eq!(long.rttvar,Some(short.rttvar.unwrap()*SCALE));
    }
}
