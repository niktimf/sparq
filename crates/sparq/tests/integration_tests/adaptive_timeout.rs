use std::num::NonZeroU32;
use std::time::{Duration, Instant};

use assert2::{assert, check};
use proptest::prelude::*;
use rstest::rstest;
use sparq::{AckPolicy, FastResend, Latency, Settings};

use crate::support::segment::{numbers, Segment, PUSH};
use crate::support::sessions::{drain, low_latency, ms, one, small, stream};

const SMALL_MSS: usize = 26;

#[rstest]
#[case::low(Latency::Low, 200, 400)]
#[case::normal(Latency::Normal, 225, 450)]
fn fresh_data_in_the_retry_packet_gets_the_longer_deadline(
    #[case] latency: Latency,
    #[case] first_retry: u64,
    #[case] delay: u64,
) {
    let start = Instant::now();
    let mut sut = stream(
        Settings {
            latency,
            ..low_latency()
        },
        start,
    );
    sut.write(b"A").unwrap();
    one(sut.flush_at(start), start);
    sut.write(b"B").unwrap();
    let retry = start + ms(first_retry);

    let packet = one(sut.flush_at(retry), retry);

    check!(numbers(&[packet], PUSH) == [0, 1]);
    sut.input_at(start + ms(240), &Segment::ack(0, 0).encode())
        .unwrap();
    let due = retry + ms(delay);
    check!(sut.flush_at(due - ms(1)).datagram().is_none());
    check!(numbers(&drain(sut.flush_at(due), due), PUSH) == [1]);
    check!(sut.stats().rto == ms(800));
}

#[test]
fn the_first_clean_ack_on_a_long_path_measures_the_full_round_trip() {
    let start = Instant::now();
    let mut sut = stream(low_latency(), start);
    sut.write(b"A").unwrap();
    one(sut.flush_at(start), start);
    let retry = start + ms(200);
    one(sut.flush_at(retry), retry);
    let next = start + ms(240);
    sut.input_at(next, &Segment::ack(0, 0).encode()).unwrap();
    sut.write(b"B").unwrap();
    one(sut.flush_at(next), next);
    let arrival = next + ms(240);
    drain(sut.flush_at(arrival), arrival);

    sut.input_at(arrival, &Segment::ack(1, 240).encode())
        .unwrap();

    check!(sut.stats().timeout_retransmissions == 1);
    check!(sut.stats().srtt == Some(ms(240)));
    check!(sut.stats().rto == ms(720));
}

#[test]
fn a_clean_sample_removes_the_temporary_minimum_and_keeps_the_rtt_history() {
    let start = Instant::now();
    let mut sut = stream(low_latency(), start);
    sut.write(b"A").unwrap();
    one(sut.flush_at(start), start);
    let next = start + ms(10);
    sut.input_at(next, &Segment::ack(0, 0).encode()).unwrap();
    sut.write(b"B").unwrap();
    one(sut.flush_at(next), next);
    let retry = start + ms(40);
    one(sut.flush_at(retry), retry);
    check!(sut.stats().rto == ms(60));
    let fresh = start + ms(50);
    sut.input_at(fresh, &Segment::ack(1, 40).encode()).unwrap();
    sut.write(b"C").unwrap();
    one(sut.flush_at(fresh), fresh);

    sut.input_at(start + ms(60), &Segment::ack(2, 50).encode())
        .unwrap();

    check!(sut.stats().rttvar == Some(Duration::from_micros(3750)));
    check!(sut.stats().rto == ms(30));
}

#[test]
fn an_old_deadline_cannot_raise_a_newer_estimate_with_fresh_data_pending() {
    let start = Instant::now();
    let mut sut = stream(small(3), start);
    sut.write(&[1; 2 * SMALL_MSS]).unwrap();
    drain(sut.flush_at(start), start);
    sut.input_at(start + ms(10), &Segment::ack(0, 0).encode())
        .unwrap();
    let fresh = start + ms(190);
    sut.write(b"C").unwrap();
    one(sut.flush_at(fresh), fresh);
    let due = start + ms(200);

    let sent = drain(sut.flush_at(due), due);

    check!(numbers(&sent, PUSH) == [1]);
    check!(sut.stats().rto == ms(30));
}

#[rstest]
#[case::timeout(FastResend::Off, 200)]
#[case::fast(FastResend::After { threshold: NonZeroU32::MIN, policy: AckPolicy::BySequence }, 20)]
fn retrying_a_gap_before_a_selective_ack_preserves_the_base(
    #[case] fast_resend: FastResend,
    #[case] elapsed: u64,
) {
    let start = Instant::now();
    let mut sut = stream(
        Settings {
            fast_resend,
            ..small(2)
        },
        start,
    );
    sut.write(&[1; 2 * SMALL_MSS]).unwrap();
    drain(sut.flush_at(start), start);
    // Mismatched echo isolates selective delivery from a fresh RTT sample.
    sut.input_at(start + ms(10), &Segment::ack(1, 1).encode())
        .unwrap();
    let due = start + ms(elapsed);

    let sent = drain(sut.flush_at(due), due);

    check!(numbers(&sent, PUSH) == [0]);
    check!(sut.stats().rto == ms(200));
}

#[rstest]
#[case::below(29_999, 59_998)]
#[case::at(30_000, 60_000)]
#[case::above(30_001, 60_000)]
fn doubling_the_configured_minimum_stops_at_one_minute(
    #[case] minimum: u64,
    #[case] expected: u64,
) {
    let start = Instant::now();
    let minimum = ms(minimum);
    let mut sut = stream(
        Settings {
            minimum_timeout: Some(minimum),
            ..low_latency()
        },
        start,
    );
    sut.write(b"A").unwrap();
    one(sut.flush_at(start), start);
    let due = start + minimum;

    one(sut.flush_at(due), due);

    assert!(sut.stats().rto == ms(expected));
}

#[rstest]
#[case::minimum(Some(ms(250)), ms(20), 250, 250)]
#[case::interval(None, ms(30), 200, 200)]
#[case::equivalent_minimum(Some(ms(30)), ms(20), 400, 800)]
fn backoff_resets_only_when_the_effective_minimum_or_interval_changes(
    #[case] minimum_timeout: Option<Duration>,
    #[case] interval: Duration,
    #[case] after_change: u64,
    #[case] after_retry: u64,
) {
    let start = Instant::now();
    let mut sut = stream(low_latency(), start);
    sut.write(b"A").unwrap();
    one(sut.flush_at(start), start);
    let retry = start + ms(200);
    sut.write(b"B").unwrap();
    one(sut.flush_at(retry), retry);
    let now = start + ms(240);
    sut.input_at(now, &Segment::ack(0, 0).encode()).unwrap();
    let settings = Settings {
        minimum_timeout,
        interval,
        ..low_latency()
    };

    sut.set_settings(settings, now).unwrap();

    check!(sut.stats().rto == ms(after_change));
    check!(sut.flush_at(start + ms(599)).datagram().is_none());
    let due = start + ms(600);
    check!(numbers(&drain(sut.flush_at(due), due), PUSH) == [1]);
    check!(sut.stats().rto == ms(after_retry));
}

proptest! {
    #[test]
    fn split_retries_for_one_flight_double_the_base_only_once(
        (count, first_batch) in (2u16..=32).prop_flat_map(|count| (Just(count), 1..count)),
    ) {
        let start = Instant::now();
        let mut sut = stream(small(count), start);
        sut.write(&vec![1; SMALL_MSS * usize::from(count)]).unwrap();
        drain(sut.flush_at(start), start);
        let due = start + ms(200);

        {
            let mut flush = sut.flush_at(due);
            for _ in 0..first_batch {
                flush.advance(due);
            }
        }
        prop_assert_eq!(sut.stats().rto, ms(400));
        drain(sut.flush_at(due), due);
        prop_assert_eq!(sut.stats().timeout_retransmissions, u64::from(count));
        prop_assert_eq!(sut.stats().rto, ms(400));
    }
}
