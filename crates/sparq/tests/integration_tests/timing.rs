use std::time::{Duration, Instant};

use assert2::{assert, check};
use proptest::prelude::*;
use rstest::rstest;
use sparq::{Latency, Settings, StreamSession};

use crate::support::segment::{number, Segment};
use crate::support::sessions::{drain, low_latency, ms, one, stream};

fn updates(
    sut: &mut StreamSession,
    start: Instant,
    ticks: impl IntoIterator<Item = u64>,
) -> Vec<u64> {
    ticks
        .into_iter()
        .filter(|&t| {
            let now = start + ms(t);
            !drain(sut.update_at(now), now).is_empty()
        })
        .collect()
}

#[rstest]
#[case::before_timeout(199, 11)]
#[case::at_timeout(200, 10)]
#[case::after_timeout(201, 9)]
#[case::before_flush(209, 1)]
#[case::at_flush(210, 0)]
#[case::after_flush_was_due(211, 0)]
fn the_wakeup_waits_for_the_next_flush_before_and_after_a_retry_deadline(
    #[case] elapsed: u64,
    #[case] wait: u64,
    #[values(200,1u64<<31,1u64<<32)] deadline: u64,
) {
    let origin = Instant::now();
    let mut sut = stream(low_latency(), origin);
    let start = origin + ms(deadline - 200);
    sut.write(b"A").unwrap();
    updates(&mut sut, start, [0, 190]);
    let now = start + ms(elapsed);

    let due = sut.next_update_at(now);

    assert!(due == now + ms(wait));
}

#[test]
fn one_expired_timer_skips_a_second_deadline_before_the_next_flush() {
    let now = Instant::now();
    let mut sut = stream(low_latency(), now);
    sut.write(b"A").unwrap();
    updates(&mut sut, now, [0, 200]);
    sut.write(b"B").unwrap();
    updates(&mut sut, now, [310, 495]);

    let due = sut.next_update_at(now + ms(500));

    assert!(due == now + ms(515));
}

#[test]
fn a_timeout_between_flushes_retransmits_only_at_the_next_flush() {
    let now = Instant::now();
    let mut sut = stream(
        Settings {
            latency: Latency::Normal,
            ..low_latency()
        },
        now,
    );
    sut.write(b"A").unwrap();

    let sent = updates(&mut sut, now, (0..=220).step_by(20).chain([225, 239, 240]));

    assert!(sent == [0, 240]);
}

#[rstest]
#[case::early(&[0,199],&[0])]
#[case::due(&[0,200],&[0,200])]
#[case::late(&[0,201],&[0,201])]
#[case::before_second(&[0,200,499],&[0,200])]
#[case::second(&[0,200,500],&[0,200,500])]
#[case::after_second(&[0,200,501],&[0,200,501])]
fn the_first_two_retries_keep_their_deadlines_across_clock_boundaries(
    #[case] ticks: &[u64],
    #[case] expected: &[u64],
    #[values((1u64<<31)-100,(1u64<<32)-100,(1u64<<32)-350)] offset: u64,
) {
    let now = Instant::now();
    let mut sut = stream(low_latency(), now);
    sut.write(b"A").unwrap();

    let sent = updates(&mut sut, now + ms(offset), ticks.iter().copied());

    assert!(sent == expected);
}

#[rstest]
#[case::normal(Latency::Normal)]
#[case::low_latency(Latency::Low)]
fn an_hour_without_acks_never_leaves_a_gap_longer_than_a_minute(#[case] latency: Latency) {
    const HOUR: u64 = 3_600_000;
    let now = Instant::now();
    let mut sut = stream(
        Settings {
            latency,
            ..low_latency()
        },
        now,
    );
    sut.write(b"A").unwrap();

    let mut sent = updates(&mut sut, now, (0..=HOUR).step_by(1000));

    assert!(sent.first() == Some(&0));
    sent.push(HOUR);
    let longest = sent.array_windows().max_by_key(|[a, b]| b - a).unwrap();
    assert!(longest[1] - longest[0] <= 60_000, "gap in ms: {longest:?}");
}

#[test]
fn an_unacknowledged_segment_is_sent_at_every_hourly_tick_for_sixty_days() {
    let now = Instant::now();
    let mut sut = stream(low_latency(), now);
    sut.write(b"A").unwrap();
    let ticks: Vec<_> = (0..=60 * 24).map(|hour| hour * 3_600_000u64).collect();

    let sent = updates(&mut sut, now, ticks.iter().copied());

    assert!(sent == ticks);
}

#[rstest]
#[case::prepared(20, Some(ms(30)))]
#[case::confirmed(50, None)]
fn only_echoing_the_header_samples_the_time_since_confirmation(
    #[case] echo: u32,
    #[case] expected: Option<Duration>,
) {
    let now = Instant::now();
    let mut sut = stream(low_latency(), now);
    sut.write(b"A").unwrap();
    one(sut.flush_at(now + ms(20)), now + ms(50));
    let mut ack = Segment::ack(0, echo);
    ack.next_expected_sequence_number = 1;

    sut.input_at(now + ms(80), &ack.encode()).unwrap();

    check!(sut.stats().srtt == expected);
    check!(sut.stats().in_flight.segments == 0);
    sut.input_at(now + ms(120), &ack.encode()).unwrap();
    check!(sut.stats().srtt == expected);
}

#[test]
fn the_first_retry_is_due_two_hundred_milliseconds_after_confirmation() {
    let now = Instant::now();
    let mut sut = stream(low_latency(), now);
    sut.write(b"A").unwrap();
    one(sut.flush_at(now + ms(20)), now + ms(50));

    check!(sut.flush_at(now + ms(249)).datagram().is_none());
    check!(sut.flush_at(now + ms(250)).datagram().is_some());
}

#[rstest]
#[case::original(0)]
#[case::retry(200)]
fn acknowledgements_after_a_retransmission_do_not_sample_rtt(#[case] echo: u32) {
    let now = Instant::now();
    let mut sut = stream(low_latency(), now);
    sut.write(b"A").unwrap();
    updates(&mut sut, now, [0, 200]);

    sut.input_at(now + ms(210), &Segment::ack(0, echo).encode())
        .unwrap();

    check!(sut.stats().srtt.is_none());
    check!(sut.stats().rttvar.is_none());
    check!(sut.stats().rto == ms(400));
}

#[test]
fn raising_the_minimum_before_any_ack_preserves_the_first_timer_and_extends_the_next() {
    let now = Instant::now();
    let mut sut = stream(low_latency(), now);
    sut.write(b"A").unwrap();
    one(sut.flush_at(now), now);
    let minimum = ms(400);

    sut.set_settings(
        Settings {
            minimum_timeout: Some(minimum),
            ..low_latency()
        },
        now + ms(100),
    )
    .unwrap();

    check!(sut.stats().rto == ms(400));
    one(sut.flush_at(now + ms(200)), now + ms(200));
    check!(sut.flush_at(now + ms(599)).datagram().is_none());
    check!(sut.flush_at(now + ms(600)).datagram().is_some());
}

#[rstest]
#[case::low_latency(Latency::Low)]
#[case::normal(Latency::Normal)]
fn after_a_twenty_second_round_trip_both_retries_are_one_minute_apart(#[case] latency: Latency) {
    let now = Instant::now();
    let mut sut = stream(
        Settings {
            latency,
            ..low_latency()
        },
        now,
    );
    sut.write(b"A").unwrap();
    one(sut.flush_at(now), now);
    sut.input_at(now + ms(20_000), &Segment::ack(0, 0).encode())
        .unwrap();
    sut.write(b"B").unwrap();

    let sent = updates(&mut sut, now, (20_020..=150_000).step_by(20));

    assert!(sent == [20_020, 80_020, 140_020]);
}

proptest! {
    #[test]
    fn an_idle_session_flushed_at_creation_wakes_after_one_interval(period in 10..=5000u64, elapsed in 0..=5500u64) {
        let start = Instant::now();
        let interval = ms(period);
        let mut sut = stream(Settings {interval, ..low_latency()}, start);
        drain(sut.update_at(start),start);
        let now = start+ms(elapsed);

        prop_assert_eq!(sut.next_update_at(now),now+ms(period.saturating_sub(elapsed)));
    }

    #[test]
    fn every_update_schedules_a_positive_wait_within_one_interval(
        start in number(),
        latency in prop_oneof![Just(Latency::Normal),Just(Latency::Low)],
        segments in prop::collection::vec(Segment::any_from_peer(),0..=4),
        steps in prop::collection::vec((0..=40u64,any::<bool>()),1..=40),
    ){
        let origin=Instant::now();
        let mut sut=stream(Settings{latency,..low_latency()},origin);
        let mut now=origin+ms(start.into());
        sut.write(b"A").unwrap();
        drain(sut.update_at(now),now);
        for segment in segments {
            let _=sut.input_at(now,&segment.encode());
        }

        for (gap,send) in steps {
            if send {sut.write(b"B").unwrap();}
            now+=ms(gap);
            drain(sut.update_at(now),now);
            let delay=sut.next_update_at(now)-now;
            prop_assert!(!delay.is_zero() && delay<=ms(20),"{delay:?}");
        }
    }
}
