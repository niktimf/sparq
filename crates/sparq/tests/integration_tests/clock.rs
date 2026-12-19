use std::time::{Duration, Instant};

use assert2::{assert, check};
use rstest::rstest;
use sparq::wire::decode;
use sparq::Settings;

use crate::support::segment::Segment;
use crate::support::sessions::{drain, low_latency, ms, one, small, stream};

const TURN: Duration = ms(1 << 32);

#[test]
fn the_clock_never_runs_backward_and_the_retry_keeps_its_deadline() {
    let origin = Instant::now();
    let mut sut = stream(low_latency(), origin);
    let start = origin + ms(3_600_000);
    sut.write(b"A").unwrap();
    one(sut.update_at(start), start);
    assert!(sut.update_at(start + ms(100)).datagram().is_none());

    assert!(sut.update_at(origin).datagram().is_none());

    check!(sut.next_update_at(origin) == start + ms(120));
    check!(sut.flush_at(start + ms(199)).datagram().is_none());
    check!(sut.flush_at(start + ms(200)).datagram().is_some());
}

#[test]
fn a_round_trip_spanning_timestamp_wrap_uses_local_elapsed_time() {
    let origin = Instant::now();
    let mut sut = stream(low_latency(), origin);
    let sent = origin + TURN - ms(100);
    sut.write(b"A").unwrap();
    one(sut.flush_at(sent), sent);

    sut.input_at(
        origin + TURN + ms(50),
        &Segment::ack(0, u32::MAX - 99).encode(),
    )
    .unwrap();

    check!(sut.stats().srtt == Some(ms(150)));
    check!(sut.stats().rttvar == Some(ms(75)));
    check!(sut.stats().rto == ms(450));
}

#[test]
fn a_thousand_updates_half_a_millisecond_apart_resend_after_two_hundred_milliseconds() {
    const HALF_MS: Duration = Duration::from_micros(500);
    let start = Instant::now();
    let mut sut = stream(low_latency(), start);
    sut.write(b"A").unwrap();

    let sent: Vec<_> = (0..1000)
        .map(|step| HALF_MS * step)
        .filter(|offset| {
            let now = start + *offset;
            !drain(sut.update_at(now), now).is_empty()
        })
        .collect();

    assert!(sent == [Duration::ZERO, ms(200)]);
}

#[rstest]
#[case::ordinary(Duration::from_micros(1_240_700), 1240)]
#[case::before_wrap(TURN-ms(1),u32::MAX)]
#[case::wrap(TURN, 0)]
#[case::after_wrap(TURN+ms(1),1)]
fn header_timestamps_count_whole_milliseconds_from_creation(
    #[case] elapsed: Duration,
    #[case] expected: u32,
) {
    let origin = Instant::now();
    let mut sut = stream(low_latency(), origin);
    sut.write(b"A").unwrap();
    let now = origin + elapsed;

    let packet = one(sut.update_at(now), now);

    check!(decode(&packet).unwrap().0.header.timestamp.as_millis() == expected);
}

#[test]
fn the_next_packet_is_stamped_at_the_previous_confirmation() {
    let origin = Instant::now();
    let mut sut = stream(small(2), origin);
    sut.write(&[1; 27]).unwrap();

    let mut flush = sut.flush_at(origin + ms(20));
    let first = decode(flush.datagram().unwrap()).unwrap().0.header;
    flush.advance(origin + ms(50));
    let second = decode(flush.datagram().unwrap()).unwrap().0.header;

    check!(first.timestamp.as_millis() == 20);
    check!(second.timestamp.as_millis() == 50);
}

#[rstest]
#[case::just_flushed(0, 20)]
#[case::before(19, 1)]
#[case::due(20, 0)]
#[case::late(21, 0)]
fn the_next_update_is_due_at_the_next_flush_but_not_before_now(
    #[case] elapsed_ms: u64,
    #[case] wait_ms: u64,
    #[values(0,1u64<<31,1u64<<32)] boundary: u64,
) {
    let origin = Instant::now();
    let mut sut = stream(low_latency(), origin);
    let start = origin + ms(boundary.saturating_sub(20));
    assert!(sut.next_update_at(start) == start);
    drain(sut.update_at(start), start);
    let now = start + ms(elapsed_ms);

    let due = sut.next_update_at(now);

    assert!(due == now + ms(wait_ms));
}

#[test]
fn early_forced_and_ack_only_flushes_preserve_the_periodic_schedule() {
    let now = Instant::now();
    let mut sut = stream(low_latency(), now);
    drain(sut.flush_at(now), now);
    sut.input_at(now, &Segment::push(0, b"x").encode()).unwrap();
    one(sut.flush_acks_at(now + ms(1)), now + ms(1));
    sut.write(b"y").unwrap();

    one(sut.flush_at(now + ms(9)), now + ms(9));

    check!(sut.next_update_at(now + ms(9)) == now + ms(20));
    sut.write(b"z").unwrap();
    check!(sut.update_at(now + ms(19)).datagram().is_none());
    check!(sut.update_at(now + ms(20)).datagram().is_some());
}

#[rstest]
#[case::shortened(5000, 10, 15)]
#[case::lengthened(10, 5000, 10)]
fn the_first_deadline_after_an_interval_change_preserves_the_earlier_wakeup(
    #[case] old: u64,
    #[case] new: u64,
    #[case] due: u64,
) {
    let now = Instant::now();
    let interval = ms(old);
    let mut sut = stream(
        Settings {
            interval,
            ..low_latency()
        },
        now,
    );
    drain(sut.update_at(now), now);
    let interval = ms(new);

    sut.set_settings(
        Settings {
            interval,
            ..low_latency()
        },
        now + ms(5),
    )
    .unwrap();

    check!(sut.next_update_at(now + ms(5)) == now + ms(due));
}

#[rstest]
#[case::just_late(1, 20)]
#[case::still_in_first_interval(19, 20)]
#[case::whole_interval_missed(20, 40)]
#[case::more_than_one_interval_missed(21, 41)]
fn a_late_first_update_keeps_the_original_phase_until_an_interval_is_missed(
    #[case] elapsed: u64,
    #[case] expected: u64,
) {
    let origin = Instant::now();
    let mut sut = stream(low_latency(), origin);
    let now = origin + ms(elapsed);

    drain(sut.update_at(now), now);

    check!(sut.next_update_at(now) == origin + ms(expected));
}
