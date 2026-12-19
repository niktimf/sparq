use assert2::{assert, check};
use proptest::collection::vec;
use proptest::prelude::{any, prop_assert, prop_assert_eq, prop_oneof, proptest, Just};
use rstest::rstest;
use sparq::{ConversationId, Error, Kcp, Latency, Settings};

use crate::support::expect::{expect_message, one_packet};
use crate::support::outbox::Outbox;
use crate::support::segment::{number, Segment};
use crate::support::sessions::{low_latency, stream};
use crate::support::timers::{push_times, retry_offsets};

// На этой границе меняется знаковый бит часов. Вторая граница равна нулю.
const HALF_TURN: u32 = 1 << 31;

#[rstest]
#[case::just_flushed(0, 20)]
#[case::before(19, 1)]
#[case::due(20, 0)]
#[case::late(21, 0)]
fn next_flush_is_due_at_the_clock_boundary(
    #[case] elapsed_ms: u32,
    #[case] expected_ms: u32,
    #[values(HALF_TURN, 0_u32)] boundary: u32,
) {
    let (mut sut, _) = stream(Latency::Low);
    let start = boundary.wrapping_sub(20);
    sut.update(start).unwrap();

    let delay = sut.update_delay(start.wrapping_add(elapsed_ms));

    assert!(delay == expected_ms);
}

// Начальный RTO этой версии KCP равен 200 мс. Сбросы в 190 и 210 мс.
#[rstest]
#[case::before_timeout(199, 11)]
#[case::at_timeout(200, 10)]
#[case::after_timeout(201, 9)]
#[case::before_flush(209, 1)]
#[case::at_flush(210, 0)]
#[case::after_flush_was_due(211, 0)]
fn the_wakeup_waits_for_the_next_flush_before_and_after_a_retry_deadline(
    #[case] elapsed_ms: u32,
    #[case] expected_ms: u32,
    #[values(200_u32, HALF_TURN, 0_u32)] deadline: u32,
) {
    let (mut sut, _) = stream(Latency::Low);
    let start = deadline.wrapping_sub(200);
    sut.send(b"A").unwrap();
    sut.update(start).unwrap();
    sut.update(deadline.wrapping_sub(10)).unwrap();

    let delay = sut.update_delay(start.wrapping_add(elapsed_ms));

    assert!(delay == expected_ms);
}

#[test]
fn one_expired_timer_skips_a_second_deadline_before_the_next_flush() {
    let (mut sut, _) = stream(Latency::Low);
    sut.send(b"A").unwrap();
    sut.update(0).unwrap();
    sut.update(200).unwrap(); // Следующий срок A в 500 мс.
    sut.send(b"B").unwrap();
    sut.update(310).unwrap(); // Срок B в 510 мс.
    sut.update(495).unwrap();

    let delay = sut.update_delay(500);

    assert!(delay == 15);
}

#[test]
fn a_timeout_between_flushes_retransmits_only_at_the_next_flush() {
    let output = Outbox::default();
    let mut sut = Kcp::new(ConversationId::new(7), output.clone());
    sut.set_settings(Settings {
        latency: Latency::Normal,
        ..low_latency()
    });
    sut.send(b"A").unwrap();
    let first = push_times(&mut sut, &output, (0..=220).step_by(20), 0, b"A");
    assert!(first == [0]);
    // Срок повтора A наступает в 225 мс, следующий сброс в 240 мс.
    assert!(sut.update_delay(220) == 20);

    sut.update(225).unwrap();

    check!(output.take().is_empty());
    check!(sut.update_delay(225) == 15);
    let retries = push_times(&mut sut, &output, [239, 240], 0, b"A");
    assert!(retries == [240]);
}

// В этой версии с nodelay первые два таймаута равны 200 и 300 мс.
#[rstest]
#[case::before(199, &[0])]
#[case::due(200, &[0, 200])]
#[case::late(201, &[0, 201])]
fn the_first_retry_keeps_its_deadline_across_the_clock_boundary(
    #[case] elapsed_ms: u32,
    #[case] expected_ms: &[u32],
    #[values(HALF_TURN, 0_u32)] boundary: u32,
) {
    let (mut sut, out) = stream(Latency::Low);
    let start = boundary.wrapping_sub(100);
    sut.send(b"A").unwrap();

    let sent = retry_offsets(&mut sut, &out, start, &[0, elapsed_ms]);

    assert!(sent == expected_ms);
}

#[rstest]
#[case::before(299, &[0, 200])]
#[case::due(300, &[0, 200, 500])]
#[case::late(301, &[0, 200, 501])]
fn the_second_retry_keeps_its_longer_deadline_across_the_clock_boundary(
    #[case] elapsed_ms: u32,
    #[case] expected_ms: &[u32],
    #[values(HALF_TURN, 0_u32)] boundary: u32,
) {
    let (mut sut, out) = stream(Latency::Low);
    let retry = boundary.wrapping_sub(150);
    let start = retry.wrapping_sub(200);
    sut.send(b"A").unwrap();

    let sent = retry_offsets(&mut sut, &out, start, &[0, 200, 200 + elapsed_ms]);

    assert!(sent == expected_ms);
}

#[rstest]
#[case::normal(Latency::Normal)]
#[case::low_latency(Latency::Low)]
fn an_hour_without_acks_never_leaves_a_gap_longer_than_a_minute(#[case] latency: Latency) {
    let (mut sut, out) = stream(latency);
    sut.send(b"A").unwrap();

    let mut sent = push_times(&mut sut, &out, (0..=3_600_000).step_by(1000), 0, b"A");

    assert!(sent.first() == Some(&0));
    // Учитываем и паузу с последнего повтора до конца наблюдения.
    sent.push(3_600_000);
    let longest = sent.array_windows().max_by_key(|[a, b]| b - a).unwrap();
    assert!(longest[1] - longest[0] <= 60_000, "gap in ms: {longest:?}");
}

#[test]
fn an_unacknowledged_segment_is_sent_at_every_hourly_tick_for_sixty_days() {
    let (mut sut, out) = stream(Latency::Low);
    sut.send(b"A").unwrap();
    let ticks: Vec<_> = (0..=60 * 24_u32)
        .map(|hour| hour.wrapping_mul(3_600_000))
        .collect();

    let sent = push_times(&mut sut, &out, ticks.iter().copied(), 0, b"A");

    assert!(sent == ticks);
}

#[rstest]
#[case::start(0)]
#[case::one_second(1000)]
#[case::before_sign_change(HALF_TURN - 1)]
#[case::sign_change(HALF_TURN)]
#[case::after_sign_change(HALF_TURN + 1)]
#[case::before_wrap(u32::MAX)]
fn an_ack_stamped_at_half_a_turn_still_allows_the_next_update_and_delivery(#[case] now: u32) {
    let (mut sut, _) = stream(Latency::Low);
    sut.update(now).unwrap();
    sut.input(&Segment::ack(0, HALF_TURN).encode()).unwrap();

    sut.update(now.wrapping_add(20)).unwrap();
    sut.input(&Segment::push(0, b"next").encode()).unwrap();

    expect_message(&mut sut, b"next");
}

#[rstest]
#[case::before(59_999, &[10_020])]
#[case::due(60_000, &[10_020, 70_020])]
#[case::late(60_001, &[10_020, 70_021])]
fn the_largest_measurable_round_trip_limits_the_next_timeout_to_a_minute(
    #[case] elapsed_ms: u32,
    #[case] expected_ms: &[u32],
    #[values(1, 2)] acks: usize,
) {
    let (mut sut, out) = stream(Latency::Low);
    sut.update(10_000).unwrap();
    let timestamp = 10_000_u32.wrapping_sub(HALF_TURN - 1);
    sut.input(&Segment::ack(0, timestamp).encode().repeat(acks))
        .unwrap();
    sut.send(b"A").unwrap();

    let sent = push_times(&mut sut, &out, [10_020, 10_020 + elapsed_ms], 0, b"A");

    assert!(sent == expected_ms);
}

// После RTT 13 мс вариация равна 6 мс без дроби, и таймаут равен
// 13 + 4 * 6 = 37 мс, как в ikcp.c. С вариацией 6,5 мс он был бы 39 мс.
#[rstest]
#[case::before(36, &[10_020])]
#[case::due(37, &[10_020, 10_057])]
fn a_thirteen_millisecond_round_trip_sets_a_thirty_seven_millisecond_timeout(
    #[case] elapsed_ms: u32,
    #[case] expected_ms: &[u32],
) {
    let (mut sut, out) = stream(Latency::Low);
    sut.update(10_000).unwrap();
    sut.update(10_013).unwrap();
    sut.input(&Segment::ack(0, 10_000).encode()).unwrap();
    sut.send(b"A").unwrap();

    let sent = push_times(&mut sut, &out, [10_020, 10_020 + elapsed_ms], 0, b"A");

    assert!(sent == expected_ms);
}

#[rstest]
#[case::low_latency(Latency::Low)]
#[case::normal(Latency::Normal)]
fn after_a_twenty_second_round_trip_both_retries_are_one_minute_apart(#[case] latency: Latency) {
    let (mut alice, to_bob) = stream(latency);
    let (mut bob, to_alice) = stream(latency);
    alice.send(b"A").unwrap();
    alice.update(0).unwrap();
    bob.input(&one_packet(&to_bob)).unwrap();
    bob.update(0).unwrap();
    let ack = one_packet(&to_alice);
    for now in (20..=20_000).step_by(20) {
        alice.update(now).unwrap();
        bob.update(now).unwrap();
    }
    drop(to_bob.take());
    alice.input(&ack).unwrap();
    assert!(alice.pending_segments() == 0);
    alice.send(b"B").unwrap();

    let sent = push_times(&mut alice, &to_bob, (20_020..=150_000).step_by(20), 1, b"B");

    assert!(sent == [20_020, 80_020, 140_020]);
}

proptest! {
    #[test]
    fn an_idle_session_wakes_one_interval_after_its_first_flush(
        start in number(),
        elapsed_ms in 0..=40_u32,
    ) {
        let (mut sut, _) = stream(Latency::Low);
        sut.update(start).unwrap();

        let delay = sut.update_delay(start.wrapping_add(elapsed_ms));

        prop_assert_eq!(delay, 20_u32.saturating_sub(elapsed_ms));
    }

    #[test]
    fn every_update_schedules_a_positive_wait_within_one_interval(
        start in number(),
        latency in prop_oneof![Just(Latency::Normal), Just(Latency::Low)],
        segments in vec(Segment::any_from_peer(), 0..=4),
        steps in vec((0..=40_u32, any::<bool>()), 1..=40),
    ) {
        let (mut sut, _) = stream(latency);
        sut.send(b"A").unwrap();
        sut.update(start).unwrap();
        prop_assert!((1..=20).contains(&sut.update_delay(start)));
        for segment in segments {
            // Неизвестная команда тоже не должна останавливать таймер.
            if let Err(error) = sut.input(&segment.encode()) {
                prop_assert!(matches!(error, Error::UnknownCommand(command) if command == segment.command));
            }
        }

        let mut now = start;
        for (gap, send) in steps {
            if send {
                sut.send(b"B").unwrap();
            }
            now = now.wrapping_add(gap);
            sut.update(now).unwrap();
            let delay = sut.update_delay(now);
            prop_assert!((1..=20).contains(&delay), "at {} ms: delay {} ms", now, delay);
        }
    }
}
