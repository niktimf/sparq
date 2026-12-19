use std::time::{Duration, Instant};

use assert2::{assert, check};
use bytes::Buf;
use rstest::rstest;
use sparq::{Latency, Timestamp};

use crate::support::expect::one_packet;
use crate::support::segment::Segment;
use crate::support::sessions::stream;
use crate::support::timers::{push_offsets, push_times};

const fn ms(millis: u64) -> Duration {
    Duration::from_millis(millis)
}

// Первый повтор в режиме nodelay ждёт 200 мс. Часы приложения уходят на
// час назад через 100 мс после отправки, и оставшиеся 100 мс отсчитываются
// от нового значения часов.
#[test]
fn after_the_clock_goes_back_an_hour_the_retry_waits_the_rest_of_its_timeout() {
    const START: u32 = 5_000_000;
    const HOUR_MS: u32 = 3_600_000;
    let (mut sut, out) = stream(Latency::Low);
    sut.send(b"A").unwrap();
    let jumped = START + 100 - HOUR_MS;
    let moments = [START, START + 100]
        .into_iter()
        .chain((jumped..=jumped + 200).step_by(20));

    let sent = push_times(&mut sut, &out, moments, 0, b"A");

    assert!(sent == [START, jumped + 100]);
}

#[test]
fn after_thirty_days_without_updates_the_next_update_resends() {
    const MONTH: Duration = Duration::from_secs(30 * 24 * 60 * 60);
    let start = Instant::now();
    let (mut sut, out) = stream(Latency::Low);
    sut.send(b"A").unwrap();

    let sent = push_offsets(&mut sut, &out, start, [Duration::ZERO, MONTH], 0, b"A");

    assert!(sent == [Duration::ZERO, MONTH]);
}

// Через 2^32 мс после первого обновления отметка в заголовке проходит через
// ноль. ACK с отметкой за 100 мс до перехода приходит через 50 мс после
// него: RTT 150 мс, вариация 75 мс, таймаут 150 + 4 * 75 = 450 мс.
#[rstest]
#[case::before(449, &[ms(20)])]
#[case::due(450, &[ms(20), ms(470)])]
fn a_round_trip_across_the_timestamp_wrap_sets_the_next_timeout(
    #[case] elapsed_ms: u64,
    #[case] expected: &[Duration],
) {
    const TURN: Duration = Duration::from_millis(1 << 32);
    let start = Instant::now();
    let (mut sut, out) = stream(Latency::Low);
    sut.update_at(start).unwrap();
    let acked = start + TURN + ms(50);
    sut.update_at(acked).unwrap();
    sut.input(&Segment::ack(0, u32::MAX - 99).encode()).unwrap();
    sut.send(b"A").unwrap();

    let offsets = [ms(20), ms(20 + elapsed_ms)];
    let sent = push_offsets(&mut sut, &out, acked, offsets, 0, b"A");

    assert!(sent == expected);
}

// Ни один вызов не продвигает часы на целую миллисекунду, а повтор всё равно
// уходит через 200 мс.
#[test]
fn a_thousand_updates_half_a_millisecond_apart_resend_after_two_hundred_milliseconds() {
    const HALF_MS: Duration = Duration::from_micros(500);
    let start = Instant::now();
    let (mut sut, out) = stream(Latency::Low);
    sut.send(b"A").unwrap();
    let offsets = (0..1000).map(|step| HALF_MS * step);

    let sent = push_offsets(&mut sut, &out, start, offsets, 0, b"A");

    assert!(sent == [Duration::ZERO, ms(200)]);
}

#[test]
fn header_timestamps_count_whole_milliseconds_from_the_first_update() {
    let start = Instant::now();
    let (mut sut, out) = stream(Latency::Low);
    sut.update_at(start).unwrap();
    sut.send(b"A").unwrap();

    sut.update_at(start + Duration::from_micros(1_240_700))
        .unwrap();

    let packet = one_packet(&out);
    // Отметка идёт после номера разговора, команды, фрагмента и окна.
    let timestamp = (&packet[8..]).get_u32_le();
    assert!(timestamp == 1240);
}

#[rstest]
#[case::ordinary(5_000, 5_020)]
#[case::wrap(u32::MAX - 19, 0)]
fn the_header_clock_keeps_the_first_millisecond_reading_as_its_base(
    #[case] start: u32,
    #[case] now: u32,
) {
    let (mut sut, out) = stream(Latency::Low);
    sut.update(start).unwrap();
    sut.send(b"A").unwrap();

    sut.update(now).unwrap();

    let packet = one_packet(&out);
    let timestamp = Timestamp::from_millis((&packet[8..]).get_u32_le());
    assert!(timestamp == Timestamp::from_millis(now));
}

#[test]
fn before_the_first_update_the_next_update_is_due_now() {
    let now = Instant::now();
    let (sut, _) = stream(Latency::Low);

    let due = sut.next_update_at(now);

    assert!(due == now);
}

#[rstest]
#[case::just_flushed(0, 20)]
#[case::before(19, 1)]
#[case::due(20, 0)]
#[case::late(21, 0)]
fn the_next_update_is_due_at_the_next_flush_but_not_before_now(
    #[case] elapsed_ms: u64,
    #[case] wait_ms: u64,
) {
    let start = Instant::now();
    let (mut sut, _) = stream(Latency::Low);
    sut.update_at(start).unwrap();
    let now = start + ms(elapsed_ms);

    let due = sut.next_update_at(now);

    assert!(due == now + ms(wait_ms));
}

// До переключения прошло 100 мс по часам u32. Переключение не двигает время
// сессии, поэтому повтор ждёт ещё 100 мс по часам Instant.
#[test]
fn switching_to_instants_keeps_the_session_time() {
    let (mut sut, out) = stream(Latency::Low);
    sut.send(b"A").unwrap();
    let millis = push_times(&mut sut, &out, [5_000, 5_100], 0, b"A");
    let switched = Instant::now();
    let offsets = [Duration::ZERO, ms(80), ms(100)];

    let instants = push_offsets(&mut sut, &out, switched, offsets, 0, b"A");

    check!(millis == [5_000]);
    check!(instants == [ms(100)]);
}
