use assert2::{assert, check};
use rstest::rstest;
use sparq::{
    wire::{decode, Command},
    Settings,
};
use std::time::Instant;

use crate::support::segment::{numbers, Segment, ACK, PUSH, WINDOW_ASK};
use crate::support::sessions::{drain, low_latency, ms, one, session, stream, wide, window};

// Окно из профиля потребителя в docs/test-plan.md.
const WINDOW: u32 = 1024;
const HALF: u32 = 1 << 31;

#[rstest]
#[case::first(0, &[0])]
#[case::last(WINDOW - 1, &[WINDOW - 1])]
#[case::past_window(WINDOW, &[])]
#[case::half_turn(HALF, &[])]
#[case::farthest_ahead(HALF + WINDOW - 1, &[])]
#[case::farthest_behind(HALF + WINDOW, &[HALF + WINDOW])]
#[case::previous(u32::MAX, &[u32::MAX])]
fn only_segments_in_or_behind_the_receive_window_get_an_ack(
    #[case] sequence_number: u32,
    #[case] expected: &[u32],
) {
    let now = Instant::now();
    let mut sut = stream(wide(256), now);

    sut.input_at(now, &Segment::push(sequence_number, b"A").encode())
        .unwrap();
    let out = drain(sut.update_at(now), now);

    assert!(numbers(&out, ACK) == expected);
}

#[test]
fn closing_the_gap_releases_each_pending_byte_once_and_skips_old_data() {
    let now = Instant::now();
    let mut sut = stream(wide(256), now);
    sut.input_at(now, &Segment::push(u32::MAX, b"old").encode())
        .unwrap();
    sut.input_at(now, &Segment::push(1, b"B").encode()).unwrap();
    assert!(sut.readable_bytes() == 0);

    sut.input_at(now, &Segment::push(0, b"A").encode()).unwrap();

    let mut buf = [0; 2];
    check!(sut.read(&mut buf) == Ok(2));
    check!(&buf == b"AB");
    check!(sut.readable_bytes() == 0);
    check!(sut.stats().duplicates == 1);
}

#[rstest]
#[case::same(0, &[0, 1, 2])]
#[case::next(1, &[1, 2])]
#[case::prefix(2, &[2])]
#[case::all(3, &[])]
#[case::one_beyond(4, &[0,1,2])]
#[case::almost_half_turn(HALF - 1, &[0,1,2])]
#[case::half_turn(HALF, &[0, 1, 2])]
#[case::previous(u32::MAX, &[0, 1, 2])]
fn a_cumulative_ack_leaves_only_the_unconfirmed_suffix_for_retransmission(
    #[case] next_expected: u32,
    #[case] expected: &[u32],
) {
    let now = Instant::now();
    let mut sut = session(low_latency(), now);
    for msg in [b"A", b"B", b"C"] {
        sut.send_message(msg).unwrap();
    }
    let out = drain(sut.update_at(now), now);
    assert!(numbers(&out, PUSH) == [0, 1, 2]);

    sut.input_at(now, &Segment::window(1024, next_expected).encode())
        .unwrap();

    check!(sut.stats().in_flight.segments == expected.len());
    let later = now + ms(200);
    let out = drain(sut.update_at(later), later);
    check!(numbers(&out, PUSH) == expected);
}

// В этой версии KCP первый запрос уходит через 7 с (IKCP_PROBE_INIT).
#[rstest]
#[case::one_ms_early(6999, &[])]
#[case::on_time(7000, &[0])]
#[case::one_ms_late(7001, &[0])]
fn a_closed_window_is_probed_after_seven_seconds_across_clock_boundaries(
    #[case] elapsed: u32,
    #[case] expected: &[u32],
    #[values(HALF - 1000, u32::MAX - 999)] start: u32,
) {
    let now = Instant::now();
    let mut sut = stream(wide(256), now);
    let now = now + ms(start.into());
    sut.input_at(now, &Segment::window(0, 0).encode()).unwrap();
    sut.write(b"pending").unwrap();
    assert!(sut.update_at(now).datagram().is_none());
    let due = now + ms(elapsed.into());

    let out = drain(sut.update_at(due), due);

    check!(numbers(&out, WINDOW_ASK) == expected);
    check!(sut.stats().queued.segments == 1);
    sut.input_at(due, &Segment::window(1, 0).encode()).unwrap();
    let next = due + ms(20);
    check!(numbers(&drain(sut.update_at(next), next), PUSH) == [0]);
}

#[test]
fn the_oldest_ack_is_evicted_only_when_both_receive_windows_are_full_of_acks() {
    let now = Instant::now();
    let mut sut = stream(low_latency(), now);
    sut.input_at(now, &Segment::push(0, b"a").encode()).unwrap();
    for _ in 1..256 {
        sut.input_at(now, &Segment::push(1, b"b").encode()).unwrap();
    }
    check!(sut.stats().pending_acks == 256);
    check!(sut.stats().evicted_acks == 0);

    sut.input_at(now, &Segment::push(2, b"c").encode()).unwrap();

    check!(sut.stats().pending_acks == 256);
    check!(sut.stats().evicted_acks == 1);
    check!(sut.stats().duplicates == 254);
    let packets = drain(sut.flush_acks_at(now), now);
    let expected = [vec![1; 255], vec![2]].concat();
    check!(numbers(&packets, ACK) == expected);
    check!(sut.stats().pending_acks == 0);
}

#[test]
fn a_closed_window_reopens_only_after_a_whole_segment_is_read() {
    let now = Instant::now();
    let mut sut = stream(low_latency(), now);
    for seq in 0..128 {
        sut.input_at(now, &Segment::push(seq, b"ab").encode())
            .unwrap();
    }
    drain(sut.flush_at(now), now);
    sut.read(&mut [0]).unwrap();
    check!(sut.stats().unused_window == 0);
    check!(sut.flush_at(now).datagram().is_none());

    sut.read(&mut [0]).unwrap();

    let packet = one(sut.flush_at(now), now);
    let (report, tail) = decode(&packet).unwrap();
    check!(report.header.command == Command::WindowReport);
    check!(report.header.receive_window == 1);
    check!(report.header.next_expected_sequence_number.get() == 128);
    check!(tail.is_empty());
}

#[test]
fn a_full_receive_queue_acks_the_next_segment_but_next_expected_waits_for_a_read() {
    let now = Instant::now();
    let mut sut = session(low_latency(), now);
    for n in 0..128 {
        sut.input_at(now, &Segment::push(n, &[]).encode()).unwrap();
    }
    drain(sut.flush_acks_at(now), now);

    sut.input_at(now, &Segment::push(128, &[]).encode())
        .unwrap();

    let ack = one(sut.flush_acks_at(now), now);
    let (ack, _) = decode(&ack).unwrap();
    check!(ack.header.command == Command::Ack);
    check!(ack.header.sequence_number.get() == 128);
    check!(ack.header.receive_window == 0);
    check!(ack.header.next_expected_sequence_number.get() == 128);
    assert!(sut.recv_message(&mut []).unwrap() == 0);
    let mut query = Segment::window(128, 0);
    query.command = WINDOW_ASK;
    sut.input_at(now, &query.encode()).unwrap();
    let report = one(sut.flush_at(now), now);
    let (report, _) = decode(&report).unwrap();
    check!(report.header.command == Command::WindowReport);
    check!(report.header.receive_window == 0);
    check!(report.header.next_expected_sequence_number.get() == 129);
}

#[test]
fn widening_and_shrinking_the_window_preserves_already_accepted_data() {
    let now = Instant::now();
    let mut sut = stream(low_latency(), now);
    for seq in 0..=128 {
        sut.input_at(now, &Segment::push(seq, b"x").encode())
            .unwrap();
    }
    let receive_window = window(256);

    sut.set_settings(
        Settings {
            receive_window,
            ..low_latency()
        },
        now,
    )
    .unwrap();

    check!(sut.stats().unused_window == 127);
    check!(sut.stats().ready.segments == 129);
    sut.set_settings(low_latency(), now).unwrap();
    check!(sut.stats().unused_window == 0);
    let mut data = [0; 129];
    check!(sut.read(&mut data) == Ok(129));
    check!(data == [b'x'; 129]);
}
