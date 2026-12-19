use assert2::{assert, check};
use rstest::rstest;
use sparq::{ConversationId, Kcp};

use crate::support::expect::{expect_empty, expect_message};
use crate::support::outbox::Outbox;
use crate::support::segment::{numbers, Segment, ACK, PUSH, WINDOW_ASK};
use crate::support::sessions::{low_latency, widen_windows};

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
    let out = Outbox::default();
    let mut sut = Kcp::new_stream(ConversationId::new(7), out.clone());
    widen_windows(&mut sut);
    sut.set_settings(low_latency());

    sut.input(&Segment::push(sequence_number, b"A").encode())
        .unwrap();
    sut.update(0).unwrap();

    assert!(numbers(&out, ACK) == expected);
}

#[test]
fn closing_the_gap_releases_each_pending_byte_once_and_skips_old_data() {
    let mut sut = Kcp::new_stream(ConversationId::new(7), Outbox::default());
    widen_windows(&mut sut);
    sut.set_settings(low_latency());
    sut.input(&Segment::push(u32::MAX, b"old").encode())
        .unwrap();
    sut.input(&Segment::push(1, b"B").encode()).unwrap();
    expect_empty(&mut sut);

    sut.input(&Segment::push(0, b"A").encode()).unwrap();

    expect_message(&mut sut, b"A");
    expect_message(&mut sut, b"B");
    expect_empty(&mut sut);
}

#[rstest]
#[case::same(0, &[0, 1, 2])]
#[case::next(1, &[1, 2])]
#[case::prefix(2, &[2])]
#[case::all(3, &[])]
#[case::almost_half_turn(HALF - 1, &[])]
#[case::half_turn(HALF, &[0, 1, 2])]
#[case::previous(u32::MAX, &[0, 1, 2])]
fn a_cumulative_ack_leaves_only_the_unconfirmed_suffix_for_retransmission(
    #[case] next_expected: u32,
    #[case] expected: &[u32],
) {
    let out = Outbox::default();
    let mut sut = Kcp::new(ConversationId::new(7), out.clone());
    sut.set_settings(low_latency());
    for msg in [b"A", b"B", b"C"] {
        sut.send(msg).unwrap();
    }
    sut.update(0).unwrap();
    assert!(numbers(&out, PUSH) == [0, 1, 2]);

    sut.input(&Segment::window(1024, next_expected).encode())
        .unwrap();

    check!(sut.pending_segments() == expected.len());
    sut.update(200).unwrap();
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
    let out = Outbox::default();
    let mut sut = Kcp::new_stream(ConversationId::new(7), out.clone());
    widen_windows(&mut sut);
    sut.set_settings(low_latency());
    sut.input(&Segment::window(0, 0).encode()).unwrap();
    sut.send(b"pending").unwrap();
    sut.update(start).unwrap();
    assert!(out.take().is_empty());

    sut.update(start.wrapping_add(elapsed)).unwrap();

    check!(numbers(&out, WINDOW_ASK) == expected);
    check!(sut.pending_segments() == 1);
    sut.input(&Segment::window(1, 0).encode()).unwrap();
    sut.update(start.wrapping_add(elapsed + 20)).unwrap();
    check!(numbers(&out, PUSH) == [0]);
}
