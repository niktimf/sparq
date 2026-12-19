use assert2::{assert, check};
use rstest::rstest;
use std::num::{NonZeroU16, NonZeroU32};

use sparq::{CongestionControl, ConversationId, FastResend, Kcp, Settings};

use crate::support::outbox::Outbox;
use crate::support::segment::{numbers, Segment, PUSH};
use crate::support::sessions::{low_latency, widen_windows};

#[rstest]
#[case::older(vec![Segment::ack(1, 999)], &[0], &[])]
#[case::same_time(vec![Segment::ack(1, 1000)], &[0], &[0])]
#[case::newer(vec![Segment::ack(1, 1001)], &[0], &[0])]
#[case::higher_but_older(vec![Segment::ack(1, 1001), Segment::ack(3, 1000)], &[0, 2], &[0])]
#[case::higher_at_same_time(vec![Segment::ack(1, 1001), Segment::ack(3, 1001)], &[0, 2], &[0])]
#[case::higher_and_newer(vec![Segment::ack(1, 1001), Segment::ack(3, 1002)], &[0, 2], &[0, 2])]
#[case::higher_first(vec![Segment::ack(3, 1001), Segment::ack(1, 1002)], &[0, 2], &[0, 2])]
fn acks_in_one_datagram_trigger_fast_resends_up_to_the_highest_eligible_number(
    #[case] acks: Vec<Segment>,
    #[case] normal: &[u32],
    #[case] conservative: &[u32],
) {
    let (mut sut, out) = four_segments_sent_at_1000();
    let datagram: Vec<u8> = acks.iter().flat_map(Segment::encode).collect();

    sut.input(&datagram).unwrap();
    sut.update(1020).unwrap();

    let expected = if cfg!(feature = "fastack-conserve") {
        conservative
    } else {
        normal
    };
    check!(numbers(&out, PUSH) == expected);
    check!(sut.pending_segments() == 4 - acks.len());
}

#[test]
fn an_ack_for_a_number_not_yet_sent_triggers_no_fast_resend() {
    let (mut sut, out) = four_segments_sent_at_1000();

    sut.input(&Segment::ack(4, 1001).encode()).unwrap();
    sut.update(1020).unwrap();

    check!(numbers(&out, PUSH).is_empty());
    check!(sut.pending_segments() == 4);
}

#[rstest]
#[case::at_u16_max(65535)]
#[case::one_past_u16_max(65536)]
#[case::two_past_u16_max(65537)]
fn a_large_fast_resend_threshold_keeps_the_send_window_full_without_exceeding_it(
    #[case] threshold: u32,
) {
    let out = Outbox::default();
    let mut sut = Kcp::new(ConversationId::new(7), out.clone());
    sut.set_settings(Settings {
        fast_resend: FastResend::After(NonZeroU32::new(threshold).unwrap()),
        congestion_control: CongestionControl::Enabled,
        ..low_latency()
    });
    sut.set_send_window(NonZeroU16::new(6).unwrap());
    sut.set_receive_window(1024);
    for msg in [b"A", b"B", b"C"] {
        sut.send(msg).unwrap();
    }
    sut.update(0).unwrap();
    sut.update(20).unwrap();
    assert!(numbers(&out, PUSH) == [0]);
    sut.input(&Segment::ack(0, 20).encode()).unwrap();
    sut.update(40).unwrap();
    assert!(numbers(&out, PUSH) == [1, 2]);

    let mut ack = Segment::ack(2, 40);
    ack.next_expected_sequence_number = 1;
    let duplicate = ack.encode();
    for _ in 0..threshold {
        sut.input(&duplicate).unwrap();
    }
    sut.update(60).unwrap();
    assert!(numbers(&out, PUSH) == [1]);

    // В окне 1..=6 номера 1 и 2 уже заняты. Для новых данных есть 4 места.
    for msg in [b"D", b"E", b"F", b"G", b"H"] {
        sut.send(msg).unwrap();
    }
    sut.update(80).unwrap();

    check!(numbers(&out, PUSH) == [3, 4, 5, 6]);
    check!(sut.pending_segments() == 6);
    sut.input(&Segment::window(1024, 3).encode()).unwrap();
    sut.update(100).unwrap();
    check!(numbers(&out, PUSH) == [7]);
}

// Номера 0..=3 отправлены, быстрый повтор срабатывает после одного ACK.
fn four_segments_sent_at_1000() -> (Kcp<Outbox>, Outbox) {
    let out = Outbox::default();
    let mut sut = Kcp::new_stream(ConversationId::new(7), out.clone());
    widen_windows(&mut sut);
    sut.set_settings(Settings {
        fast_resend: FastResend::After(NonZeroU32::MIN),
        ..low_latency()
    });
    sut.set_mtu(256).unwrap();
    // По 232 байта в каждом из четырёх сегментов.
    sut.send(&[0x33; 4 * 232]).unwrap();
    sut.update(1000).unwrap();
    assert!(numbers(&out, PUSH) == [0, 1, 2, 3]);
    (sut, out)
}
