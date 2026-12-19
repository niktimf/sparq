use assert2::{assert, check};
use rstest::rstest;
use std::num::{NonZeroU16, NonZeroU32};

use sparq::{CongestionControl, ConversationId, Error, FastResend, Kcp, Latency, Settings};

use crate::support::outbox::Outbox;
use crate::support::segment::{numbers, Segment, PUSH};
use crate::support::sessions::{low_latency, stream, widen_windows};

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
fn pausing_fast_resend_preserves_earlier_acks_and_excludes_acks_during_the_pause() {
    let (mut sut, out) = four_segments_sent_at_1000();
    let after_two = FastResend::After(NonZeroU32::new(2).unwrap());
    sut.set_fast_resend(after_two);
    sut.input(&Segment::ack(1, 1000).encode()).unwrap();

    sut.set_fast_resend(FastResend::Off);
    sut.input(&Segment::ack(2, 1000).encode()).unwrap();
    sut.set_fast_resend(after_two);
    sut.update(1020).unwrap();

    check!(sut.pending_segments() == 2);
    check!(numbers(&out, PUSH).is_empty());

    sut.input(&Segment::ack(3, 1000).encode()).unwrap();
    sut.update(1040).unwrap();

    check!(numbers(&out, PUSH) == [0]);
    check!(sut.pending_segments() == 1);
}

#[test]
fn fast_resends_and_window_updates_skip_a_run_of_out_of_order_acks() {
    let (mut sut, out) = stream(Latency::Low);
    sut.set_send_window(NonZeroU16::new(8).unwrap());
    sut.set_fast_resend(FastResend::After(NonZeroU32::MIN));
    sut.send(&vec![0; 19 * sut.mss()]).unwrap();
    sut.update(1000).unwrap();
    assert!(numbers(&out, PUSH) == [0, 1, 2, 3, 4, 5, 6, 7]);
    sut.input(&Segment::window(1024, 5).encode()).unwrap();
    sut.flush().unwrap();
    assert!(numbers(&out, PUSH) == [8, 9, 10, 11, 12]);

    // ACK 8 соединяет 6..=7 и 9. Повторный ACK 7 не освобождает место.
    for number in [6, 9, 7, 8, 7, 11] {
        sut.input(&Segment::ack(number, 1000).encode()).unwrap();
    }
    sut.update(1020).unwrap();

    check!(numbers(&out, PUSH) == [5, 10]);
    check!(sut.pending_segments() == 9);

    // Номера 8 и 9 уже подтверждены. Новое окно начинается с 10.
    sut.input(&Segment::window(1024, 8).encode()).unwrap();
    sut.update(1040).unwrap();

    check!(numbers(&out, PUSH) == [13, 14, 15, 16, 17]);
    check!(sut.pending_segments() == 8);
}

#[test]
fn an_ack_before_an_invalid_command_retires_its_segment_without_triggering_a_fast_resend() {
    let (mut sut, out) = four_segments_sent_at_1000();
    let mut invalid = Segment::window(1024, 0);
    invalid.command = 0;
    let datagram = [Segment::ack(2, 1000).encode(), invalid.encode()].concat();

    let result = sut.input(&datagram);
    sut.update(1020).unwrap();

    check!(let Err(Error::UnknownCommand(0)) = result);
    check!(sut.pending_segments() == 3);
    check!(numbers(&out, PUSH).is_empty());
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
