use std::num::NonZeroU32;
use std::time::Instant;

use assert2::{assert, check};
use rstest::rstest;
use sparq::{
    wire::DecodeError, AckPolicy, CongestionControl, FastResend, InputError, Settings,
    StreamSession,
};

use crate::support::segment::{numbers, Segment, PUSH};
use crate::support::sessions::{drain, ms, session, stream, wide, window};

fn after(threshold: u32, policy: AckPolicy) -> FastResend {
    let threshold = NonZeroU32::new(threshold).unwrap();
    FastResend::After { threshold, policy }
}

fn four_segments(now: Instant, fast_resend: FastResend) -> StreamSession {
    let mut sut = stream(
        Settings {
            fast_resend,
            ..wide(256)
        },
        now - ms(1000),
    );
    sut.write(&[0x33; 4 * 232]).unwrap();
    assert!(numbers(&drain(sut.flush_at(now), now), PUSH) == [0, 1, 2, 3]);
    sut
}

fn change_policy(sut: &mut StreamSession, now: Instant, fast_resend: FastResend) {
    sut.set_settings(
        Settings {
            fast_resend,
            ..sut.settings()
        },
        now,
    )
    .unwrap();
}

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
    let now = Instant::now() + ms(1000);
    let mut by_number = four_segments(now, after(1, AckPolicy::BySequence));
    let mut by_time = four_segments(now, after(1, AckPolicy::BySendTime));
    let datagram: Vec<u8> = acks.iter().flat_map(Segment::encode).collect();
    let later = now + ms(20);

    by_number.input_at(later, &datagram).unwrap();
    by_time.input_at(later, &datagram).unwrap();

    check!(numbers(&drain(by_number.flush_at(later), later), PUSH) == normal);
    check!(numbers(&drain(by_time.flush_at(later), later), PUSH) == conservative);
    check!(by_number.stats().in_flight.segments == 4 - acks.len());
    check!(by_time.stats().in_flight.segments == 4 - acks.len());
    check!(by_number.stats().fast_retransmissions == normal.len() as u64);
    check!(by_time.stats().fast_retransmissions == conservative.len() as u64);
}

#[rstest]
#[case::same_policy(AckPolicy::BySequence,&[0])]
#[case::different_policy(AckPolicy::BySendTime,&[])]
fn a_pause_ignores_acks_and_preserves_the_count_only_for_the_same_policy(
    #[case] policy: AckPolicy,
    #[case] expected: &[u32],
) {
    let now = Instant::now() + ms(1000);
    let mut sut = four_segments(now, after(3, AckPolicy::BySequence));
    sut.input_at(now, &Segment::ack(1, 1000).encode()).unwrap();
    change_policy(&mut sut, now, FastResend::Off);
    sut.input_at(now, &Segment::ack(2, 1000).encode()).unwrap();

    change_policy(&mut sut, now, after(2, policy));
    check!(sut.stats().in_flight.segments == 2);
    check!(sut.flush_at(now).datagram().is_none());
    sut.input_at(now, &Segment::ack(3, 1000).encode()).unwrap();

    check!(numbers(&drain(sut.flush_at(now), now), PUSH) == expected);
    check!(sut.stats().in_flight.segments == 1);
}

#[test]
fn one_datagram_counts_only_once_and_a_fast_retry_resets_the_count() {
    let now = Instant::now() + ms(1000);
    let mut sut = four_segments(now, after(2, AckPolicy::BySequence));
    let acks = [
        Segment::ack(1, 1000).encode(),
        Segment::ack(2, 1000).encode(),
    ]
    .concat();

    sut.input_at(now, &acks).unwrap();

    check!(sut.flush_at(now).datagram().is_none());
    sut.input_at(now, &Segment::ack(2, 1000).encode()).unwrap();
    check!(numbers(&drain(sut.flush_at(now), now), PUSH) == [0]);
    sut.input_at(now, &Segment::ack(3, 1000).encode()).unwrap();
    check!(sut.flush_at(now).datagram().is_none());
}

#[test]
fn send_time_comparison_follows_wrapping_header_timestamps() {
    let origin = Instant::now();
    let fast_resend = after(1, AckPolicy::BySendTime);
    let mut sut = stream(
        Settings {
            fast_resend,
            ..wide(256)
        },
        origin,
    );
    let sent = origin + ms(u32::MAX.into());
    sut.write(&[0x33; 4 * 232]).unwrap();
    drain(sut.flush_at(sent), sent);
    let acks = [
        Segment::ack(1, u32::MAX).encode(),
        Segment::ack(3, 0).encode(),
    ]
    .concat();
    let now = sent + ms(1);

    sut.input_at(now, &acks).unwrap();

    check!(numbers(&drain(sut.flush_at(now), now), PUSH) == [0, 2]);
}

#[test]
fn fast_resends_and_window_updates_skip_a_run_of_out_of_order_acks() {
    let origin = Instant::now();
    let now = origin + ms(1000);
    let send_window = window(8);
    let fast_resend = after(1, AckPolicy::BySequence);
    let mut sut = stream(
        Settings {
            send_window,
            fast_resend,
            ..wide(256)
        },
        origin,
    );
    sut.write(&vec![0; 19 * sut.mss()]).unwrap();
    let out = drain(sut.update_at(now), now);
    assert!(numbers(&out, PUSH) == [0, 1, 2, 3, 4, 5, 6, 7]);
    sut.input_at(now, &Segment::window(1024, 5).encode())
        .unwrap();
    let out = drain(sut.flush_at(now), now);
    assert!(numbers(&out, PUSH) == [8, 9, 10, 11, 12]);

    // ACK 8 соединяет 6..=7 и 9. Повторный ACK 7 не освобождает место.
    for number in [6, 9, 7, 8, 7, 11] {
        sut.input_at(now, &Segment::ack(number, 1000).encode())
            .unwrap();
    }
    let now = now + ms(20);
    let out = drain(sut.update_at(now), now);

    check!(numbers(&out, PUSH) == [5, 10]);
    check!(sut.stats().queued.segments + sut.stats().in_flight.segments == 9);

    // Номера 8 и 9 уже подтверждены. Новое окно начинается с 10.
    sut.input_at(now, &Segment::window(1024, 8).encode())
        .unwrap();
    let now = now + ms(20);
    let out = drain(sut.update_at(now), now);

    check!(numbers(&out, PUSH) == [13, 14, 15, 16, 17]);
    check!(sut.stats().queued.segments + sut.stats().in_flight.segments == 8);
}

#[test]
fn an_ack_before_an_invalid_command_retires_its_segment_without_triggering_a_fast_resend() {
    let now = Instant::now() + ms(1000);
    let mut sut = four_segments(now, after(1, AckPolicy::BySequence));
    let mut invalid = Segment::window(1024, 0);
    invalid.command = 0;
    let datagram = [Segment::ack(2, 1000).encode(), invalid.encode()].concat();

    let result = sut.input_at(now, &datagram);
    let now = now + ms(20);
    let out = drain(sut.update_at(now), now);

    check!(let Err(InputError::Decode(DecodeError::UnknownCommand(0))) = result);
    check!(sut.stats().queued.segments + sut.stats().in_flight.segments == 3);
    check!(numbers(&out, PUSH).is_empty());
}

#[test]
fn an_ack_for_a_number_not_yet_sent_triggers_no_fast_resend() {
    let now = Instant::now() + ms(1000);
    let mut sut = four_segments(now, after(1, AckPolicy::BySequence));

    sut.input_at(now, &Segment::ack(4, 1001).encode()).unwrap();
    let now = now + ms(20);
    let out = drain(sut.update_at(now), now);

    check!(numbers(&out, PUSH).is_empty());
    check!(sut.stats().queued.segments + sut.stats().in_flight.segments == 4);
}

#[rstest]
#[case::at_u16_max(65535)]
#[case::one_past_u16_max(65536)]
#[case::two_past_u16_max(65537)]
fn a_large_fast_resend_threshold_keeps_the_send_window_full_without_exceeding_it(
    #[case] threshold: u32,
) {
    let now = Instant::now();
    let send_window = window(6);
    let fast_resend = after(threshold, AckPolicy::BySequence);
    let mut sut = session(
        Settings {
            send_window,
            fast_resend,
            congestion_control: CongestionControl::Enabled,
            ..wide(256)
        },
        now,
    );
    for msg in [b"A", b"B", b"C"] {
        sut.send_message(msg).unwrap();
    }
    let now = now + ms(20);
    let out = drain(sut.update_at(now), now);
    assert!(numbers(&out, PUSH) == [0]);
    sut.input_at(now, &Segment::ack(0, 20).encode()).unwrap();
    let now = now + ms(20);
    let out = drain(sut.update_at(now), now);
    assert!(numbers(&out, PUSH) == [1, 2]);

    let mut ack = Segment::ack(2, 40);
    ack.next_expected_sequence_number = 1;
    let duplicate = ack.encode();
    for _ in 0..threshold {
        sut.input_at(now, &duplicate).unwrap();
    }
    let now = now + ms(20);
    let out = drain(sut.update_at(now), now);
    assert!(numbers(&out, PUSH) == [1]);

    // В окне 1..=6 номера 1 и 2 уже заняты. Для новых данных есть 4 места.
    for msg in [b"D", b"E", b"F", b"G", b"H"] {
        sut.send_message(msg).unwrap();
    }
    let now = now + ms(20);
    let out = drain(sut.update_at(now), now);

    check!(numbers(&out, PUSH) == [3, 4, 5, 6]);
    check!(sut.stats().queued.segments + sut.stats().in_flight.segments == 6);
    sut.input_at(now, &Segment::window(1024, 3).encode())
        .unwrap();
    let now = now + ms(20);
    let out = drain(sut.update_at(now), now);
    check!(numbers(&out, PUSH) == [7]);
}

#[test]
fn cancelling_a_fast_retry_preserves_its_count_and_congestion_window() {
    let now = Instant::now() + ms(1000);
    let mut sut = four_segments(now, after(1, AckPolicy::BySequence));
    sut.input_at(now, &Segment::ack(1, 1000).encode()).unwrap();
    let before = sut.stats();

    assert!(sut.flush_at(now).datagram().is_some());

    check!(sut.stats() == before);
    check!(numbers(&drain(sut.flush_at(now), now), PUSH) == [0]);
    check!(sut.stats().fast_retransmissions == 1);
}

#[rstest]
#[case::timeout_then_fast(None, 200, 2, 1, 1)]
#[case::fast_then_timeout(Some(ms(400)), 220, 2, 1, 1)]
#[case::cancel_timeout_after_fast(Some(ms(400)), 220, 1, 3, 0)]
fn only_confirmed_retries_affect_the_window_and_timeout_has_priority(
    #[case] minimum_timeout: Option<std::time::Duration>,
    #[case] due: u64,
    #[case] confirmations: usize,
    #[case] expected_window: u16,
    #[case] timeouts: u64,
) {
    let origin = Instant::now();
    let fast_resend = after(1, AckPolicy::BySequence);
    let settings = Settings {
        fast_resend,
        ..wide(256)
    };
    let mut sut = stream(
        Settings {
            minimum_timeout,
            ..settings
        },
        origin,
    );
    sut.write(&[0; 232]).unwrap();
    drain(sut.flush_at(origin), origin);
    let next = origin + ms(20);
    sut.set_settings(settings, next).unwrap();
    sut.write(&[1; 464]).unwrap();
    drain(sut.flush_at(next), next);
    let now = origin + ms(due);
    sut.input_at(now, &Segment::ack(2, 20).encode()).unwrap();

    {
        let mut flush = sut.flush_at(now);
        for _ in 0..confirmations {
            flush.advance(now);
        }
    }

    check!(sut.stats().congestion_window == expected_window);
    check!(sut.stats().fast_retransmissions == 1);
    check!(sut.stats().timeout_retransmissions == timeouts);
}
