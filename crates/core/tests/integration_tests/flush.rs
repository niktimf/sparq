use assert2::{assert, check};
use rstest::rstest;
use sparq_core::wire::decode;
use sparq_core::wire::Command::{self, Ack, Push, Wask, Wins};
use std::num::NonZeroU32;
use std::time::Duration;

use sparq_core::{ConversationId, Error, SequenceNumber, Session, Timestamp};

use crate::support::{drain, low_latency, packet};

#[test]
fn an_ack_requested_before_the_clock_starts_remains_pending() {
    let mut sut = Session::new(ConversationId::new(7));
    sut.input(&packet(128, &[(Push, 1, 11)])).unwrap();

    assert!(let Err(Error::NeedUpdate) = sut.flush_ack());
    assert!(let Err(Error::NeedUpdate) = sut.flush());

    assert!(drain(sut.update(0).unwrap()) == [packet(128, &[(Ack, 1, 11)])]);
}

#[rstest]
#[case::one_byte_short(71, vec![packet(128, &[(Ack, 1, 11), (Ack, 2, 12)])], &[(Ack, 3, 13)])]
#[case::exact_fit(72, vec![], &[(Ack, 1, 11), (Ack, 2, 12), (Ack, 3, 13)])]
#[case::one_byte_free(73, vec![], &[(Ack, 1, 11), (Ack, 2, 12), (Ack, 3, 13)])]
fn only_overflowing_acks_trigger_a_write_before_the_deadline(
    #[case] mtu: usize,
    #[case] immediate: Vec<Vec<u8>>,
    #[case] retained: &[(Command, u32, u32)],
) {
    let mut sut = Session::new(ConversationId::new(7));
    sut.set_mtu(mtu).unwrap();
    sut.set_interval(Duration::from_millis(20));
    assert!(drain(sut.update(0).unwrap()).is_empty());
    sut.input(&packet(128, &[(Push, 1, 11), (Push, 2, 12), (Push, 3, 13)]))
        .unwrap();

    let sent = drain(sut.flush_ack().unwrap());
    let mut early = sut.update(19).unwrap();
    assert!(early.datagram().is_none());
    early.advance().unwrap();
    assert!(early.datagram().is_none());
    let due = drain(sut.update(20).unwrap());

    check!(sent == immediate);
    check!(due == [packet(128, retained)]);
    check!(drain(sut.flush().unwrap()).is_empty());
}

#[test]
fn increasing_the_mtu_keeps_a_buffered_ack_and_fits_the_next_message() {
    let mut sut = Session::new(ConversationId::new(7));
    sut.set_settings(low_latency());
    sut.set_mtu(50).unwrap();
    assert!(drain(sut.update(0).unwrap()).is_empty());
    sut.input(&packet(128, &[(Push, 1, 11)])).unwrap();
    assert!(drain(sut.flush_ack().unwrap()).is_empty());

    sut.set_mtu(2048).unwrap();
    // Two 24-byte headers and 2000 bytes of data fill the new MTU.
    sut.send(&[42; 2000]).unwrap();
    let packets = drain(sut.flush().unwrap());

    assert!(let [data] = packets.as_slice());
    let (ack, rest) = decode(data).unwrap();
    let (push, tail) = decode(rest).unwrap();
    check!(ack.header.command == Ack);
    check!(ack.header.sequence_number == SequenceNumber::from(1));
    check!(ack.header.timestamp == Timestamp::from_millis(11));
    check!(push.header.command == Push);
    check!(push.payload == [42; 2000]);
    check!(tail.is_empty());
}

#[test]
fn a_full_receive_queue_acks_the_next_segment_but_next_expected_waits_for_a_read() {
    let mut sut = Session::new(ConversationId::new(7));
    for sequence_number in 0..128 {
        sut.input(&packet(128, &[(Push, sequence_number, 0)]))
            .unwrap();
    }
    drop(drain(sut.update(0).unwrap()));

    sut.input(&packet(128, &[(Push, 128, 11)])).unwrap();
    let packets = drain(sut.flush().unwrap());

    assert!(let [data] = packets.as_slice());
    let (ack, tail) = decode(data).unwrap();
    check!(ack.header.command == Ack);
    check!(ack.header.sequence_number == SequenceNumber::from(128));
    check!(ack.header.receive_window == 0);
    check!(ack.header.next_expected_sequence_number == SequenceNumber::from(128));
    check!(tail.is_empty());

    assert!(sut.recv(&mut []).unwrap() == 0);
    sut.input(&packet(128, &[(Wask, 0, 0)])).unwrap();
    let replies = drain(sut.flush().unwrap());

    assert!(let [reply] = replies.as_slice());
    let (report, tail) = decode(reply).unwrap();
    check!(report.header.command == Wins);
    check!(report.header.receive_window == 0);
    check!(report.header.next_expected_sequence_number == SequenceNumber::from(129));
    check!(tail.is_empty());
}

#[test]
fn a_larger_receive_window_takes_the_waiting_segment_at_once() {
    let mut sut = Session::new(ConversationId::new(7));
    for sequence_number in 0..=128 {
        sut.input(&packet(128, &[(Push, sequence_number, 0)]))
            .unwrap();
    }
    drop(drain(sut.update(0).unwrap()));

    sut.set_receive_window(256);

    sut.input(&packet(128, &[(Wask, 0, 0)])).unwrap();
    let replies = drain(sut.flush().unwrap());
    assert!(let [reply] = replies.as_slice());
    let (report, tail) = decode(reply).unwrap();
    check!(report.header.command == Wins);
    // 129 segments wait in a window of 256, and 129 is the next number.
    check!(report.header.receive_window == 127);
    check!(report.header.next_expected_sequence_number == SequenceNumber::from(129));
    check!(tail.is_empty());
}

#[test]
fn cancelling_midway_through_acks_preserves_the_buffer_and_the_entire_list() {
    let mut sut = Session::new(ConversationId::new(7));
    sut.set_mtu(50).unwrap();
    for sequence_number in 1..=5 {
        sut.input(&packet(128, &[(Push, sequence_number, 11)]))
            .unwrap();
    }
    let first = packet(128, &[(Ack, 1, 11), (Ack, 2, 11)]);
    let second = packet(128, &[(Ack, 3, 11), (Ack, 4, 11)]);
    let last = packet(128, &[(Ack, 5, 11)]);

    {
        let mut flush = sut.update(0).unwrap();
        assert!(flush.datagram() == Some(first.as_slice()));
        flush.advance().unwrap();
        assert!(flush.datagram() == Some(second.as_slice()));
    }

    assert!(drain(sut.flush().unwrap()) == [second.clone(), first, second, last]);
}

#[test]
fn both_window_probes_echo_the_last_ack_across_a_datagram_boundary() {
    let mut sut = Session::new(ConversationId::new(7));
    sut.set_mtu(50).unwrap();
    sut.input(&packet(0, &[(Wins, 0, 0)])).unwrap();
    assert!(drain(sut.update(0).unwrap()).is_empty());
    sut.input(&packet(
        0,
        &[(Push, 1, 11), (Push, 2, 12), (Push, 4, 17), (Wask, 0, 0)],
    ))
    .unwrap();

    let packets = drain(sut.update(7000).unwrap());

    check!(
        packets
            == [
                packet(128, &[(Ack, 1, 11), (Ack, 2, 12)]),
                packet(128, &[(Ack, 4, 17), (Wask, 4, 17)]),
                packet(128, &[(Wins, 4, 17)]),
            ]
    );
    check!(drain(sut.flush().unwrap()).is_empty());
}

#[test]
fn a_datagram_stays_available_until_the_writer_confirms_it() {
    let mut sut = Session::new(ConversationId::new(7));
    sut.set_mtu(50).unwrap();
    sut.set_settings(low_latency());
    sut.send(b"abcdefghijklmnopqrstuvwxyz!").unwrap();

    let mut flush = sut.update(0).unwrap();
    let first = flush.datagram().unwrap().to_vec();
    check!(flush.datagram() == Some(first.as_slice()));
    flush.advance().unwrap();
    let second = flush.datagram().unwrap().to_vec();
    check!(flush.datagram() == Some(second.as_slice()));
    flush.advance().unwrap();

    check!(flush.datagram().is_none());
    check!(decode(&first).unwrap().0.payload == b"abcdefghijklmnopqrstuvwxyz");
    check!(decode(&second).unwrap().0.payload == b"!");
}

#[test]
fn a_push_waiting_behind_unsent_acks_starts_its_timer_without_killing_the_link() {
    let mut sut = Session::new(ConversationId::new(7));
    sut.set_mtu(50).unwrap();
    sut.set_settings(low_latency());
    sut.set_max_transmissions(NonZeroU32::MIN);
    sut.input(&packet(128, &[(Push, 1, 11), (Push, 2, 12)]))
        .unwrap();
    sut.send(b"A").unwrap();
    let acks = packet(128, &[(Ack, 1, 11), (Ack, 2, 12)]);

    {
        let cancelled = sut.update(0).unwrap();
        assert!(cancelled.datagram() == Some(acks.as_slice()));
    }

    check!(!sut.is_dead_link());
    check!(drain(sut.flush().unwrap()) == [acks]);
    check!(!sut.is_dead_link());
    let retry = drain(sut.update(200).unwrap());
    assert!(let [data] = retry.as_slice());
    check!(decode(data).unwrap().0.payload == b"A");
    check!(sut.is_dead_link());
}

fn cancelled_full_datagram() -> (Session, Vec<u8>) {
    let mut sut = Session::new(ConversationId::new(7));
    sut.set_mtu(50).unwrap();
    sut.set_settings(low_latency());
    sut.send(&[42; 26]).unwrap();
    let pending = {
        let cancelled = sut.update(0).unwrap();
        cancelled.datagram().unwrap().to_vec()
    };
    (sut, pending)
}

#[test]
fn an_ack_cannot_discard_a_full_datagram_waiting_for_write_confirmation() {
    let (mut sut, pending) = cancelled_full_datagram();

    sut.input(&packet(128, &[(Ack, 0, 0)])).unwrap();

    check!(sut.pending_segments() == 0);
    check!(drain(sut.flush().unwrap()) == [pending]);
    check!(drain(sut.update(200).unwrap()).is_empty());
}

#[test]
fn a_larger_mtu_fits_the_cancelled_datagram_and_its_timed_retry_together() {
    let (mut sut, pending) = cancelled_full_datagram();
    sut.set_mtu(100).unwrap();

    let packets = drain(sut.update(200).unwrap());

    assert!(let [data] = packets.as_slice());
    assert!(let Some(rest) = data.strip_prefix(pending.as_slice()));
    let (retry, tail) = decode(rest).unwrap();
    let (mut expected, _) = decode(&pending).unwrap();
    expected.header.timestamp = Timestamp::from_millis(200);
    check!(retry == expected);
    check!(tail.is_empty());
}

#[rstest]
#[case::single_write(26)]
#[case::one_byte_at_a_time(1)]
fn retrying_a_full_stream_segment_refreshes_only_the_header(#[case] write_size: usize) {
    let mut sut = Session::new_stream(ConversationId::new(7));
    sut.set_mtu(50).unwrap();
    sut.set_settings(low_latency());
    for chunk in b"abcdefghijklmnopqrstuvwxyz".chunks(write_size) {
        sut.send(chunk).unwrap();
    }
    let packets = drain(sut.update(0).unwrap());
    assert!(let [first] = packets.as_slice());
    check!(decode(first).unwrap().0.payload == b"abcdefghijklmnopqrstuvwxyz");
    sut.input(&packet(128, &[(Push, 0, 11)])).unwrap();
    drop(drain(sut.flush().unwrap()));

    let retries = drain(sut.update(200).unwrap());

    assert!(let [retry] = retries.as_slice());
    let (segment, tail) = decode(retry).unwrap();
    let header = segment.header;
    check!(header.command == Push);
    check!(header.sequence_number == SequenceNumber::from(0));
    check!(header.timestamp == Timestamp::from_millis(200));
    check!(header.receive_window == 127);
    check!(header.next_expected_sequence_number == SequenceNumber::from(1));
    check!(segment.payload == b"abcdefghijklmnopqrstuvwxyz");
    check!(tail.is_empty());
}
