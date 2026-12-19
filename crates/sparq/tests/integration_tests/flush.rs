use std::time::Instant;

use assert2::{assert, check};
use rstest::rstest;
use sparq::wire::{decode, Command};
use sparq::{Flush, Settings};

use crate::support::segment::{numbers, Segment, ACK, PUSH, WINDOW_ASK};
use crate::support::sessions::{drain, ms, one, small, stream};

fn cancel_after(mut flush: Flush<'_>, count: usize, now: Instant) {
    for _ in 0..count {
        assert!(flush.datagram().is_some());
        flush.advance(now);
    }
    let pending = flush.datagram().unwrap().to_vec();
    assert!(flush.datagram() == Some(pending.as_slice()));
}

#[test]
fn the_first_forced_flush_can_combine_an_ack_and_new_data() {
    let now = Instant::now();
    let mut sut = stream(small(1), now);
    sut.input_at(now, &Segment::push(1, b"x").encode()).unwrap();
    sut.write(b"ab").unwrap();

    let packet = one(sut.flush_at(now), now);

    let (ack, rest) = decode(&packet).unwrap();
    let (data, tail) = decode(rest).unwrap();
    check!(ack.header.command == Command::Ack);
    check!(ack.header.sequence_number.get() == 1);
    check!(data.header.command == Command::Data);
    check!(data.payload == b"ab");
    check!(tail.is_empty());
    check!(sut.next_update_at(now) == now + ms(20));
}

#[rstest]
#[case::short(71, &[48, 24])]
#[case::exact(72, &[72])]
#[case::extra(73, &[72])]
fn an_ack_only_flush_sends_even_the_partial_packet_without_rescheduling(
    #[case] mtu: usize,
    #[case] lengths: &[usize],
) {
    let now = Instant::now();
    let mut sut = stream(Settings { mtu, ..small(1) }, now);
    for seq in 1..=3 {
        sut.input_at(now, &Segment::push(seq, b"x").encode())
            .unwrap();
    }
    sut.write(b"later").unwrap();

    let sent = drain(sut.flush_acks_at(now), now);

    let sizes = sent.iter().map(Vec::len).collect::<Vec<_>>();
    check!(sizes == lengths);
    check!(numbers(&sent, ACK) == [1, 2, 3]);
    check!(sut.next_update_at(now) == now);
    check!(numbers(&drain(sut.update_at(now), now), PUSH) == [0]);
    let mut empty = sut.flush_at(now);
    assert!(empty.datagram().is_none());
    empty.advance(now);
    check!(empty.datagram().is_none());
}

#[rstest]
#[case::first(0, &[1,2,3,4,5])]
#[case::second(1, &[3,4,5])]
fn cancelling_an_ack_packet_preserves_only_the_unsent_acks(
    #[case] accepted: usize,
    #[case] remaining: &[u32],
) {
    let now = Instant::now();
    let mut sut = stream(small(1), now);
    for seq in 1..=5 {
        sut.input_at(now, &Segment::push(seq, b"x").encode())
            .unwrap();
    }

    cancel_after(sut.flush_acks_at(now), accepted, now);

    check!(sut.stats().pending_acks == remaining.len());
    sut.set_settings(
        Settings {
            mtu: 120,
            ..small(1)
        },
        now,
    )
    .unwrap();
    let sent = drain(sut.flush_at(now), now);
    check!(sent.len() == 1);
    check!(numbers(&sent, ACK) == remaining);
}

#[rstest]
#[case::first(0, &[0,1,2])]
#[case::second(1, &[1,2])]
fn cancellation_commits_only_the_confirmed_data_and_starts_only_its_timers(
    #[case] accepted: usize,
    #[case] remaining: &[u32],
) {
    let now = Instant::now();
    let mut sut = stream(small(3), now);
    sut.write(&[7; 78]).unwrap();

    cancel_after(sut.update_at(now), accepted, now);

    check!(sut.stats().first_transmissions == u64::try_from(accepted).unwrap());
    check!(sut.stats().in_flight.segments == accepted);
    check!(sut.stats().queued.segments == remaining.len());
    let later = now + ms(50);
    let next = drain(sut.flush_at(later), later);
    check!(numbers(&next, PUSH) == remaining);
    let before = now + ms(249);
    check!(drain(sut.flush_at(before), before).len() == accepted);
    let due = now + ms(250);
    check!(numbers(&drain(sut.flush_at(due), due), PUSH) == remaining);
}

#[test]
fn an_ack_cannot_retire_a_number_that_was_only_prepared() {
    let now = Instant::now();
    let mut sut = stream(small(1), now);
    sut.write(&[1; 26]).unwrap();
    cancel_after(sut.update_at(now), 0, now);

    sut.input_at(now, &Segment::ack(0, 0).encode()).unwrap();

    check!(sut.stats().queued.segments == 1);
    check!(sut.stats().srtt.is_none());
    let later = now + ms(200);
    sut.set_settings(
        Settings {
            mtu: 100,
            ..small(1)
        },
        later,
    )
    .unwrap();
    let packets = drain(sut.flush_at(later), later);
    check!(numbers(&packets, PUSH) == [0]);
    check!(sut.stats().timeout_retransmissions == 0);
}

#[rstest]
#[case::first(0, 200, &[1,2])]
#[case::second(1, 400, &[2])]
fn an_ack_between_cancelled_retry_and_resume_removes_that_retry(
    #[case] accepted: usize,
    #[case] rto: u64,
    #[case] remaining: &[u32],
) {
    let now = Instant::now();
    let mut sut = stream(small(3), now);
    sut.write(&[7; 78]).unwrap();
    drain(sut.flush_at(now), now);
    let due = now + ms(200);
    cancel_after(sut.flush_at(due), accepted, due);
    let seq = u32::try_from(accepted).unwrap();
    check!(sut.stats().timeout_retransmissions == u64::from(seq));
    check!(sut.stats().rto == ms(rto));

    sut.input_at(due, &Segment::ack(seq, 0).encode()).unwrap();

    let next = drain(sut.flush_at(due), due);
    check!(numbers(&next, PUSH) == remaining);
    check!(sut.stats().timeout_retransmissions == 2);
    check!(sut.stats().first_transmissions == 3);
}

#[rstest]
#[case::first(0)]
#[case::second(1)]
fn cancellation_does_not_postpone_a_due_window_query(#[case] accepted: usize) {
    let now = Instant::now();
    let mut sut = stream(small(1), now);
    sut.input_at(now, &Segment::window(0, 0).encode()).unwrap();
    assert!(sut.flush_at(now).datagram().is_none());
    let due = now + ms(7000);
    for _ in 0..2 * accepted {
        let mut data = Segment::push(0, b"a");
        data.receive_window = 0;
        sut.input_at(due, &data.encode()).unwrap();
    }

    cancel_after(sut.flush_at(due), accepted, due);

    let retry = drain(sut.flush_at(due), due);
    check!(numbers(&retry, WINDOW_ASK) == [0]);
    check!(sut.flush_at(due).datagram().is_none());
}

#[rstest]
#[case::single_write(26)]
#[case::one_byte_at_a_time(1)]
fn retrying_a_full_stream_segment_refreshes_only_the_header(#[case] write_size: usize) {
    let now = Instant::now();
    let mut sut = stream(small(1), now);
    for chunk in b"abcdefghijklmnopqrstuvwxyz".chunks(write_size) {
        sut.write(chunk).unwrap();
    }
    let original = one(sut.flush_at(now), now);
    check!(decode(&original).unwrap().0.payload == b"abcdefghijklmnopqrstuvwxyz");
    sut.input_at(now, &Segment::push(0, b"x").encode()).unwrap();
    one(sut.flush_acks_at(now), now);
    let due = now + ms(200);

    let retry = one(sut.update_at(due), due);

    let (data, tail) = decode(&retry).unwrap();
    check!(data.header.sequence_number.get() == 0);
    check!(data.header.timestamp.as_millis() == 200);
    check!(data.header.receive_window == 127);
    check!(data.header.next_expected_sequence_number.get() == 1);
    check!(data.payload == b"abcdefghijklmnopqrstuvwxyz");
    check!(tail.is_empty());
}

#[test]
fn increasing_the_mtu_keeps_transmitted_segment_boundaries_on_retry() {
    let now = Instant::now();
    let mut sut = stream(small(2), now);
    sut.write(&[1; 51]).unwrap();
    drain(sut.flush_at(now), now);
    sut.set_settings(
        Settings {
            mtu: 100,
            ..small(2)
        },
        now,
    )
    .unwrap();
    let due = now + ms(200);

    let retry = one(sut.flush_at(due), due);

    let (first, rest) = decode(&retry).unwrap();
    let (second, tail) = decode(rest).unwrap();
    check!(first.header.sequence_number.get() == 0);
    check!(first.payload == [1; 26]);
    check!(second.header.sequence_number.get() == 1);
    check!(second.payload == [1; 25]);
    check!(tail.is_empty());
}

#[test]
fn both_window_probes_echo_the_last_ack_across_a_datagram_boundary() {
    let now = Instant::now();
    let mut sut = stream(small(1), now);
    sut.input_at(now, &Segment::window(0, 0).encode()).unwrap();
    assert!(sut.update_at(now).datagram().is_none());
    let due = now + ms(7000);
    for seq in [1, 2, 4] {
        let mut data = Segment::push(seq, b"x");
        data.receive_window = 0;
        data.timestamp = 17;
        sut.input_at(due, &data.encode()).unwrap();
    }
    let mut query = Segment::window(0, 0);
    query.command = WINDOW_ASK;
    sut.input_at(due, &query.encode()).unwrap();

    let packets = drain(sut.update_at(due), due);

    assert!(let [first,second,third] = packets.as_slice());
    check!(first.len() == 48);
    let (ack, rest) = decode(second).unwrap();
    let (ask, _) = decode(rest).unwrap();
    let (report, _) = decode(third).unwrap();
    check!(ack.header.command == Command::Ack);
    check!(ask.header.command == Command::WindowQuery);
    check!(report.header.command == Command::WindowReport);
    check!(ask.header.sequence_number.get() == 4);
    check!(ask.header.timestamp.as_millis() == 17);
    check!(report.header.sequence_number.get() == 4);
    check!(report.header.timestamp.as_millis() == 17);
}
