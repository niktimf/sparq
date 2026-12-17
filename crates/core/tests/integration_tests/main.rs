mod congestion;

use assert2::{assert, check};
use bytes::BytesMut;
use rstest::rstest;
use sparq_core::wire::Command::{Ack, Push, Wask, Wins};
use sparq_core::wire::{decode, Command, Header, Segment};
use sparq_core::{Error, Flush, Session};

fn packet(wnd: u16, headers: &[(Command, u32, u32)]) -> Vec<u8> {
    let mut bytes = BytesMut::new();
    for &(cmd, sn, ts) in headers {
        Segment {
            header: Header {
                conv: 7,
                cmd,
                frg: 0,
                wnd,
                ts,
                sn,
                una: 0,
            },
            payload: &[],
        }
        .encode(&mut bytes)
        .unwrap();
    }
    bytes.to_vec()
}

fn drain(mut flush: Flush<'_>) -> Vec<Vec<u8>> {
    let mut packets = Vec::new();
    while let Some(bytes) = flush.datagram() {
        packets.push(bytes.to_vec());
        flush.advance().unwrap();
    }
    packets
}

#[test]
fn the_default_session_preserves_message_boundaries_in_conversation_zero() {
    let mut sut = Session::default();
    let mut peer = Session::new(0);
    sut.set_nodelay(true, 20, 0, true);
    sut.send(b"A").unwrap();
    sut.send(b"BC").unwrap();

    let packets = drain(sut.update(0).unwrap());

    assert!(let [data] = packets.as_slice());
    peer.input(data).unwrap();
    let mut buf = [0; 3];
    assert!(peer.recv(&mut buf) == Ok(1));
    check!(buf[0] == b'A');
    assert!(peer.recv(&mut buf) == Ok(2));
    check!(&buf[..2] == b"BC");
}

#[test]
fn an_ack_requested_before_the_clock_starts_remains_pending() {
    let mut sut = Session::new(7);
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
    let mut sut = Session::new(7);
    sut.set_mtu(mtu).unwrap();
    sut.set_interval(20);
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
fn cancelling_midway_through_acks_preserves_the_buffer_and_the_entire_list() {
    let mut sut = Session::new(7);
    sut.set_mtu(50).unwrap();
    for sn in 1..=5 {
        sut.input(&packet(128, &[(Push, sn, 11)])).unwrap();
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
    let mut sut = Session::new(7);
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
    let mut sut = Session::new(7);
    sut.set_mtu(50).unwrap();
    sut.set_nodelay(true, 20, 0, true);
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
    let mut sut = Session::new(7);
    sut.set_mtu(50).unwrap();
    sut.set_nodelay(true, 20, 0, true);
    sut.set_maximum_resend_times(1);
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
