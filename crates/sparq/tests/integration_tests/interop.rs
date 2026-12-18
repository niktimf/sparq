use assert2::assert;

use crate::support::expect::{expect_empty, expect_message, one_packet};
use crate::support::sessions::{low_latency, session, widen_windows};

// ikcp.c and kcp-core 0.3.1 produced the same three datagrams.
const PING: &[u8] = include_bytes!("fixtures/ping.bin");
const REPLY: &[u8] = include_bytes!("fixtures/reply.bin");
const ACK: &[u8] = include_bytes!("fixtures/ack.bin");

#[test]
fn the_sender_accepts_the_reference_reply_and_matches_both_outgoing_packets() {
    let (mut sut, output) = session();
    sut.set_mtu(256).unwrap();
    widen_windows(&mut sut);
    sut.set_settings(low_latency());
    sut.update(0).unwrap();

    sut.send(b"ping").unwrap();
    sut.update(20).unwrap();
    assert!(one_packet(&output) == PING);
    assert!(sut.pending_segments() == 1);

    sut.update(40).unwrap();
    assert!(output.is_empty());
    sut.input(REPLY).unwrap();
    expect_message(&mut sut, b"pong");
    expect_empty(&mut sut);
    sut.update(60).unwrap();
    assert!(one_packet(&output) == ACK);
    assert!(sut.pending_segments() == 0);
}

#[test]
fn the_responder_matches_the_reference_reply_and_accepts_the_final_ack() {
    let (mut sut, output) = session();
    sut.set_mtu(256).unwrap();
    widen_windows(&mut sut);
    sut.set_settings(low_latency());
    sut.update(0).unwrap();

    sut.update(20).unwrap();
    assert!(output.is_empty());
    sut.input(PING).unwrap();
    expect_message(&mut sut, b"ping");
    expect_empty(&mut sut);

    sut.send(b"pong").unwrap();
    sut.update(40).unwrap();
    assert!(one_packet(&output) == REPLY);
    assert!(sut.pending_segments() == 1);

    sut.input(ACK).unwrap();
    assert!(sut.pending_segments() == 0);
    expect_empty(&mut sut);
    assert!(output.is_empty());
}
