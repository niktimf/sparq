use std::time::Instant;

use crate::support::expect::{expect_empty, expect_message};
use crate::support::sessions::{ms, one, session, wide};
use assert2::assert;

// ikcp.c and kcp-core 0.3.1 produced the same three datagrams.
const PING: &[u8] = include_bytes!("fixtures/ping.bin");
const REPLY: &[u8] = include_bytes!("fixtures/reply.bin");
const ACK: &[u8] = include_bytes!("fixtures/ack.bin");

#[test]
fn the_sender_accepts_the_reference_reply_and_matches_both_outgoing_packets() {
    let start = Instant::now();
    let mut sut = session(wide(256), start);
    assert!(sut.update_at(start).datagram().is_none());

    sut.send_message(b"ping").unwrap();
    let now = start + ms(20);
    assert!(one(sut.update_at(now), now) == PING);
    assert!(sut.stats().in_flight.segments == 1);

    let now = start + ms(40);
    assert!(sut.update_at(now).datagram().is_none());
    sut.input_at(now, REPLY).unwrap();
    expect_message(&mut sut, b"pong");
    expect_empty(&mut sut);
    let now = start + ms(60);
    assert!(one(sut.update_at(now), now) == ACK);
    assert!(sut.stats().in_flight.segments == 0);
}

#[test]
fn the_responder_matches_the_reference_reply_and_accepts_the_final_ack() {
    let start = Instant::now();
    let mut sut = session(wide(256), start);
    assert!(sut.update_at(start).datagram().is_none());

    let now = start + ms(20);
    assert!(sut.update_at(now).datagram().is_none());
    sut.input_at(now, PING).unwrap();
    expect_message(&mut sut, b"ping");
    expect_empty(&mut sut);

    sut.send_message(b"pong").unwrap();
    let now = start + ms(40);
    assert!(one(sut.update_at(now), now) == REPLY);
    assert!(sut.stats().in_flight.segments == 1);

    sut.input_at(start + ms(60), ACK).unwrap();
    assert!(sut.stats().in_flight.segments == 0);
    expect_empty(&mut sut);
}
