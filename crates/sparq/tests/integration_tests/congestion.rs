use assert2::assert;
use rstest::rstest;
use sparq::{wire::HEADER_LEN, MessageSession, Settings};
use std::time::Instant;

use crate::support::sessions::{one, session};

fn send_and_ack(
    sender: &mut MessageSession,
    peer: &mut MessageSession,
    messages: &[u8],
    now: Instant,
) {
    for &byte in messages {
        sender.send_message(&[byte]).unwrap();
    }
    let data = one(sender.flush_at(now), now);
    peer.input_at(now, &data).unwrap();
    let acks = one(peer.flush_at(now), now);
    assert!(acks.len() == messages.len() * HEADER_LEN);
    sender.input_at(now, &acks).unwrap();
}

#[rstest]
#[case::below(65_535)]
#[case::first_square_over_u32(65_536)]
#[case::above(65_537)]
fn combined_acks_grow_the_window_beyond_two_segments_at_large_mss(#[case] mss: usize) {
    let now = Instant::now();
    let mtu = mss + HEADER_LEN;
    let mut sut = session(
        Settings {
            mtu,
            ..Settings::default()
        },
        now,
    );
    let mut peer = session(Settings::default(), now);
    send_and_ack(&mut sut, &mut peer, b"A", now);
    send_and_ack(&mut sut, &mut peer, b"BC", now);
    send_and_ack(&mut sut, &mut peer, b"DE", now);

    send_and_ack(&mut sut, &mut peer, b"FGH", now);

    assert!(sut.stats().in_flight.segments == 0);
}
