use std::time::Instant;

use assert2::{assert, check};
use bytes::BytesMut;
use rstest::rstest;
use sparq::{InputError, ReceiveError};

use crate::support::payload::payload;
use crate::support::segment::Segment;
use crate::support::sessions::{drain, low_latency, session, wide};

const MSS: usize = 232;

#[rstest]
#[case::empty(0, 1)]
#[case::single_byte(1, 1)]
#[case::below_mss(MSS - 1, 1)]
#[case::at_mss(MSS, 1)]
#[case::above_mss(MSS + 1, 2)]
#[case::last_fragment(126 * MSS + 1, 127)]
#[case::maximum(127 * MSS, 127)]
fn messages_keep_their_boundaries_across_fragments(#[case] len: usize, #[case] fragments: usize) {
    let now = Instant::now();
    let mut alice = session(wide(256), now);
    let mut bob = session(low_latency(), now);
    let message = payload(len);
    let mut buffer = BytesMut::from(message.as_slice());

    alice.send_message_buffer(&mut buffer).unwrap();
    check!(buffer.is_empty());
    check!(alice.stats().queued.segments == fragments);
    alice.send_message(b"end").unwrap();
    for datagram in drain(alice.update_at(now), now) {
        bob.input_at(now, &datagram).unwrap();
    }

    check!(bob.next_message_len().unwrap() == len);
    check!(*bob.recv_message_owned().unwrap() == message[..]);
    check!(&*bob.recv_message_owned().unwrap() == b"end");
    check!(let Err(ReceiveError::NoMessage) = bob.next_message_len());
    check!(let Err(ReceiveError::NoMessage) = bob.recv_message_owned());
}

#[test]
fn an_incomplete_message_waits_for_the_last_fragment_and_a_large_enough_buffer() {
    let now = Instant::now();
    let mut sut = session(low_latency(), now);
    sut.input_at(now, &Segment::fragment(0, 1, b"ab").encode())
        .unwrap();

    check!(let Err(ReceiveError::IncompleteMessage) = sut.next_message_len());
    check!(let Err(ReceiveError::IncompleteMessage) = sut.recv_message(&mut [0; 3]));
    check!(let Err(ReceiveError::IncompleteMessage) = sut.recv_message_owned());

    sut.input_at(now, &Segment::push(1, b"c").encode()).unwrap();
    check!(let Err(ReceiveError::BufferTooSmall { needed: 3, available: 2 }) = sut.recv_message(&mut [0; 2]));
    check!(sut.next_message_len().unwrap() == 3);
    let mut buf = [0; 3];
    check!(sut.recv_message(&mut buf).unwrap() == 3);
    check!(&buf == b"abc");
    check!(let Err(ReceiveError::NoMessage) = sut.recv_message(&mut buf));
}

#[rstest]
#[case::early_end(2, 0)]
#[case::unchanged(1, 1)]
#[case::increasing(1, 2)]
fn broken_fragment_countdown_is_reported_by_each_reader(#[case] first: u8, #[case] second: u8) {
    let now = Instant::now();
    let mut sut = session(low_latency(), now);
    sut.input_at(now, &Segment::fragment(0, first, b"A").encode())
        .unwrap();
    sut.input_at(now, &Segment::fragment(1, second, b"B").encode())
        .unwrap();

    check!(let Err(ReceiveError::InvalidFragments) = sut.next_message_len());
    check!(let Err(ReceiveError::InvalidFragments) = sut.recv_message(&mut [0; 3]));
    check!(let Err(ReceiveError::InvalidFragments) = sut.recv_message_owned());
}

#[test]
fn a_fragment_promising_127_more_segments_is_rejected_before_delivery() {
    let now = Instant::now();
    let mut sut = session(low_latency(), now);

    let result = sut.input_at(now, &Segment::fragment(0, 127, b"x").encode());

    assert!(let Err(InputError::InvalidFragment) = result);
    check!(let Err(ReceiveError::NoMessage) = sut.next_message_len());
    check!(sut.stats().pending_acks == 0);
}
