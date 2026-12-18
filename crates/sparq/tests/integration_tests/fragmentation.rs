use assert2::{assert, check};
use rstest::rstest;
use sparq::{ConversationId, Error, Kcp};

use crate::support::outbox::Outbox;
use crate::support::payload::payload;
use crate::support::segment::Segment;
use crate::support::sessions::{low_latency, session};

// Размеры из сравнения реализаций KCP в docs/kcp-comparison.md.
const MTU: usize = 256;
const MSS: usize = 232;

#[track_caller]
fn read_after_short_buffer(receiver: &mut Kcp<Outbox>, expected: &[u8]) {
    let mut buf = vec![0; expected.len()];
    let short = &mut buf[..expected.len() - 1];

    assert!(receiver.next_message_len().unwrap() == expected.len());
    assert!(let Err(Error::BufferTooSmall { needed, available }) = receiver.recv(short));
    assert!(needed == expected.len());
    assert!(available == expected.len() - 1);
    assert!(receiver.next_message_len().unwrap() == expected.len());

    let received = receiver.recv(&mut buf).unwrap();
    check!(received == expected.len());
    check!(buf == expected);
}

#[rstest]
#[case::below_mss(MSS - 1, 1)]
#[case::at_mss(MSS, 1)]
#[case::above_mss(MSS + 1, 2)]
fn messages_keep_their_boundaries_across_fragments(#[case] len: usize, #[case] fragments: usize) {
    let out = Outbox::default();
    let mut alice = Kcp::new(ConversationId::new(7), out.clone());
    let mut bob = Kcp::new(ConversationId::new(7), Outbox::default());
    alice.set_mtu(MTU).unwrap();
    bob.set_mtu(MTU).unwrap();
    alice.set_settings(low_latency());
    let message = payload(len);

    assert!(alice.send(&message).unwrap() == len);
    assert!(alice.pending_segments() == fragments);
    assert!(alice.send(b"end").unwrap() == 3);
    alice.update(0).unwrap();
    for datagram in out.take() {
        bob.input(&datagram).unwrap();
    }

    read_after_short_buffer(&mut bob, &message);
    read_after_short_buffer(&mut bob, b"end");
    assert!(let Err(Error::NoMessage) = bob.recv(&mut [0; MTU]));
}

#[test]
fn an_incomplete_message_waits_for_its_last_fragment() {
    let out = Outbox::default();
    let mut alice = Kcp::new(ConversationId::new(7), out.clone());
    let mut bob = Kcp::new(ConversationId::new(7), Outbox::default());
    alice.set_mtu(MTU).unwrap();
    bob.set_mtu(MTU).unwrap();
    alice.set_settings(low_latency());
    let message = payload(MSS + 1);
    alice.send(&message).unwrap();
    alice.update(0).unwrap();
    let packets = out.take();
    assert!(let [first, last] = packets.as_slice());

    bob.input(first).unwrap();
    assert!(let Err(Error::IncompleteMessage) = bob.next_message_len());
    assert!(let Err(Error::IncompleteMessage) = bob.recv(&mut [0; MTU]));

    bob.input(last).unwrap();
    read_after_short_buffer(&mut bob, &message);
    assert!(let Err(Error::NoMessage) = bob.recv(&mut [0; MTU]));
}

#[test]
fn owned_messages_wait_for_all_fragments_and_keep_their_boundaries() {
    let (mut sender, out) = session();
    let (mut sut, _) = session();
    sender.set_mtu(MTU).unwrap();
    sender.set_settings(low_latency());
    let message = payload(MSS + 1);
    sender.send(&message).unwrap();
    sender.send(b"end").unwrap();
    sender.update(0).unwrap();
    let packets = out.take();
    assert!(let [first, last] = packets.as_slice());

    sut.input(first).unwrap();
    assert!(let Err(Error::IncompleteMessage) = sut.recv_owned());
    sut.input(last).unwrap();
    let assembled = sut.recv_owned().unwrap();
    let single = sut.recv_owned().unwrap();

    check!(*assembled == message[..]);
    check!(&*single == b"end");
    check!(let Err(Error::NoMessage) = sut.recv_owned());
}

#[test]
fn an_early_end_marker_still_waits_for_the_announced_fragment_count() {
    let (mut sut, _) = session();
    sut.input(&Segment::fragment(0, 2, b"A").encode()).unwrap();
    sut.input(&Segment::push(1, b"B").encode()).unwrap();

    assert!(let Err(Error::IncompleteMessage) = sut.recv_owned());
    sut.input(&Segment::push(2, b"C").encode()).unwrap();

    read_after_short_buffer(&mut sut, b"AB");
    assert!(&*sut.recv_owned().unwrap() == b"C");
}

#[rstest]
#[case::first_zero(0)]
#[case::queue_end(1)]
fn an_understated_fragment_count_does_not_truncate_the_message(#[case] last: u8) {
    let (mut sut, _) = session();
    sut.input(&Segment::fragment(0, 1, b"A").encode()).unwrap();
    sut.input(&Segment::fragment(1, 1, b"BC").encode()).unwrap();
    sut.input(&Segment::fragment(2, last, b"D").encode())
        .unwrap();

    let size = sut.next_message_len().unwrap();
    let message = sut.recv_owned().unwrap();

    check!(size == 4);
    check!(&*message == b"ABCD");
    check!(let Err(Error::NoMessage) = sut.next_message_len());
}

#[rstest]
#[case::below_mss(MSS - 1, MTU)]
#[case::at_mss(MSS, MTU)]
#[case::above_mss(MSS + 1, MTU)]
#[case::smaller_receiver_mtu(MSS, 128)]
fn stream_bytes_can_be_read_before_the_next_segment_arrives(
    #[case] len: usize,
    #[case] receiver_mtu: usize,
) {
    let out = Outbox::default();
    let mut alice = Kcp::new_stream(ConversationId::new(7), out.clone());
    let mut bob = Kcp::new_stream(ConversationId::new(7), Outbox::default());
    alice.set_mtu(MTU).unwrap();
    bob.set_mtu(receiver_mtu).unwrap();
    alice.set_settings(low_latency());
    let data = payload(len);
    let stream = [data.as_slice(), b"end"].concat();

    assert!(alice.send(&data).unwrap() == len);
    assert!(alice.send(b"end").unwrap() == 3);
    alice.update(0).unwrap();
    let packets = out.take();
    assert!(let [first, last] = packets.as_slice());

    bob.input(first).unwrap();
    read_after_short_buffer(&mut bob, &stream[..MSS]);
    assert!(let Err(Error::NoMessage) = bob.recv(&mut [0; MTU]));

    bob.input(last).unwrap();
    read_after_short_buffer(&mut bob, &stream[MSS..]);
    assert!(let Err(Error::NoMessage) = bob.recv(&mut [0; MTU]));
}
