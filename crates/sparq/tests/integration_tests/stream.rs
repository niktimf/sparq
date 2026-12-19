use std::time::Instant;

use assert2::{assert, check};
use proptest::prelude::*;
use rstest::rstest;
use sparq::{InputError, WouldBlock};

use crate::support::payload::payload;
use crate::support::segment::Segment;
use crate::support::sessions::{drain, low_latency, stream, wide};

#[test]
fn gaps_and_duplicates_do_not_interrupt_a_partial_read_or_repeat_bytes() {
    let now = Instant::now();
    let mut sut = stream(low_latency(), now);
    for seq in [0, 2, 2] {
        let packet = Segment::push(seq, if seq == 0 { b"ab" } else { b"ef" });
        sut.input_at(now, &packet.encode()).unwrap();
    }
    assert!(sut.readable_bytes() == 2);
    let mut first = [0];
    assert!(sut.read(&mut first) == Ok(1));
    check!(first == [b'a']);
    check!(sut.readable_bytes() == 1);
    check!(sut.stats().ready.bytes == 1);
    check!(sut.stats().unused_window == 127);
    check!(sut.stats().deferred.bytes == 2);
    check!(sut.stats().reordered == 1);
    check!(sut.stats().duplicates == 1);

    sut.input_at(now, &Segment::push(1, b"cd").encode())
        .unwrap();

    check!(sut.readable_bytes() == 5);
    let mut rest = [0; 6];
    check!(sut.read(&mut rest) == Ok(5));
    check!(&rest[..5] == b"bcdef");
    check!(sut.readable_bytes() == 0);
    check!(sut.stats().unused_window == 128);
    check!(sut.read(&mut rest) == Err(WouldBlock));
}

#[test]
fn one_read_includes_contiguous_data_waiting_behind_a_full_window() {
    let now = Instant::now();
    let mut sut = stream(low_latency(), now);
    for n in 0..=128u8 {
        sut.input_at(now, &Segment::push(n.into(), &[n]).encode())
            .unwrap();
    }
    check!(sut.stats().unused_window == 0);
    check!(sut.stats().reordered == 0);
    check!(sut.readable_bytes() == 129);
    let mut buffer = [0; 129];

    let read = sut.read(&mut buffer);

    check!(read == Ok(129));
    check!(buffer == payload(129)[..]);
    check!(sut.stats().unused_window == 128);
}

#[rstest]
#[case::maximum_mtu(1352, 1152)]
#[case::minimum_mtu(1152, 1352)]
fn segments_longer_than_own_mss_are_handed_over_whole(
    #[case] sender_mtu: usize,
    #[case] receiver_mtu: usize,
) {
    let now = Instant::now();
    let mut peer = stream(wide(sender_mtu), now);
    let mut sut = stream(wide(receiver_mtu), now);
    let data = payload(4000);
    assert!(peer.write(&data) == Ok(4000));
    for datagram in drain(peer.flush_at(now), now) {
        sut.input_at(now, &datagram).unwrap();
    }
    let mut received = [0; 4000];

    let n = sut.read(&mut received);

    check!(n == Ok(4000));
    check!(received == data[..]);
}

#[rstest]
#[case::empty(Segment::push(0, &[]))]
#[case::fragment(Segment::fragment(0, 1, b"x"))]
fn invalid_stream_data_does_not_consume_a_number(#[case] packet: Segment) {
    let now = Instant::now();
    let mut sut = stream(low_latency(), now);

    let result = sut.input_at(now, &packet.encode());

    assert!(let Err(InputError::InvalidFragment) = result);
    check!(sut.stats().pending_acks == 0);
    sut.input_at(now, &Segment::push(0, b"x").encode()).unwrap();
    check!(sut.readable_bytes() == 1);
}

proptest! {
    #[test]
    fn stream_delivery_is_independent_of_write_and_read_boundaries(
        writes in prop::collection::vec(prop::collection::vec(any::<u8>(), 0..=64), 1..=32),
        reads in prop::collection::vec(1usize..=90, 1..=32)
    ) {
        let now = Instant::now();
        let mut alice = stream(wide(50), now);
        let mut bob = stream(wide(50), now);
        let expected = writes.concat();
        for bytes in writes {
            prop_assert_eq!(alice.write(&bytes), Ok(bytes.len()));
        }
        for packet in drain(alice.flush_at(now), now) {
            bob.input_at(now, &packet).unwrap();
        }

        let mut pending = expected.as_slice();
        for size in reads.into_iter().cycle().take(expected.len()) {
            prop_assert_eq!(bob.readable_bytes(), pending.len());
            if pending.is_empty() {
                break;
            }
            let mut buffer = vec![0; size];
            let (prefix, rest) = pending.split_at(size.min(pending.len()));
            prop_assert_eq!(bob.read(&mut buffer), Ok(prefix.len()));
            prop_assert_eq!(&buffer[..prefix.len()], prefix);
            pending = rest;
        }
        prop_assert!(pending.is_empty());
        prop_assert_eq!(bob.read(&mut [0]), Err(WouldBlock));
    }
}
