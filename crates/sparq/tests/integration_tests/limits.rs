use std::time::Instant;

use assert2::{assert, check};
use bytes::BytesMut;
use rstest::rstest;
use sparq::{SendError, Settings, WouldBlock};

use crate::support::payload::payload;
use crate::support::segment::{numbers, Segment, PUSH};
use crate::support::sessions::{drain, one, session, small, stream, window};

const MSS: usize = 26;

#[rstest]
#[case::below_old_limit(126, 23348)]
#[case::old_limit(127, 23322)]
#[case::beyond_old_limit(128, 23296)]
#[case::full_capacity(1024, 0)]
fn one_stream_write_accepts_every_available_segment(#[case] count: usize, #[case] free: usize) {
    let now = Instant::now();
    let mut sut = stream(small(1024), now);
    let bytes = payload(count * MSS);

    let result = sut.write(&bytes);

    check!(result == Ok(bytes.len()));
    check!(sut.write_capacity() == free);
    check!(sut.stats().queued.segments == count);
}

#[test]
fn selective_ack_releases_data_space_but_the_sequence_gap_still_blocks_sending() {
    let now = Instant::now();
    let send_window = window(2);
    let mut sut = stream(
        Settings {
            send_window,
            ..small(2)
        },
        now,
    );
    assert!(sut.write(&[1; 51]) == Ok(51));
    assert!(sut.write_capacity() == 1);
    let sent = drain(sut.flush_at(now), now);
    assert!(numbers(&sent, PUSH) == [0, 1]);
    assert!(sut.write_capacity() == 0);

    sut.input_at(now, &Segment::ack(1, 0).encode()).unwrap();

    check!(sut.write_capacity() == 26);
    check!(sut.stats().flight_size == 2);
    check!(sut.stats().in_flight.segments == 1);
    check!(sut.stats().in_flight.bytes == 26);
    assert!(sut.write(&[3; 27]) == Ok(26));
    assert!(sut.flush_at(now).datagram().is_none());
    sut.input_at(now, &Segment::ack(0, 0).encode()).unwrap();
    check!(numbers(&drain(sut.flush_at(now), now), PUSH) == [2]);
}

#[test]
fn a_blocked_stream_keeps_the_suffix_for_retry_after_an_ack() {
    let now = Instant::now();
    let mut sut = stream(small(2), now);
    let mut peer = stream(small(2), now);
    let data = payload(68);
    let mut buffer = BytesMut::from(&data[1..]);
    sut.write(&data[..1]).unwrap();

    assert!(sut.write_buffer(&mut buffer) == Ok(51));
    assert!(&buffer[..] == &data[52..]);
    assert!(sut.write_buffer(&mut buffer) == Err(WouldBlock));
    assert!(&buffer[..] == &data[52..]);
    for packet in drain(sut.flush_at(now), now) {
        peer.input_at(now, &packet).unwrap();
    }
    sut.input_at(now, &one(peer.flush_acks_at(now), now))
        .unwrap();
    assert!(sut.write_buffer(&mut buffer) == Ok(16));
    check!(buffer.is_empty());
    peer.input_at(now, &one(sut.flush_at(now), now)).unwrap();
    let mut received = [0; 68];
    check!(peer.read(&mut received) == Ok(68));
    check!(received == data[..]);
}

#[test]
fn empty_slices_succeed_even_when_the_stream_would_block() {
    let now = Instant::now();
    let mut sut = stream(small(1), now);
    sut.write(&[0; MSS]).unwrap();

    check!(sut.write(&[]) == Ok(0));
    check!(sut.write_buffer(&mut BytesMut::new()) == Ok(0));
    check!(sut.read(&mut []) == Ok(0));
    check!(sut.write(b"x") == Err(WouldBlock));
    check!(sut.read(&mut [0]) == Err(WouldBlock));
}

#[rstest]
#[case::capacity(2, 2 * MSS + 1)]
#[case::first_byte_over_limit(1024, 127 * MSS + 1)]
#[case::full_128_segments(1024, 128 * MSS)]
fn oversized_messages_leave_the_buffer_and_previous_message_intact(
    #[case] capacity: u16,
    #[case] len: usize,
) {
    let now = Instant::now();
    let mut sut = session(small(capacity), now);
    sut.send_message(b"previous").unwrap();
    let data = payload(len);
    let mut buffer = BytesMut::from(data.as_slice());

    let result = sut.send_message_buffer(&mut buffer);

    check!(let Err(SendError::MessageTooLarge {..}) = result);
    check!(buffer[..] == data[..]);
    check!(sut.stats().queued.segments == 1);
    let packet = one(sut.flush_at(now), now);
    check!(&packet[24..] == b"previous");
}

#[test]
fn an_empty_message_blocks_a_two_fragment_message_until_acknowledged() {
    let now = Instant::now();
    let mut sut = session(small(2), now);
    let mut peer = session(small(2), now);
    let data = payload(2 * MSS);
    let mut buffer = BytesMut::from(data.as_slice());
    sut.send_message(&[]).unwrap();

    assert!(let Err(SendError::WouldBlock) = sut.send_message_buffer(&mut buffer));
    check!(buffer[..] == data[..]);
    check!(let Err(SendError::WouldBlock) = sut.send_message(&data));
    peer.input_at(now, &one(sut.flush_at(now), now)).unwrap();
    assert!(peer.recv_message(&mut []).unwrap() == 0);
    sut.input_at(now, &one(peer.flush_at(now), now)).unwrap();

    sut.send_message_buffer(&mut buffer).unwrap();
    check!(buffer.is_empty());
    for packet in drain(sut.flush_at(now), now) {
        peer.input_at(now, &packet).unwrap();
    }
    check!(*peer.recv_message_owned().unwrap() == data[..]);
}
