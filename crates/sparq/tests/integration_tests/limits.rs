use assert2::{assert, check};
use bytes::BytesMut;
use rstest::rstest;
use sparq::{ConversationId, Error, Kcp, Latency, KCP_OVERHEAD};

use crate::support::expect::{expect_empty, expect_message, one_packet};
use crate::support::outbox::Outbox;
use crate::support::payload::payload;
use crate::support::sessions::{low_latency, stream, widen_windows};

// При MTU 256 в сегмент входит 232 байта данных (docs/kcp-comparison.md).
const MSS: usize = 232;

type Constructor = fn(ConversationId, Outbox) -> Kcp<Outbox>;

fn sender(new: Constructor) -> (Kcp<Outbox>, Outbox) {
    let output = Outbox::default();
    let mut sender = new(ConversationId::new(7), output.clone());
    sender.set_mtu(256).unwrap();
    widen_windows(&mut sender);
    sender.set_settings(low_latency());
    (sender, output)
}

#[rstest]
#[case::messages(Kcp::new)]
#[case::stream(Kcp::new_stream)]
fn a_single_write_can_fill_127_segments(#[case] new: Constructor) {
    let (mut sut, out) = sender(new);
    let data = payload(127 * MSS);

    let accepted = sut.send(&data).unwrap();
    sut.update(0).unwrap();

    let packets = out.take();
    let bytes: Vec<_> = packets
        .iter()
        .flat_map(|packet| &packet[KCP_OVERHEAD..])
        .copied()
        .collect();
    check!(accepted == data.len());
    check!(packets.len() == 127);
    check!(bytes == data);
}

#[rstest]
#[case::messages(Kcp::new)]
#[case::stream(Kcp::new_stream)]
fn a_write_requiring_128_segments_leaves_an_empty_queue_untouched(
    #[case] new: Constructor,
    #[values(127 * MSS + 1, 128 * MSS)] len: usize,
) {
    let (mut sut, out) = sender(new);

    let result = sut.send(&payload(len));

    assert!(let Err(Error::MessageTooLarge { len: rejected, limit }) = result);
    check!(rejected == len);
    check!(limit == 127 * MSS);
    check!(sut.pending_segments() == 0);
    sut.update(0).unwrap();
    check!(out.is_empty());
}

#[test]
fn a_stream_accepts_only_the_prefix_when_the_rest_needs_128_segments() {
    let (mut sut, out) = stream(Latency::Low);
    sut.send(b"A").unwrap();
    let data = payload(231 + 128 * MSS);

    let accepted = sut.send(&data).unwrap();
    sut.update(0).unwrap();

    check!(accepted == 231);
    check!(sut.pending_segments() == 1);
    let packet = one_packet(&out);
    check!(&packet[KCP_OVERHEAD..] == [b"A".as_slice(), &data[..231]].concat());
}

#[rstest]
#[case::empty(0)]
#[case::one_segment(MSS)]
#[case::split(MSS + 1)]
#[case::maximum(127 * MSS)]
fn a_message_consumes_the_entire_buffer_and_arrives_once(#[case] len: usize) {
    let (mut sut, out) = sender(Kcp::new);
    let (mut peer, _) = sender(Kcp::new);
    let data = payload(len);
    let mut buffer = BytesMut::from(data.as_slice());

    let accepted = sut.send_buffer(&mut buffer).unwrap();

    check!(accepted == len);
    check!(buffer.is_empty());
    sut.update(0).unwrap();
    for datagram in out.take() {
        peer.input(&datagram).unwrap();
    }
    expect_message(&mut peer, &data);
    expect_empty(&mut peer);
}

#[test]
fn a_stream_fills_the_last_segment_before_splitting_the_remaining_buffer() {
    let (mut sut, out) = stream(Latency::Low);
    sut.send(b"A").unwrap();
    let data = payload(2 * MSS);
    let mut buffer = BytesMut::from(data.as_slice());

    let accepted = sut.send_buffer(&mut buffer).unwrap();
    sut.update(0).unwrap();

    check!(accepted == data.len());
    check!(buffer.is_empty());
    let packets = out.take();
    assert!(let [first, second, third] = packets.as_slice());
    check!(&first[KCP_OVERHEAD..] == [b"A".as_slice(), &data[..231]].concat());
    check!(second[KCP_OVERHEAD..] == data[231..231 + MSS]);
    check!(third[KCP_OVERHEAD..] == data[231 + MSS..]);
}

#[track_caller]
fn expect_rejected_buffer(sut: &mut Kcp<Outbox>, buffer: &mut BytesMut, expected: &[u8]) {
    let result = sut.send_buffer(buffer);

    assert!(let Err(Error::MessageTooLarge { len, limit }) = result);
    check!(len == expected.len());
    check!(limit == 127 * MSS);
    check!(&buffer[..] == expected);
    check!(sut.pending_segments() == 1);
}

#[test]
fn an_oversized_message_leaves_the_buffer_and_previous_message_intact() {
    let (mut sut, out) = sender(Kcp::new);
    sut.send(b"A").unwrap();
    let data = payload(127 * MSS + 1);
    let mut buffer = BytesMut::from(data.as_slice());

    expect_rejected_buffer(&mut sut, &mut buffer, &data);

    sut.update(0).unwrap();
    check!(&one_packet(&out)[KCP_OVERHEAD..] == b"A");
}

#[test]
fn retrying_an_oversized_stream_suffix_keeps_the_buffer_and_queued_prefix() {
    let (mut sut, out) = stream(Latency::Low);
    sut.send(b"A").unwrap();
    let data = payload(231 + 127 * MSS + 1);
    let mut buffer = BytesMut::from(data.as_slice());

    let accepted = sut.send_buffer(&mut buffer).unwrap();
    assert!(accepted == 231);
    assert!(buffer[..] == data[231..]);
    expect_rejected_buffer(&mut sut, &mut buffer, &data[231..]);

    sut.update(0).unwrap();
    check!(&one_packet(&out)[KCP_OVERHEAD..] == [b"A".as_slice(), &data[..231]].concat());
}
