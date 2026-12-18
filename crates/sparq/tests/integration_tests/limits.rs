use assert2::{assert, check};
use rstest::rstest;
use sparq::{ConversationId, Error, Kcp, Latency, KCP_OVERHEAD};

use crate::support::expect::one_packet;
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
