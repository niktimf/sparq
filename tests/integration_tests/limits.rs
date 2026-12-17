use assert2::{assert, check};
use rstest::rstest;
use sparq::{Error, Kcp, KCP_OVERHEAD};

use crate::support::delivery::one_packet;
use crate::support::fragments::payload;
use crate::support::limits::{sender, Constructor};
use crate::support::timers::stream;

// При MTU 256 в сегмент входит 232 байта данных (docs/kcp-comparison.md).
const MSS: usize = 232;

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

    assert!(let Err(Error::UserBufTooBig) = result);
    check!(sut.wait_snd() == 0);
    sut.update(0).unwrap();
    check!(out.is_empty());
}

#[test]
fn a_stream_accepts_only_the_prefix_when_the_rest_needs_128_segments() {
    let (mut sut, out) = stream(true);
    sut.send(b"A").unwrap();
    let data = payload(231 + 128 * MSS);

    let accepted = sut.send(&data).unwrap();
    sut.update(0).unwrap();

    check!(accepted == 231);
    check!(sut.wait_snd() == 1);
    let packet = one_packet(&out);
    check!(&packet[KCP_OVERHEAD..] == [b"A".as_slice(), &data[..231]].concat());
}
