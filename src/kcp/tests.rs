mod bugs;
mod support;

use assert2::{assert, check};
use rstest::rstest;

use crate::Kcp;
use support::{numbers, take_packets, Datagrams};

const FIRST: u32 = u32::MAX - 1;

#[rstest]
#[case::before_wrap(1, [FIRST, 0, 1])]
#[case::at_wrap(2, [FIRST, u32::MAX, 1])]
#[case::after_wrap(3, [FIRST, u32::MAX, 0])]
fn only_unacknowledged_segments_are_retransmitted_across_sequence_wrap(
    #[case] delivered: usize,
    #[case] expected: [u32; 3],
) {
    let mut sut = Kcp::new_stream(7, Datagrams::default());
    sut.set_mtu(256).unwrap();
    sut.set_nodelay(true, 20, 0, true);
    sut.snd_una = FIRST;
    sut.snd_nxt = FIRST;
    let mut peer = Kcp::new_stream(7, Datagrams::default());
    peer.rcv_nxt = FIRST;
    sut.send(&vec![0; 4 * sut.mss()]).unwrap();
    sut.update(0).unwrap();
    let packets = take_packets(&mut sut);
    assert!(numbers(&packets) == [FIRST, u32::MAX, 0, 1]);
    peer.input(&packets[delivered]).unwrap();
    peer.update(0).unwrap();
    let replies = take_packets(&mut peer);
    assert!(let [ack] = replies.as_slice());

    sut.input(ack).unwrap();
    sut.update(200).unwrap();

    let retries = take_packets(&mut sut);
    check!(sut.wait_snd() == 3);
    check!(numbers(&retries) == expected);
}
