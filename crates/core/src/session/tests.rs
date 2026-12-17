mod bugs;
mod support;

use assert2::{assert, check};
use rstest::rstest;

use crate::Session;
use support::{numbers, take_packets};

const FIRST: u32 = u32::MAX - 1;

#[rstest]
#[case::before_wrap(1, [FIRST, 0, 1])]
#[case::at_wrap(2, [FIRST, u32::MAX, 1])]
#[case::after_wrap(3, [FIRST, u32::MAX, 0])]
fn only_unacknowledged_segments_are_retransmitted_across_sequence_wrap(
    #[case] delivered: usize,
    #[case] expected: [u32; 3],
) {
    let mut sut = Session::new_stream(7);
    sut.set_mtu(256).unwrap();
    sut.set_nodelay(true, 20, 0, true);
    sut.snd_una = FIRST;
    sut.snd_nxt = FIRST;
    let mut peer = Session::new_stream(7);
    peer.rcv_nxt = FIRST;
    sut.send(&vec![0; 4 * sut.mss()]).unwrap();
    let packets = take_packets(sut.update(0).unwrap());
    assert!(numbers(&packets) == [FIRST, u32::MAX, 0, 1]);
    peer.input(&packets[delivered]).unwrap();
    let replies = take_packets(peer.update(0).unwrap());
    assert!(let [ack] = replies.as_slice());

    sut.input(ack).unwrap();
    let retries = take_packets(sut.update(200).unwrap());

    check!(sut.wait_snd() == 3);
    check!(numbers(&retries) == expected);
}
