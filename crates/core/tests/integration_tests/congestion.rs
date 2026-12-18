use assert2::assert;
use rstest::rstest;
use sparq_core::wire::KCP_OVERHEAD;
use sparq_core::{ConversationId, Session};

use crate::support::drain;

fn send_and_ack(sender: &mut Session, peer: &mut Session, messages: &[u8]) {
    for &byte in messages {
        sender.send(&[byte]).unwrap();
    }
    let packets = drain(sender.flush().unwrap());
    assert!(let [data] = packets.as_slice());
    peer.input(data).unwrap();
    let replies = drain(peer.flush().unwrap());
    assert!(let [acks] = replies.as_slice());
    assert!(acks.len() == messages.len() * KCP_OVERHEAD);
    sender.input(acks).unwrap();
}

#[rstest]
#[case::below(65_535)]
#[case::first_square_over_u32(65_536)]
#[case::above(65_537)]
fn combined_acks_grow_the_window_beyond_two_segments_at_large_mss(#[case] mss: usize) {
    let mut sut = Session::new(ConversationId::new(7));
    let mut peer = Session::new(ConversationId::new(7));
    sut.set_mtu(mss + KCP_OVERHEAD).unwrap();
    assert!(drain(sut.update(0).unwrap()).is_empty());
    assert!(drain(peer.update(0).unwrap()).is_empty());
    send_and_ack(&mut sut, &mut peer, b"A");
    send_and_ack(&mut sut, &mut peer, b"BC");
    send_and_ack(&mut sut, &mut peer, b"DE");

    send_and_ack(&mut sut, &mut peer, b"FGH");

    assert!(sut.pending_segments() == 0);
}
