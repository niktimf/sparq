use assert2::assert;
use sparq::{Error, Kcp};

use super::outbox::Outbox;

#[track_caller]
pub(crate) fn one_packet(output: &Outbox) -> Vec<u8> {
    let packets = output.take();
    let [packet] = <[_; 1]>::try_from(packets).unwrap();
    packet
}

#[track_caller]
pub(crate) fn expect_empty(peer: &mut Kcp<Outbox>) {
    assert!(let Err(Error::RecvQueueEmpty) = peer.recv(&mut []));
}

#[track_caller]
pub(crate) fn expect_message(peer: &mut Kcp<Outbox>, expected: &[u8]) {
    let mut buffer = vec![0; expected.len()];
    let count = peer.recv(&mut buffer).unwrap();
    assert!(&buffer[..count] == expected);
}
