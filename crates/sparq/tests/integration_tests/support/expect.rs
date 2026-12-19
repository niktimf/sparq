use assert2::assert;
use sparq::{MessageSession, ReceiveError};

#[track_caller]
pub(crate) fn expect_empty(peer: &mut MessageSession) {
    assert!(let Err(ReceiveError::NoMessage) = peer.recv_message(&mut []));
}

#[track_caller]
pub(crate) fn expect_message(peer: &mut MessageSession, expected: &[u8]) {
    let mut buffer = vec![0; expected.len()];
    let count = peer.recv_message(&mut buffer).unwrap();
    assert!(&buffer[..count] == expected);
}
