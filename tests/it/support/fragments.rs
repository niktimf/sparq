use super::Outbox;
use assert2::{assert, check};
use sparq::{Error, Kcp};

pub(crate) fn payload(len: usize) -> Vec<u8> {
    (0..=u8::MAX).cycle().take(len).collect()
}

#[track_caller]
pub(crate) fn read_after_short_buffer(receiver: &mut Kcp<Outbox>, expected: &[u8]) {
    let mut buf = vec![0; expected.len()];
    let short = &mut buf[..expected.len() - 1];

    assert!(receiver.peeksize().unwrap() == expected.len());
    assert!(let Err(Error::UserBufTooSmall) = receiver.recv(short));
    assert!(receiver.peeksize().unwrap() == expected.len());

    let received = receiver.recv(&mut buf).unwrap();
    check!(received == expected.len());
    check!(buf == expected);
}
