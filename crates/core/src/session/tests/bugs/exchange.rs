use crate::{Error, Flush, Session};
use assert2::assert;

pub(super) fn transfer(mut flush: Flush<'_>, receiver: &mut Session) {
    while let Some(packet) = flush.datagram() {
        receiver.input(packet).unwrap();
        flush.advance().unwrap();
    }
}

pub(super) fn read_all(receiver: &mut Session, expected: usize) -> Vec<u8> {
    let mut buffer = vec![0; receiver.mss()];
    let data = (0..expected)
        .flat_map(|_| {
            let count = receiver.recv(&mut buffer).unwrap();
            buffer[..count].to_vec()
        })
        .collect();
    assert!(let Err(Error::RecvQueueEmpty) = receiver.recv(&mut buffer));
    data
}
