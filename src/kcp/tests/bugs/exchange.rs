use super::super::support::{take_packets, Datagrams};
use crate::{Error, Kcp};
use assert2::assert;

pub(super) fn transfer(sender: &mut Kcp<Datagrams>, receiver: &mut Kcp<Datagrams>) {
    for packet in take_packets(sender) {
        receiver.input(&packet).unwrap();
    }
}

pub(super) fn read_all(receiver: &mut Kcp<Datagrams>, expected: usize) -> Vec<u8> {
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
