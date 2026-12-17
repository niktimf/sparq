use super::super::support::{take_packets, Datagrams};
use crate::{Error, Kcp};

pub(super) fn transfer(sender: &mut Kcp<Datagrams>, receiver: &mut Kcp<Datagrams>) {
    for packet in take_packets(sender) {
        receiver.input(&packet).unwrap();
    }
}

pub(super) fn read_all(receiver: &mut Kcp<Datagrams>) -> Vec<u8> {
    let mut data = Vec::new();
    let mut buffer = vec![0; receiver.mss()];
    loop {
        match receiver.recv(&mut buffer) {
            Ok(count) => data.extend_from_slice(&buffer[..count]),
            Err(Error::RecvQueueEmpty) => return data,
            Err(error) => panic!("unexpected read error: {error}"),
        }
    }
}
