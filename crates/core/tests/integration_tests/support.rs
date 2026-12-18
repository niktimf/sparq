use assert2::assert;
use bytes::BytesMut;
use sparq_core::wire::{Command, Header, Segment};
use sparq_core::{Error, Flush, Session};

pub(crate) fn packet(wnd: u16, headers: &[(Command, u32, u32)]) -> Vec<u8> {
    let mut bytes = BytesMut::new();
    for &(cmd, sn, ts) in headers {
        Segment {
            header: Header {
                conv: 7,
                cmd,
                frg: 0,
                wnd,
                ts,
                sn,
                una: 0,
            },
            payload: &[],
        }
        .encode(&mut bytes)
        .unwrap();
    }
    bytes.to_vec()
}

pub(crate) fn drain(mut flush: Flush<'_>) -> Vec<Vec<u8>> {
    let mut packets = Vec::new();
    while let Some(bytes) = flush.datagram() {
        packets.push(bytes.to_vec());
        flush.advance().unwrap();
    }
    packets
}

pub(crate) fn transfer(mut flush: Flush<'_>, receiver: &mut Session) {
    while let Some(packet) = flush.datagram() {
        receiver.input(packet).unwrap();
        flush.advance().unwrap();
    }
}

pub(crate) fn read_all(receiver: &mut Session, expected: usize) -> Vec<u8> {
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
