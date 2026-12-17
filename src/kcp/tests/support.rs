use std::io::{self, Write};

use crate::{get_sn, Kcp};

#[derive(Default)]
pub(super) struct Datagrams(Vec<Vec<u8>>);

impl Write for Datagrams {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        self.0.push(data.to_vec());
        Ok(data.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub(super) fn take_packets(peer: &mut Kcp<Datagrams>) -> Vec<Vec<u8>> {
    let Datagrams(packets) = &mut peer.output.0;
    std::mem::take(packets)
}

// Each full-sized PUSH occupies a separate datagram.
pub(super) fn numbers(packets: &[Vec<u8>]) -> Vec<u32> {
    packets.iter().map(|packet| get_sn(packet)).collect()
}
