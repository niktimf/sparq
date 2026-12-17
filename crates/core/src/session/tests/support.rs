use crate::{wire::get_sn, Flush};

pub(super) fn take_packets(mut flush: Flush<'_>) -> Vec<Vec<u8>> {
    let mut packets = Vec::new();
    while let Some(packet) = flush.datagram() {
        packets.push(packet.to_vec());
        flush.advance().unwrap();
    }
    packets
}

// Each full-sized PUSH occupies a separate datagram.
pub(super) fn numbers(packets: &[Vec<u8>]) -> Vec<u32> {
    packets.iter().map(|packet| get_sn(packet)).collect()
}
