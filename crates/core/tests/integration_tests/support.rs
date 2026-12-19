use std::time::Duration;

use assert2::assert;
use bytes::BytesMut;
use sparq_core::wire::{Command, ConversationId, Header, Segment};
use sparq_core::{
    CongestionControl, Error, FastResend, Flush, Latency, SequenceNumber, Session, Settings,
    Timestamp,
};

/// Low latency, flushes every 20 ms, no fast resend and no congestion
/// window.
pub(crate) fn low_latency() -> Settings {
    Settings {
        latency: Latency::Low,
        interval: Duration::from_millis(20),
        fast_resend: FastResend::Off,
        congestion_control: CongestionControl::Disabled,
    }
}

pub(crate) fn packet(receive_window: u16, headers: &[(Command, u32, u32)]) -> Vec<u8> {
    let mut bytes = BytesMut::new();
    for &(command, sequence_number, timestamp) in headers {
        Segment {
            header: Header {
                conversation_id: ConversationId::new(7),
                command,
                fragments_remaining: 0,
                receive_window,
                timestamp: Timestamp::from_millis(timestamp),
                sequence_number: SequenceNumber::from(sequence_number),
                next_expected_sequence_number: SequenceNumber::from(0),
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
    assert!(let Err(Error::NoMessage) = receiver.recv(&mut buffer));
    data
}
