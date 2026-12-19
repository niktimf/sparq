use assert2::assert;
use bytes::Buf;
use proptest::collection::vec;
use proptest::prelude::{any, prop_oneof, Just, Strategy};

use super::outbox::Outbox;

// Команды и порядок полей заголовка KCP из ikcp.c.
pub(crate) const PUSH: u8 = 81;
pub(crate) const ACK: u8 = 82;
pub(crate) const WINDOW_ASK: u8 = 83;
pub(crate) const WINDOW_TELL: u8 = 84;

#[derive(Clone, Debug)]
pub(crate) struct Segment {
    pub(crate) conversation_id: u32,
    pub(crate) command: u8,
    fragments_remaining: u8,
    receive_window: u16,
    timestamp: u32,
    sequence_number: u32,
    pub(crate) next_expected_sequence_number: u32,
    data: Vec<u8>,
}

impl Segment {
    pub(crate) fn window(receive_window: u16, next_expected_sequence_number: u32) -> Self {
        Self {
            conversation_id: 7,
            command: WINDOW_TELL,
            fragments_remaining: 0,
            receive_window,
            timestamp: 0,
            sequence_number: 0,
            next_expected_sequence_number,
            data: Vec::new(),
        }
    }

    pub(crate) fn push(sequence_number: u32, data: &[u8]) -> Self {
        Self {
            command: PUSH,
            sequence_number,
            data: data.to_vec(),
            ..Self::window(1024, 0)
        }
    }

    pub(crate) fn fragment(sequence_number: u32, fragments_remaining: u8, data: &[u8]) -> Self {
        Self {
            fragments_remaining,
            ..Self::push(sequence_number, data)
        }
    }

    pub(crate) fn ack(sequence_number: u32, timestamp: u32) -> Self {
        Self {
            command: ACK,
            sequence_number,
            timestamp,
            ..Self::window(1024, 0)
        }
    }

    pub(crate) fn encode(&self) -> Vec<u8> {
        let len = u32::try_from(self.data.len()).unwrap();
        [
            self.conversation_id.to_le_bytes().as_slice(),
            &[self.command, self.fragments_remaining],
            &self.receive_window.to_le_bytes(),
            &self.timestamp.to_le_bytes(),
            &self.sequence_number.to_le_bytes(),
            &self.next_expected_sequence_number.to_le_bytes(),
            &len.to_le_bytes(),
            &self.data,
        ]
        .concat()
    }

    pub(crate) fn any_from_peer() -> impl Strategy<Value = Self> {
        let command = prop_oneof![
            4 => Just(PUSH),
            4 => Just(ACK),
            1 => Just(WINDOW_ASK),
            1 => Just(WINDOW_TELL),
            1 => any::<u8>(),
        ];
        let fragments_remaining = prop_oneof![Just(0), Just(u8::MAX), any::<u8>()];
        let receive_window = prop_oneof![Just(0), Just(u16::MAX), any::<u16>()];
        (
            command,
            fragments_remaining,
            receive_window,
            number(),
            number(),
            number(),
            vec(any::<u8>(), 0..=16),
        )
            .prop_map(
                |(
                    command,
                    fragments_remaining,
                    receive_window,
                    timestamp,
                    sequence_number,
                    next_expected_sequence_number,
                    data,
                )| Self {
                    conversation_id: 7,
                    command,
                    fragments_remaining,
                    receive_window,
                    timestamp,
                    sequence_number,
                    next_expected_sequence_number,
                    data,
                },
            )
    }
}

pub(crate) fn number() -> impl Strategy<Value = u32> {
    let boundaries = || prop_oneof![Just(0u32), Just(1 << 31), Just(u32::MAX)];
    let nearby =
        (boundaries(), -2048..=2048).prop_map(|(base, offset)| base.wrapping_add_signed(offset));
    prop_oneof![any::<u32>(), boundaries(), nearby]
}

fn next_number(bytes: &mut &[u8], command: u8) -> Option<u32> {
    if bytes.is_empty() {
        return None;
    }
    let conversation_id = bytes.get_u32_le();
    let found = bytes.get_u8();
    assert!(conversation_id == 7 && found == command);
    // fragments_remaining, receive_window, timestamp
    bytes.advance(7);
    let sequence_number = bytes.get_u32_le();
    // next_expected_sequence_number
    bytes.advance(4);
    let len = usize::try_from(bytes.get_u32_le()).unwrap();
    bytes.advance(len);
    Some(sequence_number)
}

// В одной датаграмме может быть несколько сегментов.
pub(crate) fn numbers(out: &Outbox, command: u8) -> Vec<u32> {
    let packets = out.take();
    packets
        .iter()
        .flat_map(|packet| {
            let mut bytes = packet.as_slice();
            std::iter::from_fn(move || next_number(&mut bytes, command))
        })
        .collect()
}
