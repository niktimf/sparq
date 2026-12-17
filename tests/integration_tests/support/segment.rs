use assert2::assert;
use bytes::Buf;
use proptest::collection::vec;
use proptest::prelude::{any, prop_oneof, Just, Strategy};

use super::Outbox;

// Команды и порядок полей заголовка KCP из ikcp.c.
pub(crate) const PUSH: u8 = 81;
pub(crate) const ACK: u8 = 82;
pub(crate) const WINDOW_ASK: u8 = 83;
pub(crate) const WINDOW_TELL: u8 = 84;

#[derive(Clone, Debug)]
pub(crate) struct Segment {
    pub(crate) conv: u32,
    pub(crate) cmd: u8,
    frg: u8,
    wnd: u16,
    ts: u32,
    sn: u32,
    pub(crate) una: u32,
    data: Vec<u8>,
}

impl Segment {
    pub(crate) fn window(wnd: u16, una: u32) -> Self {
        Self {
            conv: 7,
            cmd: WINDOW_TELL,
            frg: 0,
            wnd,
            ts: 0,
            sn: 0,
            una,
            data: Vec::new(),
        }
    }

    pub(crate) fn push(sn: u32, data: &[u8]) -> Self {
        Self {
            cmd: PUSH,
            sn,
            data: data.to_vec(),
            ..Self::window(1024, 0)
        }
    }

    pub(crate) fn ack(sn: u32, ts: u32) -> Self {
        Self {
            cmd: ACK,
            sn,
            ts,
            ..Self::window(1024, 0)
        }
    }

    pub(crate) fn encode(&self) -> Vec<u8> {
        let len = u32::try_from(self.data.len()).unwrap();
        [
            self.conv.to_le_bytes().as_slice(),
            &[self.cmd, self.frg],
            &self.wnd.to_le_bytes(),
            &self.ts.to_le_bytes(),
            &self.sn.to_le_bytes(),
            &self.una.to_le_bytes(),
            &len.to_le_bytes(),
            &self.data,
        ]
        .concat()
    }

    pub(crate) fn any_from_peer() -> impl Strategy<Value = Self> {
        let cmd = prop_oneof![
            4 => Just(PUSH),
            4 => Just(ACK),
            1 => Just(WINDOW_ASK),
            1 => Just(WINDOW_TELL),
            1 => any::<u8>(),
        ];
        let frg = prop_oneof![Just(0), Just(u8::MAX), any::<u8>()];
        let wnd = prop_oneof![Just(0), Just(u16::MAX), any::<u16>()];
        (
            cmd,
            frg,
            wnd,
            number(),
            number(),
            number(),
            vec(any::<u8>(), 0..=16),
        )
            .prop_map(|(cmd, frg, wnd, ts, sn, una, data)| Self {
                conv: 7,
                cmd,
                frg,
                wnd,
                ts,
                sn,
                una,
                data,
            })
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
    let conv = bytes.get_u32_le();
    let cmd = bytes.get_u8();
    assert!(conv == 7 && cmd == command);
    bytes.advance(7); // frg, wnd, ts
    let sn = bytes.get_u32_le();
    bytes.advance(4); // una
    let len = usize::try_from(bytes.get_u32_le()).unwrap();
    bytes.advance(len);
    Some(sn)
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

#[track_caller]
pub(crate) fn reject_then_receive(datagram: &[u8]) -> sparq::Error {
    let (mut sut, out) = super::session();
    sut.set_nodelay(true, 20, 0, true);
    sut.update(0).unwrap();
    let error = sut.input(datagram).unwrap_err();
    sut.update(20).unwrap();
    assert!(out.take().is_empty());
    super::delivery::expect_empty(&mut sut);

    sut.input(&Segment::push(0, b"good").encode()).unwrap();
    super::delivery::expect_message(&mut sut, b"good");
    super::delivery::expect_empty(&mut sut);
    error
}
