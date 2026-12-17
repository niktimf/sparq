use assert2::assert;
use sparq::{Error, Kcp};

use super::Outbox;

#[track_caller]
pub(crate) fn one_packet(output: &Outbox) -> Vec<u8> {
    let packets = output.take();
    let [packet] = <[_; 1]>::try_from(packets).unwrap();
    packet
}

#[track_caller]
pub(crate) fn expect_empty(peer: &mut Kcp<Outbox>) {
    assert!(let Err(Error::RecvQueueEmpty) = peer.recv(&mut []));
}

#[track_caller]
pub(crate) fn expect_message(peer: &mut Kcp<Outbox>, expected: &[u8]) {
    let mut buffer = vec![0; expected.len()];
    let count = peer.recv(&mut buffer).unwrap();
    assert!(&buffer[..count] == expected);
}

pub(crate) fn retry(alice: &mut Kcp<Outbox>, to_bob: &Outbox, mut now: u32) -> u32 {
    for _ in 0..100 {
        now = now.wrapping_add(alice.check(now));
        alice.update(now).unwrap();
        if !to_bob.is_empty() {
            return now;
        }
    }
    panic!("{now} ms: Alice -> Bob expected a retransmission");
}

pub(crate) enum Mode {
    Default,
    Normal,
    Fast,
}

pub(crate) fn configure(alice: &mut Kcp<Outbox>, bob: &mut Kcp<Outbox>, mode: Mode) {
    for peer in [&mut *alice, &mut *bob] {
        peer.set_wndsize(128, 128);
        match mode {
            Mode::Default => peer.set_nodelay(false, 10, 0, false),
            Mode::Normal => peer.set_nodelay(false, 10, 0, true),
            Mode::Fast => peer.set_nodelay(true, 10, 2, true),
        }
    }
    if let Mode::Fast = mode {
        alice.set_rx_minrto(10);
        bob.set_fast_resend(1);
    }
}

const COUNT: usize = 1_000;

pub(crate) fn messages(prefix: &[u8; 4]) -> Vec<Vec<u8>> {
    (0u32..)
        .take(COUNT)
        .map(|index| [*prefix, index.to_le_bytes()].concat())
        .collect()
}

pub(crate) struct Link {
    direction: &'static str,
    output: Outbox,
    pub(crate) transmitted: usize,
    pub(crate) received: Vec<Vec<u8>>,
}

impl Link {
    pub(crate) fn new(direction: &'static str, output: Outbox) -> Self {
        Self {
            direction,
            output,
            transmitted: 0,
            received: Vec::new(),
        }
    }

    pub(crate) fn deliver(&mut self, receiver: &mut Kcp<Outbox>, now: u32, lose_every: usize) {
        for packet in self.output.take() {
            self.transmitted += 1;
            if !self.transmitted.is_multiple_of(lose_every) {
                receiver.input(&packet).unwrap_or_else(|error| {
                    panic!("{now} ms: {} rejected packet: {error}", self.direction)
                });
            }
        }
        let mut buffer = [0; 8];
        for _ in self.received.len()..=COUNT {
            match receiver.recv(&mut buffer) {
                Ok(n) => self.received.push(buffer[..n].to_vec()),
                Err(Error::RecvQueueEmpty) => return,
                Err(error) => panic!("{now} ms: {} expected message: {error}", self.direction),
            }
        }
        panic!(
            "{now} ms: {} received more than {COUNT} messages",
            self.direction
        );
    }
}
