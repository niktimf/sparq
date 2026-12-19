use assert2::{assert, check};
use rstest::rstest;
use std::num::{NonZeroU16, NonZeroU32};
use std::time::Instant;

use sparq::{AckPolicy, FastResend, Latency, MessageSession, ReceiveError, Settings};

use crate::support::expect::{expect_empty, expect_message};

use crate::support::sessions::{drain, low_latency, ms, one, session};

const COUNT: usize = 1_000;

enum Mode {
    Default,
    Normal,
    Fast,
}

struct Link {
    direction: &'static str,
    transmitted: usize,
    received: Vec<Vec<u8>>,
}

impl Link {
    fn new(direction: &'static str) -> Self {
        Self {
            direction,
            transmitted: 0,
            received: Vec::new(),
        }
    }

    fn deliver(
        &mut self,
        packets: Vec<Vec<u8>>,
        receiver: &mut MessageSession,
        now: Instant,
        lose_every: usize,
    ) {
        for packet in packets {
            self.transmitted += 1;
            if !self.transmitted.is_multiple_of(lose_every) {
                receiver.input_at(now, &packet).unwrap_or_else(|error| {
                    panic!("{now:?} {} rejected packet: {error}", self.direction)
                });
            }
        }
        let mut buffer = [0; 8];
        for _ in self.received.len()..=COUNT {
            match receiver.recv_message(&mut buffer) {
                Ok(n) => self.received.push(buffer[..n].to_vec()),
                Err(ReceiveError::NoMessage) => return,
                Err(error) => panic!("{now:?} {} expected message: {error}", self.direction),
            }
        }
        panic!(
            "{now:?} {} received more than {COUNT} messages",
            self.direction
        );
    }
}

fn pending(peer: &MessageSession) -> usize {
    let stats = peer.stats();
    stats.queued.segments + stats.in_flight.segments
}

fn settings(mode: &Mode) -> Settings {
    const WINDOW: NonZeroU16 = NonZeroU16::new(128).unwrap();
    const THRESHOLD: NonZeroU32 = NonZeroU32::new(2).unwrap();
    let interval = ms(10);
    let base = match mode {
        Mode::Default => Settings::default(),
        Mode::Normal => Settings {
            latency: Latency::Normal,
            ..low_latency()
        },
        Mode::Fast => Settings {
            fast_resend: FastResend::After {
                threshold: THRESHOLD,
                policy: AckPolicy::BySendTime,
            },
            minimum_timeout: Some(interval),
            ..low_latency()
        },
    };
    Settings {
        interval,
        send_window: WINDOW,
        ..base
    }
}

fn messages(prefix: &[u8; 4]) -> Vec<Vec<u8>> {
    (0u32..)
        .take(COUNT)
        .map(|index| [*prefix, index.to_le_bytes()].concat())
        .collect()
}

#[test]
fn only_bob_receives_ping_and_only_alice_receives_pong() {
    let now = Instant::now();
    let mut alice = session(Settings::default(), now);
    let mut bob = session(Settings::default(), now);
    alice.send_message(b"ping").unwrap();
    let request = one(alice.flush_at(now), now);
    expect_empty(&mut alice);
    expect_empty(&mut bob);
    assert!(pending(&alice) == 1);

    bob.input_at(now, &request).unwrap();
    expect_message(&mut bob, b"ping");
    expect_empty(&mut bob);
    expect_empty(&mut alice);

    bob.send_message(b"pong").unwrap();
    let reply = one(bob.flush_at(now), now);
    assert!(pending(&bob) == 1);
    alice.input_at(now, &reply).unwrap();
    expect_message(&mut alice, b"pong");
    bob.input_at(now, &one(alice.flush_at(now), now)).unwrap();
    check!(pending(&alice) == 0);
    check!(pending(&bob) == 0);
    expect_empty(&mut alice);
    expect_empty(&mut bob);
}

#[rstest]
#[case::zero(0)]
#[case::signed_boundary((1 << 31) - 100)]
#[case::clock_wrap(u32::MAX - 99)]
fn losing_the_request_and_then_its_ack_still_delivers_one_copy(#[case] start: u32) {
    let origin = Instant::now();
    let mut alice = session(low_latency(), origin);
    let mut bob = session(low_latency(), origin);
    let now = origin + ms(start.into());
    alice.send_message(b"ping").unwrap();
    drop(one(alice.flush_at(now), now));
    expect_empty(&mut bob);

    let now = now + ms(200);
    bob.input_at(now, &one(alice.update_at(now), now)).unwrap();
    expect_message(&mut bob, b"ping");
    drop(one(bob.flush_at(now), now));
    check!(pending(&alice) == 1);

    let now = now + ms(300);
    bob.input_at(now, &one(alice.update_at(now), now)).unwrap();
    expect_empty(&mut bob);
    alice.input_at(now, &one(bob.flush_at(now), now)).unwrap();
    check!(pending(&alice) == 0);
    check!(pending(&bob) == 0);
    check!(alice.update_at(now + ms(2000)).datagram().is_none());
    expect_empty(&mut alice);
}

#[test]
fn a_duplicated_second_packet_waits_for_the_first_and_is_delivered_once() {
    let now = Instant::now();
    let mut alice = session(low_latency(), now);
    let mut bob = session(low_latency(), now);
    alice.send_message(b"first").unwrap();
    let first = one(alice.flush_at(now), now);
    alice.send_message(b"second").unwrap();
    let second = one(alice.flush_at(now), now);

    bob.input_at(now, &second).unwrap();
    bob.input_at(now, &second).unwrap();
    expect_empty(&mut bob);
    bob.input_at(now, &first).unwrap();

    expect_message(&mut bob, b"first");
    expect_message(&mut bob, b"second");
    expect_empty(&mut bob);
    alice.send_message(b"third").unwrap();
    bob.input_at(now, &one(alice.flush_at(now), now)).unwrap();
    expect_message(&mut bob, b"third");
    expect_empty(&mut bob);
    alice.input_at(now, &one(bob.flush_at(now), now)).unwrap();
    check!(pending(&alice) == 0);
}

#[rstest]
#[case::default(Mode::Default, 20)]
#[case::normal(Mode::Normal, 20)]
#[case::fast(Mode::Fast, 20)]
#[case::heavy_loss_default(Mode::Default, 4)]
#[case::heavy_loss_normal(Mode::Normal, 4)]
#[case::heavy_loss_fast(Mode::Fast, 4)]
fn both_peers_receive_a_thousand_messages_in_order_despite_loss(
    #[case] mode: Mode,
    #[case] lose_every: usize,
) {
    let origin = Instant::now();
    let mut alice = session(settings(&mode), origin);
    let mut bob = session(settings(&mode), origin);
    let requests = messages(b"ping");
    let replies = messages(b"pong");
    let mut forward = Link::new("Alice -> Bob");
    let mut backward = Link::new("Bob -> Alice");

    for request in &requests {
        alice.send_message(request).unwrap();
    }
    for tick in (0..120_000).step_by(10) {
        let now = origin + ms(tick);
        let to_bob = drain(alice.update_at(now), now);
        let to_alice = drain(bob.update_at(now), now);
        let before = forward.received.len();
        forward.deliver(to_bob, &mut bob, now, lose_every);
        backward.deliver(to_alice, &mut alice, now, lose_every);
        for reply in &replies[before..forward.received.len()] {
            bob.send_message(reply).unwrap();
        }
        if pending(&alice) == 0 && pending(&bob) == 0 {
            break;
        }
    }

    check!(forward.received == requests);
    check!(backward.received == replies);
    check!(forward.transmitted >= lose_every);
    check!(backward.transmitted >= lose_every);
    check!(pending(&alice) == 0);
    check!(pending(&bob) == 0);
    expect_empty(&mut alice);
    expect_empty(&mut bob);
}
