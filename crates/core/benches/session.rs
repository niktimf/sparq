//! cargo bench --locked -p sparq-core --features fastack-conserve --bench session

use std::hint::black_box;
use std::num::{NonZeroU16, NonZeroU32};
use std::time::{Duration, Instant};

use proptest::prelude::RngExt;
use proptest::test_runner::{RngAlgorithm, TestRng};
use sparq_core::wire::{get_sn, Command, Header, KCP_OVERHEAD};
use sparq_core::{
    CongestionControl, ConversationId, FastResend, Flush, Latency, Session, Settings,
};

// Glimmer HTTP carrier limits minus nonce, tag and counter.
const LINK_OVERHEAD: usize = 48;
const UP_MTU: usize = 1200 - LINK_OVERHEAD;
const DOWN_MTU: usize = 1400 - LINK_OVERHEAD;
const MSS: usize = UP_MTU - KCP_OVERHEAD;
const WINDOW: u16 = 1024;
const INTERVAL_MS: u32 = 20;
const WRITE: usize = 16 * 1024;
const SHORT: usize = 64;
const ID: ConversationId = ConversationId::new(1);

enum LastPacket {
    Original,
    Retransmission,
}

fn main() {
    let mut rng = TestRng::from_seed(RngAlgorithm::ChaCha, &[42; 32]);
    let mut data = vec![0; usize::from(WINDOW) * MSS];
    rng.fill(data.as_mut_slice());
    let ordered: Vec<_> = (0..WINDOW).collect();
    let mut delayed = ordered.clone();
    delayed.rotate_left(1);
    let mut shuffled = ordered.clone();
    shuffled.sort_by_cached_key(|_| rng.random::<u64>());
    let mut reversed = ordered.clone();
    reversed.reverse();

    for (name, order, write) in [
        ("stream/ordered", &ordered, WRITE),
        ("stream/first-last", &delayed, WRITE),
        ("stream/reversed", &reversed, WRITE),
        ("stream/shuffled", &shuffled, WRITE),
        ("stream/ordered-64B", &ordered, SHORT),
    ] {
        report(name, || stream(&data, order, write, LastPacket::Original));
    }
    report("stream/lost-first", || {
        stream(&data, &delayed, WRITE, LastPacket::Retransmission)
    });
    report("message/64B", || {
        short_round_trip(&data, Session::new, SHORT)
    });
    report("stream/2x64B", || {
        short_round_trip(&data, Session::new_stream, 2 * SHORT)
    });

    // Keep sequence zero outstanding so cumulative ACKs cannot clear the flight.
    for (name, order, missing) in [
        ("gap", &ordered, &[0][..]),
        ("missing-first-two", &ordered, &[0, 1]),
        ("two-gaps", &ordered, &[0, WINDOW / 2]),
        ("shuffled", &shuffled, &[0]),
    ] {
        let acks: Vec<_> = order
            .iter()
            .copied()
            .filter(|sn| !missing.contains(sn))
            .map(|sn| control(Command::Ack, sn))
            .collect();
        for resend in [
            FastResend::Off,
            FastResend::After(NonZeroU32::new(2).unwrap()),
        ] {
            report(&format!("ack/{name}/{resend:?}"), || {
                ack(&data, &acks, resend, missing)
            });
        }
    }
}

fn report(name: &str, run: impl Fn() -> Duration) {
    const WARMUP: usize = 10;
    const SAMPLES: usize = 51;
    for _ in 0..WARMUP {
        black_box(run());
    }
    let mut samples = std::array::from_fn::<_, SAMPLES, _>(|_| run());
    samples.sort_unstable();
    let median = samples[SAMPLES / 2].as_secs_f64() * 1e6;
    println!("{name:30} {median:9.3} us (median of {SAMPLES})");
}

fn control(command: Command, sn: u16) -> [u8; KCP_OVERHEAD] {
    let sequence_number = u32::from(sn).into();
    Header {
        conversation_id: ID,
        command,
        fragments_remaining: 0,
        receive_window: WINDOW,
        timestamp: Default::default(),
        sequence_number,
        next_expected_sequence_number: Default::default(),
    }
    .encode(0)
    .unwrap()
}

fn endpoint(mut session: Session, mtu: usize) -> Session {
    session.set_mtu(mtu).unwrap();
    session.set_send_window(NonZeroU16::new(WINDOW).unwrap());
    session.set_receive_window(WINDOW);
    session.set_settings(Settings {
        latency: Latency::Low,
        interval: Duration::from_millis(u64::from(INTERVAL_MS)),
        fast_resend: FastResend::Off,
        congestion_control: CongestionControl::Disabled,
    });
    // Otherwise the first flight is limited to the initial peer window of 128.
    session.input(&control(Command::Wins, 0)).unwrap();
    session
}

fn deliver(mut flush: Flush<'_>, peer: &mut Session) {
    while let Some(packet) = flush.datagram() {
        peer.input(packet).unwrap();
        flush.advance().unwrap();
    }
}

fn stream(data: &[u8], order: &[u16], write: usize, last_packet: LastPacket) -> Duration {
    let mut sender = endpoint(Session::new_stream(ID), UP_MTU);
    let mut receiver = endpoint(Session::new_stream(ID), DOWN_MTU);
    let mut packets = vec![[0; UP_MTU]; order.len()];
    let mut received = vec![0; data.len()];
    let (last, prefix) = order.split_last().unwrap();

    let start = Instant::now();
    for chunk in data.chunks(write) {
        assert_eq!(sender.send(chunk).unwrap(), chunk.len());
    }
    {
        let mut flush = sender.update(0).unwrap();
        for packet in &mut packets {
            packet.copy_from_slice(flush.datagram().unwrap());
            flush.advance().unwrap();
        }
        assert!(flush.datagram().is_none());
    }
    for &index in prefix {
        receiver.input(&packets[usize::from(index)]).unwrap();
    }
    // Return batched ACKs while the gap is still open.
    deliver(receiver.update(0).unwrap(), &mut sender);
    let ack_at = match last_packet {
        LastPacket::Original => {
            receiver.input(&packets[usize::from(*last)]).unwrap();
            INTERVAL_MS
        }
        LastPacket::Retransmission => {
            const INITIAL_TIMEOUT_MS: u32 = 200;
            assert_eq!(sender.pending_segments(), 1);
            let mut now = INTERVAL_MS;
            while now < INITIAL_TIMEOUT_MS {
                assert!(sender.update(now).unwrap().datagram().is_none());
                now += INTERVAL_MS;
            }
            let mut retry = sender.update(now).unwrap();
            let packet = retry.datagram().unwrap();
            assert_eq!(get_sn(packet).get(), 0);
            assert_eq!(packet.len(), UP_MTU);
            receiver.input(packet).unwrap();
            retry.advance().unwrap();
            assert!(retry.datagram().is_none());
            now
        }
    };
    for chunk in received.chunks_mut(MSS) {
        assert_eq!(receiver.recv(chunk).unwrap(), chunk.len());
    }
    deliver(receiver.update(ack_at).unwrap(), &mut sender);
    let elapsed = start.elapsed();

    assert_eq!(sender.pending_segments(), 0);
    assert!(data == received);
    elapsed
}

// Amortize the clock over single-segment round trips on a live pair.
fn short_round_trip(data: &[u8], new: impl Fn(ConversationId) -> Session, size: usize) -> Duration {
    const ROUNDS: u32 = 512;
    let mut sender = endpoint(new(ID), UP_MTU);
    let mut receiver = endpoint(new(ID), DOWN_MTU);
    let data = &data[..size * usize::try_from(ROUNDS).unwrap()];
    let mut received = vec![0; data.len()];

    let start = Instant::now();
    for (round, (input, output)) in
        (0..ROUNDS).zip(data.chunks(size).zip(received.chunks_mut(size)))
    {
        let now = round * INTERVAL_MS;
        for chunk in input.chunks(SHORT) {
            sender.send(chunk).unwrap();
        }
        deliver(sender.update(now).unwrap(), &mut receiver);
        assert_eq!(receiver.recv(output).unwrap(), size);
        deliver(receiver.update(now).unwrap(), &mut sender);
    }
    let elapsed = start.elapsed();

    assert_eq!(sender.pending_segments(), 0);
    assert!(data == received);
    elapsed / ROUNDS
}

fn ack(data: &[u8], acks: &[[u8; KCP_OVERHEAD]], resend: FastResend, missing: &[u16]) -> Duration {
    let mut sender = endpoint(Session::new_stream(ID), UP_MTU);
    sender.set_fast_resend(resend);
    for chunk in data.chunks(WRITE) {
        sender.send(chunk).unwrap();
    }
    {
        let mut flush = sender.update(0).unwrap();
        for _ in 0..WINDOW {
            black_box(flush.datagram().unwrap());
            flush.advance().unwrap();
        }
        assert!(flush.datagram().is_none());
    }

    let start = Instant::now();
    for packet in acks {
        sender.input(packet).unwrap();
    }
    let elapsed = start.elapsed();

    // Every gap has at least two later ACKs before the first timeout.
    {
        let mut retry = sender.update(INTERVAL_MS).unwrap();
        if let FastResend::After(_) = resend {
            for &sn in missing {
                let packet = retry.datagram().unwrap();
                assert_eq!(get_sn(packet).get(), u32::from(sn));
                assert_eq!(packet.len(), UP_MTU);
                retry.advance().unwrap();
            }
        }
        assert!(retry.datagram().is_none());
    }
    for (index, &sn) in missing.iter().enumerate() {
        assert_eq!(sender.pending_segments(), missing.len() - index);
        sender.input(&control(Command::Ack, sn)).unwrap();
    }
    assert_eq!(sender.pending_segments(), 0);
    elapsed
}
