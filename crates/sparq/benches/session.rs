//! cargo bench --locked -p sparq --bench session

use std::hint::black_box;
use std::time::{Duration, Instant};

use proptest::prelude::RngExt;
use sparq::wire::{sequence_number, Command, Header, HEADER_LEN};
use sparq::{FastResend, Flush, MessageSession, StreamSession};

mod support;
use support::profile::{self, FAST, ID, INTERVAL, UP_MTU, WINDOW, WRITE};

const MSS: usize = UP_MTU - HEADER_LEN;
const SHORT: usize = 64;

enum LastPacket {
    Original,
    Retransmission,
}

fn main() {
    let mut rng = profile::rng(&profile::SEED);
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
    report("message/64B", || short_messages(&data));
    report("stream/2x64B", || short_stream(&data));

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
        for (label, resend) in [("Off", FastResend::Off), ("After(2)", FAST)] {
            report(&format!("ack/{name}/{label}"), || {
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

fn control(command: Command, sn: u16) -> [u8; HEADER_LEN] {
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

fn client(now: Instant, resend: FastResend) -> StreamSession {
    let mut session = StreamSession::new(ID, profile::client(resend), now).unwrap();
    // Otherwise the first flight is limited to the initial peer window of 128.
    session
        .input_at(now, &control(Command::WindowReport, 0))
        .unwrap();
    session
}

fn server(now: Instant) -> StreamSession {
    let mut session = StreamSession::new(ID, profile::server(FastResend::Off), now).unwrap();
    session
        .input_at(now, &control(Command::WindowReport, 0))
        .unwrap();
    session
}

fn deliver(mut flush: Flush<'_>, now: Instant, mut receive: impl FnMut(&[u8]) -> usize) {
    while let Some(packet) = flush.datagram() {
        assert_eq!(receive(packet), packet.len());
        flush.advance(now);
    }
}

fn stream(data: &[u8], order: &[u16], write: usize, last_packet: LastPacket) -> Duration {
    let epoch = Instant::now();
    let mut sender = client(epoch, FastResend::Off);
    let mut receiver = server(epoch);
    let mut packets = vec![[0; UP_MTU]; order.len()];
    let mut received = vec![0; data.len()];
    let (last, prefix) = order.split_last().unwrap();

    let start = Instant::now();
    for chunk in data.chunks(write) {
        assert_eq!(sender.write(chunk).unwrap(), chunk.len());
    }
    {
        let mut flush = sender.update_at(epoch);
        for packet in &mut packets {
            packet.copy_from_slice(flush.datagram().unwrap());
            flush.advance(epoch);
        }
        assert!(flush.datagram().is_none());
    }
    for &index in prefix {
        receiver
            .input_at(epoch, &packets[usize::from(index)])
            .unwrap();
    }
    // Return batched ACKs while the gap is still open.
    deliver(receiver.update_at(epoch), epoch, |packet| {
        sender.input_at(epoch, packet).unwrap()
    });
    let ack_at = match last_packet {
        LastPacket::Original => {
            receiver
                .input_at(epoch, &packets[usize::from(*last)])
                .unwrap();
            epoch + INTERVAL
        }
        LastPacket::Retransmission => {
            const INITIAL_TIMEOUT: Duration = Duration::from_millis(200);
            assert_eq!(sender.stats().in_flight.segments, 1);
            let mut now = epoch + INTERVAL;
            while now < epoch + INITIAL_TIMEOUT {
                assert!(sender.update_at(now).datagram().is_none());
                now += INTERVAL;
            }
            let mut retry = sender.update_at(now);
            let packet = retry.datagram().unwrap();
            assert_eq!(sequence_number(packet).unwrap().get(), 0);
            assert_eq!(packet.len(), UP_MTU);
            receiver.input_at(now, packet).unwrap();
            retry.advance(now);
            assert!(retry.datagram().is_none());
            now
        }
    };
    for chunk in received.chunks_mut(MSS) {
        assert_eq!(receiver.read(chunk).unwrap(), chunk.len());
    }
    deliver(receiver.update_at(ack_at), ack_at, |packet| {
        sender.input_at(ack_at, packet).unwrap()
    });
    let elapsed = start.elapsed();

    assert_eq!(sender.stats().in_flight.segments, 0);
    assert_eq!(sender.stats().queued.segments, 0);
    assert!(data == received);
    elapsed
}

fn short_messages(data: &[u8]) -> Duration {
    let epoch = Instant::now();
    let mut sender = MessageSession::new(ID, profile::client(FastResend::Off), epoch).unwrap();
    let mut receiver = MessageSession::new(ID, profile::server(FastResend::Off), epoch).unwrap();
    for session in [&mut sender, &mut receiver] {
        session
            .input_at(epoch, &control(Command::WindowReport, 0))
            .unwrap();
    }
    let elapsed = round_trips(data, SHORT, epoch, |now, input, output| {
        sender.send_message(input).unwrap();
        deliver(sender.update_at(now), now, |packet| {
            receiver.input_at(now, packet).unwrap()
        });
        assert_eq!(receiver.recv_message(output).unwrap(), output.len());
        deliver(receiver.update_at(now), now, |packet| {
            sender.input_at(now, packet).unwrap()
        });
    });
    assert_eq!(sender.stats().in_flight.segments, 0);
    assert_eq!(sender.stats().queued.segments, 0);
    elapsed
}

fn short_stream(data: &[u8]) -> Duration {
    let epoch = Instant::now();
    let mut sender = client(epoch, FastResend::Off);
    let mut receiver = server(epoch);
    let elapsed = round_trips(data, 2 * SHORT, epoch, |now, input, output| {
        for chunk in input.chunks(SHORT) {
            assert_eq!(sender.write(chunk).unwrap(), chunk.len());
        }
        deliver(sender.update_at(now), now, |packet| {
            receiver.input_at(now, packet).unwrap()
        });
        assert_eq!(receiver.read(output).unwrap(), output.len());
        deliver(receiver.update_at(now), now, |packet| {
            sender.input_at(now, packet).unwrap()
        });
    });
    assert_eq!(sender.stats().in_flight.segments, 0);
    assert_eq!(sender.stats().queued.segments, 0);
    elapsed
}

// Amortize the clock over single-segment round trips on a live pair.
fn round_trips(
    data: &[u8],
    size: usize,
    epoch: Instant,
    mut exchange: impl FnMut(Instant, &[u8], &mut [u8]),
) -> Duration {
    const ROUNDS: u32 = 512;
    let data = &data[..size * usize::try_from(ROUNDS).unwrap()];
    let mut received = vec![0; data.len()];
    let start = Instant::now();
    for (round, (input, output)) in
        (0..ROUNDS).zip(data.chunks(size).zip(received.chunks_mut(size)))
    {
        exchange(epoch + round * INTERVAL, input, output);
    }
    let elapsed = start.elapsed();
    assert!(data == received);
    elapsed / ROUNDS
}

fn ack(data: &[u8], acks: &[[u8; HEADER_LEN]], resend: FastResend, missing: &[u16]) -> Duration {
    let epoch = Instant::now();
    let mut sender = client(epoch, resend);
    for chunk in data.chunks(WRITE) {
        assert_eq!(sender.write(chunk).unwrap(), chunk.len());
    }
    {
        let mut flush = sender.update_at(epoch);
        for _ in 0..WINDOW {
            black_box(flush.datagram().unwrap());
            flush.advance(epoch);
        }
        assert!(flush.datagram().is_none());
    }

    let start = Instant::now();
    for packet in acks {
        sender.input_at(epoch, packet).unwrap();
    }
    let elapsed = start.elapsed();

    // Every gap has at least two later ACKs before the first timeout.
    {
        let now = epoch + INTERVAL;
        let mut retry = sender.update_at(now);
        if let FastResend::After { .. } = resend {
            for &sn in missing {
                let packet = retry.datagram().unwrap();
                assert_eq!(sequence_number(packet).unwrap().get(), u32::from(sn));
                assert_eq!(packet.len(), UP_MTU);
                retry.advance(now);
            }
        }
        assert!(retry.datagram().is_none());
    }
    for (index, &sn) in missing.iter().enumerate() {
        assert_eq!(sender.stats().in_flight.segments, missing.len() - index);
        sender
            .input_at(epoch + INTERVAL, &control(Command::Ack, sn))
            .unwrap();
    }
    assert_eq!(sender.stats().in_flight.segments, 0);
    assert_eq!(sender.stats().queued.segments, 0);
    elapsed
}
