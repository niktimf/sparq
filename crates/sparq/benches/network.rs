//! cargo bench --locked -p sparq --bench network
//! Virtual delivery times use the session clocks. Wall cost includes the simulator.
//! SPARQ_NETWORK_SEED (0..=255) changes only the paths, keeping the payload fixed.
//! SPARQ_NETWORK_PACING_BYTES_PER_SECOND sets one sender rate across all paths.
//! max_flush_bytes counts forward datagrams before drops, excluding link overhead.

use std::env;
use std::num::{NonZeroU32, ParseIntError};
use std::process::ExitCode;
use std::str::FromStr;
use std::time::{Duration, Instant};

use sparq::{FastResend, StreamSession};

#[path = "network/path.rs"]
mod path;
mod support;
#[path = "network/traffic.rs"]
mod traffic;

use path::{Channel, Path};
use support::profile::{self, FAST, ID};
use traffic::{Traffic, Workload};

#[derive(Debug, thiserror::Error)]
enum InvalidParameter {
    #[error("could not read {name} ({source})")]
    Environment {
        name: &'static str,
        source: env::VarError,
    },
    #[error("{name} must be an integer in {range} ({source})")]
    Number {
        name: &'static str,
        range: &'static str,
        source: ParseIntError,
    },
}

#[derive(Clone, Copy)]
struct NetworkConfig {
    data_seed: u8,
    pacing_bytes_per_second: Option<NonZeroU32>,
}

impl NetworkConfig {
    fn from_env() -> Result<Self, InvalidParameter> {
        const DEFAULT_SEED: u8 = 42;
        const SEED: &str = "SPARQ_NETWORK_SEED";
        const PACING: &str = "SPARQ_NETWORK_PACING_BYTES_PER_SECOND";
        let data_seed = Self::parameter(SEED, "0..=255")?.unwrap_or(DEFAULT_SEED);
        let pacing_bytes_per_second = Self::parameter(PACING, "1..=4294967295")?;
        Ok(Self {
            data_seed,
            pacing_bytes_per_second,
        })
    }

    fn parameter<T: FromStr<Err = ParseIntError>>(
        name: &'static str,
        range: &'static str,
    ) -> Result<Option<T>, InvalidParameter> {
        match env::var(name) {
            Ok(value) => value
                .parse()
                .map(Some)
                .map_err(|source| InvalidParameter::Number {
                    name,
                    range,
                    source,
                }),
            Err(env::VarError::NotPresent) => Ok(None),
            Err(source) => Err(InvalidParameter::Environment { name, source }),
        }
    }

    fn ack_seed(self) -> u8 {
        self.data_seed.wrapping_add(1)
    }
}

#[derive(Clone, Copy, Debug)]
struct Case {
    data: Channel,
    acks: Channel,
    workload: Workload,
    read_after: Duration,
    minimum_timeout: Option<Duration>,
}

impl Case {
    const CLEAN: Self = Self {
        data: Channel::CLEAN,
        acks: Channel::CLEAN,
        workload: Workload::Bulk,
        read_after: Duration::ZERO,
        minimum_timeout: None,
    };
    const MIXED: Self = Self {
        workload: Workload::Mixed,
        ..Self::CLEAN
    };
    const DETOUR: Self = Self::MIXED.both(Channel::DETOUR);
    const LONG_DELAY: Self = Self::CLEAN.both(Channel::LONG_DELAY);
    const NARROW: Self = Self::MIXED.both(Channel::NARROW_JITTER);
    const WIDE: Self = Self::MIXED.both(Channel::WIDE_JITTER);
    const MIXED_RTO: Duration = Duration::from_millis(800);
    const LONG_RTO: Duration = Duration::from_millis(400);
    const SLOW_READER: Self = Self {
        read_after: Duration::from_millis(500),
        ..Self::CLEAN
    };
    const SHORT: Self = Self {
        workload: Workload::Short,
        ..Self::CLEAN
    };
    const CASES: &[(&str, Self)] = &[
        Self::CLEAN.named("clean"),
        Self::CLEAN
            .forward(Channel::drop_first(1))
            .named("data-loss"),
        Self::CLEAN
            .reverse(Channel::drop_first(1))
            .named("ack-loss"),
        Self::CLEAN.forward(Channel::drop_first(4)).named("burst"),
        Self::CLEAN.forward(Channel::LATE_FIRST).named("reorder"),
        Self::CLEAN.forward(Channel::LATE_BATCH).named("late-batch"),
        Self::CLEAN
            .forward(Channel::SHALLOW_QUEUE)
            .named("overflow"),
        Self::CLEAN.both(Channel::BLACKOUT).named("blackout"),
        Self::CLEAN.both(Channel::JITTER).named("duplicates"),
        Self::SLOW_READER.named("slow-reader"),
        Self::LONG_DELAY.named("long-delay"),
        Self::LONG_DELAY
            .with_minimum(Self::LONG_RTO)
            .named("long-delay-rto400"),
        Self::CLEAN.reverse(Channel::SLOW_RETURN).named("slow-acks"),
        Self::SHORT.named("short"),
        Self::MIXED.named("mixed"),
        Self::MIXED
            .forward(Channel::drop_first(1))
            .named("mixed-loss"),
        Self::NARROW.named("mixed-190..210"),
        Self::NARROW
            .with_minimum(Self::MIXED_RTO)
            .named("mixed-190..210-rto800"),
        Self::WIDE.named("mixed-100..300"),
        Self::WIDE
            .with_minimum(Self::MIXED_RTO)
            .named("mixed-100..300-rto800"),
        Self::MIXED.both(Channel::RISE).named("mixed-rtt-rise"),
        Self::DETOUR.named("mixed-rtt-return"),
        Self::DETOUR
            .forward(Channel::DETOUR_LOSS)
            .named("mixed-rtt-loss"),
        Self::CLEAN
            .forward(Channel::QUEUE_12MS)
            .named("overflow-12ms"),
    ];

    const fn named(self, name: &'static str) -> (&'static str, Self) {
        (name, self)
    }

    const fn with_minimum(self, minimum: Duration) -> Self {
        Self {
            minimum_timeout: Some(minimum),
            ..self
        }
    }

    const fn forward(self, data: Channel) -> Self {
        Self { data, ..self }
    }

    const fn reverse(self, acks: Channel) -> Self {
        Self { acks, ..self }
    }

    const fn both(self, channel: Channel) -> Self {
        self.forward(channel).reverse(channel)
    }
}

struct Simulation {
    case: Case,
    start: Instant,
    now: Instant,
    next_tick: Instant,
    sender: StreamSession,
    sender_updates: usize,
    max_flush_bytes: usize,
    receiver: StreamSession,
    data: Path,
    acks: Path,
    traffic: Traffic,
    closed_window: bool,
    base_timeouts: Vec<Duration>,
}

impl Simulation {
    fn new(case: Case, fast: FastResend, config: NetworkConfig) -> Self {
        let (mut origin, mut peer) = match case.workload {
            Workload::Bulk => {
                let client = profile::client(fast);
                let server = profile::server(FastResend::Off);
                (client, server)
            }
            Workload::Mixed | Workload::Short => {
                let server = profile::server(fast);
                let client = profile::client(FastResend::Off);
                (server, client)
            }
        };
        origin.minimum_timeout = case.minimum_timeout;
        origin.pacing_bytes_per_second = config.pacing_bytes_per_second;
        peer.minimum_timeout = case.minimum_timeout;
        let start = Instant::now();
        let sender = StreamSession::new(ID, origin, start).unwrap();
        let receiver = StreamSession::new(ID, peer, start).unwrap();
        let traffic = Traffic::from(case.workload);
        let base_timeouts = Vec::with_capacity(case.data.checkpoints().len());
        let ack_seed = config.ack_seed();
        Self {
            case,
            start,
            now: start,
            next_tick: start,
            sender,
            sender_updates: 0,
            max_flush_bytes: 0,
            receiver,
            traffic,
            data: Path::new(case.data, start, config.data_seed),
            acks: Path::new(case.acks, start, ack_seed),
            closed_window: false,
            base_timeouts,
        }
    }

    fn step(&mut self) {
        let now = self.now;
        let elapsed = now - self.start;
        self.data.deliver(now, &mut self.receiver);
        self.acks.deliver(now, &mut self.sender);
        if elapsed >= self.case.read_after {
            self.traffic.drain(elapsed, &mut self.receiver);
        }
        // Pacing can wake the sender between application writes and RTO samples.
        if self.next_tick == now {
            self.next_tick += profile::INTERVAL;
            let sent = self.sender.stats();
            self.closed_window |= sent.remote_window == 0;
            let checkpoints = self.case.data.checkpoints();
            if checkpoints.get(self.base_timeouts.len()) == Some(&elapsed) {
                assert!(sent.srtt.is_some(), "expected a warmed-up sender");
                self.base_timeouts.push(sent.rto);
            }
            self.traffic.write(elapsed, &mut self.sender);
        }
        if self.sender.next_update_at(now) == now {
            self.sender_updates += 1;
            let bytes = self.data.send(now, self.sender.update_at(now));
            self.max_flush_bytes = self.max_flush_bytes.max(bytes);
        }
        if self.receiver.next_update_at(now) == now {
            self.acks.send(now, self.receiver.update_at(now));
        }
    }

    fn finished(&self) -> bool {
        if !self.traffic.finished() || self.data.next().is_some() || self.acks.next().is_some() {
            return false;
        }
        let sent = self.sender.stats();
        sent.queued.segments == 0
            && sent.in_flight.segments == 0
            && self.receiver.stats().pending_acks == 0
    }

    fn run(&mut self) -> Duration {
        const MAX_STEPS: usize = 500_000;
        let begin = Instant::now();
        for _ in 0..MAX_STEPS {
            self.step();
            assert!(
                !self.sender.is_dead_link() && !self.receiver.is_dead_link(),
                "dead link {:?} at {:?}",
                self.case,
                self.now - self.start
            );
            if self.finished() {
                let wall = begin.elapsed();
                self.verify();
                return wall;
            }
            let tick = self
                .sender
                .next_update_at(self.now)
                .min(self.next_tick)
                .min(self.receiver.next_update_at(self.now));
            self.now = self
                .data
                .next()
                .into_iter()
                .chain(self.acks.next())
                .fold(tick, Instant::min);
        }
        panic!("stalled {:?} at {:?}", self.case, self.now - self.start)
    }

    fn verify(&self) {
        assert_eq!(self.base_timeouts.len(), self.case.data.checkpoints().len());
        self.traffic.verify();
        let received = self.receiver.stats();
        assert_eq!(received.deferred.segments, 0);
        assert_eq!(received.ready.segments, 0);
        assert_eq!(self.sender.readable_bytes(), 0);
        if !self.case.read_after.is_zero() {
            assert!(self.sender.stats().remote_window > 0);
        }
        // Spreading packets can avoid an outage, delay inversion or queue saturation.
        if self.sender.settings().pacing_bytes_per_second.is_none() {
            if !self.case.read_after.is_zero() {
                assert!(self.closed_window);
            }
            self.data.verify_unpaced(&received);
        }
        self.data.verify();
        self.acks.verify();
        self.data.verify_duplicates(&received);
    }

    fn report(&self, name: &str, policy: &str, wall: Duration) {
        const MEBIBYTE: f64 = 1_048_576.0;
        let sent = self.sender.stats();
        let received = self.receiver.stats();
        let bytes = self.traffic.bytes();
        let goodput = bytes / MEBIBYTE / self.traffic.delivery().as_secs_f64();
        let cost = wall.as_secs_f64() * 1e9 / bytes;
        let finish = self.now - self.start;
        let overflow = self.data.overflow + self.acks.overflow;
        let timeouts = match self.base_timeouts.as_slice() {
            [warm, slow] => format!(
                " base_ms={}/{}/{}",
                warm.as_millis(),
                slow.as_millis(),
                sent.rto.as_millis()
            ),
            _ => String::new(),
        };
        println!(
            "{name:21} {policy:5} {goodput:6.2} MiB/s finish={finish:.3?} \
             drops={}/{} overflow={overflow} injected={}/{} fast={} rto={} \
             dup={} reorder={} wall={cost:.2} ns/B {}{timeouts} \
             max_flush_bytes={} sender_updates={}",
            self.data.lost,
            self.acks.lost,
            self.data.injected,
            self.acks.injected,
            sent.fast_retransmissions,
            sent.timeout_retransmissions,
            received.duplicates,
            received.reordered,
            self.traffic.quantiles(),
            self.max_flush_bytes,
            self.sender_updates
        );
    }
}

fn main() -> ExitCode {
    const SAMPLES: usize = 5;
    let config = match NetworkConfig::from_env() {
        Ok(config) => config,
        Err(error) => {
            eprintln!("{error}");
            return ExitCode::FAILURE;
        }
    };
    let pacing = match config.pacing_bytes_per_second {
        Some(rate) => format!("{rate} B/s"),
        None => "off".to_owned(),
    };
    println!(
        "DATA/ACK seeds={}/{}. Drops exclude queue overflow. Block p50/p95/p99 in ms. Median wall cost of {SAMPLES} runs. pacing={pacing}",
        config.data_seed, config.ack_seed()
    );
    for &(name, case) in Case::CASES {
        for (policy, fast) in [("off", FastResend::Off), ("fast2", FAST)] {
            let mut warmup = Simulation::new(case, fast, config);
            warmup.run();
            let mut times =
                std::array::from_fn::<_, SAMPLES, _>(|_| Simulation::new(case, fast, config).run());
            times.sort_unstable();
            warmup.report(name, policy, times[SAMPLES / 2]);
        }
    }
    ExitCode::SUCCESS
}
