use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use proptest::prelude::RngExt;
use proptest::test_runner::TestRng;
use sparq::{Flush, Stats, StreamSession};

use crate::support::profile::{self, LINK_OVERHEAD};

const PERCENT: u32 = 100;
const DEFAULT_DELAY: Duration = Duration::from_millis(5);
const LONG_DELAY: Duration = Duration::from_millis(120);

#[derive(Clone, Copy, Debug)]
struct LossBurst {
    start: Duration,
    count: usize,
}

impl LossBurst {
    fn drops(self, lost: usize, elapsed: Duration) -> bool {
        elapsed >= self.start && lost < self.count
    }

    fn verify(self, lost: usize) {
        assert_eq!(lost, self.count);
    }
}

#[derive(Clone, Copy, Debug)]
enum Loss {
    None,
    Burst(LossBurst),
    Blackout,
    Percent(u32),
}

impl Loss {
    fn drops(self, lost: usize, elapsed: Duration, rng: &mut TestRng) -> bool {
        const OUTAGE: std::ops::Range<Duration> =
            Duration::from_millis(100)..Duration::from_millis(340);
        match self {
            Self::None => false,
            Self::Burst(burst) => burst.drops(lost, elapsed),
            Self::Blackout => OUTAGE.contains(&elapsed),
            Self::Percent(percent) => rng.random_ratio(percent, PERCENT),
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct DelayChange {
    final_delay: Duration,
}

impl DelayChange {
    const CHECKPOINTS: [Duration; 2] = [Duration::from_millis(400), Duration::from_millis(1800)];
    const RISE: Self = Self {
        final_delay: LONG_DELAY,
    };
    const DETOUR: Self = Self {
        final_delay: DEFAULT_DELAY,
    };

    fn sample(self, elapsed: Duration) -> Duration {
        let [rise, end] = Self::CHECKPOINTS;
        if elapsed < rise {
            DEFAULT_DELAY
        } else if elapsed < end {
            LONG_DELAY
        } else {
            self.final_delay
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum Delay {
    Fixed(Duration),
    Change(DelayChange),
    LateFirst,
    LateBatch,
    Uniform { min: Duration, max: Duration },
}

impl Delay {
    fn sample(self, number: usize, elapsed: Duration, rng: &mut TestRng) -> Duration {
        const FIRST_LAG: Duration = Duration::from_millis(70);
        const BATCH_LAG: Duration = Duration::from_millis(250);
        match self {
            Self::Fixed(delay) => delay,
            Self::Change(change) => change.sample(elapsed),
            Self::LateBatch if elapsed < profile::INTERVAL => DEFAULT_DELAY + BATCH_LAG,
            Self::LateFirst if number == 1 => DEFAULT_DELAY + FIRST_LAG,
            Self::LateBatch | Self::LateFirst => DEFAULT_DELAY,
            Self::Uniform { min, max } => {
                // Use whole milliseconds to keep the seeded Glimmer runs comparable.
                let min_ms = u64::try_from(min.as_millis()).unwrap();
                let max_ms = u64::try_from(max.as_millis()).unwrap();
                Duration::from_millis(rng.random_range(min_ms..=max_ms))
            }
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub(super) struct Channel {
    per_byte: Duration,
    queue_limit: Duration,
    loss: Loss,
    delay: Delay,
    duplicate_percent: u32,
}

impl Channel {
    const AT_20_MBPS: Duration = Duration::from_nanos(400);
    pub(super) const CLEAN: Self = Self {
        per_byte: Duration::from_nanos(160), // 50 Mbit/s
        queue_limit: Duration::from_millis(200),
        loss: Loss::None,
        delay: Delay::Fixed(DEFAULT_DELAY),
        duplicate_percent: 0,
    };
    pub(super) const LATE_FIRST: Self = Self {
        delay: Delay::LateFirst,
        ..Self::CLEAN
    };
    pub(super) const LATE_BATCH: Self = Self {
        delay: Delay::LateBatch,
        ..Self::CLEAN
    };
    pub(super) const SHALLOW_QUEUE: Self = Self {
        queue_limit: Duration::from_millis(10),
        ..Self::CLEAN
    };
    pub(super) const QUEUE_12MS: Self = Self {
        queue_limit: Duration::from_millis(12),
        ..Self::CLEAN
    };
    pub(super) const BLACKOUT: Self = Self {
        loss: Loss::Blackout,
        ..Self::CLEAN
    };
    pub(super) const LONG_DELAY: Self = Self {
        delay: Delay::Fixed(LONG_DELAY),
        ..Self::CLEAN
    };
    pub(super) const RISE: Self = Self {
        delay: Delay::Change(DelayChange::RISE),
        ..Self::CLEAN
    };
    pub(super) const DETOUR: Self = Self {
        delay: Delay::Change(DelayChange::DETOUR),
        ..Self::CLEAN
    };
    pub(super) const DETOUR_LOSS: Self = Self {
        loss: Loss::Burst(LossBurst {
            start: Duration::from_millis(2400),
            count: 1,
        }),
        ..Self::DETOUR
    };
    pub(super) const SLOW_RETURN: Self = Self {
        per_byte: Duration::from_micros(16),
        ..Self::CLEAN
    };
    pub(super) const JITTER: Self = Self {
        delay: Delay::Uniform {
            min: Duration::from_millis(20),
            max: Duration::from_millis(60),
        },
        duplicate_percent: 1,
        ..Self::CLEAN
    };
    pub(super) const NARROW_JITTER: Self = Self {
        per_byte: Self::AT_20_MBPS,
        delay: Delay::Uniform {
            min: Duration::from_millis(190),
            max: Duration::from_millis(210),
        },
        loss: Loss::Percent(1),
        ..Self::JITTER
    };
    pub(super) const WIDE_JITTER: Self = Self {
        per_byte: Self::AT_20_MBPS,
        delay: Delay::Uniform {
            min: Duration::from_millis(100),
            max: Duration::from_millis(300),
        },
        loss: Loss::Percent(5),
        ..Self::JITTER
    };
    pub(super) const fn drop_first(count: usize) -> Self {
        Self {
            loss: Loss::Burst(LossBurst {
                start: Duration::ZERO,
                count,
            }),
            ..Self::CLEAN
        }
    }

    pub(super) fn checkpoints(self) -> &'static [Duration] {
        match self.delay {
            Delay::Change(_) => &DelayChange::CHECKPOINTS,
            _ => &[],
        }
    }

    fn serialization(self, len: usize) -> Duration {
        self.per_byte * u32::try_from(len + LINK_OVERHEAD).unwrap()
    }
}

pub(super) struct Path {
    rng: TestRng,
    channel: Channel,
    start: Instant,
    free_at: Instant,
    // Preserve ties (including duplicates) without imposing FIFO on arrivals.
    arrivals: BTreeMap<(Instant, usize), Vec<u8>>,
    sent: usize,
    pub(super) lost: usize,
    pub(super) overflow: usize,
    pub(super) injected: usize,
}

impl Path {
    pub(super) fn new(channel: Channel, start: Instant, seed: u8) -> Self {
        const SEED_LEN: usize = profile::SEED.len();
        let rng = profile::rng(&[seed; SEED_LEN]);
        Self {
            rng,
            channel,
            start,
            free_at: start,
            arrivals: BTreeMap::new(),
            sent: 0,
            lost: 0,
            overflow: 0,
            injected: 0,
        }
    }

    pub(super) fn send(&mut self, now: Instant, mut flush: Flush<'_>) -> usize {
        std::iter::from_fn(|| {
            let packet = flush.datagram()?;
            let len = packet.len();
            self.enqueue(now, packet);
            // A full carrier reports a successful send even when it drops the packet.
            flush.advance(now);
            Some(len)
        })
        .sum::<usize>()
    }

    fn enqueue(&mut self, now: Instant, packet: &[u8]) {
        const MAX_PACKETS: usize = 250_000;
        self.sent += 1;
        assert!(
            self.sent <= MAX_PACKETS,
            "packet budget exhausted on {:?}",
            self.channel
        );
        let departure = self.free_at.max(now) + self.channel.serialization(packet.len());
        if departure - now > self.channel.queue_limit {
            self.overflow += 1;
            return;
        }
        self.free_at = departure;
        if self
            .channel
            .loss
            .drops(self.lost, now - self.start, &mut self.rng)
        {
            self.lost += 1;
            return;
        }
        let arrival = departure
            + self
                .channel
                .delay
                .sample(self.sent, now - self.start, &mut self.rng);
        self.arrivals.insert((arrival, self.sent), packet.to_vec());
        if self.channel.duplicate_percent > 0
            && self
                .rng
                .random_ratio(self.channel.duplicate_percent, PERCENT)
        {
            const DUPLICATE_LAG: Duration = Duration::from_millis(1);
            let duplicate = arrival + DUPLICATE_LAG;
            self.injected += 1;
            self.arrivals
                .insert((duplicate, self.sent), packet.to_vec());
        }
    }

    pub(super) fn verify(&self) {
        if let Loss::Burst(burst) = self.channel.loss {
            burst.verify(self.lost);
        }
    }

    pub(super) fn verify_unpaced(&self, received: &Stats) {
        if matches!(self.channel.loss, Loss::Blackout) {
            assert!(self.lost > 0);
        }
        if self.channel.queue_limit < Channel::CLEAN.queue_limit {
            assert!(self.overflow > 0);
        }
        if matches!(self.channel.delay, Delay::LateFirst | Delay::LateBatch) {
            assert!(received.reordered > 0);
        }
    }

    pub(super) fn verify_duplicates(&self, received: &Stats) {
        if self.channel.duplicate_percent > 0 {
            assert!(self.injected > 0);
            assert!(received.duplicates > 0);
        }
    }

    pub(super) fn next(&self) -> Option<Instant> {
        self.arrivals.first_key_value().map(|(&(at, _), _)| at)
    }

    pub(super) fn deliver(&mut self, now: Instant, peer: &mut StreamSession) {
        while let Some(entry) = self.arrivals.first_entry() {
            if entry.key().0 > now {
                break;
            }
            let packet = entry.remove();
            assert_eq!(peer.input_at(now, &packet).unwrap(), packet.len());
        }
    }
}
