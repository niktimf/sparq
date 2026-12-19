use std::ops::Range;
use std::time::Duration;

use proptest::prelude::RngExt;
use sparq::StreamSession;

use crate::support::profile::{self, INTERVAL, WRITE};

struct Block {
    bytes: Range<usize>,
    due: Duration,
}

#[derive(Clone, Copy, Debug)]
pub(super) enum Workload {
    Bulk,
    Short,
    Mixed,
}

impl Workload {
    const SHORT: usize = 1024;
    const SHORT_COUNT: usize = 50;
    const MIXED_BULK: usize = 640;

    fn blocks(self) -> Vec<Block> {
        const BULK: usize = 256;
        const PER_TICK: u32 = 5;
        const PER_SHORT: usize = Workload::MIXED_BULK / Workload::SHORT_COUNT;
        let count = match self {
            Self::Bulk => BULK,
            Self::Mixed => Self::MIXED_BULK + Self::SHORT_COUNT,
            Self::Short => Self::SHORT_COUNT,
        };
        let mut offset = 0;
        (0..count)
            .map(|index| {
                let size = match self {
                    Self::Short => Self::SHORT,
                    Self::Mixed
                        if index < Self::SHORT_COUNT * (PER_SHORT + 1)
                            && index % (PER_SHORT + 1) == PER_SHORT =>
                    {
                        Self::SHORT
                    }
                    _ => WRITE,
                };
                let tick = u32::try_from(index).unwrap();
                let due = INTERVAL
                    * match self {
                        Self::Short => tick,
                        _ => tick / PER_TICK,
                    };
                let bytes = offset..offset + size;
                offset = bytes.end;
                Block { bytes, due }
            })
            .collect()
    }
}

pub(super) struct Traffic {
    plan: Vec<Block>,
    input: Vec<u8>,
    output: Vec<u8>,
    written: usize,
    next_block: usize,
    read: usize,
    completed: Vec<Duration>,
}

impl From<Workload> for Traffic {
    fn from(load: Workload) -> Self {
        let plan = load.blocks();
        let size = plan.last().unwrap().bytes.end;
        let mut input = vec![0; size];
        profile::rng(&profile::SEED).fill(input.as_mut_slice());
        let output = vec![0; size];
        let completed = Vec::with_capacity(plan.len());
        Self {
            plan,
            input,
            output,
            written: 0,
            next_block: 0,
            read: 0,
            completed,
        }
    }
}

impl Traffic {
    pub(super) fn write(&mut self, elapsed: Duration, sender: &mut StreamSession) {
        while let Some(block) = self.plan.get(self.next_block) {
            if block.due > elapsed || sender.write_capacity() == 0 {
                break;
            }
            let data = &self.input[self.written..block.bytes.end];
            let accepted = sender.write(data).unwrap();
            assert!(accepted > 0 && accepted <= data.len());
            self.written += accepted;
            if self.written == block.bytes.end {
                self.next_block += 1;
            }
        }
    }

    pub(super) fn drain(&mut self, elapsed: Duration, receiver: &mut StreamSession) {
        while receiver.readable_bytes() > 0 {
            let end = (self.read + WRITE).min(self.output.len());
            assert!(end > self.read, "excess bytes at {elapsed:?}");
            let n = receiver.read(&mut self.output[self.read..end]).unwrap();
            assert!(n > 0);
            self.read += n;
        }
        let count = self.plan[self.completed.len()..]
            .iter()
            .take_while(|block| block.bytes.end <= self.read)
            .count();
        self.completed.extend(std::iter::repeat_n(elapsed, count));
    }

    pub(super) fn finished(&self) -> bool {
        self.read == self.output.len()
    }

    pub(super) fn verify(&self) {
        assert_eq!(self.completed.len(), self.plan.len());
        assert_eq!(self.written, self.input.len());
        assert_eq!(self.next_block, self.plan.len());
        assert!(self.input == self.output);
    }

    pub(super) fn bytes(&self) -> f64 {
        f64::from(u32::try_from(self.read).unwrap())
    }

    pub(super) fn delivery(&self) -> Duration {
        *self.completed.last().unwrap()
    }

    // Include waiting for room in the session. A block completes on its last byte.
    pub(super) fn quantiles(&self) -> String {
        [WRITE, Workload::SHORT]
            .into_iter()
            .filter_map(|size| {
                let mut latencies: Vec<_> = self
                    .plan
                    .iter()
                    .zip(&self.completed)
                    .filter(|(block, _)| block.bytes.len() == size)
                    .map(|(block, done)| *done - block.due)
                    .collect();
                if latencies.is_empty() {
                    return None;
                }
                latencies.sort_unstable();
                let percentile = |p: usize| {
                    const PERCENT: usize = 100;
                    let rank = (latencies.len() * p).div_ceil(PERCENT);
                    latencies[rank - 1].as_secs_f64() * 1000.0
                };
                let summary = format!(
                    "{size}B={:.2}/{:.2}/{:.2}",
                    percentile(50),
                    percentile(95),
                    percentile(99)
                );
                Some(summary)
            })
            .collect::<Vec<_>>()
            .join(" ")
    }
}
