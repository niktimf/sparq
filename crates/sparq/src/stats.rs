use std::time::Duration;

/// Unconsumed payload sizes. Shared buffer allocations can retain more memory.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct QueueStats {
    pub segments: usize,
    pub bytes: usize,
}

impl QueueStats {
    pub(crate) fn add(&mut self, len: usize) {
        self.segments += 1;
        self.bytes += len;
    }

    pub(crate) fn remove(&mut self, len: usize) {
        self.segments -= 1;
        self.bytes -= len;
    }
}

/// A snapshot of one session. Event counters are cumulative and saturate.
/// Window sizes and the flight span are measured in segments.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Stats {
    pub first_transmissions: u64,
    pub fast_retransmissions: u64,
    pub timeout_retransmissions: u64,
    pub duplicates: u64,
    pub reordered: u64,
    pub evicted_acks: u64,
    pub srtt: Option<Duration>,
    pub rttvar: Option<Duration>,
    /// Timeout for new sends before the latency profile's first-send margin.
    /// Includes temporary backoff until the next unambiguous RTT sample
    /// or a change to the effective minimum or update interval.
    pub rto: Duration,
    pub send_window: u16,
    pub receive_window: u16,
    pub remote_window: u16,
    pub unused_window: u16,
    pub congestion_window: u16,
    /// Span of assigned numbers, including selectively acknowledged gaps.
    pub flight_size: u16,
    pub pending_acks: usize,
    pub queued: QueueStats,
    pub in_flight: QueueStats,
    pub ready: QueueStats,
    pub deferred: QueueStats,
}
