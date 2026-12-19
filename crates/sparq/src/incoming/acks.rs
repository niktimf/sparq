use crate::{SequenceNumber, Timestamp};
use std::collections::VecDeque;

/// Sequence number and send time echoed back to the peer in an ACK.
#[derive(Clone, Copy, Debug)]
pub(crate) struct PendingAck {
    pub(crate) sequence_number: SequenceNumber,
    pub(crate) timestamp: Timestamp,
}

/// Keep the newest acknowledgements if the application stops flushing.
#[derive(Debug, Default)]
pub(super) struct Acks {
    pub(super) pending: VecDeque<PendingAck>,
    pub(super) evicted: u64,
}

impl Acks {
    const WINDOWS: usize = 2;

    pub(super) fn enqueue(&mut self, ack: PendingAck, window: u16) {
        let limit = Self::WINDOWS * usize::from(window);
        if self.pending.len() == limit {
            self.pending.pop_front();
            self.evicted = self.evicted.saturating_add(1);
        }
        self.pending.push_back(ack);
    }

    pub(super) fn trim(&mut self, window: u16) {
        let limit = Self::WINDOWS * usize::from(window);
        let excess = self.pending.len().saturating_sub(limit);
        if excess == 0 {
            return;
        }
        self.pending.drain(..excess);
        self.evicted = self
            .evicted
            .saturating_add(u64::try_from(excess).unwrap_or(u64::MAX));
    }
}
