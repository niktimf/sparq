use std::fmt;
use std::num::NonZeroU32;
use std::time::Duration;

use sparq_wire::{Command, Header, Segment};

use super::fragment::Fragment;
use super::rtt::RttEstimator;
use crate::settings::{FastResend, Latency};
use crate::time::Moment;
use crate::{ConversationId, KcpResult, SequenceNumber, Timestamp};

/// Why a segment goes out in the current flush.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Transmission {
    First,
    Timeout,
    FastResend { threshold: NonZeroU32 },
}

/// What the session writes into every PUSH of one flush.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Stamp {
    pub(crate) conversation_id: ConversationId,
    pub(crate) now: Moment,
    /// Header time of `now`.
    pub(crate) timestamp: Timestamp,
    /// Receive window advertised in each header.
    pub(crate) window: u16,
    pub(crate) next_expected: SequenceNumber,
}

/// Values shared by every segment prepared in one flush.
#[derive(Debug)]
pub(crate) struct Round {
    pub(crate) stamp: Stamp,
    pub(crate) timeout: Duration,
    pub(crate) first_deadline: Moment,
    pub(crate) latency: Latency,
    pub(crate) fast_resend: FastResend,
}

#[derive(Clone, Copy, Debug)]
struct Timer {
    /// Header time of the last transmission.
    sent_at: Timestamp,
    deadline: Moment,
    timeout: Duration,
    attempts: u32,
    /// ACKs for later segments since the last transmission.
    fast_acks: u32,
}

#[derive(Clone, Copy, Debug)]
enum State {
    New,
    Sent(Timer),
}

/// A numbered PUSH that waits for its ACK.
pub(crate) struct OutgoingSegment {
    fragment: Fragment<SequenceNumber>,
    state: State,
}

impl fmt::Debug for OutgoingSegment {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OutgoingSegment")
            .field("sequence_number", &self.fragment.sequence_number)
            .field("remaining", &self.fragment.remaining)
            .field("data.len", &self.fragment.payload().len())
            .field("state", &self.state)
            .finish()
    }
}

impl OutgoingSegment {
    // ikcp.c IKCP_FASTACK_LIMIT: later transmissions wait for the timeout.
    const FAST_RESEND_LIMIT: u32 = 5;

    pub(super) fn new(sequence_number: SequenceNumber, queued: Fragment) -> Self {
        let fragment = queued.number(sequence_number);
        Self {
            fragment,
            state: State::New,
        }
    }

    pub(crate) fn sequence_number(&self) -> SequenceNumber {
        self.fragment.sequence_number
    }

    pub(crate) fn attempts(&self) -> u32 {
        match self.state {
            State::New => 0,
            State::Sent(timer) => timer.attempts,
        }
    }

    /// Time left until the next transmission, or `None` when it is due.
    pub(crate) fn wait(&self, now: Moment) -> Option<Duration> {
        match self.state {
            State::New => None,
            State::Sent(timer) => now.until(timer.deadline),
        }
    }

    /// The PUSH as written in the flush that `stamp` describes, after
    /// [`Self::prepare`] in that flush.
    fn header(&self, stamp: &Stamp) -> Header {
        Header {
            conversation_id: stamp.conversation_id,
            command: Command::Push,
            fragments_remaining: self.fragment.remaining,
            receive_window: stamp.window,
            timestamp: stamp.timestamp,
            sequence_number: self.fragment.sequence_number,
            next_expected_sequence_number: stamp.next_expected,
        }
    }

    pub(crate) fn as_segment(&self, stamp: &Stamp) -> Segment<'_> {
        let header = self.header(stamp);
        let payload = self.fragment.payload();
        Segment { header, payload }
    }

    pub(crate) fn write_packet(&mut self, stamp: &Stamp, mtu: usize) -> KcpResult<bool> {
        self.fragment.write_packet(self.header(stamp), mtu)
    }

    pub(super) fn packet(&self) -> &[u8] {
        self.fragment.packet()
    }

    /// Count an ACK for a later segment sent at `acked_at`.
    pub(crate) fn count_fast_ack(&mut self, acked_at: Timestamp) {
        let State::Sent(timer) = &mut self.state else {
            return;
        };
        if FastResend::CONSERVE && acked_at.is_before(timer.sent_at) {
            return;
        }
        timer.fast_acks = timer.fast_acks.wrapping_add(1);
    }

    /// Start or restart the timer if the segment is due in this round.
    pub(crate) fn prepare(&mut self, round: &Round) -> Option<Transmission> {
        let (transmission, timer) = match self.state {
            State::New => {
                let timer = Timer {
                    sent_at: round.stamp.timestamp,
                    deadline: round.first_deadline,
                    timeout: round.timeout,
                    attempts: 1,
                    fast_acks: 0,
                };
                (Transmission::First, timer)
            }
            State::Sent(timer) if round.stamp.now >= timer.deadline => {
                let backoff = round.latency.backoff(timer.timeout, round.timeout);
                let timeout = timer
                    .timeout
                    .saturating_add(backoff)
                    .min(RttEstimator::MAX_TIMEOUT);
                let deadline = round.stamp.now.after(timeout);
                let attempts = timer.attempts.saturating_add(1);
                let timer = Timer {
                    sent_at: round.stamp.timestamp,
                    deadline,
                    timeout,
                    attempts,
                    ..timer
                };
                (Transmission::Timeout, timer)
            }
            State::Sent(timer) => {
                let FastResend::After(threshold) = round.fast_resend else {
                    return None;
                };
                if timer.fast_acks < threshold.get() || timer.attempts > Self::FAST_RESEND_LIMIT {
                    return None;
                }
                let deadline = round.stamp.now.after(timer.timeout);
                let attempts = timer.attempts.saturating_add(1);
                let timer = Timer {
                    sent_at: round.stamp.timestamp,
                    deadline,
                    attempts,
                    fast_acks: 0,
                    ..timer
                };
                (Transmission::FastResend { threshold }, timer)
            }
        };

        self.state = State::Sent(timer);
        Some(transmission)
    }
}
