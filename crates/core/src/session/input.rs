use std::time::Duration;

use sparq_wire::{decode, get_conv, Command, Segment, KCP_OVERHEAD};
use tracing::trace;

use crate::incoming::Receiver;
use crate::outgoing::Outgoing;
use crate::settings::FastResend;
use crate::time::Clock;
use crate::{ConversationId, Error, KcpResult, SequenceNumber, Timestamp};

/// The ACK of a datagram that drives fast resends of earlier segments.
#[derive(Clone, Copy, Debug)]
struct LatestAck {
    sequence_number: SequenceNumber,
    timestamp: Timestamp,
}

impl LatestAck {
    // In conserve mode a higher number moves the mark only with a newer
    // send time.
    fn update(self, ack: Self) -> Self {
        let newer = !FastResend::CONSERVE || ack.timestamp.is_after(self.timestamp);
        if ack.sequence_number.is_after(self.sequence_number) && newer {
            ack
        } else {
            self
        }
    }
}

/// A received datagram read one segment at a time.
#[derive(Debug)]
pub(super) struct Segments<'d> {
    data: &'d [u8],
    rest: &'d [u8],
}

impl<'d> Segments<'d> {
    /// # Errors
    /// Returns [`Error::TruncatedHeader`] for a datagram shorter than one
    /// header.
    pub(super) fn new(data: &'d [u8]) -> KcpResult<Self> {
        trace!(len = data.len(), "datagram received");
        if data.len() < KCP_OVERHEAD {
            return Err(Error::TruncatedHeader { len: data.len() });
        }
        Ok(Self { data, rest: data })
    }

    /// Decode the next segment. A trailing partial header ends the datagram.
    ///
    /// # Errors
    /// An unexpected conversation ID, invalid segment length or unknown
    /// command.
    pub(super) fn next_segment(
        &mut self,
        expected: ConversationId,
    ) -> KcpResult<Option<Segment<'d>>> {
        if self.rest.len() < KCP_OVERHEAD {
            return Ok(None);
        }
        // A foreign ID takes precedence over command and length errors.
        let found = get_conv(self.rest);
        if found != expected {
            return Err(Error::ConversationMismatch { expected, found });
        }
        let (segment, rest) = decode(self.rest)?;
        self.rest = rest;
        Ok(Some(segment))
    }

    /// Bytes read so far.
    pub(super) fn consumed(&self) -> usize {
        self.data.len() - self.rest.len()
    }
}

/// Applies the segments of one datagram to both halves of the session.
pub(super) struct Input<'s> {
    outgoing: &'s mut Outgoing,
    receiver: &'s mut Receiver,
    /// Header time of the last update, for round trips.
    now: Timestamp,
    interval: Duration,
    /// Oldest unacknowledged segment before the datagram.
    acknowledged: SequenceNumber,
    latest: Option<LatestAck>,
}

impl<'s> Input<'s> {
    pub(super) fn new(
        outgoing: &'s mut Outgoing,
        receiver: &'s mut Receiver,
        clock: &Clock,
    ) -> Self {
        let acknowledged = outgoing.unacknowledged();
        Self {
            outgoing,
            receiver,
            now: clock.timestamp(),
            interval: clock.interval(),
            acknowledged,
            latest: None,
        }
    }

    pub(super) fn apply(&mut self, segment: Segment<'_>) {
        let header = segment.header;
        self.outgoing
            .on_segment(header.receive_window, header.next_expected_sequence_number);

        let sequence_number = header.sequence_number;
        let timestamp = header.timestamp;
        match header.command {
            Command::Ack => {
                self.outgoing
                    .acknowledge(sequence_number, timestamp, self.now, self.interval);
                if self.outgoing.fast_resend_enabled() {
                    let ack = LatestAck {
                        sequence_number,
                        timestamp,
                    };
                    let latest = self.latest.map_or(ack, |known| known.update(ack));
                    self.latest = Some(latest);
                }
            }
            Command::Push => {
                trace!(
                    sequence_number = sequence_number.get(),
                    timestamp = timestamp.as_millis(),
                    "push received"
                );
                self.receiver.accept(segment);
            }
            Command::Wask => {
                trace!("window query received");
                self.outgoing.tell_window();
            }
            Command::Wins => trace!(window = header.receive_window, "window report received"),
        }
    }

    /// Count fast ACKs and grow the congestion window once every segment
    /// of the datagram is applied.
    pub(super) fn finish(self, mss: usize) {
        if let Some(latest) = self.latest {
            self.outgoing
                .count_fast_acks(latest.sequence_number, latest.timestamp);
        }
        if self.outgoing.unacknowledged().is_after(self.acknowledged) {
            self.outgoing.grow_window(mss);
        }
    }
}
