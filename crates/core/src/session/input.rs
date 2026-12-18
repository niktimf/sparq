use std::time::Duration;

use log::{debug, trace};
use sparq_wire::{decode, get_conv, Command, Segment, KCP_OVERHEAD};

use super::conversation::ConversationId;
use crate::incoming::Receiver;
use crate::outgoing::Outgoing;
use crate::serial::{SequenceNumber, Timestamp};
use crate::settings::FastResend;
use crate::time::Clock;
use crate::{Error, KcpResult};

/// The ACK of a datagram that drives fast resends of earlier segments.
#[derive(Clone, Copy, Debug)]
struct LatestAck {
    sn: SequenceNumber,
    ts: Timestamp,
}

impl LatestAck {
    // In conserve mode a higher number moves the mark only with a newer
    // send time.
    fn update(self, ack: Self) -> Self {
        let newer = !FastResend::CONSERVE || ack.ts.is_after(self.ts);
        if ack.sn.is_after(self.sn) && newer {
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
        trace!("[RI] {} bytes", data.len());
        if data.len() < KCP_OVERHEAD {
            debug!(
                "input bufsize={} too small, at least {}",
                data.len(),
                KCP_OVERHEAD
            );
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
        let found = ConversationId::from(get_conv(self.rest));
        if found != expected {
            debug!("input conv={found} expected conv={expected} not match");
            return Err(Error::ConversationMismatch { expected, found });
        }
        let (segment, rest) = decode(self.rest)
            .inspect_err(|err| debug!("input bufsize={} {err}", self.data.len()))?;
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
            .on_segment(header.wnd, SequenceNumber::from(header.una));

        let sn = SequenceNumber::from(header.sn);
        let ts = Timestamp::from_millis(header.ts);
        match header.cmd {
            Command::Ack => {
                self.outgoing.acknowledge(sn, ts, self.now, self.interval);
                let ack = LatestAck { sn, ts };
                self.latest = Some(self.latest.map_or(ack, |known| known.update(ack)));
            }
            Command::Push => {
                trace!("input psh: sn={} ts={}", header.sn, header.ts);
                self.receiver.accept(segment);
            }
            Command::Wask => {
                trace!("input probe");
                self.outgoing.tell_window();
            }
            Command::Wins => trace!("input wins: {}", header.wnd),
        }
    }

    /// Count fast ACKs and grow the congestion window once every segment
    /// of the datagram is applied.
    pub(super) fn finish(self, mss: usize) {
        if let Some(latest) = self.latest {
            self.outgoing.count_fast_acks(latest.sn, latest.ts);
        }
        if self.outgoing.unacknowledged().is_after(self.acknowledged) {
            self.outgoing.grow_window(mss);
        }
    }
}
