use sparq_wire::{conversation_id, decode, Command, Segment, HEADER_LEN};
use tracing::trace;

use crate::incoming::Receiver;
use crate::outgoing::{FastAck, Outgoing};
use crate::settings::{Config, Mode};
use crate::time::{Clock, Moment};
use crate::{ConversationId, InputError, SequenceNumber};

/// A received datagram read one segment at a time.
#[derive(Debug)]
pub(super) struct Segments<'d> {
    data: &'d [u8],
    rest: &'d [u8],
}

impl<'d> TryFrom<&'d [u8]> for Segments<'d> {
    type Error = InputError;
    /// # Errors
    /// Returns [`sparq_wire::DecodeError::TruncatedHeader`] for a datagram shorter than one
    /// header.
    fn try_from(data: &'d [u8]) -> Result<Self, Self::Error> {
        trace!(len = data.len(), "datagram received");
        if data.len() < HEADER_LEN {
            return Err(InputError::Decode(
                sparq_wire::DecodeError::TruncatedHeader { len: data.len() },
            ));
        }
        Ok(Self { data, rest: data })
    }
}

impl<'d> Segments<'d> {
    /// Decode the next segment. A trailing partial header ends the datagram.
    ///
    /// # Errors
    /// An unexpected conversation ID, invalid segment length or unknown
    /// command.
    #[inline]
    pub(super) fn next_segment(
        &mut self,
        expected: ConversationId,
        mode: Mode,
    ) -> Result<Option<Segment<'d>>, InputError> {
        if self.rest.len() < HEADER_LEN {
            return Ok(None);
        }
        let decoded = decode(self.rest);
        // Keep conversation mismatch ahead of command and length errors.
        let found = match &decoded {
            Ok((segment, _)) => segment.header.conversation_id,
            Err(_) => conversation_id(self.rest)?,
        };
        if found != expected {
            return Err(InputError::ConversationMismatch { expected, found });
        }
        let (segment, rest) = decoded?;
        if segment.header.command == Command::Data {
            let remaining = segment.header.fragments_remaining;
            let invalid = match mode {
                Mode::Stream => remaining != 0 || segment.payload.is_empty(),
                Mode::Message => u16::from(remaining) >= Config::MAX_FRAGMENTS,
            };
            if invalid {
                return Err(InputError::InvalidFragment);
            }
        }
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
    now: Moment,
    /// Oldest unacknowledged segment before the datagram.
    acknowledged: SequenceNumber,
    latest: Option<FastAck>,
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
            now: clock.now(),
            acknowledged,
            latest: None,
        }
    }

    #[inline]
    pub(super) fn apply(&mut self, segment: Segment<'_>) {
        let header = segment.header;

        let sequence_number = header.sequence_number;
        let timestamp = header.timestamp;
        match header.command {
            Command::Ack => {
                if let Some(ack) = self
                    .outgoing
                    .acknowledge(sequence_number, timestamp, self.now)
                {
                    let latest = self.latest.map_or(ack, |previous| previous.latest(ack));
                    self.latest = Some(latest);
                }
            }
            Command::Data => {
                trace!(
                    sequence_number = sequence_number.get(),
                    timestamp = timestamp.as_millis(),
                    "push received"
                );
                self.receiver.accept(segment);
            }
            Command::WindowQuery => {
                trace!("window query received");
                self.outgoing.tell_window();
            }
            Command::WindowReport => {
                trace!(window = header.receive_window, "window report received")
            }
        }
        self.outgoing
            .on_segment(header.receive_window, header.next_expected_sequence_number);
    }

    /// Count fast ACKs and grow the congestion window once every segment
    /// of the datagram is applied.
    pub(super) fn finish(self, mss: usize) {
        if let Some(latest) = self.latest {
            self.outgoing.count_fast_acks(latest);
        }
        if self.outgoing.unacknowledged().is_after(self.acknowledged) {
            self.outgoing.grow_window(mss);
        }
    }
}
