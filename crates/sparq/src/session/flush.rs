use std::time::Instant;

use sparq_wire::{Command, Header, Segment};

use super::state::Session;
use crate::incoming::PendingAck;
use crate::outgoing::{SendBatch, Sent, Transmission};
use crate::time::Tick;

/// What remains to be prepared in this flush.
#[derive(Debug)]
enum Scope {
    Empty,
    Acks,
    Full {
        batch: SendBatch,
        probes: usize,
        echo: Option<PendingAck>,
    },
}

/// Borrowed output for one flush. Send the entire [datagram](Self::datagram)
/// before [advancing](Self::advance). Dropping this value cancels the
/// current packet and all remaining output. On a definite refusal retry with
/// a fresh full flush. A partial write or an unknown outcome requires closing
/// the transport.
#[derive(Debug)]
#[must_use = "send each datagram and advance after success"]
pub struct Flush<'a> {
    session: &'a mut Session,
    scope: Scope,
    acks: usize,
}

impl<'a> Flush<'a> {
    pub(super) fn after(session: &'a mut Session, tick: Tick) -> Self {
        match tick {
            Tick::Flush => Self::full(session),
            Tick::Wait
                if session
                    .paced_update()
                    .is_some_and(|at| session.clock.now() >= at) =>
            {
                Self::full(session)
            }
            Tick::Wait => Self::start(session, Scope::Empty),
        }
    }

    pub(super) fn full(session: &'a mut Session) -> Self {
        session.outgoing.schedule_probe(session.clock.now());
        let batch = session.outgoing.begin_send();
        // Window probes echo the last ACK of the flush, even if it went
        // out in an earlier datagram.
        let echo = session.receiver.acks().back().copied();
        Self::start(
            session,
            Scope::Full {
                batch,
                echo,
                probes: 0,
            },
        )
    }

    pub(super) fn acks_only(session: &'a mut Session) -> Self {
        Self::start(session, Scope::Acks)
    }

    fn start(session: &'a mut Session, scope: Scope) -> Self {
        session.datagram.clear();
        let mut flush = Self {
            session,
            scope,
            acks: 0,
        };
        flush.prepare();
        flush
    }

    /// The same bytes remain available until the next successful write.
    /// With pacing, `None` may end a burst while data is still queued.
    /// Ask the session for its next update after dropping this flush.
    pub fn datagram(&self) -> Option<&[u8]> {
        let bytes = self.session.datagram.bytes(&self.session.outgoing);
        if bytes.is_empty() {
            None
        } else {
            Some(bytes)
        }
    }

    /// Commit only this datagram at the transport's actual send time.
    /// Call immediately after successful handoff, before any further wait.
    /// The next datagram uses this instant for its timestamp. Peer delivery
    /// still requires an ACK. After the last datagram this has no effect.
    pub fn advance(&mut self, sent_at: Instant) {
        let Some(len) = self.datagram().map(<[u8]>::len) else {
            return;
        };
        let session = &mut self.session;
        let timestamp = session.clock.timestamp();
        session.clock.observe(sent_at);
        let at = session.clock.now();
        if self.acks > 0 {
            session.receiver.sent_acks(self.acks);
        }
        if let Scope::Full { batch, probes, .. } = &mut self.scope {
            if let Some(rate) = session.outgoing.config().pacing_rate() {
                if session.datagram.has_data() {
                    session.pacer.sent(at, len, rate);
                }
            }
            session.outgoing.probes_sent(*probes, at);
            *probes = 0;
            let sent = Sent { at, timestamp };
            for plan in session.datagram.take_plans() {
                session.outgoing.sent(batch, sent, plan);
            }
        }
        self.acks = 0;

        session.datagram.clear();
        self.prepare();
    }

    fn prepare(&mut self) {
        if matches!(self.scope, Scope::Empty) {
            return;
        }
        let session = &mut self.session;
        let header = Header {
            conversation_id: session.conversation_id(),
            command: Command::Data,
            fragments_remaining: 0,
            receive_window: session.receiver.unused_window(),
            timestamp: session.clock.timestamp(),
            sequence_number: crate::SequenceNumber::default(),
            next_expected_sequence_number: session.receiver.next(),
        };
        for &ack in session.receiver.acks() {
            if !session
                .datagram
                .push(Self::control(header, Command::Ack, Some(ack)))
            {
                return;
            }
            self.acks += 1;
        }
        let Scope::Full {
            batch,
            probes,
            echo,
        } = &mut self.scope
        else {
            return;
        };
        for command in session.outgoing.probes() {
            if !session.datagram.push(Self::control(header, command, *echo)) {
                return;
            }
            *probes += 1;
        }
        let mut queued = 0;
        let now = session.clock.now();
        if !session.pacer.admit(now, &mut session.outgoing, batch) {
            return;
        }
        while session.datagram.has_room() {
            let Some(candidate) = session.outgoing.next_due(batch, now, queued) else {
                break;
            };
            let plan = candidate.plan;
            if !session.datagram.push_data(candidate, header) {
                break;
            }
            batch.included(plan);
            if plan == Transmission::First {
                queued += 1;
            }
        }
    }

    fn control(mut header: Header, command: Command, echo: Option<PendingAck>) -> Segment<'static> {
        header.command = command;
        header.sequence_number = echo.map(|ack| ack.sequence_number).unwrap_or_default();
        header.timestamp = echo.map(|ack| ack.timestamp).unwrap_or_default();
        Segment {
            header,
            payload: &[],
        }
    }
}

impl Drop for Flush<'_> {
    fn drop(&mut self) {
        let session = &mut self.session;
        session.datagram.clear();
        if let Scope::Full { batch, .. } = std::mem::replace(&mut self.scope, Scope::Empty) {
            session.outgoing.finish_send(batch);
        }
    }
}
