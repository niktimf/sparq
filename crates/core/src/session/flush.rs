use sparq_wire::{Command, Header, Segment};

use super::datagram::Placement;
use super::state::Session;
use crate::incoming::PendingAck;
use crate::outgoing::{SendBatch, Stamp};
use crate::time::Tick;
use crate::{ConversationId, Error, KcpResult, SequenceNumber};

/// What every ACK and window probe of one flush carries besides its
/// command and echo.
#[derive(Clone, Copy, Debug)]
struct Control {
    conversation_id: ConversationId,
    /// Free space in the receive window.
    window: u16,
    next_expected: SequenceNumber,
}

impl Control {
    /// A segment that echoes the number and time of `echo`, or zeros.
    fn segment(self, command: Command, echo: Option<PendingAck>) -> Segment<'static> {
        let (sequence_number, timestamp) = echo
            .map(|ack| (ack.sequence_number, ack.timestamp))
            .unwrap_or_default();
        let header = Header {
            conversation_id: self.conversation_id,
            command,
            fragments_remaining: 0,
            receive_window: self.window,
            timestamp,
            sequence_number,
            next_expected_sequence_number: self.next_expected,
        };
        Segment {
            header,
            payload: &[],
        }
    }
}

#[derive(Debug)]
enum Scope {
    AcksOnly,
    Full,
}

// Work deferred until the current datagram has been written.
#[derive(Debug)]
enum Resume {
    Ack {
        index: usize,
        scope: Scope,
    },
    Probe {
        index: usize,
        control: Control,
        echo: Option<PendingAck>,
    },
    Push(SendBatch),
    Finish(SendBatch),
}

/// One send operation borrowing the session's output buffer.
///
/// Send each entire [datagram](Self::datagram) before calling
/// [`advance`](Self::advance). On failure or cancellation, drop the flush.
/// This stops preparation without rolling back timers or partial writes.
///
/// # Examples
/// ```
/// use sparq_core::{CongestionControl, ConversationId, Session, Settings};
///
/// let mut sender = Session::new(ConversationId::new(1));
/// let mut peer = Session::new(ConversationId::new(1));
/// // With congestion control the first flush only opens the window.
/// sender.set_settings(Settings {
///     congestion_control: CongestionControl::Disabled,
///     ..Settings::default()
/// });
/// sender.send(b"hello")?;
///
/// let mut flush = sender.update(0)?;
/// while let Some(packet) = flush.datagram() {
///     peer.input(packet)?;
///     flush.advance()?;
/// }
/// assert_eq!(peer.next_message_len()?, 5);
/// # Ok::<(), sparq_core::Error>(())
/// ```
#[derive(Debug)]
#[must_use = "write each datagram and advance after success"]
pub struct Flush<'a> {
    session: &'a mut Session,
    resume: Option<Resume>,
}

impl<'a> Flush<'a> {
    /// Flush if the clock reached the deadline, otherwise yield nothing.
    pub(super) fn after(session: &'a mut Session, tick: Tick) -> KcpResult<Self> {
        match tick {
            Tick::Flush => Self::full(session),
            Tick::Wait => Ok(Self {
                session,
                resume: None,
            }),
        }
    }

    /// Pending ACKs, window probes and data in order.
    pub(super) fn full(session: &'a mut Session) -> KcpResult<Self> {
        Self::start(session, Scope::Full)
    }

    /// Only datagrams that the next ACK would overflow.
    pub(super) fn acks_only(session: &'a mut Session) -> KcpResult<Self> {
        Self::start(session, Scope::AcksOnly)
    }

    /// Borrow the same datagram until the next [`advance`](Self::advance).
    /// `None` ends this operation even if the session retained buffered ACKs.
    pub fn datagram(&self) -> Option<&[u8]> {
        self.resume
            .as_ref()
            .map(|_| self.session.datagram.bytes(&self.session.outgoing))
    }

    /// Confirm a successful write and prepare the next datagram.
    /// This has no effect once [`datagram`](Self::datagram) returns `None`.
    ///
    /// # Errors
    /// A segment whose payload exceeds the wire length field ends the flush.
    pub fn advance(&mut self) -> KcpResult<()> {
        let Some(resume) = self.resume.take() else {
            return Ok(());
        };
        let session = &mut *self.session;
        session.datagram.clear();
        self.resume = match resume {
            Resume::Ack { index, scope } => Self::fill_acks(session, index, scope)?,
            Resume::Probe {
                index,
                control,
                echo,
            } => Self::fill_probes(session, index, control, echo)?,
            Resume::Push(batch) => Self::fill_data(session, batch)?,
            Resume::Finish(batch) => {
                let mss = session.datagram.mtu().mss();
                session.outgoing.finish_send(batch, mss);
                None
            }
        };
        Ok(())
    }

    fn start(session: &'a mut Session, scope: Scope) -> KcpResult<Self> {
        session.datagram.retain_pending(&session.outgoing);
        let resume = Self::fill_acks(session, 0, scope)?;
        Ok(Self { session, resume })
    }

    fn control(session: &Session) -> KcpResult<Control> {
        if !session.clock.is_started() {
            return Err(Error::NeedUpdate);
        }
        let window = session.receiver.unused_window();
        Ok(Control {
            conversation_id: session.conversation_id(),
            window,
            next_expected: session.receiver.next(),
        })
    }

    fn fill_acks(session: &mut Session, start: usize, scope: Scope) -> KcpResult<Option<Resume>> {
        let control = Self::control(session)?;
        for (index, &ack) in session.receiver.acks().iter().enumerate().skip(start) {
            let segment = control.segment(Command::Ack, Some(ack));
            if session.datagram.push(&segment)? == Placement::NextDatagram {
                return Ok(Some(Resume::Ack { index, scope }));
            }
        }
        // KCP builds the probes from the header of the last ACK, so both
        // echo its number and time.
        let echo = session.receiver.acks().last().copied();
        session.receiver.clear_acks();
        if matches!(scope, Scope::AcksOnly) {
            return Ok(None);
        }
        session.outgoing.schedule_probe(session.clock.now());
        Self::fill_probes(session, 0, control, echo)
    }

    fn fill_probes(
        session: &mut Session,
        start: usize,
        control: Control,
        echo: Option<PendingAck>,
    ) -> KcpResult<Option<Resume>> {
        for (index, command) in session.outgoing.probes().enumerate().skip(start) {
            let segment = control.segment(command, echo);
            if session.datagram.push(&segment)? == Placement::NextDatagram {
                return Ok(Some(Resume::Probe {
                    index,
                    control,
                    echo,
                }));
            }
        }
        session.outgoing.probes_sent();
        let stamp = Stamp {
            conversation_id: control.conversation_id,
            now: session.clock.now(),
            timestamp: session.clock.timestamp(),
            window: control.window,
            next_expected: control.next_expected,
        };
        let batch = session.outgoing.begin_send(stamp);
        Self::fill_data(session, batch)
    }

    fn fill_data(session: &mut Session, mut batch: SendBatch) -> KcpResult<Option<Resume>> {
        while let Some((index, segment)) = session.outgoing.next_due(&mut batch) {
            let placement = session.datagram.push_data(index, segment, batch.stamp())?;
            if placement == Placement::NextDatagram {
                return Ok(Some(Resume::Push(batch)));
            }
            session.outgoing.sent(&mut batch);
        }
        if session.datagram.is_empty() {
            let mss = session.datagram.mtu().mss();
            session.outgoing.finish_send(batch, mss);
            Ok(None)
        } else {
            Ok(Some(Resume::Finish(batch)))
        }
    }
}
