use log::debug;
use sparq_wire::{Command, Header, Segment};

use super::datagram::Placement;
use super::state::Session;
use crate::outgoing::{SendBatch, Stamp};
use crate::time::Tick;
use crate::{Error, KcpResult};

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
        control: Segment<'static>,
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
/// use sparq_core::Session;
///
/// let mut sender = Session::new(1);
/// let mut peer = Session::new(1);
/// sender.set_nodelay(true, 10, 0, true);
/// sender.send(b"hello")?;
///
/// let mut flush = sender.update(0)?;
/// while let Some(packet) = flush.datagram() {
///     peer.input(packet)?;
///     flush.advance()?;
/// }
/// assert_eq!(peer.peeksize()?, 5);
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
        self.resume.as_ref().map(|_| self.session.datagram.bytes())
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
            Resume::Probe { index, control } => Self::fill_probes(session, index, control)?,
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
        let resume = Self::fill_acks(session, 0, scope)?;
        Ok(Self { session, resume })
    }

    // ACKs and window probes share this header and differ in the command,
    // the echoed number and the time.
    fn control_segment(session: &Session) -> KcpResult<Segment<'static>> {
        if !session.clock.is_started() {
            debug!("flush updated() must be called at least once");
            return Err(Error::NeedUpdate);
        }

        let wnd = session.receiver.unused_window();
        let una = session.receiver.next().get();
        let header = Header {
            conv: session.conversation.id(),
            cmd: Command::Ack,
            frg: 0,
            wnd,
            ts: 0,
            sn: 0,
            una,
        };
        Ok(Segment {
            header,
            payload: &[],
        })
    }

    fn fill_acks(session: &mut Session, start: usize, scope: Scope) -> KcpResult<Option<Resume>> {
        let mut control = Self::control_segment(session)?;
        for (index, ack) in session.receiver.acks().iter().enumerate().skip(start) {
            control.header.sn = ack.sn.get();
            control.header.ts = ack.ts.as_millis();
            if session.datagram.push(&control)? == Placement::NextDatagram {
                return Ok(Some(Resume::Ack { index, scope }));
            }
        }
        session.receiver.clear_acks();
        if matches!(scope, Scope::AcksOnly) {
            return Ok(None);
        }
        session.outgoing.schedule_probe(session.clock.now());
        // Both probes echo the last ACK's sequence number and timestamp.
        Self::fill_probes(session, 0, control)
    }

    fn fill_probes(
        session: &mut Session,
        start: usize,
        mut control: Segment<'static>,
    ) -> KcpResult<Option<Resume>> {
        for (index, command) in session.outgoing.probes().enumerate().skip(start) {
            control.header.cmd = command;
            if session.datagram.push(&control)? == Placement::NextDatagram {
                return Ok(Some(Resume::Probe { index, control }));
            }
        }
        session.outgoing.clear_probes();
        let stamp = Stamp {
            conv: control.header.conv,
            now: session.clock.now(),
            ts: session.clock.timestamp(),
            window: control.header.wnd,
            una: session.receiver.next(),
        };
        let batch = session.outgoing.begin_send(stamp);
        Self::fill_data(session, batch)
    }

    fn fill_data(session: &mut Session, mut batch: SendBatch) -> KcpResult<Option<Resume>> {
        while let Some(segment) = session.outgoing.next_due(&mut batch) {
            if session.datagram.push(&segment)? == Placement::NextDatagram {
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
