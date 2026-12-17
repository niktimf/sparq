use sparq_wire::{Command, Segment, KCP_OVERHEAD};

use super::{flush::SendBatch, Session, KCP_ASK_SEND, KCP_ASK_TELL};
use crate::KcpResult;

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
    Push {
        index: usize,
        batch: SendBatch,
    },
    Finish(SendBatch),
}

impl Flush<'_> {
    /// Borrow the same datagram until the next [`advance`](Self::advance).
    /// `None` ends this operation even if the session retained buffered ACKs.
    pub fn datagram(&self) -> Option<&[u8]> {
        self.resume.as_ref().map(|_| self.session.buf.as_ref())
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
        let session = &mut self.session;
        session.buf.clear();
        self.resume = match resume {
            Resume::Ack { index, scope } => session.fill_acks(index, scope)?,
            Resume::Probe { index, control } => session.fill_probes(index, control)?,
            Resume::Push { index, batch } => session.fill_data(batch, Some(index))?,
            Resume::Finish(batch) => {
                session.finish_send(batch);
                None
            }
        };
        Ok(())
    }
}

impl Session {
    /// Set the clock in milliseconds and flush if the deadline has arrived.
    /// Before the deadline the returned [`Flush`] has no datagrams.
    /// See [`Self::check`] for scheduling the next update.
    ///
    /// # Errors
    /// A segment payload must fit in the wire length field.
    pub fn update(&mut self, current: u32) -> KcpResult<Flush<'_>> {
        if self.advance_clock(current) {
            self.flush()
        } else {
            Ok(Flush {
                session: self,
                resume: None,
            })
        }
    }

    /// Flush buffered bytes, pending ACKs, window probes and data in order.
    ///
    /// # Errors
    /// Requires a prior [`Self::update`] and representable segment lengths.
    pub fn flush(&mut self) -> KcpResult<Flush<'_>> {
        self.start_flush(Scope::Full)
    }

    /// Yield a datagram only when the next ACK would exceed the MTU.
    /// The last buffer stays in the session even when exactly full.
    ///
    /// # Errors
    /// Requires a prior [`Self::update`].
    pub fn flush_ack(&mut self) -> KcpResult<Flush<'_>> {
        self.start_flush(Scope::AcksOnly)
    }

    fn start_flush(&mut self, scope: Scope) -> KcpResult<Flush<'_>> {
        let resume = self.fill_acks(0, scope)?;
        Ok(Flush {
            session: self,
            resume,
        })
    }

    fn fill_acks(&mut self, start: usize, scope: Scope) -> KcpResult<Option<Resume>> {
        let mut control = self.ack_segment()?;
        for (index, &(sn, ts)) in self.acklist.iter().enumerate().skip(start) {
            if needs_split(&self.buf, self.mtu, KCP_OVERHEAD) {
                return Ok(Some(Resume::Ack { index, scope }));
            }
            control.header.sn = sn;
            control.header.ts = ts;
            control.encode(&mut self.buf)?;
        }
        self.acklist.clear();
        if matches!(scope, Scope::AcksOnly) {
            return Ok(None);
        }
        self.probe_wnd_size();
        // Both probes echo the last ACK's sequence number and timestamp.
        self.fill_probes(0, control)
    }

    fn fill_probes(
        &mut self,
        start: usize,
        mut control: Segment<'static>,
    ) -> KcpResult<Option<Resume>> {
        let probes = [(KCP_ASK_SEND, Command::Wask), (KCP_ASK_TELL, Command::Wins)];
        for (index, (flag, command)) in probes.into_iter().enumerate().skip(start) {
            if self.probe & flag == 0 {
                continue;
            }
            if needs_split(&self.buf, self.mtu, KCP_OVERHEAD) {
                return Ok(Some(Resume::Probe { index, control }));
            }
            control.header.cmd = command;
            control.encode(&mut self.buf)?;
        }
        self.probe = 0;
        let batch = self.begin_send(control.header.wnd);
        self.fill_data(batch, None)
    }

    fn fill_data(
        &mut self,
        mut batch: SendBatch,
        prepared: Option<usize>,
    ) -> KcpResult<Option<Resume>> {
        let start = prepared.unwrap_or_default();
        for (index, pending) in self.snd_buf.iter_mut().enumerate().skip(start) {
            // The first PUSH after a split already has a running timer.
            if Some(index) != prepared && !batch.prepare(pending, &mut self.xmit) {
                continue;
            }
            let segment = pending.as_segment();
            if needs_split(&self.buf, self.mtu, segment.encoded_len()) {
                return Ok(Some(Resume::Push { index, batch }));
            }
            segment.encode(&mut self.buf)?;
            if pending.xmit >= self.dead_link {
                self.state = -1;
            }
        }
        if self.buf.is_empty() {
            self.finish_send(batch);
            Ok(None)
        } else {
            Ok(Some(Resume::Finish(batch)))
        }
    }
}

fn needs_split(buffer: &[u8], mtu: usize, next_len: usize) -> bool {
    // A segment queued before an MTU reduction still goes out whole.
    !buffer.is_empty() && next_len > mtu.saturating_sub(buffer.len())
}
