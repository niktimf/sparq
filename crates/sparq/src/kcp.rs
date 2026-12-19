use std::fmt::{self, Debug};
use std::io::{self, Write};
use std::num::{NonZeroU16, NonZeroU32};
use std::time::{Duration, Instant};

use bytes::BytesMut;
use sparq_core::{ConversationId, FastResend, Flush, Session, Settings};

#[cfg(feature = "tokio")]
pub use self::asynchronous::AsyncOutput;
use crate::{Error, KcpResult};

// Trace every write attempt, including retries after short writes.
struct TraceWriter<'a, O>(&'a mut O);

impl<O: Write> Write for TraceWriter<'_, O> {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        tracing::trace!(len = data.len(), "datagram write");
        self.0.write(data)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.0.flush()
    }
}

/// A KCP session and its output writer.
///
/// With `Output: Default`, the default session uses message mode and
/// conversation ID zero.
///
/// A write error or cancellation stops the current flush. Changes to
/// session state and any bytes already written are retained.
#[derive(Default)]
pub struct Kcp<Output> {
    session: Session,
    output: Output,
}

impl<Output> Debug for Kcp<Output> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.session.fmt(f)
    }
}

impl<Output> Kcp<Output> {
    /// Creates a message-mode session that writes datagrams to `output`.
    /// Both endpoints must use the same conversation ID.
    pub fn new(conversation_id: ConversationId, output: Output) -> Self {
        let session = Session::new(conversation_id);
        Self { session, output }
    }

    /// Creates a stream-mode session that writes datagrams to `output`.
    /// Both endpoints must use the same conversation ID.
    pub fn new_stream(conversation_id: ConversationId, output: Output) -> Self {
        let session = Session::new_stream(conversation_id);
        Self { session, output }
    }

    /// Receives the next message and returns the number of bytes copied.
    pub fn recv(&mut self, buf: &mut [u8]) -> KcpResult<usize> {
        self.session.recv(buf).map_err(Error::from)
    }

    /// Takes ownership of the next message. If it fits in one fragment,
    /// its buffer is returned without copying. Multiple fragments are
    /// joined in one allocation.
    ///
    /// # Errors
    /// Returns an error without consuming any fragments if the queue is
    /// empty, the message is incomplete, or its size exceeds `isize::MAX`.
    pub fn recv_owned(&mut self) -> KcpResult<Box<[u8]>> {
        self.session.recv_owned().map_err(Error::from)
    }

    /// Returns the next message size in bytes without consuming it.
    pub fn next_message_len(&self) -> KcpResult<usize> {
        self.session.next_message_len().map_err(Error::from)
    }

    /// Queues data for transmission and returns the number of bytes accepted.
    ///
    /// In stream mode, a large write may only fill the last queued segment.
    /// After a short write of `n` bytes, retry `&buf[n..]` in smaller chunks.
    ///
    /// # Errors
    ///
    /// Returns [`Error::MessageTooLarge`] if the write needs 128 or more new
    /// segments and no bytes were accepted.
    pub fn send(&mut self, buf: &[u8]) -> KcpResult<usize> {
        self.session.send(buf).map_err(Error::from)
    }

    /// Queues a prefix of `data`, removes it and returns its length.
    /// New segments take ownership of the bytes. In stream mode, filling
    /// the last queued segment copies bytes and may be the only progress.
    /// After a short write, retry the remaining bytes in smaller chunks.
    /// Empty input queues one empty message in message mode and does
    /// nothing in stream mode.
    ///
    /// Fragments can share the entire allocation until the last ACK.
    /// Prefer [`Self::send`] to reuse the buffer or avoid retaining unused
    /// capacity.
    ///
    /// # Errors
    /// If the write needs 128 or more new segments and no bytes fit,
    /// `MessageTooLarge` leaves both `data` and the queue unchanged.
    pub fn send_buffer(&mut self, data: &mut BytesMut) -> KcpResult<usize> {
        self.session.send_buffer(data).map_err(Error::from)
    }

    /// Returns the ID fixed at session creation.
    #[inline]
    pub fn conversation_id(&self) -> ConversationId {
        self.session.conversation_id()
    }

    /// Processes an incoming datagram and returns the number of bytes parsed.
    pub fn input(&mut self, buf: &[u8]) -> KcpResult<usize> {
        self.session.input(buf).map_err(Error::from)
    }

    /// Returns the delay in milliseconds until the next flush, when
    /// [`Self::update`] sends again. Received datagrams and queued data
    /// do not change it; a shorter interval does.
    pub fn update_delay(&self, current: u32) -> u32 {
        self.session.update_delay(current)
    }

    /// Returns when the next flush is due for [`Self::update_at`], not
    /// earlier than `now`. Received datagrams and queued data do not
    /// change it; a shorter interval does.
    pub fn next_update_at(&self, now: Instant) -> Instant {
        self.session.next_update_at(now)
    }

    /// Changes the maximum transmission unit in bytes (default 1400).
    ///
    /// # Errors
    ///
    /// Returns [`Error::MtuTooSmall`] if the MTU is below 50 bytes and
    /// [`Error::MtuTooLarge`] if the maximum payload length exceeds
    /// `u32::MAX`. On 32-bit targets, sparq also rejects an MTU if
    /// `3 * (mtu + KCP_OVERHEAD)` exceeds `isize::MAX`. The buffer size
    /// formula came from kcp 0.6.0. sparq added the check.
    pub fn set_mtu(&mut self, mtu: usize) -> KcpResult<()> {
        self.session.set_mtu(mtu).map_err(Error::from)
    }

    /// Returns the maximum transmission unit in bytes.
    #[inline]
    pub fn mtu(&self) -> usize {
        self.session.mtu()
    }

    /// Sets the time between flushes, clamped to 10 ms..=5 s with
    /// millisecond precision (default 100 ms). The next flush comes no
    /// later than one new interval after the last update.
    pub fn set_interval(&mut self, interval: Duration) {
        self.session.set_interval(interval);
    }

    /// Returns the retransmission and flush settings.
    pub fn settings(&self) -> Settings {
        self.session.settings()
    }

    /// Applies retransmission and flush settings. The latency resets the
    /// minimum timeout set by [`Self::set_minimum_timeout`].
    pub fn set_settings(&mut self, settings: Settings) {
        self.session.set_settings(settings);
    }

    /// Sets the most segments in flight (default 32).
    pub fn set_send_window(&mut self, window: NonZeroU16) {
        self.session.set_send_window(window);
    }

    /// Sets the most segments waiting for the application, at least 128
    /// (default 128). Segments that already arrived and fit the larger
    /// window join the receive queue at once.
    pub fn set_receive_window(&mut self, window: u16) {
        self.session.set_receive_window(window);
    }

    /// Returns the most segments in flight.
    #[inline]
    pub fn send_window(&self) -> u16 {
        self.session.send_window()
    }

    /// Returns the most segments waiting for the application.
    #[inline]
    pub fn receive_window(&self) -> u16 {
        self.session.receive_window()
    }

    /// Counts queued and unacknowledged segments.
    #[inline]
    pub fn pending_segments(&self) -> usize {
        self.session.pending_segments()
    }

    /// Returns the free receive window last advertised by the peer.
    #[inline]
    pub fn remote_window(&self) -> u16 {
        self.session.remote_window()
    }

    /// Sets the lower bound of the retransmission timeout until the next
    /// [`Self::set_settings`].
    #[inline]
    pub fn set_minimum_timeout(&mut self, minimum: Duration) {
        self.session.set_minimum_timeout(minimum);
    }

    /// Sets when a segment is resent after ACKs for later segments.
    #[inline]
    pub fn set_fast_resend(&mut self, fast_resend: FastResend) {
        self.session.set_fast_resend(fast_resend);
    }

    /// Returns whether the session uses stream mode.
    #[inline]
    pub fn is_stream(&self) -> bool {
        self.session.is_stream()
    }

    /// Returns the maximum segment payload in bytes.
    #[inline]
    pub fn mss(&self) -> usize {
        self.session.mss()
    }

    /// Sets how many times one segment may be sent before the link counts
    /// as dead (default 20).
    #[inline]
    pub fn set_max_transmissions(&mut self, transmissions: NonZeroU32) {
        self.session.set_max_transmissions(transmissions);
    }

    /// Returns whether a segment has reached the transmission limit.
    #[inline]
    pub fn is_dead_link(&self) -> bool {
        self.session.is_dead_link()
    }
}

impl<Output: Write> Kcp<Output> {
    /// Packs pending ACKs, writing a datagram only when another ACK
    /// would exceed the MTU. The last batch stays buffered until a flush.
    pub fn flush_ack(&mut self) -> KcpResult<()> {
        Self::write_datagrams(&mut self.output, self.session.flush_ack()?)
    }

    /// Writes pending ACKs, window probes and data.
    pub fn flush(&mut self) -> KcpResult<()> {
        Self::write_datagrams(&mut self.output, self.session.flush()?)
    }

    /// Updates the clock in milliseconds and flushes if due.
    /// Call every 10 to 100 ms or use [`Self::update_delay`] to schedule
    /// updates. See [`Session::update`] for a clock that goes back.
    pub fn update(&mut self, current: u32) -> KcpResult<()> {
        Self::write_datagrams(&mut self.output, self.session.update(current)?)
    }

    /// Updates the clock from a monotonic `now` and flushes if due.
    /// Use [`Self::next_update_at`] to schedule updates. See
    /// [`Session::update_at`] for how the session counts time.
    pub fn update_at(&mut self, now: Instant) -> KcpResult<()> {
        Self::write_datagrams(&mut self.output, self.session.update_at(now)?)
    }

    fn write_datagrams(output: &mut Output, mut flush: Flush<'_>) -> KcpResult<()> {
        let mut writer = TraceWriter(output);
        while let Some(datagram) = flush.datagram() {
            writer.write_all(datagram)?;
            flush.advance()?;
        }
        Ok(())
    }
}

#[cfg(feature = "tokio")]
mod asynchronous {
    use std::time::Instant;

    use sparq_core::Flush;
    use tokio::io::{AsyncWrite, AsyncWriteExt};

    use super::Kcp;
    use crate::KcpResult;

    /// Output that writes datagrams through Tokio's [`AsyncWrite`].
    ///
    /// The flush methods of `Kcp<AsyncOutput<W>>` are `async` and have
    /// the same names as the methods of a [`Kcp`] with a blocking
    /// [`std::io::Write`] output.
    #[derive(Debug, Default)]
    pub struct AsyncOutput<W>(pub W);

    impl<W: AsyncWrite + Unpin> Kcp<AsyncOutput<W>> {
        /// Packs pending ACKs, writing a datagram only when another ACK
        /// would exceed the MTU. The last batch stays buffered until a
        /// flush.
        pub async fn flush_ack(&mut self) -> KcpResult<()> {
            let flush = self.session.flush_ack()?;
            Self::write_datagrams(&mut self.output.0, flush).await
        }

        /// Writes pending ACKs, window probes and data.
        pub async fn flush(&mut self) -> KcpResult<()> {
            let flush = self.session.flush()?;
            Self::write_datagrams(&mut self.output.0, flush).await
        }

        /// Updates the clock in milliseconds and flushes if due.
        /// Call every 10 to 100 ms or use [`Self::update_delay`] to
        /// schedule updates.
        pub async fn update(&mut self, current: u32) -> KcpResult<()> {
            let flush = self.session.update(current)?;
            Self::write_datagrams(&mut self.output.0, flush).await
        }

        /// Updates the clock from a monotonic `now` and flushes if due.
        /// Use [`Self::next_update_at`] to schedule updates.
        pub async fn update_at(&mut self, now: Instant) -> KcpResult<()> {
            let flush = self.session.update_at(now)?;
            Self::write_datagrams(&mut self.output.0, flush).await
        }

        async fn write_datagrams(output: &mut W, mut flush: Flush<'_>) -> KcpResult<()> {
            while let Some(datagram) = flush.datagram() {
                output.write_all(datagram).await?;
                flush.advance()?;
            }
            Ok(())
        }
    }
}
