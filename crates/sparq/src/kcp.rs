use std::fmt::{self, Debug};
use std::io::{self, Write};
use std::time::Instant;

use sparq_core::{ConversationId, Flush, Session, Settings};
#[cfg(feature = "tokio")]
use tokio::io::{AsyncWrite, AsyncWriteExt};

use crate::{Error, KcpResult};

// Trace every write attempt, including retries after short writes.
struct TraceWriter<'a, O>(&'a mut O);

impl<O: Write> Write for TraceWriter<'_, O> {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        log::trace!("[RO] {} bytes", data.len());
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

    /// Moves consecutive segments into the receive queue as space permits.
    pub fn move_buf(&mut self) {
        self.session.move_buf();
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
    /// empty or the message is incomplete.
    pub fn recv_owned(&mut self) -> KcpResult<Box<[u8]>> {
        self.session.recv_owned().map_err(Error::from)
    }

    /// Returns the next message size in bytes without consuming it.
    pub fn peeksize(&self) -> KcpResult<usize> {
        self.session.peeksize().map_err(Error::from)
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

    /// Returns the ID fixed at session creation.
    #[inline]
    pub fn conversation_id(&self) -> ConversationId {
        self.session.conversation_id()
    }

    /// Processes an incoming datagram and returns the number of bytes parsed.
    pub fn input(&mut self, buf: &[u8]) -> KcpResult<usize> {
        self.session.input(buf).map_err(Error::from)
    }

    /// Returns the delay in milliseconds until the next update, assuming
    /// no intervening calls to [`Self::input`] or [`Self::send`].
    pub fn check(&self, current: u32) -> u32 {
        self.session.check(current)
    }

    /// Returns when [`Self::update_at`] is next due, not earlier than `now`,
    /// assuming no intervening calls to [`Self::input`] or [`Self::send`].
    pub fn check_at(&self, now: Instant) -> Instant {
        self.session.check_at(now)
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

    /// Sets the update interval in milliseconds.
    pub fn set_interval(&mut self, interval: u32) {
        self.session.set_interval(interval);
    }

    /// Configures low-latency operation, e.g. `set_nodelay(true, 20, 2, true)`.
    ///
    /// - `nodelay` enables no-delay mode (off by default).
    /// - `interval` sets the update interval in milliseconds (default 100).
    /// - `resend` sets the fast resend threshold (zero disables it by default).
    /// - `nc` disables congestion control when true (default false).
    pub fn set_nodelay(&mut self, nodelay: bool, interval: i32, resend: i32, nc: bool) {
        self.session.set_nodelay(nodelay, interval, resend, nc);
    }

    /// Returns the retransmission and flush settings.
    pub fn settings(&self) -> Settings {
        self.session.settings()
    }

    /// Applies retransmission and flush settings. The latency resets the
    /// minimum timeout set by [`Self::set_rx_minrto`].
    pub fn set_settings(&mut self, settings: Settings) {
        self.session.set_settings(settings);
    }

    /// Sets the send and receive windows in segments (defaults 32 and 128).
    pub fn set_wndsize(&mut self, sndwnd: u16, rcvwnd: u16) {
        self.session.set_wndsize(sndwnd, rcvwnd);
    }

    /// Returns the send window in segments.
    #[inline]
    pub fn snd_wnd(&self) -> u16 {
        self.session.snd_wnd()
    }

    /// Returns the receive window in segments.
    #[inline]
    pub fn rcv_wnd(&self) -> u16 {
        self.session.rcv_wnd()
    }

    /// Counts queued and unacknowledged segments.
    #[inline]
    pub fn wait_snd(&self) -> usize {
        self.session.wait_snd()
    }

    /// Returns the remote receive window in segments.
    #[inline]
    pub fn rmt_wnd(&self) -> u16 {
        self.session.rmt_wnd()
    }

    /// Sets the minimum retransmission timeout in milliseconds.
    #[inline]
    pub fn set_rx_minrto(&mut self, rto: u32) {
        self.session.set_rx_minrto(rto);
    }

    /// Sets the fast resend threshold.
    #[inline]
    pub fn set_fast_resend(&mut self, fr: u32) {
        self.session.set_fast_resend(fr);
    }

    /// Returns the KCP header size in bytes.
    #[inline]
    pub fn header_len() -> usize {
        Session::header_len()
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

    /// Sets the transmission count at which a link is considered dead.
    #[inline]
    pub fn set_maximum_resend_times(&mut self, dead_link: u32) {
        self.session.set_maximum_resend_times(dead_link);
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
    /// Call every 10 to 100 ms or use [`Self::check`] to schedule updates.
    /// See [`Session::update`] for a clock that goes back.
    pub fn update(&mut self, current: u32) -> KcpResult<()> {
        Self::write_datagrams(&mut self.output, self.session.update(current)?)
    }

    /// Updates the clock from a monotonic `now` and flushes if due.
    /// Use [`Self::check_at`] to schedule updates. See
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
impl<Output: AsyncWrite + Unpin> Kcp<Output> {
    /// Packs pending ACKs, writing a datagram only when another ACK
    /// would exceed the MTU. The last batch stays buffered until a flush.
    pub async fn async_flush_ack(&mut self) -> KcpResult<()> {
        Self::async_write_datagrams(&mut self.output, self.session.flush_ack()?).await
    }

    /// Writes pending ACKs, window probes and data.
    pub async fn async_flush(&mut self) -> KcpResult<()> {
        Self::async_write_datagrams(&mut self.output, self.session.flush()?).await
    }

    /// Updates the clock in milliseconds and flushes if due.
    /// Call every 10 to 100 ms or use [`Self::check`] to schedule updates.
    pub async fn async_update(&mut self, current: u32) -> KcpResult<()> {
        Self::async_write_datagrams(&mut self.output, self.session.update(current)?).await
    }

    /// Updates the clock from a monotonic `now` and flushes if due.
    /// Use [`Self::check_at`] to schedule updates.
    pub async fn async_update_at(&mut self, now: Instant) -> KcpResult<()> {
        Self::async_write_datagrams(&mut self.output, self.session.update_at(now)?).await
    }

    async fn async_write_datagrams(output: &mut Output, mut flush: Flush<'_>) -> KcpResult<()> {
        while let Some(datagram) = flush.datagram() {
            output.write_all(datagram).await?;
            flush.advance()?;
        }
        Ok(())
    }
}
