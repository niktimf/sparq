use std::time::{Duration, Instant};

use sparq_wire::KCP_OVERHEAD;

use super::conversation::ConversationId;
use super::datagram::{Datagram, Mtu};
use super::flush::Flush;
use super::input::{Input, Segments};
use crate::incoming::Receiver;
use crate::outgoing::Outgoing;
use crate::serial::{SequenceNumber, Timestamp};
use crate::settings::{FastResend, Mode, Settings};
use crate::time::{ceil_millis, Clock, Reading};
use crate::KcpResult;

/// KCP state for a single conversation.
///
/// Both peers must use the same conversation ID. The default session uses
/// ID zero and preserves message boundaries.
#[derive(Debug)]
pub struct Session {
    conversation_id: ConversationId,
    mode: Mode,
    pub(super) clock: Clock,
    pub(super) outgoing: Outgoing,
    pub(super) receiver: Receiver,
    pub(super) datagram: Datagram,
}

impl Default for Session {
    fn default() -> Self {
        Self::new(ConversationId::default())
    }
}

impl Session {
    /// Create a session that preserves message boundaries.
    pub fn new(conversation_id: ConversationId) -> Self {
        Self::with_mode(conversation_id, Mode::Message)
    }

    /// Create a byte stream session that can combine consecutive writes.
    pub fn new_stream(conversation_id: ConversationId) -> Self {
        Self::with_mode(conversation_id, Mode::Stream)
    }

    /// The conversation ID stays fixed for the lifetime of the session.
    #[inline]
    pub fn conversation_id(&self) -> ConversationId {
        self.conversation_id
    }

    /// Change the maximum transmission unit in bytes (default 1400).
    ///
    /// # Errors
    /// Returns [`Error::MtuTooSmall`](crate::Error::MtuTooSmall) if the MTU
    /// is below 50 bytes and
    /// [`Error::MtuTooLarge`](crate::Error::MtuTooLarge) if the maximum
    /// payload length exceeds `u32::MAX`. On 32-bit targets, sparq also
    /// rejects an MTU if `3 * (mtu + KCP_OVERHEAD)` exceeds `isize::MAX`.
    /// The buffer size formula came from kcp 0.6.0. sparq added the check.
    pub fn set_mtu(&mut self, mtu: usize) -> KcpResult<()> {
        let mtu = Mtu::try_from(mtu)?;
        self.datagram.set_mtu(mtu);
        Ok(())
    }

    /// Get MTU
    #[inline]
    pub fn mtu(&self) -> usize {
        self.datagram.mtu().get()
    }

    /// Maximum Segment Size
    #[inline]
    pub fn mss(&self) -> usize {
        self.datagram.mtu().mss()
    }

    /// KCP header size
    #[inline]
    pub fn header_len() -> usize {
        KCP_OVERHEAD
    }

    /// Whether the session is in stream mode.
    #[inline]
    pub fn is_stream(&self) -> bool {
        self.mode == Mode::Stream
    }

    /// Set the update interval in milliseconds, clamped to 10..=5000.
    pub fn set_interval(&mut self, interval: u32) {
        self.clock
            .set_interval(Duration::from_millis(u64::from(interval)));
    }

    /// Set the latency mode and update interval in milliseconds.
    ///
    /// A positive `resend` sets the fast resend threshold. Zero disables it
    /// and a negative value leaves it unchanged. Set `nc` to disable
    /// congestion control. A negative `interval` selects the shortest one.
    /// See [`Settings`] for the named form.
    pub fn set_nodelay(&mut self, nodelay: bool, interval: i32, resend: i32, nc: bool) {
        let settings = self.settings().with_nodelay(nodelay, interval, resend, nc);
        self.set_settings(settings);
    }

    /// Current retransmission and flush settings.
    pub fn settings(&self) -> Settings {
        self.outgoing.settings(self.clock.interval())
    }

    /// Apply `settings`. The latency resets the minimum retransmission
    /// timeout set by [`Self::set_rx_minrto`].
    pub fn set_settings(&mut self, settings: Settings) {
        self.outgoing.apply(settings);
        self.clock.set_interval(settings.interval);
    }

    /// Set the minimum retransmission timeout in milliseconds.
    #[inline]
    pub fn set_rx_minrto(&mut self, rto: u32) {
        self.outgoing
            .set_minimum_timeout(Duration::from_millis(u64::from(rto)));
    }

    /// Set the fast resend threshold; zero disables fast resend.
    #[inline]
    pub fn set_fast_resend(&mut self, fr: u32) {
        self.outgoing.set_fast_resend(FastResend::from(fr));
    }

    /// Set window sizes in segments. Zero leaves a window unchanged.
    /// The receive window holds at least 128 segments.
    pub fn set_wndsize(&mut self, sndwnd: u16, rcvwnd: u16) {
        if sndwnd > 0 {
            self.outgoing.set_window(sndwnd);
        }

        if rcvwnd > 0 {
            self.receiver.set_window(rcvwnd.max(Receiver::MIN_WINDOW));
        }
    }

    /// `snd_wnd` Send window
    #[inline]
    pub fn snd_wnd(&self) -> u16 {
        self.outgoing.window()
    }

    /// `rcv_wnd` Receive window
    #[inline]
    pub fn rcv_wnd(&self) -> u16 {
        self.receiver.window()
    }

    /// Number of queued and unacknowledged segments.
    #[inline]
    pub fn wait_snd(&self) -> usize {
        self.outgoing.waiting()
    }

    /// Get `rmt_wnd`, remote window size
    #[inline]
    pub fn rmt_wnd(&self) -> u16 {
        self.outgoing.remote_window()
    }

    /// Set maximum resend times
    #[inline]
    pub fn set_maximum_resend_times(&mut self, dead_link: u32) {
        self.outgoing.set_dead_link(dead_link);
    }

    /// Whether a segment reached the transmission limit.
    #[inline]
    pub fn is_dead_link(&self) -> bool {
        self.outgoing.is_dead_link()
    }

    /// Queues data for transmission and returns the number of bytes accepted.
    ///
    /// In stream mode, a large write may only fill the last queued segment.
    /// After a short write of `n` bytes, retry `&buf[n..]` in smaller chunks.
    ///
    /// # Errors
    ///
    /// Returns [`Error::MessageTooLarge`](crate::Error::MessageTooLarge) if
    /// the write needs 128 or more new segments and no bytes were accepted.
    pub fn send(&mut self, buf: &[u8]) -> KcpResult<usize> {
        let mss = self.mss();
        self.outgoing.enqueue(buf, mss, self.mode)
    }

    /// Move contiguous segments into the receive queue while space remains.
    pub fn move_buf(&mut self) {
        self.receiver.move_ready();
    }

    /// Copy the next message into `buf` and return its size in bytes.
    ///
    /// # Errors
    /// If the message is incomplete, the queue is empty, or `buf` is too
    /// small, the receive queue remains unchanged.
    pub fn recv(&mut self, buf: &mut [u8]) -> KcpResult<usize> {
        self.receive(|receiver| receiver.recv(buf))
    }

    /// Take ownership of the next message. If it fits in one fragment,
    /// its buffer is returned without copying. Multiple fragments are
    /// joined in one allocation.
    ///
    /// # Errors
    /// Returns an error without consuming any fragments if the queue is
    /// empty or the message is incomplete.
    pub fn recv_owned(&mut self) -> KcpResult<Box<[u8]>> {
        self.receive(Receiver::recv_owned)
    }

    fn receive<T>(&mut self, read: impl FnOnce(&mut Receiver) -> KcpResult<T>) -> KcpResult<T> {
        let was_full = self.receiver.is_full();
        let result = read(&mut self.receiver)?;
        // Tell the peer that a previously full window has reopened.
        if was_full && !self.receiver.is_full() {
            self.outgoing.tell_window();
        }
        Ok(result)
    }

    /// Return the size of the next message in bytes without consuming it.
    ///
    /// # Errors
    /// Returns [`Error::NoMessage`](crate::Error::NoMessage) for an empty
    /// queue or [`Error::IncompleteMessage`](crate::Error::IncompleteMessage)
    /// while more fragments are needed.
    pub fn peeksize(&self) -> KcpResult<usize> {
        self.receiver.peek_size()
    }

    /// Process one datagram and return the number of bytes consumed.
    /// A trailing partial header after a complete segment is ignored.
    ///
    /// # Errors
    /// A short datagram, unexpected conversation ID, invalid segment length
    /// or unknown command stops processing. Earlier segments remain applied.
    pub fn input(&mut self, buf: &[u8]) -> KcpResult<usize> {
        let mss = self.mss();
        let mut segments = Segments::new(buf)?;
        let mut input = Input::new(&mut self.outgoing, &mut self.receiver, &self.clock);
        while let Some(segment) = segments.next_segment(self.conversation_id)? {
            input.apply(segment);
        }
        input.finish(mss);
        Ok(segments.consumed())
    }

    /// Set the clock in milliseconds and flush if the deadline has arrived.
    /// Before the deadline the returned [`Flush`] has no datagrams.
    /// See [`Self::check`] for scheduling the next update.
    ///
    /// The session's time advances by the difference from the previous
    /// `current`, which may wrap past `u32::MAX`. A clock that went back,
    /// or went 2^31 ms or more ahead, leaves the session's time unchanged.
    ///
    /// # Errors
    /// A segment payload must fit in the wire length field.
    pub fn update(&mut self, current: u32) -> KcpResult<Flush<'_>> {
        let current = Timestamp::from_millis(current);
        let tick = self.clock.advance(Reading::Millis(current));
        Flush::after(self, tick)
    }

    /// Like [`Self::update`] with a monotonic clock. The session's time
    /// advances by the time since the previous `now`, however long it is,
    /// and header timestamps count milliseconds from the first update.
    /// See [`Self::check_at`] for scheduling the next update.
    ///
    /// Switching between `update` and `update_at` does not advance the
    /// session's time.
    ///
    /// # Errors
    /// A segment payload must fit in the wire length field.
    pub fn update_at(&mut self, now: Instant) -> KcpResult<Flush<'_>> {
        let tick = self.clock.advance(Reading::Instant(now));
        Flush::after(self, tick)
    }

    /// Flush buffered bytes, pending ACKs, window probes and data in order.
    ///
    /// # Errors
    /// Requires a prior [`Self::update`] and representable segment lengths.
    pub fn flush(&mut self) -> KcpResult<Flush<'_>> {
        Flush::full(self)
    }

    /// Yield a datagram only when the next ACK would exceed the MTU.
    /// The last buffer stays in the session even when exactly full.
    ///
    /// # Errors
    /// Requires a prior [`Self::update`].
    pub fn flush_ack(&mut self) -> KcpResult<Flush<'_>> {
        Flush::acks_only(self)
    }

    /// Return the delay in milliseconds until the next [`Self::update`].
    /// Recompute after receiving a datagram or queuing more data.
    pub fn check(&self, current: u32) -> u32 {
        let current = Timestamp::from_millis(current);
        let wait = self.wait(Reading::Millis(current));
        ceil_millis(wait)
    }

    /// Return when [`Self::update_at`] is next due, not earlier than `now`.
    /// Recompute after receiving a datagram or queuing more data.
    pub fn check_at(&self, now: Instant) -> Instant {
        let wait = self.wait(Reading::Instant(now));
        now.checked_add(wait).unwrap_or(now)
    }

    fn with_mode(conversation_id: ConversationId, mode: Mode) -> Self {
        let first = SequenceNumber::default();
        Self {
            conversation_id,
            mode,
            clock: Clock::default(),
            outgoing: Outgoing::new(first),
            receiver: Receiver::new(first, Receiver::MIN_WINDOW),
            datagram: Datagram::new(Mtu::DEFAULT),
        }
    }

    // Until the next flush or the earliest retransmission.
    fn wait(&self, reading: Reading) -> Duration {
        let at = self.clock.moment_at(reading);
        self.clock
            .until_flush(at)
            .map_or(Duration::ZERO, |limit| self.outgoing.wait(at, limit))
    }
}

#[cfg(test)]
mod tests {
    use assert2::{assert, check};
    use rstest::rstest;

    use crate::incoming::Receiver;
    use crate::outgoing::Outgoing;
    use crate::serial::SequenceNumber;
    use crate::wire::get_sn;
    use crate::{ConversationId, Flush, Session};

    const FIRST: u32 = u32::MAX - 1;

    fn take_packets(mut flush: Flush<'_>) -> Vec<Vec<u8>> {
        let mut packets = Vec::new();
        while let Some(packet) = flush.datagram() {
            packets.push(packet.to_vec());
            flush.advance().unwrap();
        }
        packets
    }

    // Each full-sized PUSH occupies a separate datagram.
    fn numbers(packets: &[Vec<u8>]) -> Vec<u32> {
        packets.iter().map(|packet| get_sn(packet)).collect()
    }

    #[rstest]
    #[case::before_wrap(1, [FIRST, 0, 1])]
    #[case::at_wrap(2, [FIRST, u32::MAX, 1])]
    #[case::after_wrap(3, [FIRST, u32::MAX, 0])]
    fn only_unacknowledged_segments_are_retransmitted_across_sequence_wrap(
        #[case] delivered: usize,
        #[case] expected: [u32; 3],
    ) {
        let mut sut = Session::new_stream(ConversationId::new(7));
        // Reaching the turn through the API would take 2^32 segments.
        // Replacing the sending half resets its settings, so they follow.
        let first = SequenceNumber::from(FIRST);
        sut.outgoing = Outgoing::new(first);
        sut.set_mtu(256).unwrap();
        sut.set_nodelay(true, 20, 0, true);
        let mut peer = Session::new_stream(ConversationId::new(7));
        peer.receiver = Receiver::new(first, peer.rcv_wnd());
        sut.send(&vec![0; 4 * sut.mss()]).unwrap();
        let packets = take_packets(sut.update(0).unwrap());
        assert!(numbers(&packets) == [FIRST, u32::MAX, 0, 1]);
        peer.input(&packets[delivered]).unwrap();
        let replies = take_packets(peer.update(0).unwrap());
        assert!(let [ack] = replies.as_slice());

        sut.input(ack).unwrap();
        let retries = take_packets(sut.update(200).unwrap());

        check!(sut.wait_snd() == 3);
        check!(numbers(&retries) == expected);
    }
}
