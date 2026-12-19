use std::num::{NonZeroU16, NonZeroU32};
use std::time::{Duration, Instant};

use bytes::BytesMut;

use super::datagram::{Datagram, Mtu};
use super::flush::Flush;
use super::input::{Input, Segments};
use crate::incoming::Receiver;
use crate::outgoing::Outgoing;
use crate::settings::{FastResend, Mode, Settings};
use crate::time::{ceil_millis, Clock, Reading};
use crate::{ConversationId, KcpResult, SequenceNumber, Timestamp};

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

    /// The maximum transmission unit in bytes.
    #[inline]
    pub fn mtu(&self) -> usize {
        self.datagram.mtu().get()
    }

    /// The largest payload of one segment in bytes.
    #[inline]
    pub fn mss(&self) -> usize {
        self.datagram.mtu().mss()
    }

    /// Whether the session is in stream mode.
    #[inline]
    pub fn is_stream(&self) -> bool {
        self.mode == Mode::Stream
    }

    /// Set the time between flushes, clamped to 10 ms..=5 s with
    /// millisecond precision. The next flush comes no later than one new
    /// interval after the last update.
    pub fn set_interval(&mut self, interval: Duration) {
        self.clock.set_interval(interval);
    }

    /// Current retransmission and flush settings.
    pub fn settings(&self) -> Settings {
        self.outgoing.settings(self.clock.interval())
    }

    /// Apply `settings`. The latency resets the minimum retransmission
    /// timeout set by [`Self::set_minimum_timeout`].
    pub fn set_settings(&mut self, settings: Settings) {
        self.outgoing.apply(settings);
        self.clock.set_interval(settings.interval);
    }

    /// Set the lower bound of the retransmission timeout until the next
    /// [`Self::set_settings`].
    #[inline]
    pub fn set_minimum_timeout(&mut self, minimum: Duration) {
        self.outgoing.set_minimum_timeout(minimum);
    }

    /// Set when a segment is resent after ACKs for later segments.
    #[inline]
    pub fn set_fast_resend(&mut self, fast_resend: FastResend) {
        self.outgoing.set_fast_resend(fast_resend);
    }

    /// Set the most segments in flight (default 32).
    #[inline]
    pub fn set_send_window(&mut self, window: NonZeroU16) {
        self.outgoing.set_window(window.get());
    }

    /// Set the most segments waiting for the application, at least 128
    /// (default 128). Segments that already arrived and fit the larger
    /// window join the receive queue at once.
    pub fn set_receive_window(&mut self, window: u16) {
        self.receiver.set_window(window.max(Receiver::MIN_WINDOW));
    }

    /// The most segments in flight.
    #[inline]
    pub fn send_window(&self) -> u16 {
        self.outgoing.window()
    }

    /// The most segments waiting for the application.
    #[inline]
    pub fn receive_window(&self) -> u16 {
        self.receiver.window()
    }

    /// Number of queued and unacknowledged segments.
    #[inline]
    pub fn pending_segments(&self) -> usize {
        self.outgoing.waiting()
    }

    /// Free receive window last advertised by the peer, in segments.
    #[inline]
    pub fn remote_window(&self) -> u16 {
        self.outgoing.remote_window()
    }

    /// Set how many times one segment may be sent before the link counts
    /// as dead (default 20).
    #[inline]
    pub fn set_max_transmissions(&mut self, transmissions: NonZeroU32) {
        self.outgoing.set_max_transmissions(transmissions);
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
        let mss = self.mss();
        self.outgoing.enqueue_buffer(data, mss, self.mode)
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
    /// empty, the message is incomplete, or its size exceeds `isize::MAX`.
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
    pub fn next_message_len(&self) -> KcpResult<usize> {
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
        self.datagram.retain_pending(&self.outgoing);
        let mut input = Input::new(&mut self.outgoing, &mut self.receiver, &self.clock);
        while let Some(segment) = segments.next_segment(self.conversation_id)? {
            input.apply(segment);
        }
        input.finish(mss);
        Ok(segments.consumed())
    }

    /// Set the clock in milliseconds and flush if the deadline has arrived.
    /// Before the deadline the returned [`Flush`] has no datagrams.
    /// See [`Self::update_delay`] for scheduling the next update.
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
    /// See [`Self::next_update_at`] for scheduling the next update.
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

    /// Return the delay in milliseconds until the next flush, when
    /// [`Self::update`] sends again. A retransmission timeout that expires
    /// earlier does not shorten the delay: the segment goes out in that
    /// flush. Recompute after changing the interval.
    pub fn update_delay(&self, current: u32) -> u32 {
        let current = Timestamp::from_millis(current);
        let wait = self.wait(Reading::Millis(current));
        ceil_millis(wait)
    }

    /// Return when the next flush is due for [`Self::update_at`], not
    /// earlier than `now`. Recompute after changing the interval.
    pub fn next_update_at(&self, now: Instant) -> Instant {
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

    // `update` resends only in a flush, so a retransmission timeout that
    // expires earlier is no reason to wake.
    fn wait(&self, reading: Reading) -> Duration {
        let at = self.clock.moment_at(reading);
        self.clock.until_flush(at).unwrap_or_default()
    }
}

#[cfg(test)]
mod tests {
    use assert2::{assert, check};
    use rstest::rstest;

    use std::time::Duration;

    use crate::incoming::Receiver;
    use crate::outgoing::Outgoing;
    use crate::wire::get_sn;
    use crate::{
        CongestionControl, ConversationId, FastResend, Flush, Latency, SequenceNumber, Session,
        Settings,
    };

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
    fn numbers(packets: &[Vec<u8>]) -> Vec<SequenceNumber> {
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
        sut.set_settings(Settings {
            latency: Latency::Low,
            interval: Duration::from_millis(20),
            fast_resend: FastResend::Off,
            congestion_control: CongestionControl::Disabled,
        });
        let mut peer = Session::new_stream(ConversationId::new(7));
        peer.receiver = Receiver::new(first, peer.receive_window());
        sut.send(&vec![0; 4 * sut.mss()]).unwrap();
        let packets = take_packets(sut.update(0).unwrap());
        assert!(numbers(&packets) == [FIRST, u32::MAX, 0, 1].map(SequenceNumber::from));
        peer.input(&packets[delivered]).unwrap();
        let replies = take_packets(peer.update(0).unwrap());
        assert!(let [ack] = replies.as_slice());

        sut.input(ack).unwrap();
        let retries = take_packets(sut.update(200).unwrap());

        check!(sut.pending_segments() == 3);
        check!(numbers(&retries) == expected.map(SequenceNumber::from));
    }
}
