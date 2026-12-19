use std::time::Instant;

use bytes::BytesMut;

use crate::outgoing::Payload;
use crate::session::Session;
use crate::settings::Mode;
use crate::{ConfigError, ConversationId, Flush, InputError, Settings, WouldBlock};

/// A reliable byte stream. Writes can be combined or split across reads.
#[derive(Debug)]
pub struct StreamSession(Session);

impl StreamSession {
    /// Both peers must agree on the conversation ID and delivery mode.
    pub fn new(id: ConversationId, settings: Settings, now: Instant) -> Result<Self, ConfigError> {
        let session = Session::new(id, settings, now)?;
        Ok(Self(session))
    }

    pub fn conversation_id(&self) -> ConversationId {
        self.0.conversation_id()
    }

    pub fn settings(&self) -> Settings {
        self.0.settings()
    }

    /// Maximum outgoing datagram size in bytes.
    pub fn mtu(&self) -> usize {
        self.0.mtu()
    }

    /// Maximum outgoing payload per segment in bytes.
    pub fn mss(&self) -> usize {
        self.0.mss()
    }

    /// Current queue sizes, timing estimates and cumulative counters.
    pub fn stats(&self) -> crate::Stats {
        self.0.stats()
    }

    /// Stays true once an accepted transmission reaches the attempt limit.
    /// The caller decides when to close the transport.
    pub fn is_dead_link(&self) -> bool {
        self.0.is_dead_link()
    }

    /// Apply all changes together. An error leaves the session unchanged.
    /// Lowering the MTU requires an idle sender. Changing the incoming datagram
    /// limit requires empty receive queues. A smaller send capacity must still
    /// fit all buffered and unacknowledged segments.
    pub fn set_settings(&mut self, settings: Settings, now: Instant) -> Result<(), ConfigError> {
        self.0.set_settings(settings, now)
    }

    /// Process one datagram. On a malformed segment earlier segments remain
    /// applied. A trailing partial header is excluded from the returned length.
    /// An oversized datagram is rejected in full before advancing the clock.
    pub fn input_at(&mut self, now: Instant, buf: &[u8]) -> Result<usize, InputError> {
        self.0.input_at(now, buf, Mode::Stream)
    }

    /// Next periodic flush or earlier paced continuation, never before `now`.
    /// Recompute after input, output, writes and configuration changes.
    pub fn next_update_at(&self, now: Instant) -> Instant {
        self.0.next_update_at(now)
    }

    /// Flush on a periodic tick or when pacing allows deferred data to resume.
    /// Resuming between ticks preserves the periodic schedule.
    pub fn update_at(&mut self, now: Instant) -> Flush<'_> {
        self.0.update_at(now)
    }

    /// Force a full flush, including pending ACKs and window probes.
    /// An early flush respects pacing and keeps the periodic deadline.
    /// Use this method to retry after a definite transport refusal.
    pub fn flush_at(&mut self, now: Instant) -> Flush<'_> {
        self.0.flush_at(now)
    }

    /// Flush all pending ACKs without changing the periodic schedule.
    pub fn flush_acks_at(&mut self, now: Instant) -> Flush<'_> {
        self.0.flush_acks_at(now)
    }

    /// Bytes available before the first gap, including data behind a full window.
    pub fn readable_bytes(&self) -> usize {
        self.0.readable_bytes()
    }

    /// Bytes a write can accept now, including space in the last queued segment.
    pub fn write_capacity(&self) -> usize {
        self.0.write_capacity()
    }

    /// Accept as much as fits. Retry the unaccepted suffix after receiving ACKs.
    /// A nonempty write with no room returns [`WouldBlock`].
    pub fn write(&mut self, buf: &[u8]) -> Result<usize, WouldBlock> {
        self.0.write(Payload::Slice(buf))
    }

    /// Remove exactly the accepted prefix. Fragments may share the allocation
    /// until the last ACK.
    pub fn write_buffer(&mut self, buf: &mut BytesMut) -> Result<usize, WouldBlock> {
        self.0.write(Payload::Buffer(buf))
    }

    /// Fill as much of the buffer as possible. Only an empty buffer returns zero.
    /// A nonempty read without available data returns [`WouldBlock`]. The wire
    /// protocol has no end-of-stream marker.
    pub fn read(&mut self, buf: &mut [u8]) -> Result<usize, WouldBlock> {
        self.0.read(buf)
    }
}
