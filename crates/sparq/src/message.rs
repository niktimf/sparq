use std::time::Instant;

use bytes::BytesMut;

use crate::outgoing::Payload;
use crate::session::Session;
use crate::settings::Mode;
use crate::{ConfigError, ConversationId, Flush, InputError, ReceiveError, SendError, Settings};

/// A reliable sequence of messages. Each read consumes one whole message.
#[derive(Debug)]
pub struct MessageSession(Session);

impl MessageSession {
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
        self.0.input_at(now, buf, Mode::Message)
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

    /// Queue a complete message, even if empty. Only a temporary shortage of
    /// slots returns [`SendError::WouldBlock`]. A message that needs more than
    /// 127 segments or more than the configured capacity is always rejected.
    pub fn send_message(&mut self, buf: &[u8]) -> Result<(), SendError> {
        self.0.send_message(Payload::Slice(buf))
    }

    /// Transfer the whole message on success. An error leaves the buffer intact.
    pub fn send_message_buffer(&mut self, buf: &mut BytesMut) -> Result<(), SendError> {
        self.0.send_message(Payload::Buffer(buf))
    }

    /// Copy one complete message. An error consumes nothing.
    pub fn recv_message(&mut self, buf: &mut [u8]) -> Result<usize, ReceiveError> {
        self.0.recv_message(buf)
    }

    /// Take one message, avoiding a copy if it fits in one fragment.
    pub fn recv_message_owned(&mut self) -> Result<Box<[u8]>, ReceiveError> {
        self.0.recv_message_owned()
    }

    /// Length in bytes. An inconsistent countdown requires closing the session.
    pub fn next_message_len(&self) -> Result<usize, ReceiveError> {
        self.0.next_message_len()
    }
}
