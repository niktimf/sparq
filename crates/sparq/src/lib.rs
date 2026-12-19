//! Reliable, ordered delivery for a byte stream or a sequence of messages.
//! The caller supplies monotonic time and delivers each datagram exposed by
//! [`Flush`]. Use the same [`ConversationId`] and delivery mode on both ends.
//! The application authenticates packets and decides when to close the link.
//!
//! Use one monotonic clock per session. Construction sets its origin and
//! makes the first periodic update due immediately. A time earlier than the
//! last observed instant never moves the session backwards. Recompute the
//! next update after input, output, writes and configuration changes.
//!
//! # Example
//!
//! This example delivers a whole datagram directly to an in-memory peer.
//!
//! ```
//! use std::time::Instant;
//! use sparq::{ConversationId, Settings, StreamSession};
//!
//! let now = Instant::now();
//! let id = ConversationId::new(7);
//! let mut sender = StreamSession::new(id, Settings::default(), now)?;
//! let mut peer = StreamSession::new(id, Settings::default(), now)?;
//! assert_eq!(sender.write(b"hello")?, 5);
//!
//! let mut flush = sender.update_at(now);
//! while let Some(packet) = flush.datagram() {
//!     peer.input_at(now, packet)?;
//!     flush.advance(now);
//! }
//! let mut bytes = [0; 5];
//! assert_eq!(peer.read(&mut bytes)?, 5);
//! assert_eq!(&bytes, b"hello");
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```

mod error;
mod incoming;
mod message;
mod mtu;
mod outgoing;
mod session;
mod settings;
mod stats;
mod stream;
mod time;

pub use error::{ConfigError, InputError, ReceiveError, SendError, WouldBlock};
pub use message::MessageSession;
pub use session::Flush;
pub use settings::{AckPolicy, CongestionControl, FastResend, Latency, Settings};
pub use sparq_wire as wire;
pub use sparq_wire::{ConversationId, SequenceNumber, Timestamp};
pub use stats::{QueueStats, Stats};
pub use stream::StreamSession;
