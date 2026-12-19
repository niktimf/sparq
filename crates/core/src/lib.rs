//! KCP session state and datagram preparation.
//!
//! The caller supplies the time, as an [`Instant`](std::time::Instant) or
//! in KCP's wrapping milliseconds, and delivers each datagram exposed by
//! [`Flush`].

mod error;
mod incoming;
mod outgoing;
mod session;
mod settings;
mod time;

pub use error::{Error, KcpResult};
pub use session::{Flush, Session};
pub use settings::{CongestionControl, FastResend, Latency, Settings};
pub use sparq_wire as wire;
pub use sparq_wire::{ConversationId, SequenceNumber, Timestamp};
