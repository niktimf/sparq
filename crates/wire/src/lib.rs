//! Encoding and decoding of individual KCP segments.

mod command;
mod conversation;
mod error;
mod fields;
mod segment;
mod serial;

pub use command::Command;
pub use conversation::ConversationId;
pub use error::{DecodeError, EncodeError};
pub use fields::{get_conv, get_sn, set_conv};
pub use segment::{decode, Header, Segment, KCP_OVERHEAD};
pub use serial::{SequenceNumber, Timestamp};
