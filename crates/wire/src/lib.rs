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
pub use fields::{conversation_id, sequence_number, set_conversation_id};
pub use segment::{decode, Header, Segment, HEADER_LEN};
pub use serial::{SequenceNumber, Timestamp};
