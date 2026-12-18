//! Encoding and decoding of individual KCP segments.

mod command;
mod error;
mod fields;
mod segment;

pub use command::Command;
pub use error::{DecodeError, EncodeError};
pub use fields::{get_conv, get_sn, set_conv};
pub use segment::{decode, Header, Segment, KCP_OVERHEAD};
