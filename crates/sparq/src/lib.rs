//! [KCP](https://github.com/skywind3000/kcp) implementation in Rust.
//!
//! A Fast and Reliable ARQ Protocol

mod error;
mod kcp;

/// The `KCP` prelude
pub mod prelude {
    #[cfg(feature = "tokio")]
    pub use super::AsyncOutput;
    pub use super::{get_conv, ConversationId, Kcp, KCP_OVERHEAD};
}

pub use error::Error;
#[cfg(feature = "tokio")]
pub use kcp::AsyncOutput;
pub use kcp::Kcp;
pub use sparq_core::wire::{get_conv, get_sn, set_conv, KCP_OVERHEAD};
pub use sparq_core::{
    CongestionControl, ConversationId, FastResend, Latency, SequenceNumber, Settings, Timestamp,
};

/// KCP result
pub type KcpResult<T> = Result<T, Error>;
