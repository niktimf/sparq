//! KCP session state and datagram preparation.
//!
//! The caller supplies the clock in milliseconds and delivers each datagram
//! exposed by [`Flush`].

mod error;
mod session;

pub use error::Error;
pub use session::{Flush, Session};
pub use sparq_wire as wire;

/// Result of a KCP session operation.
pub type KcpResult<T> = Result<T, Error>;
