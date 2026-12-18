//! What to send and when: the send queue, segment timers, the
//! retransmission timeout, the congestion window and window probes.

mod batch;
mod congestion;
mod probe;
mod rtt;
mod segment;
mod sender;
mod state;

pub(crate) use batch::SendBatch;
pub(crate) use segment::Stamp;
pub(crate) use state::Outgoing;
