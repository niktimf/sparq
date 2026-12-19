//! What to send and when: the send queue, segment timers, the
//! retransmission timeout, the congestion window and window probes.

mod batch;
mod congestion;
mod flight;
mod fragment;
mod probe;
mod rtt;
mod segment;
mod sender;
mod state;

pub(crate) use batch::SendBatch;
pub(crate) use segment::{OutgoingSegment, Stamp};
pub(crate) use sender::InFlightIndex;
pub(crate) use state::Outgoing;
