use std::num::NonZeroU32;

/// How acknowledgements for later packets trigger retransmission.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AckPolicy {
    /// Select the highest sequence number in a datagram.
    BySequence,
    /// Replace the selected ACK only with a higher number and a strictly
    /// newer timestamp. Ignore echoes older than a segment's last send.
    BySendTime,
}

/// Resend of a segment after ACKs for later segments, before its timeout.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum FastResend {
    /// Disable fast resends. Existing fast ACK counts are preserved, but
    /// ACKs received while disabled do not count toward the threshold.
    #[default]
    Off,
    /// Resend after this many ACKs for later segments.
    After {
        threshold: NonZeroU32,
        policy: AckPolicy,
    },
}

impl FastResend {
    pub(crate) fn policy(self) -> Option<AckPolicy> {
        match self {
            Self::Off => None,
            Self::After { policy, .. } => Some(policy),
        }
    }
}
