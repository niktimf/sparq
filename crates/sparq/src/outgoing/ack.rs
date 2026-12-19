use crate::{AckPolicy, FastResend, SequenceNumber, Timestamp};

/// The policy is selected once, when an ACK enters the election.
#[derive(Clone, Copy, Debug)]
enum TimeFilter {
    Any,
    Echo(Timestamp),
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct FastAck {
    pub(super) number: SequenceNumber,
    filter: TimeFilter,
}

impl FastAck {
    pub(crate) fn new(
        resend: FastResend,
        number: SequenceNumber,
        timestamp: Timestamp,
    ) -> Option<Self> {
        let FastResend::After { policy, .. } = resend else {
            return None;
        };
        let filter = match policy {
            AckPolicy::BySequence => TimeFilter::Any,
            AckPolicy::BySendTime => TimeFilter::Echo(timestamp),
        };
        Some(Self { number, filter })
    }

    pub(crate) fn latest(self, other: Self) -> Self {
        let newer = match (self.filter, other.filter) {
            (TimeFilter::Echo(previous), TimeFilter::Echo(current)) => current.is_after(previous),
            _ => true,
        };
        if newer && other.number.is_after(self.number) {
            other
        } else {
            self
        }
    }

    pub(super) fn applies_to(self, sent: Timestamp) -> bool {
        match self.filter {
            TimeFilter::Any => true,
            TimeFilter::Echo(echo) => !echo.is_before(sent),
        }
    }
}
