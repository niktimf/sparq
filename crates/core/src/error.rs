use crate::ConversationId;

/// Errors of a KCP session.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum Error {
    #[error("conversation ID mismatch: expected {expected}, found {found}")]
    ConversationMismatch {
        expected: ConversationId,
        found: ConversationId,
    },
    #[error("MTU of {mtu} bytes is below the minimum of {min}")]
    MtuTooSmall { mtu: usize, min: usize },
    /// The payload length or the send buffer for this MTU does not fit.
    #[error("MTU of {mtu} bytes is too large")]
    MtuTooLarge { mtu: usize },
    #[error("datagram of {len} bytes is shorter than a segment header")]
    TruncatedHeader { len: usize },
    #[error("segment declares {declared} payload bytes, {available} remain")]
    TruncatedPayload { declared: usize, available: usize },
    #[error("unknown command {0}")]
    UnknownCommand(u8),
    #[error("need to call update() once")]
    NeedUpdate,
    #[error("no message to receive")]
    NoMessage,
    #[error("the next message is missing fragments")]
    IncompleteMessage,
    /// Sending allows up to 127 segments per message. Receiving an owned
    /// message requires its bytes to fit in one allocation.
    #[error("message of {len} bytes exceeds the limit of {limit}")]
    MessageTooLarge { len: usize, limit: usize },
    #[error("message of {needed} bytes does not fit a buffer of {available}")]
    BufferTooSmall { needed: usize, available: usize },
    #[error("payload of {len} bytes does not fit the length field")]
    PayloadTooLarge { len: usize },
}

/// Result of a KCP session operation.
pub type KcpResult<T> = Result<T, Error>;

impl From<sparq_wire::DecodeError> for Error {
    fn from(error: sparq_wire::DecodeError) -> Self {
        use sparq_wire::DecodeError;

        match error {
            DecodeError::TruncatedHeader { len } => Self::TruncatedHeader { len },
            DecodeError::TruncatedPayload {
                declared,
                available,
            } => Self::TruncatedPayload {
                declared,
                available,
            },
            DecodeError::UnknownCommand(command) => Self::UnknownCommand(command),
        }
    }
}

impl From<sparq_wire::EncodeError> for Error {
    fn from(error: sparq_wire::EncodeError) -> Self {
        Self::PayloadTooLarge { len: error.0 }
    }
}
