use crate::ConversationId;

/// KCP protocol errors
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum Error {
    #[error("conv inconsistent, expected {expected}, found {found}")]
    ConvInconsistent {
        expected: ConversationId,
        found: ConversationId,
    },
    #[error("invalid mtu {0}")]
    InvalidMtu(usize),
    #[error("invalid segment size {0}")]
    InvalidSegmentSize(usize),
    #[error("invalid segment data size, expected {0}, found {1}")]
    InvalidSegmentDataSize(usize, usize),
    #[error("need to call update() once")]
    NeedUpdate,
    #[error("recv queue is empty")]
    RecvQueueEmpty,
    #[error("expecting fragment")]
    ExpectingFragment,
    #[error("command {0} is not supported")]
    UnsupportedCmd(u8),
    #[error("user's send buffer is too big")]
    UserBufTooBig,
    #[error("user's recv buffer is too small")]
    UserBufTooSmall,
}

/// Result of a KCP session operation.
pub type KcpResult<T> = Result<T, Error>;

impl From<sparq_wire::DecodeError> for Error {
    fn from(error: sparq_wire::DecodeError) -> Self {
        use sparq_wire::DecodeError;

        match error {
            DecodeError::InvalidSegmentSize(size) => Self::InvalidSegmentSize(size),
            DecodeError::InvalidSegmentDataSize(expected, actual) => {
                Self::InvalidSegmentDataSize(expected, actual)
            }
            DecodeError::UnsupportedCmd(cmd) => Self::UnsupportedCmd(cmd),
        }
    }
}

impl From<sparq_wire::EncodeError> for Error {
    fn from(_: sparq_wire::EncodeError) -> Self {
        Self::UserBufTooBig
    }
}
