use std::error::Error as StdError;
use std::io::{self, ErrorKind};

use sparq_core::{wire, ConversationId, Error as CoreError};

/// KCP protocol errors
#[derive(Debug, thiserror::Error)]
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
    #[error("{0}")]
    IoError(
        #[from]
        #[source]
        io::Error,
    ),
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

impl From<CoreError> for Error {
    fn from(error: CoreError) -> Self {
        match error {
            CoreError::ConvInconsistent { expected, found } => {
                Self::ConvInconsistent { expected, found }
            }
            CoreError::InvalidMtu(mtu) => Self::InvalidMtu(mtu),
            CoreError::InvalidSegmentSize(size) => Self::InvalidSegmentSize(size),
            CoreError::InvalidSegmentDataSize(expected, actual) => {
                Self::InvalidSegmentDataSize(expected, actual)
            }
            CoreError::NeedUpdate => Self::NeedUpdate,
            CoreError::RecvQueueEmpty => Self::RecvQueueEmpty,
            CoreError::ExpectingFragment => Self::ExpectingFragment,
            CoreError::UnsupportedCmd(cmd) => Self::UnsupportedCmd(cmd),
            CoreError::UserBufTooBig => Self::UserBufTooBig,
            CoreError::UserBufTooSmall => Self::UserBufTooSmall,
        }
    }
}

impl From<wire::DecodeError> for Error {
    fn from(error: wire::DecodeError) -> Self {
        CoreError::from(error).into()
    }
}

impl From<wire::EncodeError> for Error {
    fn from(error: wire::EncodeError) -> Self {
        CoreError::from(error).into()
    }
}

fn make_io_error<T>(kind: ErrorKind, msg: T) -> io::Error
where
    T: Into<Box<dyn StdError + Send + Sync>>,
{
    io::Error::new(kind, msg)
}

impl From<Error> for io::Error {
    fn from(err: Error) -> io::Error {
        let kind = match err {
            Error::ConvInconsistent { .. } => ErrorKind::Other,
            Error::InvalidMtu(..) => ErrorKind::Other,
            Error::InvalidSegmentSize(..) => ErrorKind::Other,
            Error::InvalidSegmentDataSize(..) => ErrorKind::Other,
            Error::IoError(err) => return err,
            Error::NeedUpdate => ErrorKind::Other,
            Error::RecvQueueEmpty => ErrorKind::WouldBlock,
            Error::ExpectingFragment => ErrorKind::WouldBlock,
            Error::UnsupportedCmd(..) => ErrorKind::Other,
            Error::UserBufTooBig => ErrorKind::Other,
            Error::UserBufTooSmall => ErrorKind::Other,
        };

        make_io_error(kind, err)
    }
}
