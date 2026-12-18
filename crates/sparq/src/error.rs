use std::error::Error as StdError;
use std::io::{self, ErrorKind};

use sparq_core::{wire, ConversationId, Error as CoreError};

/// KCP protocol errors
#[derive(Debug, thiserror::Error)]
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
    #[error("{0}")]
    IoError(
        #[from]
        #[source]
        io::Error,
    ),
    #[error("need to call update() once")]
    NeedUpdate,
    #[error("no message to receive")]
    NoMessage,
    #[error("the next message is missing fragments")]
    IncompleteMessage,
    #[error("unknown command {0}")]
    UnknownCommand(u8),
    /// Sending allows up to 127 segments per message. Receiving an owned
    /// message requires its bytes to fit in one allocation.
    #[error("message of {len} bytes exceeds the limit of {limit}")]
    MessageTooLarge { len: usize, limit: usize },
    #[error("message of {needed} bytes does not fit a buffer of {available}")]
    BufferTooSmall { needed: usize, available: usize },
    #[error("payload of {len} bytes does not fit the length field")]
    PayloadTooLarge { len: usize },
}

impl From<CoreError> for Error {
    fn from(error: CoreError) -> Self {
        match error {
            CoreError::ConversationMismatch { expected, found } => {
                Self::ConversationMismatch { expected, found }
            }
            CoreError::MtuTooSmall { mtu, min } => Self::MtuTooSmall { mtu, min },
            CoreError::MtuTooLarge { mtu } => Self::MtuTooLarge { mtu },
            CoreError::TruncatedHeader { len } => Self::TruncatedHeader { len },
            CoreError::TruncatedPayload {
                declared,
                available,
            } => Self::TruncatedPayload {
                declared,
                available,
            },
            CoreError::NeedUpdate => Self::NeedUpdate,
            CoreError::NoMessage => Self::NoMessage,
            CoreError::IncompleteMessage => Self::IncompleteMessage,
            CoreError::UnknownCommand(command) => Self::UnknownCommand(command),
            CoreError::MessageTooLarge { len, limit } => Self::MessageTooLarge { len, limit },
            CoreError::BufferTooSmall { needed, available } => {
                Self::BufferTooSmall { needed, available }
            }
            CoreError::PayloadTooLarge { len } => Self::PayloadTooLarge { len },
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
            Error::IoError(err) => return err,
            Error::NoMessage | Error::IncompleteMessage => ErrorKind::WouldBlock,
            Error::ConversationMismatch { .. }
            | Error::MtuTooSmall { .. }
            | Error::MtuTooLarge { .. }
            | Error::TruncatedHeader { .. }
            | Error::TruncatedPayload { .. }
            | Error::NeedUpdate
            | Error::UnknownCommand(..)
            | Error::MessageTooLarge { .. }
            | Error::BufferTooSmall { .. }
            | Error::PayloadTooLarge { .. } => ErrorKind::Other,
        };

        make_io_error(kind, err)
    }
}
