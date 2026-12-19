use crate::ConversationId;

#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[error("no progress possible until the session receives more input")]
pub struct WouldBlock;

#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum SendError {
    #[error("message of {len} bytes exceeds the limit of {limit}")]
    MessageTooLarge { len: usize, limit: usize },
    #[error("not enough free slots for this message")]
    WouldBlock,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum ReceiveError {
    #[error("no message to receive")]
    NoMessage,
    #[error("the next message is missing fragments")]
    IncompleteMessage,
    #[error("inconsistent fragment countdown")]
    InvalidFragments,
    #[error("message of {needed} bytes does not fit a buffer of {available}")]
    BufferTooSmall { needed: usize, available: usize },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum InputError {
    #[error("conversation ID mismatch: expected {expected}, found {found}")]
    ConversationMismatch {
        expected: ConversationId,
        found: ConversationId,
    },
    #[error("datagram of {len} bytes exceeds the limit of {limit}")]
    DatagramTooLarge { len: usize, limit: usize },
    #[error("invalid data fragment for this session")]
    InvalidFragment,
    #[error(transparent)]
    Decode(#[from] sparq_wire::DecodeError),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum ConfigError {
    #[error("MTU of {mtu} bytes is below the minimum of {min}")]
    MtuTooSmall { mtu: usize, min: usize },
    #[error("MTU of {mtu} bytes is too large")]
    MtuTooLarge { mtu: usize },
    #[error("receive window must hold at least 128 segments")]
    ReceiveWindowTooSmall,
    #[error("incoming datagram limit must fit a header and a byte")]
    DatagramTooSmall,
    #[error("queue payload capacity exceeds isize::MAX")]
    CapacityOverflow,
    #[error("interval must be 10 to 5000 whole milliseconds")]
    InvalidInterval,
    #[error("minimum timeout must be 1 to 60000 whole milliseconds")]
    InvalidMinimumTimeout,
    #[error("the requested settings conflict with buffered data")]
    Busy,
}
