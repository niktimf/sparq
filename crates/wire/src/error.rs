/// Why a datagram does not start with a valid segment.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum DecodeError {
    #[error("invalid segment size {0}")]
    InvalidSegmentSize(usize),
    #[error("invalid segment data size, expected {0}, found {1}")]
    InvalidSegmentDataSize(usize, usize),
    #[error("command {0} is not supported")]
    UnsupportedCmd(u8),
}

/// Payload length that does not fit the 32-bit length field.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[error("payload size {0} exceeds the KCP length field")]
pub struct EncodeError(pub usize);
