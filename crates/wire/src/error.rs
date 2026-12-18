/// Why a datagram does not start with a valid segment.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum DecodeError {
    #[error("datagram of {len} bytes is shorter than a segment header")]
    TruncatedHeader { len: usize },
    #[error("segment declares {declared} payload bytes, {available} remain")]
    TruncatedPayload { declared: usize, available: usize },
    #[error("unknown command {0}")]
    UnknownCommand(u8),
}

/// Payload length that does not fit the 32-bit length field.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[error("payload size {0} exceeds the KCP length field")]
pub struct EncodeError(pub usize);
