use crate::DecodeError;

/// Command byte in the KCP header.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum Command {
    /// Send a data fragment.
    Push = 81,
    /// Acknowledge a received fragment.
    Ack = 82,
    /// Ask the peer for its available receive window.
    Wask = 83,
    /// Report the available receive window to the peer.
    Wins = 84,
}

impl TryFrom<u8> for Command {
    type Error = DecodeError;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            v if v == Self::Push as u8 => Ok(Self::Push),
            v if v == Self::Ack as u8 => Ok(Self::Ack),
            v if v == Self::Wask as u8 => Ok(Self::Wask),
            v if v == Self::Wins as u8 => Ok(Self::Wins),
            _ => Err(DecodeError::UnsupportedCmd(value)),
        }
    }
}
