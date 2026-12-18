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

impl Command {
    const ALL: [Self; 4] = [Self::Push, Self::Ack, Self::Wask, Self::Wins];
}

impl From<Command> for u8 {
    fn from(command: Command) -> Self {
        command as Self
    }
}

impl TryFrom<u8> for Command {
    type Error = DecodeError;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        Self::ALL
            .into_iter()
            .find(|&command| u8::from(command) == value)
            .ok_or(DecodeError::UnsupportedCmd(value))
    }
}
