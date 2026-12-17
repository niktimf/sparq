//! Encoding and decoding of individual KCP segments.

use bytes::{Buf, BufMut, BytesMut};

/// Size of the fixed KCP header in bytes.
pub const KCP_OVERHEAD: usize = 24;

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

/// KCP header fields. The length field is derived from the payload.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Header {
    /// Conversation ID shared by both endpoints.
    pub conv: u32,
    /// Operation carried by this segment.
    pub cmd: Command,
    /// Number of fragments following this one in the same message.
    pub frg: u8,
    /// Available receive window in segments.
    pub wnd: u16,
    /// Send timestamp in milliseconds, echoed by the acknowledgement.
    pub ts: u32,
    /// Sequence number of the sent or acknowledged fragment.
    pub sn: u32,
    /// Next sequence number expected from the peer.
    pub una: u32,
}

/// A segment borrowing its payload from the caller.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Segment<'a> {
    pub header: Header,
    pub payload: &'a [u8],
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum DecodeError {
    #[error("invalid segment size {0}")]
    InvalidSegmentSize(usize),
    #[error("invalid segment data size, expected {0}, found {1}")]
    InvalidSegmentDataSize(usize, usize),
    #[error("command {0} is not supported")]
    UnsupportedCmd(u8),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[error("payload size {0} exceeds the KCP length field")]
pub struct EncodeError(pub usize);

/// Decode the first segment and return it with the unconsumed suffix.
///
/// # Errors
/// A truncated header or payload takes precedence over an unknown command.
///
/// # Examples
/// ```
/// use sparq_wire::{decode, Command, KCP_OVERHEAD};
///
/// let mut datagram = [0; KCP_OVERHEAD + 3];
/// datagram[4] = Command::Push as u8;
/// datagram[20] = 2; // Two payload bytes, little-endian length.
/// datagram[KCP_OVERHEAD..].copy_from_slice(b"hi!");
///
/// let (segment, rest) = decode(&datagram)?;
/// assert_eq!(segment.payload, b"hi");
/// assert_eq!(segment.payload.as_ptr(), datagram[KCP_OVERHEAD..].as_ptr());
/// assert_eq!(rest, b"!");
/// # Ok::<(), sparq_wire::DecodeError>(())
/// ```
pub fn decode(mut input: &[u8]) -> Result<(Segment<'_>, &[u8]), DecodeError> {
    if input.len() < KCP_OVERHEAD {
        return Err(DecodeError::InvalidSegmentSize(input.len()));
    }

    let conv = input.get_u32_le();
    let cmd = input.get_u8();
    let frg = input.get_u8();
    let wnd = input.get_u16_le();
    let ts = input.get_u32_le();
    let sn = input.get_u32_le();
    let una = input.get_u32_le();
    let len = input.get_u32_le() as usize;

    let (payload, rest) = input
        .split_at_checked(len)
        .ok_or(DecodeError::InvalidSegmentDataSize(len, input.len()))?;
    let cmd = Command::try_from(cmd)?;
    let header = Header {
        conv,
        cmd,
        frg,
        wnd,
        ts,
        sn,
        una,
    };
    Ok((Segment { header, payload }, rest))
}

impl Segment<'_> {
    pub fn encoded_len(&self) -> usize {
        KCP_OVERHEAD + self.payload.len()
    }

    /// Append the header and payload directly to the datagram.
    ///
    /// # Errors
    /// If the payload length exceeds `u32::MAX`, the datagram stays unchanged.
    pub fn encode(&self, out: &mut BytesMut) -> Result<(), EncodeError> {
        let len = u32::try_from(self.payload.len()).map_err(|_| EncodeError(self.payload.len()))?;
        out.reserve(self.encoded_len());
        out.put_u32_le(self.header.conv);
        out.put_u8(self.header.cmd as u8);
        out.put_u8(self.header.frg);
        out.put_u16_le(self.header.wnd);
        out.put_u32_le(self.header.ts);
        out.put_u32_le(self.header.sn);
        out.put_u32_le(self.header.una);
        out.put_u32_le(len);
        out.put_slice(self.payload);
        Ok(())
    }
}

/// Read the conversation ID without validating the command or payload.
///
/// # Panics
/// Panics if `buf` is shorter than [`KCP_OVERHEAD`].
pub fn get_conv(mut buf: &[u8]) -> u32 {
    assert!(buf.len() >= KCP_OVERHEAD);
    buf.get_u32_le()
}

/// Replace the conversation ID of the first segment.
///
/// # Panics
/// Panics if `buf` is shorter than [`KCP_OVERHEAD`].
pub fn set_conv(mut buf: &mut [u8], conv: u32) {
    assert!(buf.len() >= KCP_OVERHEAD);
    buf.put_u32_le(conv);
}

/// Read the sequence number without validating the command or payload.
///
/// # Panics
/// Panics if `buf` is shorter than [`KCP_OVERHEAD`].
pub fn get_sn(buf: &[u8]) -> u32 {
    const SN_OFFSET: usize = 12;
    assert!(buf.len() >= KCP_OVERHEAD);
    (&buf[SN_OFFSET..]).get_u32_le()
}
