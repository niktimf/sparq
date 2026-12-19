use bytes::{Buf, BufMut, BytesMut};

use crate::{Command, ConversationId, DecodeError, EncodeError};

/// Size of the fixed KCP header in bytes.
pub const KCP_OVERHEAD: usize = 24;

/// KCP header fields. The length field is derived from the payload.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Header {
    /// Conversation ID shared by both endpoints.
    pub conv: ConversationId,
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

impl Header {
    /// Encode the header separately for a payload already in place.
    ///
    /// # Errors
    /// The length field cannot represent more than `u32::MAX` bytes.
    #[inline]
    pub fn encode(&self, payload_len: usize) -> Result<[u8; KCP_OVERHEAD], EncodeError> {
        let len = u32::try_from(payload_len).map_err(|_| EncodeError(payload_len))?;
        let mut bytes = [0; KCP_OVERHEAD];
        let mut out = &mut bytes[..];
        out.put_u32_le(self.conv.get());
        out.put_u8(u8::from(self.cmd));
        out.put_u8(self.frg);
        out.put_u16_le(self.wnd);
        out.put_u32_le(self.ts);
        out.put_u32_le(self.sn);
        out.put_u32_le(self.una);
        out.put_u32_le(len);
        Ok(bytes)
    }
}

/// A segment borrowing its payload from the caller.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Segment<'a> {
    pub header: Header,
    pub payload: &'a [u8],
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
        let header = self.header.encode(self.payload.len())?;
        out.reserve(self.encoded_len());
        out.put_slice(&header);
        out.put_slice(self.payload);
        Ok(())
    }
}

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
/// datagram[4] = u8::from(Command::Push);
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
        return Err(DecodeError::TruncatedHeader { len: input.len() });
    }

    let conv = ConversationId::from(input.get_u32_le());
    let cmd = input.get_u8();
    let frg = input.get_u8();
    let wnd = input.get_u16_le();
    let ts = input.get_u32_le();
    let sn = input.get_u32_le();
    let una = input.get_u32_le();
    let len = input.get_u32_le() as usize;

    let (payload, rest) = input
        .split_at_checked(len)
        .ok_or(DecodeError::TruncatedPayload {
            declared: len,
            available: input.len(),
        })?;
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
