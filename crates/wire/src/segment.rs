use bytes::{Buf, BufMut, BytesMut};

use crate::{Command, ConversationId, DecodeError, EncodeError, SequenceNumber, Timestamp};

/// Size of the fixed KCP header in bytes.
pub const KCP_OVERHEAD: usize = 24;

/// KCP header fields. The length field is derived from the payload.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Header {
    /// Conversation ID shared by both endpoints.
    pub conversation_id: ConversationId,
    /// Operation carried by this segment.
    pub command: Command,
    /// Number of fragments following this one in the same message.
    pub fragments_remaining: u8,
    /// Available receive window in segments.
    pub receive_window: u16,
    /// Send timestamp in milliseconds, echoed by the acknowledgement.
    pub timestamp: Timestamp,
    /// Sequence number of the sent or acknowledged fragment.
    pub sequence_number: SequenceNumber,
    /// Next sequence number expected from the peer.
    pub next_expected_sequence_number: SequenceNumber,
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
        out.put_u32_le(self.conversation_id.get());
        out.put_u8(u8::from(self.command));
        out.put_u8(self.fragments_remaining);
        out.put_u16_le(self.receive_window);
        out.put_u32_le(self.timestamp.as_millis());
        out.put_u32_le(self.sequence_number.get());
        out.put_u32_le(self.next_expected_sequence_number.get());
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

    let conversation_id = ConversationId::from(input.get_u32_le());
    let command = input.get_u8();
    let fragments_remaining = input.get_u8();
    let receive_window = input.get_u16_le();
    let timestamp = Timestamp::from_millis(input.get_u32_le());
    let sequence_number = SequenceNumber::from(input.get_u32_le());
    let next_expected_sequence_number = SequenceNumber::from(input.get_u32_le());
    // A length beyond the address space cannot fit the input either.
    let len = usize::try_from(input.get_u32_le()).unwrap_or(usize::MAX);

    let (payload, rest) = input
        .split_at_checked(len)
        .ok_or(DecodeError::TruncatedPayload {
            declared: len,
            available: input.len(),
        })?;
    let command = Command::try_from(command)?;
    let header = Header {
        conversation_id,
        command,
        fragments_remaining,
        receive_window,
        timestamp,
        sequence_number,
        next_expected_sequence_number,
    };
    Ok((Segment { header, payload }, rest))
}
