//! Header fields read or changed in place, without decoding the segment.

use bytes::{Buf, BufMut};

use crate::{ConversationId, DecodeError, SequenceNumber, HEADER_LEN};

fn first_header(buf: &[u8]) -> Result<&[u8], DecodeError> {
    buf.get(..HEADER_LEN)
        .ok_or(DecodeError::TruncatedHeader { len: buf.len() })
}

/// Read the conversation ID without validating the command or payload.
pub fn conversation_id(buf: &[u8]) -> Result<ConversationId, DecodeError> {
    let mut header = first_header(buf)?;
    let id = header.get_u32_le();
    Ok(ConversationId::from(id))
}

/// Replace the conversation ID of the first segment. Short input is unchanged.
pub fn set_conversation_id(buf: &mut [u8], id: ConversationId) -> Result<(), DecodeError> {
    let len = buf.len();
    let mut header = buf
        .get_mut(..HEADER_LEN)
        .ok_or(DecodeError::TruncatedHeader { len })?;
    header.put_u32_le(id.get());
    Ok(())
}

/// Read the sequence number without validating the command or payload.
pub fn sequence_number(buf: &[u8]) -> Result<SequenceNumber, DecodeError> {
    const SN_OFFSET: usize = 12;
    let header = first_header(buf)?;
    let number = (&header[SN_OFFSET..]).get_u32_le();
    Ok(SequenceNumber::from(number))
}
