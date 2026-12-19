//! Header fields read or changed in place, without decoding the segment.

use bytes::{Buf, BufMut};

use crate::{ConversationId, SequenceNumber, KCP_OVERHEAD};

/// Read the conversation ID without validating the command or payload.
///
/// # Panics
/// Panics if `buf` is shorter than [`KCP_OVERHEAD`].
pub fn get_conv(mut buf: &[u8]) -> ConversationId {
    assert!(buf.len() >= KCP_OVERHEAD);
    ConversationId::from(buf.get_u32_le())
}

/// Replace the conversation ID of the first segment.
///
/// # Panics
/// Panics if `buf` is shorter than [`KCP_OVERHEAD`].
pub fn set_conv(mut buf: &mut [u8], conversation_id: ConversationId) {
    assert!(buf.len() >= KCP_OVERHEAD);
    buf.put_u32_le(conversation_id.get());
}

/// Read the sequence number without validating the command or payload.
///
/// # Panics
/// Panics if `buf` is shorter than [`KCP_OVERHEAD`].
pub fn get_sn(buf: &[u8]) -> SequenceNumber {
    const SN_OFFSET: usize = 12;
    assert!(buf.len() >= KCP_OVERHEAD);
    SequenceNumber::from((&buf[SN_OFFSET..]).get_u32_le())
}
