//! Header fields read or changed in place, without decoding the segment.

use bytes::{Buf, BufMut};

use crate::KCP_OVERHEAD;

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
