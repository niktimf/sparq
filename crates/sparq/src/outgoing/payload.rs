use bytes::{Buf, BytesMut};
use std::mem;

use super::fragment::Fragment;

/// The application can lend bytes or transfer a prefix of its allocation.
pub(crate) enum Payload<'a> {
    Slice(&'a [u8]),
    Buffer(&'a mut BytesMut),
}

impl Payload<'_> {
    pub(super) fn bytes(&self) -> &[u8] {
        match self {
            Self::Slice(buf) => buf,
            Self::Buffer(buf) => buf,
        }
    }

    pub(super) fn skip(&mut self, len: usize) {
        match self {
            Self::Slice(buf) => buf.advance(len),
            Self::Buffer(buf) => buf.advance(len),
        }
    }

    pub(super) fn take(&mut self, len: usize, remaining: u8, mss: usize) -> Fragment {
        match self {
            Self::Slice(buf) => {
                let (data, rest) = buf.split_at(len);
                *buf = rest;
                Fragment::copy(remaining, data, mss)
            }
            Self::Buffer(buf) => {
                let data = if len == 0 {
                    BytesMut::new()
                } else if len == buf.len() {
                    mem::take(*buf)
                } else {
                    buf.split_to(len)
                };
                Fragment::new(remaining, data)
            }
        }
    }
}
