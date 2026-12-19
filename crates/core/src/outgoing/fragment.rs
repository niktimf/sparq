use bytes::BytesMut;
use sparq_wire::{Header, KCP_OVERHEAD};

use crate::{KcpResult, SequenceNumber};

/// A queued fragment gets its sequence number on entering the send window.
pub(super) struct Fragment<N = ()> {
    pub(super) sequence_number: N,
    /// Number of following fragments, zero in stream mode.
    pub(super) remaining: u8,
    bytes: BytesMut,
    has_prefix: bool,
}

impl Fragment {
    pub(super) fn copy(remaining: u8, data: &[u8], mss: usize) -> Self {
        if data.len() != mss {
            return Self::new(remaining, BytesMut::from(data));
        }
        let mut bytes = BytesMut::with_capacity(KCP_OVERHEAD + mss);
        bytes.resize(KCP_OVERHEAD, 0);
        bytes.extend_from_slice(data);
        Self {
            sequence_number: (),
            remaining,
            bytes,
            has_prefix: true,
        }
    }

    pub(super) fn new(remaining: u8, bytes: BytesMut) -> Self {
        Self {
            sequence_number: (),
            remaining,
            bytes,
            has_prefix: false,
        }
    }

    pub(super) fn extend(&mut self, data: &[u8], mss: usize) {
        // MTU 1400, 16 writes of 64 B: two reallocations instead of four.
        const GROWTH: usize = 4;
        let len = self.bytes.len();
        let capacity = self.bytes.capacity();
        let needed = len + data.len();
        if needed > capacity && !self.has_prefix {
            let target = capacity.saturating_mul(GROWTH);
            if needed < target && target <= mss {
                self.bytes.reserve(target - len);
            }
        }
        self.bytes.extend_from_slice(data);
    }

    pub(super) fn number(self, sequence_number: SequenceNumber) -> Fragment<SequenceNumber> {
        Fragment {
            sequence_number,
            remaining: self.remaining,
            bytes: self.bytes,
            has_prefix: self.has_prefix,
        }
    }
}

impl<N> Fragment<N> {
    pub(super) fn payload(&self) -> &[u8] {
        if self.has_prefix {
            &self.bytes[KCP_OVERHEAD..]
        } else {
            &self.bytes
        }
    }
}

impl Fragment<SequenceNumber> {
    /// Refresh the header on every transmission, including retransmissions.
    pub(super) fn write_packet(&mut self, header: Header, mtu: usize) -> KcpResult<bool> {
        if !self.has_prefix || self.bytes.len() != mtu {
            return Ok(false);
        }
        let encoded = header.encode(self.payload().len())?;
        self.bytes[..KCP_OVERHEAD].copy_from_slice(&encoded);
        Ok(true)
    }

    pub(super) fn packet(&self) -> &[u8] {
        &self.bytes
    }
}
