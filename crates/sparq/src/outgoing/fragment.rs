use bytes::BytesMut;
use sparq_wire::{Header, HEADER_LEN};

/// What the buffer of a fragment holds before its payload.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Layout {
    /// Room for the header: a full segment goes out as one packet
    /// without a copy.
    ReservedHeader,
    /// Nothing: the datagram copies the payload after a header.
    PayloadOnly,
}

impl Layout {
    fn payload_offset(self) -> usize {
        match self {
            Self::ReservedHeader => HEADER_LEN,
            Self::PayloadOnly => 0,
        }
    }
}

/// Payload of one segment. `OutgoingSegment` numbers it on entering the
/// send window.
pub(crate) struct Fragment {
    /// Number of following fragments, zero in stream mode.
    pub(crate) remaining: u8,
    bytes: BytesMut,
    layout: Layout,
}

impl Fragment {
    pub(crate) fn copy(remaining: u8, data: &[u8], mss: usize) -> Self {
        if data.len() != mss {
            return Self::new(remaining, BytesMut::from(data));
        }
        let mut bytes = BytesMut::with_capacity(HEADER_LEN + mss);
        bytes.resize(HEADER_LEN, 0);
        bytes.extend_from_slice(data);
        Self {
            remaining,
            bytes,
            layout: Layout::ReservedHeader,
        }
    }

    pub(crate) fn new(remaining: u8, bytes: BytesMut) -> Self {
        Self {
            remaining,
            bytes,
            layout: Layout::PayloadOnly,
        }
    }

    pub(crate) fn extend(&mut self, data: &[u8], mss: usize) {
        // Grow once for short stream writes without reserving a huge MSS.
        const MAX_RESERVE: usize = 1400;
        let len = self.bytes.len();
        let needed = len + data.len();
        let target = mss.min(MAX_RESERVE);
        if needed > self.bytes.capacity() && needed < target && self.layout == Layout::PayloadOnly {
            self.bytes.reserve(target - len);
        }
        self.bytes.extend_from_slice(data);
    }

    pub(crate) fn payload(&self) -> &[u8] {
        &self.bytes[self.layout.payload_offset()..]
    }

    /// Refresh the header on every transmission, including retransmissions.
    pub(crate) fn write_packet(&mut self, header: Header, mtu: usize) -> bool {
        if self.layout == Layout::PayloadOnly || self.bytes.len() != mtu {
            return false;
        }
        let encoded = header
            .encode(self.payload().len())
            .expect("validated MSS fits the wire length field");
        self.bytes[..HEADER_LEN].copy_from_slice(&encoded);
        true
    }

    pub(crate) fn packet(&self) -> &[u8] {
        &self.bytes
    }
}
