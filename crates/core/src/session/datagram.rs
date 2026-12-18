use std::fmt;

use bytes::BytesMut;
use log::debug;
use sparq_wire::{Segment, KCP_OVERHEAD};

use crate::{Error, KcpResult};

/// Maximum transmission unit in bytes.
#[derive(Clone, Copy, Debug)]
pub(super) struct Mtu(usize);

impl Mtu {
    pub(super) const DEFAULT: Self = Self(1400);
    const MIN: usize = 50;

    pub(super) fn get(self) -> usize {
        self.0
    }

    /// Largest payload of one segment.
    pub(super) fn mss(self) -> usize {
        self.0 - KCP_OVERHEAD
    }

    // kcp 0.6.0 sized its buffer for three datagrams plus a header each.
    // sparq added the size check and retains the resulting 32-bit MTU limit.
    fn legacy_buffer_capacity(self) -> usize {
        const BUFFERED_DATAGRAMS: usize = 3;
        self.0
            .saturating_add(KCP_OVERHEAD)
            .saturating_mul(BUFFERED_DATAGRAMS)
    }
}

impl TryFrom<usize> for Mtu {
    type Error = Error;

    /// The payload length must fit in `u32` and the legacy buffer in
    /// `isize::MAX` bytes.
    fn try_from(bytes: usize) -> KcpResult<Self> {
        if bytes < Self::MIN || bytes < KCP_OVERHEAD {
            debug!("set_mtu mtu={} invalid", bytes);
            return Err(Error::MtuTooSmall {
                mtu: bytes,
                min: Self::MIN,
            });
        }
        let mtu = Self(bytes);
        let mss_fits = u32::try_from(mtu.mss()).is_ok();
        let buffer_fits = isize::try_from(mtu.legacy_buffer_capacity()).is_ok();
        if mss_fits && buffer_fits {
            Ok(mtu)
        } else {
            Err(Error::MtuTooLarge { mtu: bytes })
        }
    }
}

/// Whether [`Datagram::push`] wrote the segment.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Placement {
    Written,
    /// The segment starts the next datagram; the current one is complete.
    NextDatagram,
}

/// The datagram being assembled or waiting for a successful write.
pub(super) struct Datagram {
    buf: BytesMut,
    mtu: Mtu,
}

impl fmt::Debug for Datagram {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Datagram")
            .field("buf.len", &self.buf.len())
            .field("mtu", &self.mtu)
            .finish()
    }
}

impl Datagram {
    pub(super) fn new(mtu: Mtu) -> Self {
        Self {
            buf: BytesMut::new(),
            mtu,
        }
    }

    pub(super) fn mtu(&self) -> Mtu {
        self.mtu
    }

    pub(super) fn set_mtu(&mut self, mtu: Mtu) {
        self.mtu = mtu;
    }

    pub(super) fn bytes(&self) -> &[u8] {
        &self.buf
    }

    pub(super) fn is_empty(&self) -> bool {
        self.buf.is_empty()
    }

    pub(super) fn clear(&mut self) {
        self.buf.clear();
    }

    /// Append `segment` if it fits within the MTU.
    ///
    /// # Errors
    /// The payload does not fit the wire length field.
    pub(super) fn push(&mut self, segment: &Segment<'_>) -> KcpResult<Placement> {
        let len = segment.encoded_len();
        if self.buf.is_empty() {
            // Reserve room for more segments without committing a huge MTU.
            // encode reserves the full segment if it exceeds this estimate.
            let initial = self.mtu.get().min(Mtu::DEFAULT.get());
            if len < initial {
                self.buf.reserve(initial);
            }
        } else if len > self.mtu.get().saturating_sub(self.buf.len()) {
            // A segment queued before an MTU reduction goes out on its own.
            return Ok(Placement::NextDatagram);
        }
        segment.encode(&mut self.buf)?;
        Ok(Placement::Written)
    }
}
