use crate::ConfigError;
use sparq_wire::HEADER_LEN;
/// Maximum transmission unit in bytes.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Mtu(usize);

impl Mtu {
    pub(crate) const DEFAULT: Self = Self(1400);
    const MIN: usize = 50;

    pub(crate) fn get(self) -> usize {
        self.0
    }

    /// Largest payload of one segment.
    pub(crate) fn mss(self) -> usize {
        self.0 - HEADER_LEN
    }

    // kcp 0.6.0 sized its buffer for three datagrams plus a header each.
    // sparq added the size check and retains the resulting 32-bit MTU limit.
    fn legacy_buffer_capacity(self) -> usize {
        const BUFFERED_DATAGRAMS: usize = 3;
        self.0
            .saturating_add(HEADER_LEN)
            .saturating_mul(BUFFERED_DATAGRAMS)
    }
}

impl TryFrom<usize> for Mtu {
    type Error = ConfigError;

    /// The payload length must fit in `u32` and the legacy buffer in
    /// `isize::MAX` bytes.
    fn try_from(bytes: usize) -> Result<Self, ConfigError> {
        if bytes < Self::MIN || bytes < HEADER_LEN {
            return Err(ConfigError::MtuTooSmall {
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
            Err(ConfigError::MtuTooLarge { mtu: bytes })
        }
    }
}
