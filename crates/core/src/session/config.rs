use log::debug;
use sparq_wire::KCP_OVERHEAD;

use super::{Session, KCP_RTO_MIN, KCP_RTO_NDL, KCP_WND_RCV};
use crate::{Error, KcpResult};

impl Session {
    /// Set `conv` value
    #[inline]
    pub fn set_conv(&mut self, conv: u32) {
        self.conv = conv;
    }

    /// Get `conv`
    #[inline]
    pub fn conv(&self) -> u32 {
        self.conv
    }

    /// Change the maximum transmission unit in bytes (default 1400).
    ///
    /// # Errors
    /// Returns [`Error::InvalidMtu`] if the MTU is below 50 bytes, the payload
    /// length exceeds `u32::MAX`, or the output buffer would exceed
    /// `isize::MAX` bytes.
    pub fn set_mtu(&mut self, mtu: usize) -> KcpResult<()> {
        const MIN_MTU: usize = 50;
        if mtu < MIN_MTU || mtu < KCP_OVERHEAD {
            debug!("set_mtu mtu={} invalid", mtu);
            return Err(Error::InvalidMtu(mtu));
        }

        let mss = mtu - KCP_OVERHEAD;
        if u32::try_from(mss).is_err() {
            return Err(Error::InvalidMtu(mtu));
        }

        let target_size = mtu
            .checked_add(KCP_OVERHEAD)
            .and_then(|size| size.checked_mul(3))
            .filter(|&size| isize::try_from(size).is_ok())
            .ok_or(Error::InvalidMtu(mtu))?;
        if target_size > self.buf.capacity() {
            self.buf.reserve(target_size - self.buf.capacity());
        }

        self.mtu = mtu;
        self.mss = mss;
        Ok(())
    }

    /// Get MTU
    #[inline]
    pub fn mtu(&self) -> usize {
        self.mtu
    }

    /// Set the update interval in milliseconds, clamped to 10..=5000.
    pub fn set_interval(&mut self, interval: u32) {
        const MIN_INTERVAL_MS: u32 = 10;
        const MAX_INTERVAL_MS: u32 = 5000;
        self.interval = interval.clamp(MIN_INTERVAL_MS, MAX_INTERVAL_MS);
    }

    /// Set the latency mode and update interval in milliseconds.
    ///
    /// A positive `resend` sets the fast resend threshold. Zero disables it
    /// and a negative value leaves it unchanged. Set `nc` to disable
    /// congestion control.
    pub fn set_nodelay(&mut self, nodelay: bool, interval: i32, resend: i32, nc: bool) {
        self.nodelay = nodelay;
        self.rx_minrto = if nodelay { KCP_RTO_NDL } else { KCP_RTO_MIN };
        self.set_interval(u32::try_from(interval).unwrap_or_default());
        if let Ok(resend) = u32::try_from(resend) {
            self.fastresend = resend;
        }
        self.nocwnd = nc;
    }

    /// Set window sizes in segments. Zero leaves a window unchanged.
    /// The receive window holds at least 128 segments.
    pub fn set_wndsize(&mut self, sndwnd: u16, rcvwnd: u16) {
        if sndwnd > 0 {
            self.snd_wnd = sndwnd;
        }

        if rcvwnd > 0 {
            self.rcv_wnd = rcvwnd.max(KCP_WND_RCV);
        }
    }

    /// `snd_wnd` Send window
    #[inline]
    pub fn snd_wnd(&self) -> u16 {
        self.snd_wnd
    }

    /// `rcv_wnd` Receive window
    #[inline]
    pub fn rcv_wnd(&self) -> u16 {
        self.rcv_wnd
    }

    /// Number of queued and unacknowledged segments.
    #[inline]
    pub fn wait_snd(&self) -> usize {
        self.snd_buf.len() + self.snd_queue.len()
    }

    /// Get `rmt_wnd`, remote window size
    #[inline]
    pub fn rmt_wnd(&self) -> u16 {
        self.rmt_wnd
    }

    /// Set the minimum retransmission timeout in milliseconds.
    #[inline]
    pub fn set_rx_minrto(&mut self, rto: u32) {
        self.rx_minrto = rto;
    }

    /// Set `fastresend`
    #[inline]
    pub fn set_fast_resend(&mut self, fr: u32) {
        self.fastresend = fr;
    }

    /// KCP header size
    #[inline]
    pub fn header_len() -> usize {
        KCP_OVERHEAD
    }

    /// Whether the session is in stream mode.
    #[inline]
    pub fn is_stream(&self) -> bool {
        self.stream
    }

    /// Maximum Segment Size
    #[inline]
    pub fn mss(&self) -> usize {
        self.mss
    }

    /// Set maximum resend times
    #[inline]
    pub fn set_maximum_resend_times(&mut self, dead_link: u32) {
        self.dead_link = dead_link;
    }

    /// Whether a segment reached the transmission limit.
    #[inline]
    pub fn is_dead_link(&self) -> bool {
        self.state != 0
    }
}
