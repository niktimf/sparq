/// Congestion window in segments and the byte count that grows it.
#[derive(Debug)]
pub(crate) struct CongestionWindow {
    segments: u16,
    bytes: u64,
    slow_start_threshold: u16,
}

impl Default for CongestionWindow {
    fn default() -> Self {
        Self {
            segments: 0,
            bytes: 0,
            slow_start_threshold: Self::INITIAL_THRESHOLD,
        }
    }
}

impl CongestionWindow {
    const INITIAL_THRESHOLD: u16 = 2;
    const MIN_THRESHOLD: u16 = 2;

    pub(crate) fn segments(&self) -> u16 {
        self.segments
    }

    /// Grow the window after the peer acknowledged new data, never past
    /// the peer's receive window.
    pub(crate) fn on_ack(&mut self, remote_window: u16, mss: usize) {
        if self.segments >= remote_window {
            return;
        }

        let mss = Self::wide(mss);
        if self.segments < self.slow_start_threshold {
            self.segments += 1;
            self.bytes += mss;
            return;
        }

        self.bytes = self.bytes.max(mss);
        self.bytes += mss * mss / self.bytes + mss / 16;
        if (u64::from(self.segments) + 1) * mss <= self.bytes {
            // Cap bytes before converting the segment count to u16.
            self.bytes = self.bytes.min(u64::from(remote_window) * mss);
            let segments = self.bytes.div_ceil(mss);
            self.segments = u16::try_from(segments).unwrap_or(remote_window);
        }
    }

    pub(crate) fn on_fast_resend(&mut self, in_flight: u32, threshold: u32, mss: usize) {
        let in_flight = u16::try_from(in_flight).unwrap_or(u16::MAX);
        self.slow_start_threshold = (in_flight / 2).max(Self::MIN_THRESHOLD);
        let threshold = u16::try_from(threshold).unwrap_or(u16::MAX);
        self.set_segments(self.slow_start_threshold.saturating_add(threshold), mss);
    }

    pub(crate) fn on_timeout(&mut self, send_window: u16, mss: usize) {
        self.slow_start_threshold = (send_window / 2).max(Self::MIN_THRESHOLD);
        self.set_segments(1, mss);
    }

    pub(crate) fn ensure_open(&mut self, mss: usize) {
        if self.segments == 0 {
            self.set_segments(1, mss);
        }
    }

    fn set_segments(&mut self, segments: u16, mss: usize) {
        self.segments = segments;
        self.bytes = u64::from(segments) * Self::wide(mss);
    }

    // Mtu keeps MSS within u32, so its square fits in u64.
    fn wide(mss: usize) -> u64 {
        mss as u64
    }
}

#[cfg(test)]
mod tests {
    use std::iter;

    use assert2::check;

    use super::CongestionWindow;

    #[test]
    fn acks_grow_the_window_without_wrapping_up_to_the_largest_remote_window() {
        // An MTU of 256 bytes gives this MSS. Near 65 534 segments the byte
        // count rounded up to 65 536 segments, which wrapped to zero in u16.
        const MSS: usize = 232;
        const ACKS: usize = 2_000_000;
        let mut sut = CongestionWindow::default();

        let sizes: Vec<u16> = iter::repeat_with(|| {
            sut.on_ack(u16::MAX, MSS);
            sut.segments()
        })
        .take(ACKS)
        .collect();

        check!(sizes.is_sorted());
        check!(sizes.last() == Some(&u16::MAX));
    }
}
