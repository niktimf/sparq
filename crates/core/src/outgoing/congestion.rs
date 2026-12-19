use std::num::{NonZeroU16, NonZeroU32};

/// Congestion window in segments. ACKs of new data grow it, a loss
/// shrinks it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum CongestionWindow {
    /// KCP opens the window only at the end of the first flush, so with
    /// congestion control that flush sends no data.
    #[default]
    Closed,
    /// One more segment per ACK while below `threshold`.
    SlowStart {
        segments: NonZeroU16,
        threshold: NonZeroU16,
    },
    /// About one more segment per window of ACKs. `bytes` keeps the
    /// growth between whole segments.
    Avoidance { segments: NonZeroU16, bytes: u64 },
}

impl CongestionWindow {
    const INITIAL_THRESHOLD: NonZeroU16 = NonZeroU16::new(2).unwrap();
    const MIN_THRESHOLD: NonZeroU16 = NonZeroU16::new(2).unwrap();
    const OPENED: Self = Self::SlowStart {
        segments: NonZeroU16::MIN,
        threshold: Self::INITIAL_THRESHOLD,
    };

    pub(crate) fn segments(self) -> u16 {
        match self {
            Self::Closed => 0,
            Self::SlowStart { segments, .. } | Self::Avoidance { segments, .. } => segments.get(),
        }
    }

    /// The window after the peer acknowledged new data. It never grows
    /// past the peer's receive window.
    pub(crate) fn grow(self, remote_window: u16, mss: usize) -> Self {
        if self.segments() >= remote_window {
            return self;
        }
        let mss = Self::wide(mss);
        match self {
            Self::Closed => Self::OPENED,
            // Below the remote window, so the count does not saturate.
            Self::SlowStart {
                segments,
                threshold,
            } => Self::slow_start(segments.saturating_add(1), threshold, mss),
            Self::Avoidance { segments, bytes } => {
                Self::avoid_congestion(segments, bytes, remote_window, mss)
            }
        }
    }

    /// The window after a timeout: slow start from one segment up to half
    /// the send window.
    pub(crate) fn after_timeout(send_window: u16) -> Self {
        let threshold = Self::threshold(send_window);
        Self::SlowStart {
            segments: NonZeroU16::MIN,
            threshold,
        }
    }

    /// The window after a fast resend: half the flight size plus the
    /// resend threshold.
    pub(crate) fn after_fast_resend(flight_size: u16, resend: NonZeroU32, mss: usize) -> Self {
        // The threshold counts ACKs and may exceed u16, but a window holds
        // at most u16::MAX segments, so the sum saturates there.
        let resend = u16::try_from(resend.get()).unwrap_or(u16::MAX);
        let segments = Self::threshold(flight_size).saturating_add(resend);
        let bytes = Self::bytes(segments, Self::wide(mss));
        Self::Avoidance { segments, bytes }
    }

    /// KCP opens a window that is still closed at the end of a flush.
    pub(crate) fn opened(self) -> Self {
        match self {
            Self::Closed => Self::OPENED,
            open @ (Self::SlowStart { .. } | Self::Avoidance { .. }) => open,
        }
    }

    // Slow start ends once the window reaches the threshold.
    fn slow_start(segments: NonZeroU16, threshold: NonZeroU16, mss: u64) -> Self {
        if segments < threshold {
            return Self::SlowStart {
                segments,
                threshold,
            };
        }
        let bytes = Self::bytes(segments, mss);
        Self::Avoidance { segments, bytes }
    }

    // KCP adds MSS^2 / window bytes and a sixteenth of the MSS per ACK, and
    // takes a new segment once the bytes cover one more.
    fn avoid_congestion(segments: NonZeroU16, bytes: u64, remote_window: u16, mss: u64) -> Self {
        let bytes = bytes.max(mss);
        let bytes = bytes + mss * mss / bytes + mss / 16;
        if (u64::from(segments.get()) + 1) * mss > bytes {
            return Self::Avoidance { segments, bytes };
        }
        // Cap bytes before converting the segment count to u16.
        let bytes = bytes.min(u64::from(remote_window) * mss);
        let count = u16::try_from(bytes.div_ceil(mss)).unwrap_or(remote_window);
        // The capped bytes still cover more than `segments` segments.
        let segments = NonZeroU16::new(count).unwrap_or(segments);
        Self::Avoidance { segments, bytes }
    }

    // Half the window, but at least the minimum threshold.
    fn threshold(window: u16) -> NonZeroU16 {
        NonZeroU16::new(window / 2)
            .map_or(Self::MIN_THRESHOLD, |half| half.max(Self::MIN_THRESHOLD))
    }

    fn bytes(segments: NonZeroU16, mss: u64) -> u64 {
        u64::from(segments.get()) * mss
    }

    // Mtu keeps MSS within u32, so its square fits in u64.
    fn wide(mss: usize) -> u64 {
        u64::try_from(mss).unwrap_or(u64::MAX)
    }
}

#[cfg(test)]
mod tests {
    use std::iter;
    use std::num::NonZeroU32;

    use assert2::check;
    use rstest::rstest;

    use super::CongestionWindow;

    const MSS: usize = 1000;
    const RESEND: NonZeroU32 = NonZeroU32::new(3).unwrap();

    // The window size before the first ACK and after each of `acks` ACKs.
    fn sizes(window: CongestionWindow, remote_window: u16, mss: usize, acks: usize) -> Vec<u16> {
        iter::successors(Some(window), |window| Some(window.grow(remote_window, mss)))
            .take(acks + 1)
            .map(CongestionWindow::segments)
            .collect()
    }

    #[test]
    fn acks_grow_the_window_without_wrapping_up_to_the_largest_remote_window() {
        // An MTU of 256 bytes gives this MSS. Near 65 534 segments the byte
        // count rounded up to 65 536 segments, which wrapped to zero in u16.
        const SMALL_MSS: usize = 232;
        const ACKS: usize = 2_000_000;

        let sizes = sizes(CongestionWindow::default(), u16::MAX, SMALL_MSS, ACKS);

        check!(sizes.is_sorted());
        check!(sizes.last() == Some(&u16::MAX));
    }

    // At ten segments of 1000 bytes an ACK adds 100 + 62 bytes, less than a
    // segment. At two segments it adds 500 + 62.
    #[rstest]
    #[case::half_the_send_window(20, &[1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 10])]
    #[case::at_least_two_segments(3, &[1, 2, 2])]
    fn after_a_timeout_each_ack_adds_a_segment_up_to_half_the_send_window(
        #[case] send_window: u16,
        #[case] expected: &[u16],
    ) {
        let window = CongestionWindow::after_timeout(send_window);

        let sizes = sizes(window, u16::MAX, MSS, expected.len() - 1);

        check!(sizes == expected);
    }

    #[test]
    fn a_fast_resend_keeps_half_the_flight_size_plus_the_threshold() {
        // 20 / 2 + 3 segments. The next ACK adds 76 + 62 bytes to 13 000.
        let window = CongestionWindow::after_fast_resend(20, RESEND, MSS);

        let sizes = sizes(window, u16::MAX, MSS, 1);

        check!(sizes == [13, 13]);
    }

    #[test]
    fn acks_do_not_grow_the_window_past_the_remote_window() {
        let window = CongestionWindow::after_timeout(64);

        let sizes = sizes(window, 4, MSS, 5);

        check!(sizes == [1, 2, 3, 4, 4, 4]);
    }

    #[rstest]
    #[case::closed(CongestionWindow::default(), 1)]
    #[case::open(CongestionWindow::after_fast_resend(20, RESEND, MSS), 13)]
    fn the_end_of_a_flush_opens_only_a_closed_window(
        #[case] window: CongestionWindow,
        #[case] expected: u16,
    ) {
        let opened = window.opened();

        check!(opened.segments() == expected);
    }
}
