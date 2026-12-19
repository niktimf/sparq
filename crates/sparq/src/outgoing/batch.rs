use std::num::NonZeroU32;

use super::congestion::CongestionWindow;
use super::segment::{Retry, Timing};
use super::sender::InFlightIndex;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Transmission {
    First,
    Repeat { index: InFlightIndex, reason: Retry },
}

#[derive(Clone, Copy, Debug, Default)]
enum WindowOutcome {
    #[default]
    Unchanged,
    FastResent {
        threshold: NonZeroU32,
    },
    Lost,
}

/// One cursor for the original flight. New numbers admitted by advance
/// never become retransmission candidates in the same flush.
#[derive(Debug)]
pub(crate) struct SendBatch {
    pub(super) timing: Timing,
    pub(super) window: u16,
    pub(super) cursor: Option<InFlightIndex>,
    outcome: WindowOutcome,
}

impl SendBatch {
    pub(super) fn new(timing: Timing, window: u16) -> Self {
        Self {
            timing,
            window,
            cursor: Some(InFlightIndex::FIRST),
            outcome: WindowOutcome::Unchanged,
        }
    }

    pub(crate) fn included(&mut self, plan: Transmission) {
        if let Transmission::Repeat { index, .. } = plan {
            let next = index.next();
            self.cursor = Some(next);
        }
    }

    pub(super) fn record(&mut self, reason: Retry) {
        self.outcome = match (self.outcome, reason) {
            (WindowOutcome::Lost, _) | (_, Retry::Timeout) => WindowOutcome::Lost,
            (_, Retry::Fast { threshold }) => WindowOutcome::FastResent { threshold },
        };
    }

    pub(super) fn finish(
        self,
        congestion: CongestionWindow,
        flight_size: u16,
        mss: usize,
    ) -> CongestionWindow {
        match self.outcome {
            WindowOutcome::Unchanged => congestion,
            WindowOutcome::FastResent { threshold } => {
                CongestionWindow::after_fast_resend(flight_size, threshold, mss)
            }
            WindowOutcome::Lost => CongestionWindow::after_timeout(self.window),
        }
    }
}
