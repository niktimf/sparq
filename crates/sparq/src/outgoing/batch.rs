use std::num::NonZeroU32;

use super::congestion::CongestionWindow;
use super::fragment::Fragment;
use super::segment::{Retry, Timing};
use super::sender::{InFlightIndex, Sender};
use crate::settings::FastResend;
use crate::time::Moment;
use crate::SequenceNumber;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Transmission {
    First,
    Repeat { index: InFlightIndex, reason: Retry },
}

pub(crate) struct Candidate<'a> {
    pub(crate) number: SequenceNumber,
    pub(crate) plan: Transmission,
    pub(crate) fragment: &'a mut Fragment,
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
    window: u16,
    cursor: Option<InFlightIndex>,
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

    pub(super) fn next_due<'a>(
        &mut self,
        sender: &'a mut Sender,
        now: Moment,
        queued: u16,
        resend: FastResend,
    ) -> Option<Candidate<'a>> {
        if let Some(start) = self.cursor {
            let plan = sender.find_map_from(start, |index, segment| {
                let reason = segment.due(now, resend)?;
                Some(Transmission::Repeat { index, reason })
            });
            if let Some(plan @ Transmission::Repeat { index, .. }) = plan {
                let segment = sender.get_mut(index)?;
                let number = segment.sequence_number();
                return Some(Candidate {
                    plan,
                    number,
                    fragment: &mut segment.fragment,
                });
            }
            self.cursor = None;
        }
        let room = self.window.saturating_sub(sender.flight_size());
        if queued >= room {
            return None;
        }
        let (number, fragment) = sender.queued(queued)?;
        Some(Candidate {
            plan: Transmission::First,
            number,
            fragment,
        })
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
