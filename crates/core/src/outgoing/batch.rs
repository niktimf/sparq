use std::num::NonZeroU32;

use super::congestion::CongestionWindow;
use super::segment::{Round, Stamp, Transmission};
use super::sender::{InFlightIndex, Sender};

/// Change to the congestion window once a flush has finished.
#[derive(Clone, Copy, Debug, Default)]
enum WindowOutcome {
    #[default]
    Unchanged,
    FastResent {
        threshold: NonZeroU32,
    },
    Lost,
}

impl WindowOutcome {
    // A timeout anywhere in the flush overrides a fast resend.
    fn merge(self, transmission: Transmission) -> Self {
        match (self, transmission) {
            (Self::Lost, _) | (_, Transmission::Timeout) => Self::Lost,
            (_, Transmission::FastResend { threshold }) => Self::FastResent { threshold },
            (outcome, Transmission::First) => outcome,
        }
    }
}

/// Where a flush stands among the segments in flight.
#[derive(Clone, Copy, Debug)]
enum Position {
    /// Position of the next segment to check.
    Next(InFlightIndex),
    /// A segment prepared for this flush that waits for room in a datagram.
    /// Its timer already runs, so it is not prepared again.
    Prepared(InFlightIndex),
}

// Each segment is prepared only when the writer reaches it. An I/O error
// must leave later segments pending and skip the congestion window update.
#[derive(Debug)]
pub(crate) struct SendBatch {
    round: Round,
    send_window: u16,
    outcome: WindowOutcome,
    position: Position,
}

impl SendBatch {
    pub(super) fn new(round: Round, send_window: u16) -> Self {
        Self {
            round,
            send_window,
            outcome: WindowOutcome::Unchanged,
            position: Position::Next(InFlightIndex::FIRST),
        }
    }

    /// What every PUSH of this flush carries.
    pub(crate) fn stamp(&self) -> &Stamp {
        &self.round.stamp
    }

    /// Position of the segment prepared but not yet written.
    pub(super) fn prepared(&self) -> Option<InFlightIndex> {
        match self.position {
            Position::Next(_) => None,
            Position::Prepared(index) => Some(index),
        }
    }

    /// Prepare the next due segment from the current position and return
    /// its position.
    pub(super) fn prepare_next(
        &mut self,
        sender: &mut Sender,
    ) -> Option<(InFlightIndex, Transmission)> {
        let Position::Next(start) = self.position else {
            return None;
        };
        let round = &self.round;
        let (index, transmission) = sender.find_map_from(start, |index, segment| {
            let transmission = segment.prepare(round)?;
            Some((index, transmission))
        })?;
        self.outcome = self.outcome.merge(transmission);
        self.position = Position::Prepared(index);
        Some((index, transmission))
    }

    /// Move past the prepared segment once it is in a datagram.
    pub(super) fn written(&mut self) {
        if let Position::Prepared(index) = self.position {
            self.position = Position::Next(index.next());
        }
    }

    /// The congestion window after this flush: shrunk after a loss, and
    /// opened after the first flush.
    pub(super) fn finish(
        self,
        congestion: CongestionWindow,
        flight_size: u16,
        mss: usize,
    ) -> CongestionWindow {
        match self.outcome {
            WindowOutcome::Unchanged => congestion.opened(),
            WindowOutcome::FastResent { threshold } => {
                CongestionWindow::after_fast_resend(flight_size, threshold, mss)
            }
            WindowOutcome::Lost => CongestionWindow::after_timeout(self.send_window),
        }
    }
}
