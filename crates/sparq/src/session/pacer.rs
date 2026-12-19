use std::time::Duration;

use crate::outgoing::{Outgoing, SendBatch, Transmission};
use crate::settings::BytesPerSecond;
use crate::time::Moment;
use crate::SequenceNumber;

/// A pause limits even forced flushes. Only a pause that actually stopped
/// ready data needs a wakeup between periodic ticks.
#[derive(Debug, Default)]
enum State {
    #[default]
    Open,
    Paused,
    Queued,
    Retry(SequenceNumber),
}

#[derive(Debug, Default)]
pub(super) struct Pacer {
    finish: Moment,
    state: State,
}

impl Pacer {
    const BURST: Duration = Duration::from_millis(4);

    pub(super) fn deferred_until(&self, outgoing: &Outgoing) -> Option<Moment> {
        match self.state {
            State::Retry(_) => Some(self.finish),
            State::Queued => outgoing.can_send_new().then_some(self.finish),
            State::Open | State::Paused => None,
        }
    }

    /// The first eligible retry can disappear on an ACK or a policy change.
    /// Search for its successor only then, keeping deadline queries constant time.
    pub(super) fn refresh(&mut self, now: Moment, outgoing: &mut Outgoing) {
        if let State::Retry(number) = self.state {
            if !outgoing.retry_due(number, now) {
                let mut batch = outgoing.begin_send();
                self.defer(now, outgoing, &mut batch);
            }
        }
    }

    pub(super) fn admit(
        &mut self,
        now: Moment,
        outgoing: &mut Outgoing,
        batch: &mut SendBatch,
    ) -> bool {
        if matches!(self.state, State::Open) {
            return true;
        }
        if now >= self.finish {
            self.state = State::Open;
            return true;
        }
        self.defer(now, outgoing, batch);
        false
    }

    fn defer(&mut self, now: Moment, outgoing: &mut Outgoing, batch: &mut SendBatch) {
        self.state = match outgoing.next_due(batch, now, 0) {
            None => State::Paused,
            Some(candidate) => match candidate.plan {
                Transmission::First => State::Queued,
                Transmission::Repeat { .. } => State::Retry(candidate.number),
            },
        };
    }

    pub(super) fn sent(&mut self, now: Moment, bytes: usize, rate: BytesPerSecond) {
        self.finish = self.finish.max(now).after(rate.transmission_time(bytes));
        if self.finish.since(now) >= Self::BURST {
            self.state = State::Paused;
        }
    }
}
