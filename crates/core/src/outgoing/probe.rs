use std::time::Duration;

use sparq_wire::Command;

use crate::time::{div_millis, Moment};

#[derive(Clone, Copy, Debug, Default)]
enum Schedule {
    #[default]
    Idle,
    Waiting {
        wait: Duration,
        next: Moment,
    },
}

/// Window queries and reports waiting for the next flush.
#[derive(Debug, Default)]
pub(crate) struct WindowProbe {
    /// The peer's window stayed closed until the query deadline.
    ask: bool,
    /// The peer asked for our window or it reopened after being full.
    tell: bool,
    schedule: Schedule,
}

impl WindowProbe {
    const INITIAL_WAIT: Duration = Duration::from_secs(7);
    const MAX_WAIT: Duration = Duration::from_secs(120);

    pub(crate) fn tell(&mut self) {
        self.tell = true;
    }

    /// Query a closed remote window with a growing wait, up to two minutes.
    pub(crate) fn schedule(&mut self, now: Moment, remote_window: u16) {
        if remote_window != 0 {
            self.schedule = Schedule::Idle;
            return;
        }

        match self.schedule {
            Schedule::Idle => {
                let wait = Self::INITIAL_WAIT;
                let next = now.after(wait);
                self.schedule = Schedule::Waiting { wait, next };
            }
            Schedule::Waiting { wait, next } if now >= next => {
                let wait = wait.saturating_add(div_millis(wait, 2)).min(Self::MAX_WAIT);
                let next = now.after(wait);
                self.schedule = Schedule::Waiting { wait, next };
                self.ask = true;
            }
            Schedule::Waiting { .. } => {}
        }
    }

    /// Commands to send in this order.
    pub(crate) fn commands(&self) -> impl Iterator<Item = Command> {
        [(self.ask, Command::Wask), (self.tell, Command::Wins)]
            .into_iter()
            .filter_map(|(pending, command)| pending.then_some(command))
    }

    pub(crate) fn clear(&mut self) {
        self.ask = false;
        self.tell = false;
    }
}
