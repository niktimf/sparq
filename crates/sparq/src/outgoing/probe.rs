use std::time::Duration;

use sparq_wire::Command;

use crate::time::{div_millis, Moment};

/// Asking the peer for its receive window while that window stays closed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Query {
    /// The peer's window is open.
    #[default]
    Idle,
    /// The peer's window is closed; ask once `next` comes.
    Waiting { wait: Duration, next: Moment },
    /// After this query is sent, the next will wait `wait`.
    Due { wait: Duration },
}

impl Query {
    const INITIAL_WAIT: Duration = Duration::from_secs(7);
    const MAX_WAIT: Duration = Duration::from_secs(120);

    /// The state at `now` while the peer's window stays closed. Each query
    /// waits half as long again as the previous one, up to two minutes.
    fn closed(self, now: Moment) -> Self {
        match self {
            Self::Idle => {
                let wait = Self::INITIAL_WAIT;
                let next = now.after(wait);
                Self::Waiting { wait, next }
            }
            Self::Waiting { wait, next } if now >= next => {
                let wait = wait.saturating_add(div_millis(wait, 2)).min(Self::MAX_WAIT);
                Self::Due { wait }
            }
            pending @ (Self::Waiting { .. } | Self::Due { .. }) => pending,
        }
    }

    fn command(self) -> Option<Command> {
        match self {
            Self::Due { .. } => Some(Command::WindowQuery),
            Self::Idle | Self::Waiting { .. } => None,
        }
    }

    fn sent(self, at: Moment) -> Self {
        match self {
            Self::Due { wait } => {
                let next = at.after(wait);
                Self::Waiting { wait, next }
            }
            other @ (Self::Idle | Self::Waiting { .. }) => other,
        }
    }
}

/// Reporting our receive window to the peer.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Report {
    #[default]
    Idle,
    /// The peer asked for our window, or it reopened after being full.
    Due,
}

impl Report {
    fn command(self) -> Option<Command> {
        match self {
            Self::Idle => None,
            Self::Due => Some(Command::WindowReport),
        }
    }
}

/// Window queries and reports waiting for the next flush.
#[derive(Debug, Default)]
pub(crate) struct WindowProbe {
    query: Query,
    report: Report,
}

impl WindowProbe {
    /// Report our window in the next flush.
    pub(crate) fn tell(&mut self) {
        self.report = Report::Due;
    }

    /// Schedule queries while the peer's window is closed and stop them
    /// once it opens.
    pub(crate) fn schedule(&mut self, now: Moment, remote_window: u16) {
        self.query = if remote_window == 0 {
            self.query.closed(now)
        } else {
            Query::Idle
        };
    }

    /// Commands to send in this order.
    pub(crate) fn commands(&self) -> impl Iterator<Item = Command> {
        self.query
            .command()
            .into_iter()
            .chain(self.report.command())
    }

    pub(crate) fn sent(&mut self, count: usize, at: Moment) {
        let query = usize::from(self.query.command().is_some());
        if count > 0 {
            self.query = self.query.sent(at);
        }
        if count > query {
            self.report = Report::Idle;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use assert2::check;
    use sparq_wire::Command;

    use super::WindowProbe;
    use crate::time::Moment;

    // Milliseconds in `from..to` at which a closed window gets a query.
    fn queries(probe: &mut WindowProbe, from: u64, to: u64) -> Vec<u64> {
        (from..to)
            .filter(|&millis| {
                let now = Moment::START.after(Duration::from_millis(millis));
                probe.schedule(now, 0);
                let due = probe
                    .commands()
                    .any(|command| command == Command::WindowQuery);
                probe.sent(usize::from(due), now);
                due
            })
            .collect()
    }

    #[test]
    fn queries_of_a_closed_window_wait_half_as_long_again_up_to_two_minutes() {
        // Waits of 7 000, 10 500, 15 750, 23 625, 35 437, 53 155, 79 732 and
        // 119 598 ms, then 120 000 ms each.
        let expected = [
            7_000, 17_500, 33_250, 56_875, 92_312, 145_467, 225_199, 344_797, 464_797, 584_797,
        ];
        let mut sut = WindowProbe::default();

        let sent = queries(&mut sut, 0, 600_000);

        check!(sent == expected);
    }

    #[test]
    fn an_open_window_restarts_the_first_query_wait() {
        let mut sut = WindowProbe::default();
        sut.schedule(Moment::START, 0);
        sut.schedule(Moment::START.after(Duration::from_secs(5)), 1);

        let sent = queries(&mut sut, 6_000, 20_000);

        check!(sent == [13_000]);
    }
}
