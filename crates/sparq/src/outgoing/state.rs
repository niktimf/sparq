use super::FastAck;
use crate::AckPolicy;

use super::payload::Payload;
use sparq_wire::Command;
use tracing::trace;

use super::batch::{SendBatch, Transmission};
use super::congestion::CongestionWindow;
use super::fragment::Fragment;
use super::probe::WindowProbe;
use super::rtt::RttEstimator;
use super::segment::{Retry, Sent, Timing};
use super::sender::Sender;

use crate::settings::{Config, CongestionControl};
use crate::time::Moment;
use crate::{SendError, SequenceNumber, Timestamp, WouldBlock};

pub(crate) struct Candidate<'a> {
    pub(crate) number: SequenceNumber,
    pub(crate) plan: Transmission,
    pub(crate) fragment: &'a mut Fragment,
}

/// Whether a segment reached the transmission limit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Link {
    Alive,
    Dead,
}

/// The sending half of a session: queued data, segments waiting for an
/// ACK, their timers and the settings that drive retransmission.
#[derive(Debug)]
pub(crate) struct Outgoing {
    sender: Sender,
    config: Config,
    /// Receive window last advertised by the peer.
    remote_window: u16,
    rtt: RttEstimator,
    congestion: CongestionWindow,
    probe: WindowProbe,
    link: Link,
    // Pausing fast resend preserves the interpretation of counts in flight.
    last_policy: Option<AckPolicy>,
    first_transmissions: u64,
    fast_retransmissions: u64,
    timeout_retransmissions: u64,
}

impl Outgoing {
    pub(crate) fn new(first: SequenceNumber, config: Config) -> Self {
        Self {
            sender: Sender::new(first),
            config,
            remote_window: Config::MIN_WINDOW,
            rtt: RttEstimator::default(),
            congestion: CongestionWindow::default(),
            probe: WindowProbe::default(),
            link: Link::Alive,
            last_policy: config.settings().fast_resend.policy(),
            first_transmissions: 0,
            fast_retransmissions: 0,
            timeout_retransmissions: 0,
        }
    }

    pub(crate) fn stats(&self, receiver: &crate::incoming::Receiver) -> crate::Stats {
        let incoming = receiver.stats();
        let settings = self.config.settings();
        let rto = self.rtt.timeout(&self.config);
        crate::Stats {
            first_transmissions: self.first_transmissions,
            fast_retransmissions: self.fast_retransmissions,
            timeout_retransmissions: self.timeout_retransmissions,
            duplicates: incoming.duplicates,
            reordered: incoming.reordered,
            evicted_acks: receiver.evicted_acks(),
            srtt: self.rtt.srtt(),
            rttvar: self.rtt.variation(),
            rto,
            send_window: settings.send_window.get(),
            receive_window: settings.receive_window.get(),
            remote_window: self.remote_window,
            unused_window: receiver.unused_window(),
            congestion_window: self.congestion.segments(),
            flight_size: self.sender.flight_size(),
            pending_acks: receiver.acks().len(),
            queued: self.sender.queued_stats(),
            in_flight: self.sender.flight_stats(),
            ready: incoming.ready,
            deferred: incoming.deferred,
        }
    }

    pub(crate) fn config(&self) -> &Config {
        &self.config
    }

    pub(crate) fn write_capacity(&self) -> usize {
        self.sender.write_capacity(&self.config)
    }

    pub(crate) fn write(&mut self, data: Payload<'_>) -> Result<usize, WouldBlock> {
        self.sender.write(data, &self.config)
    }

    pub(crate) fn send_message(&mut self, data: Payload<'_>) -> Result<(), SendError> {
        self.sender.send_message(data, &self.config)
    }

    pub(crate) fn waiting(&self) -> usize {
        self.sender.waiting()
    }

    pub(crate) fn apply(&mut self, config: Config) {
        if self.config.minimum_timeout() != config.minimum_timeout()
            || self.config.settings().interval != config.settings().interval
        {
            self.rtt.clear_backoff();
        }
        if let Some(policy) = config.settings().fast_resend.policy() {
            if self.last_policy.is_some_and(|last| last != policy) {
                self.sender.clear_fast_acks();
            }
            self.last_policy = Some(policy);
        }
        self.config = config;
    }

    pub(crate) fn is_dead_link(&self) -> bool {
        self.link == Link::Dead
    }

    pub(crate) fn unacknowledged(&self) -> SequenceNumber {
        self.sender.unacknowledged()
    }

    /// Apply the window and the cumulative ACK of a received header.
    pub(crate) fn on_segment(&mut self, window: u16, next_expected: SequenceNumber) {
        self.remote_window = window;
        self.sender.acknowledge_through(next_expected);
    }

    /// Sample before applying the cumulative ACK in this same header.
    pub(crate) fn acknowledge(
        &mut self,
        number: SequenceNumber,
        timestamp: Timestamp,
        now: Moment,
    ) -> Option<FastAck> {
        if let Some(sample) = self.sender.sample(number, timestamp, now) {
            self.rtt.observe(sample);
            trace!(sequence_number = number.get(), ?sample, "ack measured");
        }
        self.sender.acknowledge(number);
        FastAck::new(self.config.settings().fast_resend, number, timestamp)
    }

    pub(crate) fn count_fast_acks(&mut self, ack: FastAck) {
        self.sender.count_fast_acks(ack);
    }

    /// Grow the congestion window after the peer acknowledged new data.
    pub(crate) fn grow_window(&mut self, mss: usize) {
        self.congestion = self.congestion.grow(self.remote_window, mss);
    }

    /// Report our receive window in the next flush.
    pub(crate) fn tell_window(&mut self) {
        self.probe.tell();
    }

    /// Query a closed remote window with a growing wait.
    pub(crate) fn schedule_probe(&mut self, now: Moment) {
        self.probe.schedule(now, self.remote_window);
    }

    /// Window probe commands to send in this order.
    pub(crate) fn probes(&self) -> impl Iterator<Item = Command> {
        self.probe.commands()
    }

    pub(crate) fn probes_sent(&mut self, count: usize, at: Moment) {
        self.probe.sent(count, at);
    }

    pub(crate) fn begin_send(&self) -> SendBatch {
        let settings = self.config.settings();
        let limit = settings.send_window.get().min(self.remote_window);
        let window = match settings.congestion_control {
            CongestionControl::Enabled => limit.min(self.congestion.segments()),
            CongestionControl::Disabled => limit,
        };
        let timing = Timing {
            timeout: self.rtt.base(&self.config),
            minimum: self.config.minimum_timeout(),
            delays: self.config.delays(),
        };
        SendBatch::new(timing, window)
    }

    pub(crate) fn next_due(
        &mut self,
        batch: &mut SendBatch,
        now: Moment,
        queued: u16,
    ) -> Option<Candidate<'_>> {
        if let Some(start) = batch.cursor {
            let resend = self.config.settings().fast_resend;
            let plan = self.sender.find_map_from(start, |index, segment| {
                let reason = segment.due(now, resend)?;
                Some(Transmission::Repeat { index, reason })
            });
            if let Some(plan @ Transmission::Repeat { index, .. }) = plan {
                let segment = self.sender.get_mut(index)?;
                let number = segment.sequence_number();
                return Some(Candidate {
                    plan,
                    number,
                    fragment: &mut segment.fragment,
                });
            }
            batch.cursor = None;
        }
        let room = batch.window.saturating_sub(self.sender.flight_size());
        if queued >= room {
            return None;
        }
        let (number, fragment) = self.sender.queued(queued)?;
        Some(Candidate {
            plan: Transmission::First,
            number,
            fragment,
        })
    }

    pub(crate) fn packet(&self, plan: Transmission) -> &[u8] {
        self.sender.packet(plan)
    }

    pub(crate) fn sent(&mut self, batch: &mut SendBatch, sent: Sent, plan: Transmission) {
        let attempts = match plan {
            Transmission::First => {
                self.first_transmissions = self.first_transmissions.saturating_add(1);
                let timeout = self.rtt.first_send(batch.timing.timeout);
                let timing = Timing {
                    timeout,
                    ..batch.timing
                };
                self.sender.admit(sent, &timing);
                std::num::NonZeroU32::MIN
            }
            Transmission::Repeat { index, reason } => {
                let counter = match reason {
                    Retry::Timeout => {
                        if !self.sender.has_selective_acks() {
                            let newer = self.sender.newer_than(index);
                            self.rtt.on_timeout(newer, batch.timing.timeout);
                        }
                        &mut self.timeout_retransmissions
                    }
                    Retry::Fast { .. } => &mut self.fast_retransmissions,
                };
                *counter = counter.saturating_add(1);
                batch.record(reason);
                self.sender
                    .get_mut(index)
                    .expect("a planned retry remains in flight while borrowed")
                    .repeat(reason, sent, &batch.timing)
            }
        };
        if attempts >= self.config.settings().max_transmissions {
            self.link = Link::Dead;
        }
    }

    pub(crate) fn finish_send(&mut self, batch: SendBatch) {
        let flight_size = self.sender.flight_size();
        let mss = self.config.mtu().mss();
        self.congestion = batch.finish(self.congestion, flight_size, mss);
    }
}
