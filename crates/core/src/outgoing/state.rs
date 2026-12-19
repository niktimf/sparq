use std::num::NonZeroU32;
use std::time::Duration;

use bytes::BytesMut;
use sparq_wire::Command;
use tracing::trace;

use super::batch::SendBatch;
use super::congestion::CongestionWindow;
use super::probe::WindowProbe;
use super::rtt::RttEstimator;
use super::segment::{OutgoingSegment, Round, Stamp, Transmission};
use super::sender::{InFlightIndex, Sender};
use crate::incoming::Receiver;
use crate::settings::{CongestionControl, FastResend, Latency, Mode, Settings};
use crate::time::Moment;
use crate::{KcpResult, SequenceNumber, Timestamp};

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
    /// Most segments in flight that the application allows.
    window: u16,
    /// Receive window last advertised by the peer.
    remote_window: u16,
    rtt: RttEstimator,
    congestion: CongestionWindow,
    probe: WindowProbe,
    latency: Latency,
    fast_resend: FastResend,
    congestion_control: CongestionControl,
    /// Transmissions of one segment after which the link counts as dead.
    max_transmissions: NonZeroU32,
    link: Link,
    /// Retransmissions after a timeout, kept for diagnostics.
    timeouts: u32,
}

impl Outgoing {
    const DEFAULT_WINDOW: u16 = 32;
    const DEFAULT_MAX_TRANSMISSIONS: NonZeroU32 = NonZeroU32::new(20).unwrap();

    /// Number segments starting from `first`.
    pub(crate) fn new(first: SequenceNumber) -> Self {
        Self {
            sender: Sender::new(first),
            window: Self::DEFAULT_WINDOW,
            remote_window: Receiver::MIN_WINDOW,
            rtt: RttEstimator::default(),
            congestion: CongestionWindow::default(),
            probe: WindowProbe::default(),
            latency: Latency::default(),
            fast_resend: FastResend::default(),
            congestion_control: CongestionControl::default(),
            max_transmissions: Self::DEFAULT_MAX_TRANSMISSIONS,
            link: Link::Alive,
            timeouts: 0,
        }
    }

    pub(crate) fn enqueue(&mut self, data: &[u8], mss: usize, mode: Mode) -> KcpResult<usize> {
        self.sender.enqueue(data, mss, mode)
    }

    pub(crate) fn enqueue_buffer(
        &mut self,
        data: &mut BytesMut,
        mss: usize,
        mode: Mode,
    ) -> KcpResult<usize> {
        self.sender.enqueue_buffer(data, mss, mode)
    }

    pub(crate) fn window(&self) -> u16 {
        self.window
    }

    pub(crate) fn set_window(&mut self, window: u16) {
        self.window = window;
    }

    pub(crate) fn remote_window(&self) -> u16 {
        self.remote_window
    }

    /// Queued and unacknowledged segments.
    pub(crate) fn waiting(&self) -> usize {
        self.sender.waiting()
    }

    /// Current settings with the flush `interval` the clock keeps.
    pub(crate) fn settings(&self, interval: Duration) -> Settings {
        Settings {
            latency: self.latency,
            interval,
            fast_resend: self.fast_resend,
            congestion_control: self.congestion_control,
        }
    }

    /// Apply all settings but the interval. The latency resets the minimum
    /// retransmission timeout.
    pub(crate) fn apply(&mut self, settings: Settings) {
        self.latency = settings.latency;
        self.rtt
            .set_minimum_timeout(settings.latency.minimum_timeout());
        self.fast_resend = settings.fast_resend;
        self.congestion_control = settings.congestion_control;
    }

    pub(crate) fn set_minimum_timeout(&mut self, minimum: Duration) {
        self.rtt.set_minimum_timeout(minimum);
    }

    pub(crate) fn set_fast_resend(&mut self, fast_resend: FastResend) {
        self.fast_resend = fast_resend;
    }

    pub(crate) fn set_max_transmissions(&mut self, transmissions: NonZeroU32) {
        self.max_transmissions = transmissions;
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

    /// Drop the acknowledged segment and fold the round trip since
    /// `timestamp` into the retransmission timeout.
    pub(crate) fn acknowledge(
        &mut self,
        sequence_number: SequenceNumber,
        timestamp: Timestamp,
        now: Timestamp,
        interval: Duration,
    ) {
        if let Some(rtt) = now.elapsed_since(timestamp) {
            self.rtt.observe(rtt, interval);
        }
        self.sender.acknowledge(sequence_number);
        trace!(
            sequence_number = sequence_number.get(),
            rtt_ms = now.delta_since(timestamp),
            timeout = ?self.rtt.timeout(),
            "ack received"
        );
    }

    /// Count the newest ACK of a datagram against every earlier segment.
    pub(crate) fn count_fast_acks(
        &mut self,
        sequence_number: SequenceNumber,
        timestamp: Timestamp,
    ) {
        self.sender.count_fast_acks(sequence_number, timestamp);
    }

    /// Grow the congestion window after the peer acknowledged new data.
    pub(crate) fn grow_window(&mut self, mss: usize) {
        self.congestion = self.congestion.grow(self.remote_window, mss);
    }

    /// Report our receive window in the next flush.
    pub(crate) fn tell_window(&mut self) {
        self.probe.tell();
    }

    /// Time from `at` until the earliest retransmission, at most `limit`.
    pub(crate) fn wait(&self, at: Moment, limit: Duration) -> Duration {
        // update resends only at the next flush; ikcp.c returns 0 here.
        self.sender
            .segments()
            .map(|segment| segment.wait(at))
            .try_fold(limit, |wait, left| left.map(|left| wait.min(left)))
            .unwrap_or(limit)
    }

    /// Query a closed remote window with a growing wait.
    pub(crate) fn schedule_probe(&mut self, now: Moment) {
        self.probe.schedule(now, self.remote_window);
    }

    /// Window probe commands to send in this order.
    pub(crate) fn probes(&self) -> impl Iterator<Item = Command> {
        self.probe.commands()
    }

    /// The commands from [`Self::probes`] are in a datagram.
    pub(crate) fn probes_sent(&mut self) {
        self.probe.sent();
    }

    /// Number queued segments that fit the send window and fix the values
    /// shared by this flush.
    pub(crate) fn begin_send(&mut self, stamp: Stamp) -> SendBatch {
        let limit = self.window.min(self.remote_window);
        let send_window = match self.congestion_control {
            CongestionControl::Enabled => limit.min(self.congestion.segments()),
            CongestionControl::Disabled => limit,
        };
        self.sender.admit(send_window);

        let first_deadline = self.rtt.first_deadline(stamp.now, self.latency);
        let round = Round {
            stamp,
            timeout: self.rtt.timeout(),
            first_deadline,
            latency: self.latency,
            fast_resend: self.fast_resend,
        };
        SendBatch::new(round, send_window)
    }

    /// The next segment to write in this flush: the one that did not fit
    /// the last datagram, or the next due one, prepared now.
    pub(crate) fn next_due(
        &mut self,
        batch: &mut SendBatch,
    ) -> Option<(InFlightIndex, &mut OutgoingSegment)> {
        let index = match batch.prepared() {
            Some(index) => index,
            None => {
                let (index, transmission) = batch.prepare_next(&mut self.sender)?;
                if transmission == Transmission::Timeout {
                    self.timeouts = self.timeouts.wrapping_add(1);
                }
                index
            }
        };
        let segment = self.sender.get_mut(index)?;
        Some((index, segment))
    }

    pub(crate) fn packet(&self, index: InFlightIndex) -> &[u8] {
        self.sender.packet(index)
    }

    /// Record that the segment from [`Self::next_due`] is in a datagram.
    pub(crate) fn sent(&mut self, batch: &mut SendBatch) {
        let dead = batch
            .prepared()
            .and_then(|index| self.sender.get(index))
            .is_some_and(|segment| segment.attempts() >= self.max_transmissions.get());
        if dead {
            self.link = Link::Dead;
        }
        batch.written();
    }

    /// Update the congestion window once every datagram of the flush is
    /// written.
    pub(crate) fn finish_send(&mut self, batch: SendBatch, mss: usize) {
        let flight_size = self.sender.flight_size();
        self.congestion = batch.finish(self.congestion, flight_size, mss);
    }
}
