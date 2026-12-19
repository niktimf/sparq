use std::time::Instant;

use super::datagram::Datagram;
use super::flush::Flush;
use super::input::{Input, Segments};
use super::pacer::Pacer;
use crate::incoming::Receiver;
use crate::outgoing::{Outgoing, Payload};
use crate::settings::{Config, Mode, Settings};
use crate::time::{Clock, Moment};
use crate::{
    ConfigError, ConversationId, InputError, ReceiveError, SendError, SequenceNumber, WouldBlock,
};

#[derive(Debug)]
pub(crate) struct Session {
    conversation_id: ConversationId,
    pub(super) clock: Clock,
    pub(super) pacer: Pacer,
    pub(super) outgoing: Outgoing,
    pub(super) receiver: Receiver,
    pub(super) datagram: Datagram,
}

impl Session {
    pub(crate) fn new(
        conversation_id: ConversationId,
        settings: Settings,
        now: Instant,
    ) -> Result<Self, ConfigError> {
        let config = Config::try_from(settings)?;
        let first = SequenceNumber::default();
        let clock = Clock::new(now, config.settings().interval);
        let outgoing = Outgoing::new(first, config);
        let receiver = Receiver::new(first, config.settings().receive_window.get());
        let datagram = Datagram::new(config.mtu());
        Ok(Self {
            conversation_id,
            clock,
            pacer: Pacer::default(),
            outgoing,
            receiver,
            datagram,
        })
    }

    pub(crate) fn conversation_id(&self) -> ConversationId {
        self.conversation_id
    }

    pub(crate) fn settings(&self) -> Settings {
        self.outgoing.config().settings()
    }

    pub(crate) fn mtu(&self) -> usize {
        self.datagram.mtu().get()
    }

    pub(crate) fn mss(&self) -> usize {
        self.datagram.mtu().mss()
    }

    pub(crate) fn stats(&self) -> crate::Stats {
        self.outgoing.stats(&self.receiver)
    }

    pub(crate) fn is_dead_link(&self) -> bool {
        self.outgoing.is_dead_link()
    }

    pub(crate) fn set_settings(
        &mut self,
        settings: Settings,
        now: Instant,
    ) -> Result<(), ConfigError> {
        let config = Config::try_from(settings)?;
        let settings = config.settings();
        let waiting = self.outgoing.waiting();
        if waiting > config.capacity()
            || (waiting != 0 && settings.mtu < self.mtu())
            || (self.receiver.has_data()
                && settings.max_incoming_datagram != self.settings().max_incoming_datagram)
        {
            return Err(ConfigError::Busy);
        }
        self.clock.observe(now);
        self.clock.set_interval(settings.interval);
        if config.pacing_rate() != self.outgoing.config().pacing_rate() {
            self.pacer = Pacer::default();
        }
        self.datagram.set_mtu(config.mtu());
        self.outgoing.apply(config);
        self.pacer.refresh(self.clock.now(), &mut self.outgoing);
        let full = self.receiver.is_full();
        self.receiver.set_window(settings.receive_window.get());
        self.report_reopened(full);
        Ok(())
    }

    pub(crate) fn write_capacity(&self) -> usize {
        self.outgoing.write_capacity()
    }

    pub(crate) fn write(&mut self, data: Payload<'_>) -> Result<usize, WouldBlock> {
        self.outgoing.write(data)
    }

    pub(crate) fn send_message(&mut self, data: Payload<'_>) -> Result<(), SendError> {
        self.outgoing.send_message(data)
    }

    pub(crate) fn readable_bytes(&self) -> usize {
        self.receiver.readable_bytes()
    }

    pub(crate) fn read(&mut self, buf: &mut [u8]) -> Result<usize, WouldBlock> {
        self.receive(|receiver| receiver.read(buf))
    }

    pub(crate) fn recv_message(&mut self, buf: &mut [u8]) -> Result<usize, ReceiveError> {
        self.receive(|receiver| receiver.recv(buf))
    }

    pub(crate) fn recv_message_owned(&mut self) -> Result<Box<[u8]>, ReceiveError> {
        self.receive(Receiver::recv_owned)
    }

    pub(crate) fn next_message_len(&self) -> Result<usize, ReceiveError> {
        self.receiver.peek_size()
    }

    fn receive<T, E>(&mut self, read: impl FnOnce(&mut Receiver) -> Result<T, E>) -> Result<T, E> {
        let full = self.receiver.is_full();
        let result = read(&mut self.receiver)?;
        self.report_reopened(full);
        Ok(result)
    }

    fn report_reopened(&mut self, was_full: bool) {
        if was_full && !self.receiver.is_full() {
            self.outgoing.tell_window();
        }
    }

    pub(crate) fn input_at(
        &mut self,
        now: Instant,
        buf: &[u8],
        mode: Mode,
    ) -> Result<usize, InputError> {
        let limit = self.settings().max_incoming_datagram;
        if buf.len() > limit {
            return Err(InputError::DatagramTooLarge {
                len: buf.len(),
                limit,
            });
        }
        let segments = Segments::try_from(buf)?;
        self.clock.observe(now);
        let result = self.apply_segments(segments, mode);
        // ACKs before a malformed segment remain effective.
        self.pacer.refresh(self.clock.now(), &mut self.outgoing);
        result
    }

    fn apply_segments(
        &mut self,
        mut segments: Segments<'_>,
        mode: Mode,
    ) -> Result<usize, InputError> {
        let mss = self.mss();
        let mut input = Input::new(&mut self.outgoing, &mut self.receiver, &self.clock);
        while let Some(segment) = segments.next_segment(self.conversation_id, mode)? {
            input.apply(segment);
        }
        input.finish(mss);
        Ok(segments.consumed())
    }

    pub(crate) fn update_at(&mut self, now: Instant) -> Flush<'_> {
        let tick = self.clock.advance(now);
        Flush::after(self, tick)
    }

    pub(crate) fn flush_at(&mut self, now: Instant) -> Flush<'_> {
        self.clock.advance(now);
        Flush::full(self)
    }

    pub(crate) fn flush_acks_at(&mut self, now: Instant) -> Flush<'_> {
        self.clock.observe(now);
        Flush::acks_only(self)
    }

    pub(crate) fn next_update_at(&self, now: Instant) -> Instant {
        self.clock.next_update_at(now, self.paced_update())
    }

    pub(super) fn paced_update(&self) -> Option<Moment> {
        self.pacer.deferred_until(&self.outgoing)
    }
}

#[cfg(test)]
mod tests {
    use assert2::{assert, check};
    use rstest::rstest;

    use super::Session;
    use crate::outgoing::Payload;
    use crate::settings::Mode;
    use std::time::{Duration, Instant};

    use crate::incoming::Receiver;
    use crate::outgoing::Outgoing;
    use crate::wire::sequence_number;
    use crate::{
        CongestionControl, ConversationId, FastResend, Flush, Latency, SequenceNumber, Settings,
    };

    const FIRST: u32 = u32::MAX - 1;

    fn take_packets(mut flush: Flush<'_>, now: Instant) -> Vec<Vec<u8>> {
        std::iter::from_fn(|| {
            let packet = flush.datagram()?.to_vec();
            flush.advance(now);
            Some(packet)
        })
        .collect()
    }

    // Each full-sized data segment occupies a separate datagram.
    fn numbers(packets: &[Vec<u8>]) -> Vec<SequenceNumber> {
        packets
            .iter()
            .map(|packet| sequence_number(packet).unwrap())
            .collect()
    }

    #[rstest]
    #[case::before_wrap(1, [FIRST, 0, 1])]
    #[case::at_wrap(2, [FIRST, u32::MAX, 1])]
    #[case::after_wrap(3, [FIRST, u32::MAX, 0])]
    fn only_unacknowledged_segments_are_retransmitted_across_sequence_wrap(
        #[case] delivered: usize,
        #[case] expected: [u32; 3],
    ) {
        let now = Instant::now();
        let settings = Settings {
            mtu: 256,
            latency: Latency::Low,
            interval: Duration::from_millis(20),
            fast_resend: FastResend::Off,
            congestion_control: CongestionControl::Disabled,
            ..Settings::default()
        };
        let id = ConversationId::new(7);
        let mut sut = Session::new(id, settings, now).unwrap();
        // Reaching the turn through the API would take 2^32 segments.
        let first = SequenceNumber::from(FIRST);
        sut.outgoing = Outgoing::new(first, settings.try_into().unwrap());
        let mut peer = Session::new(id, settings, now).unwrap();
        peer.receiver = Receiver::new(first, settings.receive_window.get());
        sut.write(Payload::Slice(&vec![0; 4 * sut.mss()])).unwrap();
        let packets = take_packets(sut.update_at(now), now);
        assert!(numbers(&packets) == [FIRST, u32::MAX, 0, 1].map(SequenceNumber::from));
        peer.input_at(now, &packets[delivered], Mode::Stream)
            .unwrap();
        let replies = take_packets(peer.update_at(now), now);
        assert!(let [ack] = replies.as_slice());
        sut.input_at(now, ack, Mode::Stream).unwrap();
        let later = now + Duration::from_millis(200);

        let retries = take_packets(sut.update_at(later), later);

        check!(sut.outgoing.waiting() == 3);
        check!(numbers(&retries) == expected.map(SequenceNumber::from));
    }
}
