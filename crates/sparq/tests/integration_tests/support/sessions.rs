use std::num::NonZeroU16;
use std::time::{Duration, Instant};

use sparq::{
    CongestionControl, ConversationId, Flush, Latency, MessageSession, Settings, StreamSession,
};

pub(crate) const ID: ConversationId = ConversationId::new(7);

pub(crate) const fn window(n: u16) -> NonZeroU16 {
    NonZeroU16::new(n).unwrap()
}

pub(crate) const fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

pub(crate) fn low_latency() -> Settings {
    let interval = ms(20);
    Settings {
        latency: Latency::Low,
        interval,
        congestion_control: CongestionControl::Disabled,
        ..Settings::default()
    }
}

pub(crate) fn wide(mtu: usize) -> Settings {
    const WINDOW: NonZeroU16 = window(1024);
    Settings {
        mtu,
        send_window: WINDOW,
        receive_window: WINDOW,
        ..low_latency()
    }
}

pub(crate) fn small(capacity: u16) -> Settings {
    let send_capacity = window(capacity);
    Settings {
        mtu: 50,
        send_capacity,
        ..low_latency()
    }
}

pub(crate) fn session(settings: Settings, now: Instant) -> MessageSession {
    MessageSession::new(ID, settings, now).unwrap()
}

pub(crate) fn stream(settings: Settings, now: Instant) -> StreamSession {
    StreamSession::new(ID, settings, now).unwrap()
}

pub(crate) fn drain(mut flush: Flush<'_>, now: Instant) -> Vec<Vec<u8>> {
    std::iter::from_fn(|| {
        let packet = flush.datagram()?.to_vec();
        flush.advance(now);
        Some(packet)
    })
    .collect()
}

#[track_caller]
pub(crate) fn one(mut flush: Flush<'_>, now: Instant) -> Vec<u8> {
    let packet = flush.datagram().unwrap().to_vec();
    flush.advance(now);
    assert2::assert!(flush.datagram().is_none());
    packet
}
