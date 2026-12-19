use std::num::NonZeroU16;
use std::time::Duration;

use sparq::{CongestionControl, ConversationId, FastResend, Kcp, Latency, Settings};

use super::outbox::Outbox;

/// Low latency, flushes every 20 ms, no fast resend and no congestion
/// window.
pub(crate) fn low_latency() -> Settings {
    Settings {
        latency: Latency::Low,
        interval: Duration::from_millis(20),
        fast_resend: FastResend::Off,
        congestion_control: CongestionControl::Disabled,
    }
}

/// Send and receive windows of 1024 segments.
pub(crate) fn widen_windows<O>(kcp: &mut Kcp<O>) {
    const WINDOW: NonZeroU16 = NonZeroU16::new(1024).unwrap();
    kcp.set_send_window(WINDOW);
    kcp.set_receive_window(WINDOW.get());
}

pub(crate) fn session() -> (Kcp<Outbox>, Outbox) {
    let output = Outbox::default();
    (Kcp::new(ConversationId::new(7), output.clone()), output)
}

pub(crate) fn stream(latency: Latency) -> (Kcp<Outbox>, Outbox) {
    let output = Outbox::default();
    (stream_to(output.clone(), latency), output)
}

/// Stream session with an MTU of 256 bytes, wide windows and the low
/// latency settings except for `latency`.
pub(crate) fn stream_to<O>(output: O, latency: Latency) -> Kcp<O> {
    let mut peer = Kcp::new_stream(ConversationId::new(7), output);
    peer.set_mtu(256).unwrap();
    widen_windows(&mut peer);
    peer.set_settings(Settings {
        latency,
        ..low_latency()
    });
    peer
}
