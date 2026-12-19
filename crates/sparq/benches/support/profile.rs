use std::num::{NonZeroU16, NonZeroU32};
use std::time::Duration;

use proptest::test_runner::{RngAlgorithm, TestRng};
use sparq::{AckPolicy, CongestionControl, ConversationId, FastResend, Latency, Settings};

// Glimmer HTTP carrier limits minus nonce, tag and counter.
pub(crate) const LINK_OVERHEAD: usize = 48;
pub(crate) const UP_MTU: usize = 1200 - LINK_OVERHEAD;
const DOWN_MTU: usize = 1400 - LINK_OVERHEAD;
pub(crate) const WINDOW: u16 = 1024;
pub(crate) const INTERVAL: Duration = Duration::from_millis(20);
pub(crate) const WRITE: usize = 16 * 1024;
pub(crate) const ID: ConversationId = ConversationId::new(1);
pub(crate) const FAST: FastResend = FastResend::After {
    threshold: NonZeroU32::new(2).unwrap(),
    policy: AckPolicy::BySendTime,
};

pub(crate) fn client(fast_resend: FastResend) -> Settings {
    const SLOTS: NonZeroU16 = NonZeroU16::new(WINDOW).unwrap();
    Settings {
        mtu: UP_MTU,
        max_incoming_datagram: DOWN_MTU,
        send_window: SLOTS,
        receive_window: SLOTS,
        send_capacity: SLOTS,
        latency: Latency::Low,
        interval: INTERVAL,
        fast_resend,
        congestion_control: CongestionControl::Disabled,
        ..Settings::default()
    }
}

pub(crate) fn server(fast_resend: FastResend) -> Settings {
    Settings {
        mtu: DOWN_MTU,
        max_incoming_datagram: UP_MTU,
        ..client(fast_resend)
    }
}

pub(crate) const SEED: [u8; 32] = [42; 32];
pub(crate) fn rng(seed: &[u8; 32]) -> TestRng {
    TestRng::from_seed(RngAlgorithm::ChaCha, seed)
}
