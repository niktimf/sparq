use std::num::NonZeroU32;
use std::time::Duration;

use assert2::{assert, check};
use rstest::rstest;
use sparq_core::{CongestionControl, ConversationId, FastResend, Latency, Session, Settings};

use crate::support::drain;

fn after(acks: u32) -> FastResend {
    FastResend::After(NonZeroU32::new(acks).unwrap())
}

#[test]
fn a_new_session_reports_the_kcp_defaults() {
    let sut = Session::new(ConversationId::new(1));

    let settings = sut.settings();

    check!(
        settings
            == Settings {
                latency: Latency::Normal,
                interval: Duration::from_millis(100),
                fast_resend: FastResend::Off,
                congestion_control: CongestionControl::Enabled,
            }
    );
}

#[test]
fn nodelay_arguments_map_to_the_named_settings() {
    let mut sut = Session::new(ConversationId::new(1));

    sut.set_nodelay(true, 20, 2, true);

    check!(
        sut.settings()
            == Settings {
                latency: Latency::Low,
                interval: Duration::from_millis(20),
                fast_resend: after(2),
                congestion_control: CongestionControl::Disabled,
            }
    );
}

#[test]
fn a_negative_resend_keeps_the_threshold_and_a_negative_interval_is_the_shortest() {
    let mut sut = Session::new(ConversationId::new(1));
    sut.set_fast_resend(3);

    sut.set_nodelay(false, -1, -1, false);

    check!(
        sut.settings()
            == Settings {
                latency: Latency::Normal,
                interval: Duration::from_millis(10),
                fast_resend: after(3),
                congestion_control: CongestionControl::Enabled,
            }
    );
}

#[rstest]
#[case::below_minimum(Duration::from_millis(9), Duration::from_millis(10))]
#[case::fraction_of_a_millisecond(Duration::from_micros(20_900), Duration::from_millis(20))]
#[case::above_maximum(Duration::from_millis(5001), Duration::from_secs(5))]
#[case::beyond_u32_milliseconds(Duration::MAX, Duration::from_secs(5))]
fn the_interval_is_clamped_to_whole_milliseconds_from_10_ms_to_5_s(
    #[case] requested: Duration,
    #[case] applied: Duration,
) {
    let mut sut = Session::new(ConversationId::new(1));
    let settings = Settings {
        interval: requested,
        ..Settings::default()
    };

    sut.set_settings(settings);

    check!(sut.settings().interval == applied);
}

#[test]
fn the_interval_from_settings_schedules_the_next_update() {
    let mut sut = Session::new(ConversationId::new(1));
    let settings = Settings {
        interval: Duration::from_millis(40),
        ..Settings::default()
    };
    sut.set_settings(settings);
    let _ = sut.update(0).unwrap();

    let wait = sut.check(0);

    check!(wait == 40);
}

#[test]
fn the_default_session_preserves_message_boundaries_in_conversation_zero() {
    let mut sut = Session::default();
    let mut peer = Session::new(ConversationId::new(0));
    sut.set_nodelay(true, 20, 0, true);
    sut.send(b"A").unwrap();
    sut.send(b"BC").unwrap();

    let packets = drain(sut.update(0).unwrap());

    assert!(let [data] = packets.as_slice());
    peer.input(data).unwrap();
    let mut buf = [0; 3];
    assert!(peer.recv(&mut buf) == Ok(1));
    check!(buf[0] == b'A');
    assert!(peer.recv(&mut buf) == Ok(2));
    check!(&buf[..2] == b"BC");
}
