use std::num::NonZeroU32;
use std::time::Duration;

use assert2::{assert, check};
use rstest::rstest;
use sparq_core::{CongestionControl, ConversationId, FastResend, Latency, Session, Settings};

use crate::support::{drain, low_latency};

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
fn the_interval_and_fast_resend_setters_change_only_their_settings() {
    let mut sut = Session::new(ConversationId::new(1));
    sut.set_settings(low_latency());

    sut.set_interval(Duration::from_millis(30));
    sut.set_fast_resend(after(3));

    check!(
        sut.settings()
            == Settings {
                latency: Latency::Low,
                interval: Duration::from_millis(30),
                fast_resend: after(3),
                congestion_control: CongestionControl::Disabled,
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

    let wait = sut.update_delay(0);

    check!(wait == 40);
}

#[rstest]
#[case::shortened(Duration::from_secs(5), Duration::from_millis(10))]
#[case::lengthened(Duration::from_millis(10), Duration::from_secs(5))]
fn the_flush_after_an_interval_change_waits_for_the_shorter_interval(
    #[case] scheduled_with: Duration,
    #[case] changed_to: Duration,
) {
    let mut sut = Session::new(ConversationId::new(1));
    sut.set_settings(Settings {
        interval: scheduled_with,
        ..low_latency()
    });
    // The first update schedules the next flush one interval later.
    let _ = sut.update(0).unwrap();
    sut.send(b"A").unwrap();
    sut.set_interval(changed_to);

    let packets = drain(sut.update(10).unwrap());

    assert!(let [_] = packets.as_slice());
}

#[test]
fn the_default_session_preserves_message_boundaries_in_conversation_zero() {
    let mut sut = Session::default();
    let mut peer = Session::new(ConversationId::new(0));
    sut.set_settings(low_latency());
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
