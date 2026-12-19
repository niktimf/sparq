use std::num::NonZeroU32;
use std::time::{Duration, Instant};

use assert2::{assert, check};
use rstest::rstest;
use sparq::{ConfigError, CongestionControl, FastResend, Latency, Settings, StreamSession};

use crate::support::segment::Segment;
use crate::support::sessions::{drain, ms, small, stream, wide, window, ID};

#[test]
fn a_new_session_reports_the_kcp_defaults_and_one_initial_transmission_slot() {
    let now = Instant::now();
    let mut sut = stream(Settings::default(), now);

    let settings = sut.settings();

    check!(settings.mtu == 1400);
    check!(settings.max_incoming_datagram == 1400);
    check!(settings.send_window == window(32));
    check!(settings.receive_window == window(128));
    check!(settings.send_capacity == window(1024));
    check!(settings.max_transmissions.get() == 20);
    check!(settings.interval == ms(100));
    check!(settings.minimum_timeout.is_none());
    check!(settings.latency == Latency::Normal);
    check!(settings.fast_resend == FastResend::Off);
    check!(settings.congestion_control == CongestionControl::Enabled);
    check!(sut.write_capacity() == 1024 * 1376);
    check!(sut.stats().remote_window == 128);
    check!(sut.stats().congestion_window == 1);
    sut.write(&[1; 1400]).unwrap();
    check!(drain(sut.flush_at(now), now).len() == 1);
}

#[rstest]
#[case::short(ms(9))]
#[case::fraction(Duration::from_micros(20_900))]
#[case::long(ms(5001))]
#[case::overflow(Duration::MAX)]
fn an_invalid_interval_leaves_every_setting_unchanged(#[case] interval: Duration) {
    let now = Instant::now();
    let original = wide(256);
    let mut sut = stream(original, now);

    let result = sut.set_settings(
        Settings {
            interval,
            ..Settings::default()
        },
        now,
    );

    check!(result == Err(ConfigError::InvalidInterval));
    check!(sut.settings() == original);
}

#[rstest]
#[case::zero(Duration::ZERO)]
#[case::fraction(Duration::from_micros(1500))]
#[case::long(ms(60_001))]
#[case::overflow(Duration::MAX)]
fn invalid_minimum_timeouts_are_rejected(#[case] duration: Duration) {
    let settings = Settings {
        minimum_timeout: Some(duration),
        ..Settings::default()
    };

    let result = StreamSession::new(ID, settings, Instant::now());

    assert!(let Err(ConfigError::InvalidMinimumTimeout) = result);
}

#[rstest]
#[case::lower(10, 1, 128, 25)]
#[case::next_to_lower(11, 2, 129, 26)]
#[case::next_to_upper(4999, 59_999, 65_534, 1399)]
#[case::upper(5000, 60_000, 65_535, 1400)]
fn legal_bounds_are_applied_without_rounding(
    #[case] period: u64,
    #[case] timeout: u64,
    #[case] receive: u16,
    #[case] max_incoming_datagram: usize,
) {
    let now = Instant::now();
    let interval = ms(period);
    let timeout = ms(timeout);
    let receive_window = window(receive);
    let settings = Settings {
        interval,
        minimum_timeout: Some(timeout),
        receive_window,
        max_incoming_datagram,
        ..Settings::default()
    };

    let sut = stream(settings, now);

    check!(sut.settings() == settings);
    check!(sut.stats().rto == timeout.max(ms(200)));
}

#[rstest]
#[case::header_only(Settings { max_incoming_datagram: 24, ..Settings::default() }, ConfigError::DatagramTooSmall)]
#[case::small_window(Settings { receive_window: window(127), ..Settings::default() }, ConfigError::ReceiveWindowTooSmall)]
#[case::empty_mtu(wide(0), ConfigError::MtuTooSmall{mtu:0,min:50})]
#[case::header_mtu(wide(24), ConfigError::MtuTooSmall{mtu:24,min:50})]
#[case::short_mtu(wide(49), ConfigError::MtuTooSmall{mtu:49,min:50})]
#[case::oversized_mtu(wide(usize::MAX), ConfigError::MtuTooLarge{mtu:usize::MAX})]
#[cfg_attr(target_pointer_width = "64", case::mss_exceeds_u32(wide(24 + (1usize << 32)), ConfigError::MtuTooLarge{mtu:24 + (1usize << 32)}))]
#[cfg_attr(target_pointer_width = "32", case::buffer_exceeds_isize(wide(1usize << 30), ConfigError::MtuTooLarge{mtu:1usize << 30}))]
fn invalid_limits_leave_the_previous_settings_in_force(
    #[case] settings: Settings,
    #[case] error: ConfigError,
) {
    let now = Instant::now();
    let mut sut = stream(wide(256), now);

    let result = sut.set_settings(settings, now);

    check!(result == Err(error));
    check!(sut.settings() == wide(256));
    check!(sut.mtu() == 256);
    check!(sut.mss() == 232);
}

#[test]
fn the_two_receive_queues_together_must_fit_the_address_space() {
    const LAST: usize = 24 + isize::MAX.cast_unsigned() / 256;
    let now = Instant::now();
    let settings = Settings {
        max_incoming_datagram: LAST,
        ..Settings::default()
    };
    let mut sut = stream(settings, now);

    let result = sut.set_settings(
        Settings {
            max_incoming_datagram: LAST + 1,
            ..settings
        },
        now,
    );

    check!(result == Err(ConfigError::CapacityOverflow));
    check!(sut.settings() == settings);
}

#[cfg(target_pointer_width = "32")]
#[test]
fn the_send_queue_must_fit_the_address_space() {
    const LAST: usize = 24 + i32::MAX.cast_unsigned() as usize / 1024;
    let now = Instant::now();
    let mut sut = stream(wide(LAST), now);

    let result = sut.set_settings(wide(LAST + 1), now);

    check!(result == Err(ConfigError::CapacityOverflow));
    check!(sut.write_capacity() == 2_147_482_624);
}

#[rstest]
#[case::queued(0)]
#[case::in_flight(1)]
fn outstanding_data_prevents_a_smaller_mtu_or_too_few_slots(#[case] sent: usize) {
    let now = Instant::now();
    let original = wide(51);
    let mut sut = stream(original, now);
    sut.write(&[1; 28]).unwrap();
    if sent > 0 {
        drain(sut.flush_at(now), now);
    }

    check!(sut.set_settings(wide(50), now) == Err(ConfigError::Busy));
    check!(
        sut.set_settings(
            Settings {
                mtu: 51,
                ..small(1)
            },
            now
        ) == Err(ConfigError::Busy)
    );
    check!(sut.settings() == original);
    assert!(sut
        .set_settings(
            Settings {
                mtu: 51,
                ..small(2)
            },
            now
        )
        .is_ok());
}

#[rstest]
#[case::ready(0)]
#[case::deferred(1)]
fn a_receive_limit_change_waits_until_accepted_data_is_read(#[case] sequence: u32) {
    let now = Instant::now();
    let mut sut = stream(wide(256), now);
    sut.input_at(now, &Segment::push(sequence, b"ab").encode())
        .unwrap();
    let settings = Settings {
        max_incoming_datagram: 1500,
        ..wide(256)
    };

    assert!(sut.set_settings(settings, now) == Err(ConfigError::Busy));

    sut.input_at(now, &Segment::push(0, b"ab").encode())
        .unwrap();
    sut.read(&mut [0; 4]).unwrap();
    assert!(sut.set_settings(settings, now).is_ok());
}

#[test]
fn reaching_the_transmission_limit_marks_the_link_dead_only_after_confirmation() {
    let now = Instant::now();
    let settings = Settings {
        max_transmissions: NonZeroU32::MIN,
        ..small(1)
    };
    let mut sut = stream(settings, now);
    sut.write(b"x").unwrap();
    assert!(sut.flush_at(now).datagram().is_some());
    assert!(!sut.is_dead_link());

    sut.flush_at(now).advance(now);

    check!(sut.is_dead_link());
}
