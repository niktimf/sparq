use std::num::NonZeroU32;
use std::time::{Duration, Instant};

use assert2::{assert, check};
use proptest::prelude::{prop_assert, prop_assert_eq, proptest, Just, Strategy};
use rstest::rstest;
use sparq::wire::{decode, Command};
use sparq::{AckPolicy, ConfigError, CongestionControl, FastResend, InputError, Settings};

use crate::support::expect::{expect_empty, expect_message};
use crate::support::payload::payload;
use crate::support::segment::{numbers, Segment, PUSH, WINDOW_ASK};
use crate::support::sessions::{drain, ms, one, session, small, stream};

const MSS: usize = 26;
const TICK: Duration = ms(20);

fn paced(bytes_per_second: u32) -> Settings {
    let pacing_bytes_per_second = NonZeroU32::new(bytes_per_second);
    Settings {
        pacing_bytes_per_second,
        ..small(32)
    }
}

#[rstest]
#[case::exact(Duration::ZERO)]
#[case::late(Duration::from_nanos(1))]
fn a_burst_pays_for_the_whole_last_datagram_before_the_next_tick(#[case] late: Duration) {
    const BURST: Duration = Duration::from_nanos(4_147_200);
    let start = Instant::now();
    let mut sut = stream(
        Settings {
            mtu: 1_152,
            ..paced(5_000_000)
        },
        start,
    );
    sut.write(&vec![1; 19 * sut.mss()]).unwrap();
    let due = start + BURST;
    let before = due - Duration::from_nanos(1);

    let initial = drain(sut.update_at(start), start);

    assert!(initial.len() == 18);
    check!(sut.next_update_at(start) == due);
    check!(sut.flush_at(before).datagram().is_none());
    let now = due + late;
    check!(sut.next_update_at(now) == now);
    let tail = drain(sut.update_at(now), now);
    check!(numbers(&tail, PUSH) == [18]);
    check!(sut.next_update_at(now) == start + TICK);
}

#[rstest]
#[case::minimum(1, &[0])]
#[case::below(12_499, &[0])]
#[case::exact(12_500, &[0])]
#[case::above(12_501, &[0, 1])]
#[case::maximum(u32::MAX, &[0, 1, 2])]
fn idle_time_cannot_expand_the_first_burst(#[case] rate: u32, #[case] expected: &[u32]) {
    let start = Instant::now();
    let mut sut = stream(paced(rate), start);
    let later = start + ms(60_000);
    sut.write(&[7; 3 * MSS]).unwrap();

    let packets = drain(sut.flush_at(later), later);

    assert!(numbers(&packets, PUSH) == expected);
}

#[test]
fn a_refused_datagram_can_be_retried_and_only_the_handoff_starts_the_pause() {
    let start = Instant::now();
    let mut sut = stream(paced(10_000), start);
    sut.write(&[7; 2 * MSS]).unwrap();
    let refused = sut.flush_at(start).datagram().unwrap().to_vec();
    let sent = start + ms(3);

    let packet = one(sut.flush_at(start), sent);

    check!(packet == refused);
    check!(sut.next_update_at(sent) == sent + ms(5));
    check!(sut.stats().first_transmissions == 1);
}

#[test]
fn an_ack_sharing_a_message_costs_bytes_but_control_traffic_can_pass_during_the_pause() {
    let start = Instant::now();
    let mut sut = session(paced(10_000), start);
    let mut peer = session(small(2), start);
    peer.send_message(b"hi").unwrap();
    sut.input_at(start, &one(peer.flush_at(start), start))
        .unwrap();
    sut.send_message(b"a").unwrap();
    sut.send_message(b"b").unwrap();

    let mixed = one(sut.update_at(start), start);
    peer.input_at(start, &mixed).unwrap();

    expect_message(&mut peer, b"a");
    expect_empty(&mut peer);
    check!(peer.stats().in_flight.segments == 0);
    // Two 24-byte headers and one payload byte.
    let due = start + Duration::from_micros(4_900);
    check!(sut.next_update_at(start) == due);
    let during = start + ms(1);
    let mut query = Segment::window(128, 0);
    query.command = WINDOW_ASK;
    sut.input_at(during, &query.encode()).unwrap();
    sut.input_at(during, &Segment::push(1, b"x").encode())
        .unwrap();
    let control = one(sut.flush_at(during), during);
    let (ack, rest) = decode(&control).unwrap();
    let (report, tail) = decode(rest).unwrap();
    check!(ack.header.command == Command::Ack);
    check!(report.header.command == Command::WindowReport);
    check!(tail.is_empty());
    check!(sut.next_update_at(during) == due);
    peer.input_at(due, &one(sut.update_at(due), due)).unwrap();
    expect_message(&mut peer, b"b");
}

#[test]
fn an_empty_message_still_pays_for_its_header_when_a_tick_falls_inside_the_pause() {
    let start = Instant::now();
    let mut sut = session(paced(1_000), start);
    sut.send_message(&[]).unwrap();
    sut.send_message(&[1; MSS]).unwrap();

    one(sut.flush_at(start), start);

    check!(sut.next_update_at(start) == start + TICK);
    check!(sut.update_at(start + TICK).datagram().is_none());
    let due = start + ms(24);
    check!(sut.next_update_at(start + TICK) == due);
    let next = drain(sut.update_at(due), due);
    check!(numbers(&next, PUSH) == [1]);
    check!(sut.next_update_at(due) == start + 2 * TICK);
}

#[rstest]
#[case::disabled(small(32), &[1, 2])]
#[case::faster(paced(12_500), &[1])]
#[case::unchanged(paced(10_000), &[])]
fn only_a_change_of_rate_releases_the_paused_queue(
    #[case] settings: Settings,
    #[case] expected: &[u32],
) {
    let start = Instant::now();
    let mut sut = stream(paced(10_000), start);
    sut.write(&[1; 3 * MSS]).unwrap();
    one(sut.update_at(start), start);

    sut.set_settings(settings, start).unwrap();

    let packets = drain(sut.flush_at(start), start);
    assert!(numbers(&packets, PUSH) == expected);
}

#[test]
fn a_rejected_rate_and_capacity_change_preserves_the_original_pause() {
    let now = Instant::now();
    let mut sut = stream(paced(10_000), now);
    sut.write(&[1; 2 * MSS]).unwrap();
    one(sut.update_at(now), now);

    let result = sut.set_settings(small(1), now);

    assert!(let Err(ConfigError::Busy) = result);
    check!(sut.next_update_at(now) == now + ms(5));
    check!(sut.flush_at(now).datagram().is_none());
}

#[test]
fn a_window_that_closes_during_the_pause_cancels_the_early_wakeup() {
    let start = Instant::now();
    let mut sut = stream(paced(10_000), start);
    sut.write(&[1; 2 * MSS]).unwrap();
    one(sut.update_at(start), start);
    let due = start + ms(5);
    assert!(sut.next_update_at(start) == due);

    sut.input_at(start, &Segment::window(0, 0).encode())
        .unwrap();

    check!(sut.next_update_at(start) == start + TICK);
    check!(sut.flush_at(due).datagram().is_none());
    check!(sut.stats().queued.segments == 1);
}

#[test]
fn the_window_query_can_pass_a_retry_waiting_for_its_budget() {
    let start = Instant::now();
    let mut sut = stream(paced(1), start);
    sut.write(&[1; MSS]).unwrap();
    one(sut.update_at(start), start);
    sut.input_at(start, &Segment::window(0, 0).encode())
        .unwrap();
    assert!(sut.flush_at(start).datagram().is_none());
    let probe = start + ms(7_000);

    let packets = drain(sut.update_at(probe), probe);

    check!(numbers(&packets, WINDOW_ASK) == [0]);
    check!(sut.stats().timeout_retransmissions == 0);
    sut.input_at(probe, &Segment::window(128, 0).encode())
        .unwrap();
    let due = start + ms(50_000);
    check!(numbers(&drain(sut.flush_at(due), due), PUSH) == [0]);
}

#[test]
fn opening_the_congestion_window_does_not_cancel_the_pause() {
    let start = Instant::now();
    let settings = Settings {
        congestion_control: CongestionControl::Enabled,
        ..paced(10_000)
    };
    let mut sut = stream(settings, start);
    sut.write(&[1; 2 * MSS]).unwrap();
    one(sut.update_at(start), start);
    assert!(sut.next_update_at(start) == start + TICK);
    let now = start + ms(1);

    sut.input_at(now, &Segment::ack(0, 0).encode()).unwrap();

    check!(sut.flush_at(now).datagram().is_none());
    check!(sut.next_update_at(now) == start + ms(5));
}

#[test]
fn an_ack_during_paced_retransmission_skips_only_the_acknowledged_packet() {
    let start = Instant::now();
    let mut sut = stream(small(4), start);
    sut.write(&[1; 4 * MSS]).unwrap();
    drain(sut.update_at(start), start);
    sut.set_settings(paced(10_000), start).unwrap();
    let timeout = start + ms(200);

    let first = drain(sut.update_at(timeout), timeout);

    assert!(numbers(&first, PUSH) == [0]);
    let due = timeout + ms(5);
    check!(sut.next_update_at(timeout) == due);
    sut.input_at(timeout, &Segment::ack(1, 0).encode()).unwrap();
    let second = drain(sut.update_at(due), due);
    check!(numbers(&second, PUSH) == [2]);
    check!(sut.next_update_at(due) == due + ms(5));
    let mut other = Segment::push(0, b"x");
    other.conversation_id = 8;
    let input = [Segment::ack(3, 0).encode(), other.encode()].concat();
    let result = sut.input_at(due, &input);
    assert!(let Err(InputError::ConversationMismatch { .. }) = result);
    check!(sut.next_update_at(due) == timeout + TICK);
    check!(sut.stats().timeout_retransmissions == 2);
}

#[test]
fn disabling_fast_resend_cancels_its_wakeup_without_erasing_the_pause() {
    let start = Instant::now();
    let settings = Settings {
        fast_resend: FastResend::After {
            threshold: NonZeroU32::MIN,
            policy: AckPolicy::BySequence,
        },
        ..paced(10_000)
    };
    let mut sut = stream(settings, start);
    sut.write(&[1; 2 * MSS]).unwrap();
    one(sut.flush_at(start), start);
    let next = start + ms(5);
    one(sut.update_at(next), next);
    sut.input_at(next, &Segment::ack(1, 5).encode()).unwrap();
    assert!(sut.flush_at(next).datagram().is_none());
    assert!(sut.next_update_at(next) == next + ms(5));

    sut.set_settings(paced(10_000), next).unwrap();

    check!(sut.next_update_at(next) == start + TICK);
    sut.write(b"new").unwrap();
    check!(sut.flush_at(next).datagram().is_none());
    let due = next + ms(5);
    check!(numbers(&drain(sut.update_at(due), due), PUSH) == [2]);
}

fn paced_burst() -> impl Strategy<Value = (u32, usize, u32)> {
    const BURSTS_PER_SECOND: u32 = 250;
    (1..=16u32, 50..=1_500u32).prop_flat_map(|(packets, mtu)| {
        // A 4 ms budget covers all but at most half of the last packet.
        // Even a single packet finishes before the next 20 ms tick.
        let packet_rate = mtu * BURSTS_PER_SECOND;
        let full_rate = packets * packet_rate;
        let rates = full_rate - packet_rate / 2..=full_rate;
        (Just(packets), Just(usize::try_from(mtu).unwrap()), rates)
    })
}

proptest! {
    #[test]
    fn splitting_a_write_cannot_change_a_burst_of_full_packets(
        (packets, mtu, rate) in paced_burst(),
        split in 1..=1_500usize,
    ) {
        let start = Instant::now();
        let settings = Settings { mtu, ..paced(rate) };
        let mut sut = stream(settings, start);
        let mut whole = stream(settings, start);
        let data = payload((usize::try_from(packets).unwrap() + 1) * sut.mss());
        whole.write(&data).unwrap();
        for part in data.chunks(split) {
            sut.write(part).unwrap();
        }

        let burst = drain(sut.update_at(start), start);

        let expected = (0..packets).collect::<Vec<_>>();
        prop_assert_eq!(numbers(&burst, PUSH), expected);
        prop_assert_eq!(burst, drain(whole.update_at(start), start));
        prop_assert!(sut.flush_at(start).datagram().is_none());
        let next = sut.next_update_at(start);
        prop_assert_eq!(next, whole.next_update_at(start));
        prop_assert!((ms(4)..=ms(8)).contains(&next.duration_since(start)));
        let tail = drain(sut.update_at(next), next);
        prop_assert_eq!(numbers(&tail, PUSH), [packets]);
    }
}
