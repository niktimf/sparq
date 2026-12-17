use std::io::ErrorKind;

use assert2::{assert, check};
use rstest::rstest;
use sparq::{Error, Kcp, KCP_OVERHEAD};

use crate::support::segment::{numbers, PUSH};
use crate::support::session;
use crate::support::timers::stream;

#[rstest]
#[case::empty(0)]
#[case::header_only(KCP_OVERHEAD)]
#[case::below_minimum(49)]
fn a_rejected_mtu_leaves_the_previous_limits_in_force(#[case] mtu: usize) {
    let (mut sut, _) = session();
    sut.set_mtu(256).unwrap();

    let result = sut.set_mtu(mtu);

    assert!(let Err(Error::InvalidMtu(rejected)) = result);
    check!(rejected == mtu);
    check!(sut.mtu() == 256);
    check!(sut.mss() == 232);
}

#[rstest]
#[case::minimum(50, 26)]
#[case::above_minimum(51, 27)]
fn a_small_mtu_splits_off_the_first_byte_beyond_the_limit(#[case] mtu: usize, #[case] mss: usize) {
    let (mut sut, out) = session();
    sut.set_nodelay(true, 20, 0, true);
    sut.set_mtu(mtu).unwrap();
    sut.send(&vec![1; mss + 1]).unwrap();

    sut.update(0).unwrap();

    let packets = out.take();
    assert!(let [first, second] = packets.as_slice());
    check!(first.len() == mtu);
    check!(&second[KCP_OVERHEAD..] == [1]);
}

#[test]
fn queued_data_survives_a_flush_before_the_first_update() {
    let (mut sut, out) = stream(true);
    sut.send(b"A").unwrap();

    assert!(let Err(Error::NeedUpdate) = sut.flush());
    assert!(out.is_empty());
    sut.update(0).unwrap();

    assert!(numbers(&out, PUSH) == [0]);
}

#[test]
fn a_writer_full_after_the_header_reports_a_short_write() {
    let mut header = [0; KCP_OVERHEAD];
    let mut sut = Kcp::new(7, header.as_mut_slice());
    sut.set_nodelay(true, 20, 0, true);
    sut.send(b"A").unwrap();

    let result = sut.update(0);

    assert!(let Err(Error::IoError(error)) = result);
    check!(error.kind() == ErrorKind::WriteZero);
    check!(header[4] == PUSH);
}

#[test]
fn the_link_is_dead_when_the_segment_reaches_its_transmission_limit() {
    let (mut sut, out) = stream(true);
    sut.set_maximum_resend_times(2);
    sut.send(b"A").unwrap();
    sut.update(0).unwrap();
    assert!(numbers(&out, PUSH) == [0]);
    assert!(!sut.is_dead_link());

    sut.update(200).unwrap();

    check!(numbers(&out, PUSH) == [0]);
    check!(sut.is_dead_link());
}

#[cfg(feature = "tokio")]
mod asynchronous {
    use std::future::Future;
    use std::io::ErrorKind;
    use std::pin::pin;
    use std::task::{Context, Poll, Waker};

    use assert2::assert;
    use rstest::rstest;
    use sparq::{get_sn, Error, Kcp, KCP_OVERHEAD};
    use tokio::io::{duplex, AsyncReadExt};

    use crate::support::delivery::{expect_message, one_packet};
    use crate::support::segment::PUSH;
    use crate::support::session;
    use crate::support::timers::stream;
    use crate::support::writer::ready;

    #[test]
    fn a_closed_output_reports_the_original_write_error() {
        let (writer, reader) = duplex(256);
        drop(reader);
        let mut sut = Kcp::new(7, writer);
        sut.set_nodelay(true, 20, 0, true);
        sut.send(b"A").unwrap();

        let result = ready(sut.async_update(0));

        assert!(let Err(Error::IoError(error)) = result);
        assert!(error.kind() == ErrorKind::BrokenPipe);
    }

    #[test]
    fn a_blocked_write_resumes_after_the_header_without_repeating_it() {
        let (writer, mut reader) = duplex(KCP_OVERHEAD);
        let mut sut = Kcp::new(7, writer);
        sut.set_nodelay(true, 20, 0, true);
        sut.send(b"ping").unwrap();
        let mut packet = vec![0; KCP_OVERHEAD];
        let mut cx = Context::from_waker(Waker::noop());

        {
            let mut update = pin!(sut.async_update(0));
            assert!(let Poll::Pending = update.as_mut().poll(&mut cx));
            ready(reader.read_exact(&mut packet)).unwrap();
            assert!(let Poll::Ready(Ok(())) = update.poll(&mut cx));
        }
        drop(sut);
        ready(reader.read_to_end(&mut packet)).unwrap();

        assert!(&packet[KCP_OVERHEAD..] == b"ping");
        let (mut bob, _) = session();
        bob.input(&packet).unwrap();
        expect_message(&mut bob, b"ping");
    }

    #[rstest]
    #[case::normal(false)]
    #[case::nodelay(true)]
    fn a_twenty_second_ack_delay_keeps_retries_one_minute_apart(#[case] nodelay: bool) {
        let (mut alice, to_bob) = stream(nodelay);
        let (mut bob, to_alice) = stream(nodelay);
        alice.send(b"A").unwrap();
        ready(alice.async_update(0)).unwrap();
        bob.input(&one_packet(&to_bob)).unwrap();
        ready(bob.async_update(0)).unwrap();
        let ack = one_packet(&to_alice);
        for now in (20..=20_000).step_by(20) {
            ready(alice.async_update(now)).unwrap();
        }
        drop(to_bob.take());
        alice.input(&ack).unwrap();
        assert!(alice.wait_snd() == 0);
        alice.send(b"B").unwrap();

        let sent: Vec<_> = (20_020..=150_000)
            .step_by(20)
            .flat_map(|now| {
                ready(alice.async_update(now)).unwrap();
                to_bob.take().into_iter().map(move |packet| {
                    (
                        now,
                        packet[4],
                        get_sn(&packet),
                        packet[KCP_OVERHEAD..].to_vec(),
                    )
                })
            })
            .collect();

        let push = |now| (now, PUSH, 1, b"B".to_vec());
        assert!(sent == [push(20_020), push(80_020), push(140_020)]);
    }
}
