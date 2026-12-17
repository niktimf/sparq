use std::io::{self, ErrorKind, Write};

use assert2::{assert, check};
use rstest::rstest;
use sparq::{get_sn, Error, Kcp, KCP_OVERHEAD};

use crate::support::delivery::{expect_empty, expect_message, one_packet};
use crate::support::fragments::payload;
use crate::support::segment::{numbers, PUSH};
use crate::support::timers::stream;
use crate::support::{session, Outbox};

#[rstest]
#[case::empty(0)]
#[case::header_only(KCP_OVERHEAD)]
#[case::below_minimum(49)]
#[cfg_attr(target_pointer_width = "64", case::mss_exceeds_u32(KCP_OVERHEAD + (1usize << 32)))]
#[cfg_attr(target_pointer_width = "32", case::buffer_exceeds_isize(1usize << 30))]
#[case::unrepresentable_buffer(usize::MAX)]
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

struct FailFirstWrite {
    failed: bool,
    output: Outbox,
}

impl Write for FailFirstWrite {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        if !self.failed {
            self.failed = true;
            return Err(ErrorKind::WouldBlock.into());
        }
        self.output.write(data)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.output.flush()
    }
}

#[test]
fn three_full_segments_reach_the_peer_once_after_the_first_write_fails() {
    let packets = Outbox::default();
    let mut alice = Kcp::new(
        7,
        FailFirstWrite {
            failed: false,
            output: packets.clone(),
        },
    );
    let (mut bob, acks) = session();
    alice.set_nodelay(true, 20, 0, true);
    let message = payload(3 * alice.mss());
    alice.send(&message).unwrap();

    assert!(let Err(Error::IoError(error)) = alice.update(0));
    assert!(error.kind() == ErrorKind::WouldBlock);
    assert!(packets.is_empty());
    alice.flush().unwrap();

    // У сегмента 1 таймер уже запущен к моменту отказа записи сегмента 0.
    let immediate = packets.take();
    assert!(let [first, third] = immediate.as_slice());
    assert!([get_sn(first), get_sn(third)] == [0, 2]);
    for packet in immediate {
        bob.input(&packet).unwrap();
    }
    bob.update(0).unwrap();
    for ack in acks.take() {
        alice.input(&ack).unwrap();
    }
    assert!(alice.wait_snd() == 1);

    alice.update(200).unwrap();
    let retry = one_packet(&packets);
    assert!(get_sn(&retry) == 1);
    bob.input(&retry).unwrap();
    expect_message(&mut bob, &message);
    expect_empty(&mut bob);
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
