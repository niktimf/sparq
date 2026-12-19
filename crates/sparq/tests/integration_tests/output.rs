use std::io::{self, ErrorKind, Write};
use std::num::NonZeroU32;

use assert2::{assert, check};
use rstest::rstest;
use sparq::{get_sn, ConversationId, Error, Kcp, Latency, KCP_OVERHEAD};

use crate::support::expect::{expect_empty, expect_message, one_packet};
use crate::support::outbox::Outbox;
use crate::support::payload::payload;
use crate::support::segment::{numbers, Segment, PUSH};
use crate::support::sessions::{low_latency, session, stream};

#[test]
fn the_default_session_queues_separate_messages_on_conversation_zero() {
    let mut sut = Kcp::<Outbox>::default();

    sut.send(b"A").unwrap();
    sut.send(b"B").unwrap();

    check!(sut.conversation_id() == ConversationId::new(0));
    check!(!sut.is_stream());
    check!(sut.pending_segments() == 2);
    check!(sut.mtu() == 1400);
    check!(sut.send_window() == 32);
    check!(sut.receive_window() == 128);
}

#[rstest]
#[case::empty(0)]
#[case::header_only(KCP_OVERHEAD)]
#[case::below_minimum(49)]
fn a_too_small_mtu_leaves_the_previous_limits_in_force(#[case] mtu: usize) {
    let (mut sut, _) = session();
    sut.set_mtu(256).unwrap();

    let result = sut.set_mtu(mtu);

    assert!(let Err(Error::MtuTooSmall { mtu: rejected, min: 50 }) = result);
    check!(rejected == mtu);
    check!(sut.mtu() == 256);
    check!(sut.mss() == 232);
}

#[rstest]
#[cfg_attr(target_pointer_width = "64", case::mss_exceeds_u32(KCP_OVERHEAD + (1usize << 32)))]
#[cfg_attr(target_pointer_width = "32", case::buffer_exceeds_isize(1usize << 30))]
#[case::unrepresentable_buffer(usize::MAX)]
fn a_too_large_mtu_leaves_the_previous_limits_in_force(#[case] mtu: usize) {
    let (mut sut, _) = session();
    sut.set_mtu(256).unwrap();

    let result = sut.set_mtu(mtu);

    assert!(let Err(Error::MtuTooLarge { mtu: rejected }) = result);
    check!(rejected == mtu);
    check!(sut.mtu() == 256);
    check!(sut.mss() == 232);
}

#[rstest]
#[case::minimum(50, 26)]
#[case::above_minimum(51, 27)]
fn a_small_mtu_splits_off_the_first_byte_beyond_the_limit(#[case] mtu: usize, #[case] mss: usize) {
    let (mut sut, out) = session();
    sut.set_settings(low_latency());
    sut.set_mtu(mtu).unwrap();
    sut.send(&vec![1; mss + 1]).unwrap();

    sut.update(0).unwrap();

    let packets = out.take();
    assert!(let [first, second] = packets.as_slice());
    check!(first.len() == mtu);
    check!(&second[KCP_OVERHEAD..] == [1]);
}

#[test]
fn shrinking_the_mtu_keeps_an_oversized_queued_segment_intact() {
    let (mut sut, out) = stream(Latency::Low);
    let data = payload(27);
    sut.send(&data).unwrap();

    sut.set_mtu(50).unwrap();
    sut.send(b"B").unwrap();
    sut.update(0).unwrap();

    let first = Segment::push(0, &data).encode();
    let second = Segment::push(1, b"B").encode();
    assert!(out.take() == [first, second]);
}

fn two_batches_of_acks() -> (Kcp<Outbox>, Outbox) {
    let (mut sut, out) = stream(Latency::Low);
    sut.set_mtu(3 * KCP_OVERHEAD).unwrap();
    sut.update(0).unwrap();
    receive_six_pushes_after_a_gap(&mut sut);
    (sut, out)
}

fn receive_six_pushes_after_a_gap<O>(sut: &mut Kcp<O>) {
    // Пропуск сегмента 0 сохраняет окно и номер следующего ожидаемого
    // сегмента.
    for sequence_number in 1..=6 {
        sut.input(&Segment::push(sequence_number, b"A").encode())
            .unwrap();
    }
}

fn ack_batch(numbers: [u32; 3]) -> Vec<u8> {
    numbers
        .map(|sequence_number| Segment::ack(sequence_number, 0).encode())
        .concat()
}

#[test]
fn the_last_full_ack_batch_survives_an_early_update_until_a_full_flush() {
    let (mut sut, out) = two_batches_of_acks();

    sut.flush_ack().unwrap();
    assert!(out.take() == [ack_batch([1, 2, 3])]);
    sut.update(19).unwrap();
    assert!(out.is_empty());
    sut.flush().unwrap();

    assert!(out.take() == [ack_batch([4, 5, 6])]);
}

#[test]
fn queued_data_survives_a_flush_before_the_first_update() {
    let (mut sut, out) = stream(Latency::Low);
    sut.send(b"A").unwrap();

    assert!(let Err(Error::NeedUpdate) = sut.flush());
    assert!(out.is_empty());
    sut.update(0).unwrap();

    assert!(numbers(&out, PUSH) == [0]);
}

#[test]
fn a_writer_full_after_the_header_reports_a_short_write() {
    let mut header = [0; KCP_OVERHEAD];
    let mut sut = Kcp::new(ConversationId::new(7), header.as_mut_slice());
    sut.set_settings(low_latency());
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
        ConversationId::new(7),
        FailFirstWrite {
            failed: false,
            output: packets.clone(),
        },
    );
    let (mut bob, acks) = session();
    alice.set_settings(low_latency());
    let message = payload(3 * alice.mss());
    alice.send(&message).unwrap();

    assert!(let Err(Error::IoError(error)) = alice.update(0));
    assert!(error.kind() == ErrorKind::WouldBlock);
    assert!(packets.is_empty());
    alice.flush().unwrap();

    // У сегмента 1 таймер уже запущен к моменту отказа записи сегмента 0.
    let immediate = packets.take();
    assert!(let [first, third] = immediate.as_slice());
    assert!([get_sn(first).get(), get_sn(third).get()] == [0, 2]);
    for packet in immediate {
        bob.input(&packet).unwrap();
    }
    bob.update(0).unwrap();
    for ack in acks.take() {
        alice.input(&ack).unwrap();
    }
    assert!(alice.pending_segments() == 1);

    alice.update(200).unwrap();
    let retry = one_packet(&packets);
    assert!(get_sn(&retry).get() == 1);
    bob.input(&retry).unwrap();
    expect_message(&mut bob, &message);
    expect_empty(&mut bob);
}

#[test]
fn the_link_is_dead_when_the_segment_reaches_its_transmission_limit() {
    let (mut sut, out) = stream(Latency::Low);
    sut.set_max_transmissions(NonZeroU32::new(2).unwrap());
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
    use sparq::{get_sn, AsyncOutput, ConversationId, Error, Kcp, Latency, KCP_OVERHEAD};
    use tokio::io::{duplex, AsyncReadExt};

    use super::{ack_batch, receive_six_pushes_after_a_gap};
    use crate::support::expect::{expect_message, one_packet};
    use crate::support::outbox::Outbox;
    use crate::support::segment::{Segment, PUSH};
    use crate::support::sessions::{low_latency, session, stream_to, widen_windows};

    #[track_caller]
    fn ready<T>(future: impl Future<Output = T>) -> T {
        let Poll::Ready(result) = pin!(future).poll(&mut Context::from_waker(Waker::noop())) else {
            panic!("unexpected pending operation");
        };
        result
    }

    fn stream(latency: Latency) -> (Kcp<AsyncOutput<Outbox>>, Outbox) {
        let output = Outbox::default();
        (stream_to(AsyncOutput(output.clone()), latency), output)
    }

    fn two_batches_of_acks() -> (Kcp<AsyncOutput<Outbox>>, Outbox) {
        let (mut sut, out) = stream(Latency::Low);
        sut.set_mtu(3 * KCP_OVERHEAD).unwrap();
        ready(sut.update(0)).unwrap();
        receive_six_pushes_after_a_gap(&mut sut);
        (sut, out)
    }

    #[test]
    fn the_last_full_ack_batch_survives_an_early_update_until_a_full_flush() {
        let (mut sut, out) = two_batches_of_acks();

        ready(sut.flush_ack()).unwrap();
        assert!(out.take() == [ack_batch([1, 2, 3])]);
        ready(sut.update(19)).unwrap();
        assert!(out.is_empty());
        ready(sut.flush()).unwrap();

        assert!(out.take() == [ack_batch([4, 5, 6])]);
    }

    #[test]
    fn cancelling_the_second_write_repeats_it_and_leaves_the_third_to_its_timer() {
        // В канал входят первая датаграмма и половина второй.
        let (writer, mut reader) = duplex(75);
        let mut sut = Kcp::new(ConversationId::new(7), AsyncOutput(writer));
        sut.set_settings(low_latency());
        widen_windows(&mut sut);
        sut.set_mtu(50).unwrap();
        for byte in *b"ABC" {
            sut.send(&[byte; 26]).unwrap();
        }
        sut.send(b"D").unwrap();
        let first = Segment::push(0, &[b'A'; 26]).encode();
        let second = Segment::push(1, &[b'B'; 26]).encode();
        let fourth = Segment::push(3, b"D").encode();

        {
            let update = pin!(sut.update(0));
            let mut cx = Context::from_waker(Waker::noop());
            assert!(let Poll::Pending = update.poll(&mut cx));
        }
        let mut bytes = vec![0; 75];
        ready(reader.read_exact(&mut bytes)).unwrap();
        assert!(bytes == [first.as_slice(), &second[..25]].concat());

        ready(sut.flush()).unwrap();
        ready(reader.read_exact(&mut bytes)).unwrap();
        assert!(bytes == [second, fourth].concat());

        for sequence_number in [0, 1, 3] {
            sut.input(&Segment::ack(sequence_number, 0).encode())
                .unwrap();
        }
        ready(sut.update(200)).unwrap();
        drop(sut);
        let mut retry = Vec::new();
        ready(reader.read_to_end(&mut retry)).unwrap();
        assert!(get_sn(&retry).get() == 2);
        assert!(&retry[KCP_OVERHEAD..] == [b'C'; 26]);
    }

    #[test]
    fn a_closed_output_reports_the_original_write_error() {
        let (writer, reader) = duplex(256);
        drop(reader);
        let mut sut = Kcp::new(ConversationId::new(7), AsyncOutput(writer));
        sut.set_settings(low_latency());
        sut.send(b"A").unwrap();

        let result = ready(sut.update(0));

        assert!(let Err(Error::IoError(error)) = result);
        assert!(error.kind() == ErrorKind::BrokenPipe);
    }

    #[test]
    fn a_blocked_write_resumes_after_the_header_without_repeating_it() {
        let (writer, mut reader) = duplex(KCP_OVERHEAD);
        let mut sut = Kcp::new(ConversationId::new(7), AsyncOutput(writer));
        sut.set_settings(low_latency());
        sut.send(b"ping").unwrap();
        let mut packet = vec![0; KCP_OVERHEAD];
        let mut cx = Context::from_waker(Waker::noop());

        {
            let mut update = pin!(sut.update(0));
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
    #[case::normal(Latency::Normal)]
    #[case::low_latency(Latency::Low)]
    fn a_twenty_second_ack_delay_keeps_retries_one_minute_apart(#[case] latency: Latency) {
        let (mut alice, to_bob) = stream(latency);
        let (mut bob, to_alice) = stream(latency);
        alice.send(b"A").unwrap();
        ready(alice.update(0)).unwrap();
        bob.input(&one_packet(&to_bob)).unwrap();
        ready(bob.update(0)).unwrap();
        let ack = one_packet(&to_alice);
        for now in (20..=20_000).step_by(20) {
            ready(alice.update(now)).unwrap();
        }
        drop(to_bob.take());
        alice.input(&ack).unwrap();
        assert!(alice.pending_segments() == 0);
        alice.send(b"B").unwrap();

        let sent: Vec<_> = (20_020..=150_000)
            .step_by(20)
            .flat_map(|now| {
                ready(alice.update(now)).unwrap();
                to_bob.take().into_iter().map(move |packet| {
                    (
                        now,
                        packet[4],
                        get_sn(&packet).get(),
                        packet[KCP_OVERHEAD..].to_vec(),
                    )
                })
            })
            .collect();

        let push = |now| (now, PUSH, 1, b"B".to_vec());
        assert!(sent == [push(20_020), push(80_020), push(140_020)]);
    }
}
