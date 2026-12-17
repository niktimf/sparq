use assert2::assert;
use proptest::collection::vec;
use proptest::prelude::{any, prop_assert, proptest};
use sparq::{Error, Kcp};

use crate::support::segment::{
    number, reject_then_receive, Segment, ACK, PUSH, WINDOW_ASK, WINDOW_TELL,
};
use crate::support::Outbox;

#[test]
fn a_foreign_conversation_is_rejected_without_disrupting_delivery() {
    let mut foreign = Segment::push(0, b"bad");
    foreign.conv = 8;

    let error = reject_then_receive(&foreign.encode());

    assert!(let Error::ConvInconsistent(7, 8) = error);
}

#[test]
fn an_unknown_command_is_rejected_without_disrupting_delivery() {
    let mut unknown = Segment::push(0, b"bad");
    unknown.cmd = 0;

    let error = reject_then_receive(&unknown.encode());

    assert!(let Error::UnsupportedCmd(0) = error);
}

#[test]
fn a_short_header_is_rejected_without_disrupting_delivery() {
    let error = reject_then_receive(&[0; 23]);

    assert!(let Error::InvalidSegmentSize(23) = error);
}

#[test]
fn missing_payload_is_reported_without_disrupting_delivery() {
    let mut short = Segment::push(0, b"bad").encode();
    short.pop();

    let error = reject_then_receive(&short);

    assert!(let Error::InvalidSegmentDataSize(3, 2) = error);
}

proptest! {
    #[test]
    fn generated_segments_leave_the_session_running(
        start in number(),
        segments in vec(Segment::any_from_peer(), 1..=8),
    ) {
        let mut sut = Kcp::new_stream(7, Outbox::default());
        sut.set_wndsize(1024, 1024);
        sut.set_nodelay(true, 20, 0, true);
        sut.send(&[0x33; 4000]).unwrap();
        sut.update(start).unwrap();
        let mut now = start;
        for segment in segments {
            let packet = segment.encode();
            let result = sut.input(&packet);
            match segment.cmd {
                PUSH | ACK | WINDOW_ASK | WINDOW_TELL => {
                    prop_assert!(matches!(result, Ok(n) if n == packet.len()), "{result:?}");
                }
                other => {
                    prop_assert!(matches!(result, Err(Error::UnsupportedCmd(cmd)) if cmd == other));
                }
            }

            now = now.wrapping_add(20);
            prop_assert!(sut.update(now).is_ok());
            let delay = sut.check(now);
            prop_assert!((1..=20).contains(&delay), "{now} ms: delay {delay}");
            let result = sut.recv(&mut [0; 128]);
            prop_assert!(matches!(
                result,
                Ok(_) | Err(Error::RecvQueueEmpty | Error::ExpectingFragment)
            ));
        }
    }

    #[test]
    fn arbitrary_datagrams_do_not_stop_updates(
        start in number(),
        datagram in vec(any::<u8>(), 0..=256),
    ) {
        let mut sut = Kcp::new(7, Outbox::default());
        sut.set_nodelay(true, 20, 0, true);
        sut.update(start).unwrap();

        let _ = sut.input(&datagram);

        let now = start.wrapping_add(20);
        prop_assert!(sut.update(now).is_ok());
        let delay = sut.check(now);
        prop_assert!((1..=20).contains(&delay), "{now} ms: delay {delay}");
    }
}
