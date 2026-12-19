use assert2::{assert, check};
use proptest::collection::vec;
use proptest::prelude::{any, prop_assert, proptest};
use rstest::rstest;
use sparq::{get_conv, get_sn, set_conv, ConversationId, Error, Kcp, SequenceNumber};

use crate::support::expect::{expect_empty, expect_message};
use crate::support::outbox::Outbox;
use crate::support::segment::{number, Segment, ACK, PUSH, WINDOW_ASK, WINDOW_TELL};
use crate::support::sessions::{low_latency, session, widen_windows};

#[track_caller]
fn reject_then_receive(datagram: &[u8]) -> sparq::Error {
    let (mut sut, out) = session();
    sut.set_settings(low_latency());
    sut.update(0).unwrap();
    let error = sut.input(datagram).unwrap_err();
    sut.update(20).unwrap();
    assert!(out.take().is_empty());
    expect_empty(&mut sut);

    sut.input(&Segment::push(0, b"good").encode()).unwrap();
    expect_message(&mut sut, b"good");
    expect_empty(&mut sut);
    error
}

#[test]
fn a_foreign_conversation_is_rejected_without_disrupting_delivery() {
    let mut foreign = Segment::push(0, b"bad");
    foreign.conversation_id = 8;

    let error = reject_then_receive(&foreign.encode());

    assert!(let Error::ConversationMismatch { expected, found } = error);
    check!(expected == ConversationId::new(7));
    check!(found == ConversationId::new(8));
}

#[test]
fn an_unknown_command_is_rejected_without_disrupting_delivery() {
    let mut unknown = Segment::push(0, b"bad");
    unknown.command = 0;

    let error = reject_then_receive(&unknown.encode());

    assert!(let Error::UnknownCommand(0) = error);
}

#[test]
fn a_short_header_is_rejected_without_disrupting_delivery() {
    let error = reject_then_receive(&[0; 23]);

    assert!(let Error::TruncatedHeader { len: 23 } = error);
}

#[test]
fn missing_payload_is_reported_without_disrupting_delivery() {
    let mut short = Segment::push(0, b"bad").encode();
    short.pop();

    let error = reject_then_receive(&short);

    assert!(let Error::TruncatedPayload { declared: 3, available: 2 } = error);
}

#[rstest]
#[case::one_byte(1)]
#[case::one_byte_short(23)]
fn a_partial_next_header_does_not_count_toward_consumed_bytes(#[case] tail: usize) {
    let (mut sut, _) = session();
    let first = Segment::push(0, b"good").encode();
    let datagram = [first.as_slice(), &[0; 23][..tail]].concat();

    let consumed = sut.input(&datagram).unwrap();

    check!(consumed == first.len());
    expect_message(&mut sut, b"good");
}

#[test]
fn a_truncated_second_payload_leaves_the_first_message_available() {
    let (mut sut, _) = session();
    let mut datagram = [
        Segment::push(0, b"good").encode(),
        Segment::push(1, b"x").encode(),
    ]
    .concat();
    datagram.pop();

    let result = sut.input(&datagram);

    assert!(let Err(Error::TruncatedPayload { declared: 1, available: 0 }) = result);
    expect_message(&mut sut, b"good");
    expect_empty(&mut sut);
}

fn malformed_foreign_segment() -> Vec<u8> {
    let mut segment = Segment::push(0, b"bad");
    segment.conversation_id = 8;
    segment.command = 0;
    let mut bytes = segment.encode();
    bytes.pop();
    bytes
}

#[test]
fn a_foreign_conversation_takes_precedence_over_bad_length_and_command() {
    let error = reject_then_receive(&malformed_foreign_segment());

    assert!(let Error::ConversationMismatch { expected, found } = error);
    check!(expected == ConversationId::new(7));
    check!(found == ConversationId::new(8));
}

#[test]
fn conversation_zero_rejects_a_foreign_first_segment() {
    let mut sut = Kcp::<Outbox>::default();

    let result = sut.input(&Segment::window(1024, 0).encode());

    assert!(let Err(Error::ConversationMismatch { expected, found }) = result);
    check!(expected == ConversationId::new(0));
    check!(found == ConversationId::new(7));
    check!(sut.conversation_id() == ConversationId::new(0));
}

#[test]
fn a_foreign_second_segment_preserves_the_conversation_and_first_message() {
    let (mut sut, _) = session();
    let mut foreign = Segment::push(1, b"bad");
    foreign.conversation_id = u32::MAX;
    let datagram = [Segment::push(0, b"good").encode(), foreign.encode()].concat();

    let result = sut.input(&datagram);

    assert!(let Err(Error::ConversationMismatch { expected, found }) = result);
    check!(expected == ConversationId::new(7));
    check!(found == ConversationId::new(u32::MAX));
    check!(sut.conversation_id() == ConversationId::new(7));
    expect_message(&mut sut, b"good");
    expect_empty(&mut sut);
}

#[test]
fn changing_the_conversation_preserves_the_rest_of_the_segment() {
    let mut segment = Segment::push(0x1234_5678, b"data");
    let mut datagram = segment.encode();
    segment.conversation_id = 0x89ab_cdef;
    let id = ConversationId::new(segment.conversation_id);

    set_conv(&mut datagram, id);

    check!(datagram == segment.encode());
    check!(get_conv(&datagram) == id);
    check!(get_sn(&datagram) == SequenceNumber::from(0x1234_5678));
}

proptest! {
    #[test]
    fn generated_segments_leave_the_session_running(
        start in number(),
        segments in vec(Segment::any_from_peer(), 1..=8),
    ) {
        let mut sut = Kcp::new_stream(ConversationId::new(7), Outbox::default());
        widen_windows(&mut sut);
        sut.set_settings(low_latency());
        sut.send(&[0x33; 4000]).unwrap();
        sut.update(start).unwrap();
        let mut now = start;
        for segment in segments {
            let packet = segment.encode();
            let result = sut.input(&packet);
            match segment.command {
                PUSH | ACK | WINDOW_ASK | WINDOW_TELL => {
                    prop_assert!(matches!(result, Ok(n) if n == packet.len()), "{result:?}");
                }
                other => {
                    prop_assert!(matches!(result, Err(Error::UnknownCommand(code)) if code == other));
                }
            }

            now = now.wrapping_add(20);
            prop_assert!(sut.update(now).is_ok());
            let delay = sut.update_delay(now);
            prop_assert!((1..=20).contains(&delay), "{now} ms: delay {delay}");
            let result = sut.recv(&mut [0; 128]);
            prop_assert!(matches!(
                result,
                Ok(_) | Err(Error::NoMessage | Error::IncompleteMessage)
            ));
        }
    }

    #[test]
    fn arbitrary_datagrams_preserve_the_conversation_and_allow_updates(
        id in number(),
        start in number(),
        datagram in vec(any::<u8>(), 0..=256),
    ) {
        let id = ConversationId::new(id);
        let mut sut = Kcp::new(id, Outbox::default());
        sut.set_settings(low_latency());
        sut.update(start).unwrap();

        let _ = sut.input(&datagram);

        prop_assert!(sut.conversation_id() == id);
        let now = start.wrapping_add(20);
        prop_assert!(sut.update(now).is_ok());
        let delay = sut.update_delay(now);
        prop_assert!((1..=20).contains(&delay), "{now} ms: delay {delay}");
    }
}
