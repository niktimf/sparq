use assert2::{assert, check};
use proptest::collection::vec;
use proptest::prelude::{any, prop_assert, proptest};
use rstest::rstest;
use sparq::wire::{conversation_id, sequence_number, set_conversation_id, DecodeError};
use sparq::{ConversationId, InputError, MessageSession, SequenceNumber};
use std::time::Instant;

use crate::support::expect::{expect_empty, expect_message};

use crate::support::segment::{number, Segment, ACK, PUSH, WINDOW_ASK, WINDOW_TELL};
use crate::support::sessions::{drain, low_latency, ms, session, stream, wide};

#[track_caller]
fn reject_then_receive(datagram: &[u8]) -> InputError {
    let now = Instant::now();
    let mut sut = session(low_latency(), now);
    let error = sut.input_at(now, datagram).unwrap_err();
    assert!(sut.update_at(now).datagram().is_none());
    expect_empty(&mut sut);

    sut.input_at(now, &Segment::push(0, b"good").encode())
        .unwrap();
    expect_message(&mut sut, b"good");
    expect_empty(&mut sut);
    error
}

#[test]
fn a_foreign_conversation_is_rejected_without_disrupting_delivery() {
    let mut foreign = Segment::push(0, b"bad");
    foreign.conversation_id = 8;

    let error = reject_then_receive(&foreign.encode());

    assert!(let InputError::ConversationMismatch { expected, found } = error);
    check!(expected == ConversationId::new(7));
    check!(found == ConversationId::new(8));
    check!(error.to_string() == "conversation ID mismatch: expected 7, found 8");
}

#[test]
fn an_unknown_command_is_rejected_without_disrupting_delivery() {
    let mut unknown = Segment::push(0, b"bad");
    unknown.command = 0;

    let error = reject_then_receive(&unknown.encode());

    assert!(let InputError::Decode(DecodeError::UnknownCommand(0)) = error);
}

#[test]
fn a_short_header_is_rejected_without_disrupting_delivery() {
    let error = reject_then_receive(&[0; 23]);

    assert!(let InputError::Decode(DecodeError::TruncatedHeader { len: 23 }) = error);
}

#[test]
fn missing_payload_is_reported_without_disrupting_delivery() {
    let mut short = Segment::push(0, b"bad").encode();
    short.pop();

    let error = reject_then_receive(&short);

    assert!(let InputError::Decode(DecodeError::TruncatedPayload { declared: 3, available: 2 }) = error);
}

#[rstest]
#[case::one_byte(1)]
#[case::one_byte_short(23)]
fn a_partial_next_header_does_not_count_toward_consumed_bytes(#[case] tail: usize) {
    let now = Instant::now();
    let mut sut = session(low_latency(), now);
    let first = Segment::push(0, b"good").encode();
    let datagram = [first.as_slice(), &[0; 23][..tail]].concat();

    let consumed = sut.input_at(now, &datagram).unwrap();

    check!(consumed == first.len());
    expect_message(&mut sut, b"good");
}

#[test]
fn a_truncated_second_payload_leaves_the_first_message_available() {
    let now = Instant::now();
    let mut sut = session(low_latency(), now);
    let mut datagram = [
        Segment::push(0, b"good").encode(),
        Segment::push(1, b"x").encode(),
    ]
    .concat();
    datagram.pop();

    let result = sut.input_at(now, &datagram);

    assert!(let Err(InputError::Decode(DecodeError::TruncatedPayload { declared: 1, available: 0 })) = result);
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

    assert!(let InputError::ConversationMismatch { expected, found } = error);
    check!(expected == ConversationId::new(7));
    check!(found == ConversationId::new(8));
}

#[test]
fn conversation_zero_rejects_a_foreign_first_segment() {
    let now = Instant::now();
    let mut sut = MessageSession::new(ConversationId::new(0), low_latency(), now).unwrap();

    let result = sut.input_at(now, &Segment::window(1024, 0).encode());

    assert!(let Err(InputError::ConversationMismatch { expected, found }) = result);
    check!(expected == ConversationId::new(0));
    check!(found == ConversationId::new(7));
    check!(sut.conversation_id() == ConversationId::new(0));
}

#[test]
fn a_foreign_second_segment_preserves_the_conversation_and_first_message() {
    let now = Instant::now();
    let mut sut = session(low_latency(), now);
    let mut foreign = Segment::push(1, b"bad");
    foreign.conversation_id = u32::MAX;
    let datagram = [Segment::push(0, b"good").encode(), foreign.encode()].concat();

    let result = sut.input_at(now, &datagram);

    assert!(let Err(InputError::ConversationMismatch { expected, found }) = result);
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

    set_conversation_id(&mut datagram, id).unwrap();

    check!(datagram == segment.encode());
    check!(conversation_id(&datagram).unwrap() == id);
    check!(sequence_number(&datagram).unwrap() == SequenceNumber::from(0x1234_5678));
}

#[rstest]
#[case::below(1375)]
#[case::at(1376)]
fn incoming_data_can_exceed_the_local_mtu(#[case] len: usize) {
    let now = Instant::now();
    let mut sut = stream(wide(1152), now);
    let packet = Segment::push(0, &vec![7; len]).encode();

    let result = sut.input_at(now, &packet);

    check!(result == Ok(packet.len()));
    check!(sut.readable_bytes() == len);
}

#[test]
fn the_first_byte_over_the_incoming_limit_rejects_even_a_valid_prefix() {
    let now = Instant::now();
    let mut sut = stream(wide(1152), now);
    let packet = [Segment::push(0, b"good").encode(), vec![0; 1373]].concat();
    let before = sut.stats();

    let result = sut.input_at(now, &packet);

    check!(let Err(InputError::DatagramTooLarge{len:1401,limit:1400}) = result);
    check!(sut.stats() == before);
}

proptest! {
    #[test]
    fn generated_segments_leave_the_session_running(
        start in number(),
        segments in vec(Segment::any_from_peer(), 1..=8),
    ) {
        let origin = Instant::now();
        let mut now = origin + ms(start.into());
        let mut sut = stream(wide(1400), origin);
        sut.write(&[0x33; 4000]).unwrap();
        drain(sut.update_at(now), now);
        for segment in segments {
            let packet = segment.encode();
            let result = sut.input_at(now, &packet);
            match segment.command {
                PUSH if segment.data.is_empty() || segment.fragments_remaining != 0 => {
                    prop_assert!(matches!(result, Err(InputError::InvalidFragment)));
                }
                PUSH | ACK | WINDOW_ASK | WINDOW_TELL => {
                    prop_assert!(matches!(result, Ok(n) if n == packet.len()), "{result:?}");
                }
                other => {
                    prop_assert!(matches!(result, Err(InputError::Decode(DecodeError::UnknownCommand(code))) if code == other));
                }
            }

            now += ms(20);
            drain(sut.update_at(now), now);
            let due = sut.next_update_at(now);
            prop_assert!(now < due && due <= now + ms(20));
            let _ = sut.read(&mut [0; 128]);
        }
    }

    #[test]
    fn arbitrary_datagrams_preserve_the_conversation_and_allow_updates(
        id in number(),
        start in number(),
        datagram in vec(any::<u8>(), 0..=1500),
    ) {
        let id = ConversationId::new(id);
        let origin = Instant::now();
        let mut sut = MessageSession::new(id, low_latency(), origin).unwrap();
        let now = origin + ms(start.into());
        drain(sut.update_at(now), now);

        let _ = sut.input_at(now, &datagram);

        prop_assert!(sut.conversation_id() == id);
        let next = now + ms(20);
        drain(sut.update_at(next), next);
        let due = sut.next_update_at(next);
        prop_assert!(next < due && due <= next + ms(20));
    }
}
