use assert2::{assert, check};
use bytes::BytesMut;
use proptest::collection::vec;
use proptest::prelude::{any, prop_assert_eq, prop_oneof, proptest, Just};
use rstest::rstest;
use sparq_wire::{
    conversation_id, decode, sequence_number, set_conversation_id, Command, ConversationId,
    DecodeError, Header, Segment, SequenceNumber, Timestamp,
};

// Заголовок KCP и три байта данных в порядке полей ikcp.c.
const PUSH: &[u8] = &[
    1, 2, 3, 4, 81, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 3, 0, 0, 0, 20, 21, 22,
];

fn push() -> Segment<'static> {
    Segment {
        header: Header {
            conversation_id: ConversationId::new(0x0403_0201),
            command: Command::Data,
            fragments_remaining: 5,
            receive_window: 0x0706,
            timestamp: Timestamp::from_millis(0x0b0a_0908),
            sequence_number: SequenceNumber::from(0x0f0e_0d0c),
            next_expected_sequence_number: SequenceNumber::from(0x1312_1110),
        },
        payload: &[20, 21, 22],
    }
}

#[rstest]
#[case::empty(0, [0; 4])]
#[case::multibyte(0x1716_1514, [20, 21, 22, 23])]
#[case::below_maximum(0xffff_fffe, [254, 255, 255, 255])]
#[case::maximum(0xffff_ffff, [255; 4])]
fn a_standalone_header_ends_with_the_little_endian_payload_length(
    #[case] len: usize,
    #[case] encoded: [u8; 4],
) {
    let sut = push().header;

    let bytes = sut.encode(len).unwrap();

    assert!(bytes[..] == [&PUSH[..20], &encoded].concat());
}

#[cfg(target_pointer_width = "64")]
#[test]
fn the_first_length_beyond_the_wire_limit_is_reported_without_truncation() {
    let sut = push().header;
    let len = 1usize << 32;

    let result = sut.encode(len);

    assert!(result == Err(sparq_wire::EncodeError(len)));
}

#[test]
fn a_push_appends_its_little_endian_header_and_payload_after_existing_bytes() {
    let sut = push();
    let mut datagram = BytesMut::from(&b"prefix"[..]);

    sut.encode(&mut datagram).unwrap();

    check!(datagram[..] == [b"prefix", PUSH].concat());
    check!(sut.encoded_len() == PUSH.len());
}

#[test]
fn the_first_segment_borrows_its_payload_and_leaves_the_next_segment_untouched() {
    let datagram = [PUSH, PUSH].concat();

    let (segment, rest) = decode(&datagram).unwrap();

    check!(segment == push());
    check!(std::ptr::eq(segment.payload, &datagram[24..27]));
    check!(std::ptr::eq(rest, &datagram[27..]));
}

#[rstest]
#[case::push(81, Command::Data)]
#[case::ack(82, Command::Ack)]
#[case::window_ask(83, Command::WindowQuery)]
#[case::window_tell(84, Command::WindowReport)]
fn a_header_without_payload_is_a_complete_segment(#[case] code: u8, #[case] command: Command) {
    let mut header = [0; 24];
    header[4] = code;

    let (segment, rest) = decode(&header).unwrap();

    check!(segment.header.command == command);
    check!(segment.payload.is_empty());
    check!(rest.is_empty());
}

#[rstest]
#[case::empty(0)]
#[case::missing_last_byte(23)]
fn an_incomplete_header_reports_the_input_size(#[case] size: usize) {
    let result = decode(&PUSH[..size]);

    assert!(let Err(DecodeError::TruncatedHeader { len: actual }) = result);
    assert!(actual == size);
}

#[rstest]
#[case::empty(0)]
#[case::id_only(4)]
#[case::missing_last_byte(23)]
fn all_field_accessors_reject_an_incomplete_header_without_modifying_it(#[case] len: usize) {
    let mut input = PUSH[..len].to_vec();
    let expected = DecodeError::TruncatedHeader { len };

    check!(conversation_id(&input) == Err(expected));
    check!(sequence_number(&input) == Err(expected));
    check!(set_conversation_id(&mut input, ConversationId::new(7)) == Err(expected));
    check!(input == PUSH[..len]);
}

#[rstest]
#[case::header_only(24)]
#[case::one_extra_byte(25)]
fn the_sequence_number_is_available_despite_an_unknown_command_and_missing_data(
    #[case] len: usize,
) {
    let mut bytes = PUSH[..len].to_vec();
    bytes[4] = 0;

    let number = sequence_number(&bytes).unwrap();

    assert!(number == SequenceNumber::from(0x0f0e_0d0c));
}

#[rstest]
#[case::one_byte_short(3)]
#[case::maximum_length(u32::MAX)]
fn missing_payload_takes_precedence_over_an_unknown_command(#[case] declared: u32) {
    let mut datagram = PUSH[..26].to_vec();
    datagram[4] = 0;
    datagram[20..24].copy_from_slice(&declared.to_le_bytes());

    let result = decode(&datagram);

    assert!(let Err(DecodeError::TruncatedPayload { declared: reported, available: 2 }) = result);
    assert!(reported == usize::try_from(declared).unwrap());
}

#[rstest]
#[case::below_push(80)]
#[case::above_window_tell(85)]
fn an_unsupported_command_reports_its_original_byte(#[case] code: u8) {
    let mut datagram = PUSH.to_vec();
    datagram[4] = code;

    let result = decode(&datagram);

    assert!(let Err(DecodeError::UnknownCommand(actual)) = result);
    assert!(actual == code);
}

proptest! {
    #[test]
    fn every_segment_round_trips_without_consuming_the_suffix(
        conversation_id in any::<u32>(),
        command in prop_oneof![
            Just(Command::Data), Just(Command::Ack), Just(Command::WindowQuery), Just(Command::WindowReport),
        ],
        fragments_remaining in any::<u8>(),
        receive_window in any::<u16>(),
        timestamp in any::<u32>(),
        sequence_number in any::<u32>(),
        next_expected_sequence_number in any::<u32>(),
        payload in vec(any::<u8>(), 0..=512),
        suffix in vec(any::<u8>(), 0..=32),
    ) {
        let segment = Segment {
            header: Header {
                conversation_id: ConversationId::new(conversation_id),
                command,
                fragments_remaining,
                receive_window,
                timestamp: Timestamp::from_millis(timestamp),
                sequence_number: SequenceNumber::from(sequence_number),
                next_expected_sequence_number: SequenceNumber::from(next_expected_sequence_number),
            },
            payload: &payload,
        };
        let mut datagram = BytesMut::new();

        segment.encode(&mut datagram).unwrap();
        prop_assert_eq!(datagram.len(), segment.encoded_len());
        datagram.extend_from_slice(&suffix);

        prop_assert_eq!(decode(&datagram), Ok((segment, suffix.as_slice())));
    }
}
