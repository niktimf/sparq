use assert2::{assert, check};
use bytes::BytesMut;
use proptest::collection::vec;
use proptest::prelude::{any, prop_assert_eq, prop_oneof, proptest, Just};
use rstest::rstest;
use sparq_wire::{decode, Command, ConversationId, DecodeError, Header, Segment};

// Заголовок KCP и три байта данных в порядке полей ikcp.c.
const PUSH: &[u8] = &[
    1, 2, 3, 4, 81, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 3, 0, 0, 0, 20, 21, 22,
];

fn push() -> Segment<'static> {
    Segment {
        header: Header {
            conv: ConversationId::new(0x0403_0201),
            cmd: Command::Push,
            frg: 5,
            wnd: 0x0706,
            ts: 0x0b0a_0908,
            sn: 0x0f0e_0d0c,
            una: 0x1312_1110,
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
#[case::push(81, Command::Push)]
#[case::ack(82, Command::Ack)]
#[case::window_ask(83, Command::Wask)]
#[case::window_tell(84, Command::Wins)]
fn a_header_without_payload_is_a_complete_segment(#[case] code: u8, #[case] cmd: Command) {
    let mut header = [0; 24];
    header[4] = code;

    let (segment, rest) = decode(&header).unwrap();

    check!(segment.header.cmd == cmd);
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
        conv in any::<u32>(),
        cmd in prop_oneof![
            Just(Command::Push), Just(Command::Ack), Just(Command::Wask), Just(Command::Wins),
        ],
        frg in any::<u8>(),
        wnd in any::<u16>(),
        ts in any::<u32>(),
        sn in any::<u32>(),
        una in any::<u32>(),
        payload in vec(any::<u8>(), 0..=512),
        suffix in vec(any::<u8>(), 0..=32),
    ) {
        let conv = ConversationId::new(conv);
        let segment = Segment {
            header: Header { conv, cmd, frg, wnd, ts, sn, una },
            payload: &payload,
        };
        let mut datagram = BytesMut::new();

        segment.encode(&mut datagram).unwrap();
        prop_assert_eq!(datagram.len(), segment.encoded_len());
        datagram.extend_from_slice(&suffix);

        prop_assert_eq!(decode(&datagram), Ok((segment, suffix.as_slice())));
    }
}
