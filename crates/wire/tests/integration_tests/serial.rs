use std::time::Duration;

use assert2::{assert, check};
use proptest::prelude::{any, prop_assert_eq, prop_oneof, proptest};
use rstest::rstest;
use sparq_wire::{SequenceNumber, Timestamp};

const HALF_TURN: u32 = 1 << 31;

#[test]
fn the_last_sequence_number_is_followed_by_zero() {
    let sut = SequenceNumber::from(u32::MAX);

    let next = sut.next();

    assert!(next == SequenceNumber::from(0));
}

#[rstest]
#[case::same(0, 0, 0, Some(Duration::ZERO))]
#[case::wrapped(0, u32::MAX, 1, Some(Duration::from_millis(1)))]
#[case::just_before_wrap(u32::MAX, 0, -1, None)]
#[case::below_half_turn(HALF_TURN - 1, 0, i32::MAX, Some(Duration::from_millis(2_147_483_647)))]
#[case::half_turn(HALF_TURN, 0, i32::MIN, None)]
#[case::reverse_half_turn(0, HALF_TURN, i32::MIN, None)]
#[case::above_half_turn(HALF_TURN + 1, 0, i32::MIN + 1, None)]
fn sequence_numbers_and_timestamps_follow_the_signed_distance(
    #[case] current: u32,
    #[case] reference: u32,
    #[case] distance: i32,
    #[case] elapsed: Option<Duration>,
) {
    let number = SequenceNumber::from(current);
    let other = SequenceNumber::from(reference);
    let time = Timestamp::from_millis(current);
    let base = Timestamp::from_millis(reference);

    check!(number.is_before(other) == (distance < 0));
    check!(number.is_after(other) == (distance > 0));
    check!(time.is_before(base) == (distance < 0));
    check!(time.is_after(base) == (distance > 0));
    check!(time.delta_since(base) == distance);
    check!(time.elapsed_since(base) == elapsed);
}

proptest! {
    #[test]
    fn advancing_a_window_preserves_its_size_across_zero(
        start in prop_oneof![any::<u32>(), (u32::MAX - u32::from(u16::MAX))..=u32::MAX],
        size in any::<u16>(),
    ) {
        let first = SequenceNumber::from(start);

        let end = first.advance(size);

        prop_assert_eq!(end.distance_from(first), u32::from(size));
    }
}
