use assert2::{assert, check};
use sparq_core::wire::{set_conv, KCP_OVERHEAD};
use sparq_core::{ConversationId, Error, Session};

#[test]
fn a_different_id_is_rejected_with_both_ids_in_the_message() {
    let expected = ConversationId::new(7);
    let found = ConversationId::new(8);
    let mut sut = Session::new(expected);
    let mut header = [0; KCP_OVERHEAD];
    set_conv(&mut header, found);

    let result = sut.input(&header);

    assert!(let Err(error) = result);
    check!(sut.conversation_id() == expected);
    check!(error == Error::ConversationMismatch { expected, found });
    check!(error.to_string() == "conversation ID mismatch: expected 7, found 8");
}
