use std::fmt;

/// Both peers write this ID into every segment header. A session rejects
/// segments with a different ID.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct ConversationId(u32);

impl ConversationId {
    pub const fn new(id: u32) -> Self {
        Self(id)
    }

    pub const fn get(self) -> u32 {
        self.0
    }
}

impl From<u32> for ConversationId {
    fn from(id: u32) -> Self {
        Self(id)
    }
}

impl From<ConversationId> for u32 {
    fn from(id: ConversationId) -> Self {
        id.0
    }
}

impl fmt::Display for ConversationId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

#[cfg(test)]
mod tests {
    use assert2::{assert, check};

    use super::ConversationId;
    use crate::wire::{set_conv, KCP_OVERHEAD};
    use crate::{Error, Session};

    #[test]
    fn a_different_id_is_rejected_with_both_ids_in_the_message() {
        let expected = ConversationId::new(7);
        let found = ConversationId::new(8);
        let mut sut = Session::new(expected);
        let mut header = [0; KCP_OVERHEAD];
        set_conv(&mut header, found.get());

        let result = sut.input(&header);

        assert!(let Err(error) = result);
        check!(sut.conversation_id() == expected);
        check!(error == Error::ConversationMismatch { expected, found });
        check!(error.to_string() == "conversation ID mismatch: expected 7, found 8");
    }
}
