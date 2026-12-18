use std::fmt;

use log::debug;

use crate::{Error, KcpResult};

/// The conversation ID both peers write into every header. Sessions with
/// different IDs ignore each other's datagrams.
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

/// Whether a received header may switch the session to another ID.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Change {
    Rejected,
    /// The next different ID replaces the current one.
    AcceptNext,
}

/// The current conversation ID and whether a header may replace it.
#[derive(Debug)]
pub(super) struct Conversation {
    id: ConversationId,
    change: Change,
}

impl Conversation {
    pub(super) fn new(id: ConversationId) -> Self {
        Self {
            id,
            change: Change::Rejected,
        }
    }

    pub(super) fn id(&self) -> ConversationId {
        self.id
    }

    pub(super) fn set_id(&mut self, id: ConversationId) {
        self.id = id;
    }

    pub(super) fn accept_next(&mut self) {
        self.change = Change::AcceptNext;
    }

    pub(super) fn is_waiting(&self) -> bool {
        self.change == Change::AcceptNext
    }

    /// Check the ID of a received header and adopt it once after
    /// [`Self::accept_next`].
    pub(super) fn check(&mut self, id: ConversationId) -> KcpResult<()> {
        if id == self.id {
            return Ok(());
        }
        if self.change == Change::Rejected {
            debug!("input conv={} expected conv={} not match", id, self.id);
            return Err(Error::ConvInconsistent {
                expected: self.id,
                found: id,
            });
        }
        debug!("input conv={} updated, original conv={}", id, self.id);
        self.id = id;
        self.change = Change::Rejected;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use assert2::{assert, check};

    use super::{Conversation, ConversationId};
    use crate::Error;

    #[test]
    fn a_different_id_is_rejected_with_both_ids_in_the_message() {
        let expected = ConversationId::new(7);
        let found = ConversationId::new(8);
        let mut sut = Conversation::new(expected);

        let result = sut.check(found);

        assert!(let Err(error) = result);
        check!(error == Error::ConvInconsistent { expected, found });
        check!(error.to_string() == "conv inconsistent, expected 7, found 8");
    }
}
