use log::debug;

use crate::{Error, KcpResult};

/// Whether a received header may switch the session to another ID.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Change {
    Rejected,
    /// The next different ID replaces the current one.
    AcceptNext,
}

/// The conversation ID both peers write into every header.
#[derive(Debug)]
pub(super) struct Conversation {
    id: u32,
    change: Change,
}

impl Conversation {
    pub(super) fn new(id: u32) -> Self {
        Self {
            id,
            change: Change::Rejected,
        }
    }

    pub(super) fn id(&self) -> u32 {
        self.id
    }

    pub(super) fn set_id(&mut self, id: u32) {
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
    pub(super) fn check(&mut self, id: u32) -> KcpResult<()> {
        if id == self.id {
            return Ok(());
        }
        if self.change == Change::Rejected {
            debug!("input conv={} expected conv={} not match", id, self.id);
            return Err(Error::ConvInconsistent(self.id, id));
        }
        debug!("input conv={} updated, original conv={}", id, self.id);
        self.id = id;
        self.change = Change::Rejected;
        Ok(())
    }
}
