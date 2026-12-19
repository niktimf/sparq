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
