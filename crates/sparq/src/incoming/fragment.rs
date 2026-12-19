use crate::SequenceNumber;
use sparq_wire::Segment;

/// Received part of a message.
pub(super) struct Fragment {
    pub(super) sequence_number: SequenceNumber,
    /// Fragments that follow in the same message; zero ends it.
    pub(super) remaining: u8,
    pub(super) data: Box<[u8]>,
}

impl From<Segment<'_>> for Fragment {
    fn from(segment: Segment<'_>) -> Self {
        Self {
            sequence_number: segment.header.sequence_number,
            remaining: segment.header.fragments_remaining,
            data: Box::from(segment.payload),
        }
    }
}
