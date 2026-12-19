use crate::mtu::Mtu;
use crate::outgoing::{Candidate, Outgoing, Transmission};
use bytes::BytesMut;
use sparq_wire::{Header, Segment, HEADER_LEN};
use std::fmt;

/// Shared storage reused between flushes. A full-size fragment with room
/// for its header can serve as the entire datagram without a payload copy.
pub(super) struct Datagram {
    mtu: Mtu,
    buf: BytesMut,
    direct: Option<Transmission>,
    plans: Vec<Transmission>,
}

impl fmt::Debug for Datagram {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Datagram")
            .field("mtu", &self.mtu)
            .field("len", &self.buf.len())
            .finish_non_exhaustive()
    }
}

impl Datagram {
    pub(super) fn new(mtu: Mtu) -> Self {
        Self {
            mtu,
            buf: BytesMut::new(),
            direct: None,
            plans: Vec::new(),
        }
    }

    pub(super) fn mtu(&self) -> Mtu {
        self.mtu
    }

    pub(super) fn set_mtu(&mut self, mtu: Mtu) {
        self.mtu = mtu;
    }

    pub(super) fn bytes<'a>(&'a self, outgoing: &'a Outgoing) -> &'a [u8] {
        match self.direct {
            Some(plan) => outgoing.packet(plan),
            None => &self.buf,
        }
    }

    pub(super) fn has_data(&self) -> bool {
        !self.plans.is_empty()
    }

    pub(super) fn take_plans(&mut self) -> impl Iterator<Item = Transmission> + '_ {
        self.plans.drain(..)
    }

    pub(super) fn clear(&mut self) {
        self.buf.clear();
        self.direct = None;
        self.plans.clear();
    }

    pub(super) fn has_room(&self) -> bool {
        self.direct.is_none() && self.mtu.get() - self.buf.len() >= HEADER_LEN
    }

    pub(super) fn push_data(&mut self, candidate: Candidate<'_>, mut header: Header) -> bool {
        header.fragments_remaining = candidate.fragment.remaining;
        header.sequence_number = candidate.number;
        if self.buf.is_empty() && candidate.fragment.write_packet(header, self.mtu.get()) {
            self.direct = Some(candidate.plan);
        } else {
            let payload = candidate.fragment.payload();
            if !self.push(Segment { header, payload }) {
                return false;
            }
        }
        self.plans.push(candidate.plan);
        true
    }

    pub(super) fn push(&mut self, segment: Segment<'_>) -> bool {
        let len = segment.encoded_len();
        if len > self.mtu.get() - self.buf.len() {
            return false;
        }
        if self.buf.is_empty() {
            let initial = self.mtu.get().min(Mtu::DEFAULT.get());
            self.buf.reserve(initial.max(len));
        }
        segment
            .encode(&mut self.buf)
            .expect("all payloads are bounded by the validated MSS");
        true
    }
}
