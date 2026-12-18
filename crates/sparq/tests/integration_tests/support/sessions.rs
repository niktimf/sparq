use sparq::{ConversationId, Kcp};

use super::outbox::Outbox;

pub(crate) fn session() -> (Kcp<Outbox>, Outbox) {
    let output = Outbox::default();
    (Kcp::new(ConversationId::new(7), output.clone()), output)
}

pub(crate) fn stream(nodelay: bool) -> (Kcp<Outbox>, Outbox) {
    let output = Outbox::default();
    let mut peer = Kcp::new_stream(ConversationId::new(7), output.clone());
    peer.set_mtu(256).unwrap();
    peer.set_wndsize(1024, 1024);
    peer.set_nodelay(nodelay, 20, 0, true);
    (peer, output)
}
