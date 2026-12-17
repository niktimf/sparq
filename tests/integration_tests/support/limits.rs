use super::Outbox;
use sparq::Kcp;

pub(crate) type Constructor = fn(u32, Outbox) -> Kcp<Outbox>;

pub(crate) fn sender(new: Constructor) -> (Kcp<Outbox>, Outbox) {
    let output = Outbox::default();
    let mut sender = new(7, output.clone());
    sender.set_mtu(256).unwrap();
    sender.set_wndsize(1024, 1024);
    sender.set_nodelay(true, 20, 0, true);
    (sender, output)
}
