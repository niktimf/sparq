use assert2::assert;
use sparq::{get_sn, Kcp, KCP_OVERHEAD};

use super::segment::PUSH;
use super::Outbox;

pub(crate) fn stream(nodelay: bool) -> (Kcp<Outbox>, Outbox) {
    let output = Outbox::default();
    let mut peer = Kcp::new_stream(7, output.clone());
    peer.set_mtu(256).unwrap();
    peer.set_wndsize(1024, 1024);
    peer.set_nodelay(nodelay, 20, 0, true);
    (peer, output)
}

// По обе стороны перехода через ноль отсчитываем время от первой отправки.
pub(crate) fn retry_offsets(
    sender: &mut Kcp<Outbox>,
    output: &Outbox,
    start: u32,
    offsets_ms: &[u32],
) -> Vec<u32> {
    let ticks = offsets_ms.iter().map(|ms| start.wrapping_add(*ms));
    push_times(sender, output, ticks, 0, b"A")
        .into_iter()
        .map(|tick| tick.wrapping_sub(start))
        .collect()
}

// В этих сценариях подтверждения ждёт один сегмент.
pub(crate) fn push_times(
    sender: &mut Kcp<Outbox>,
    output: &Outbox,
    moments_ms: impl IntoIterator<Item = u32>,
    sn: u32,
    data: &[u8],
) -> Vec<u32> {
    moments_ms
        .into_iter()
        .filter(|&now_ms| {
            sender.update(now_ms).unwrap();
            let packets = output.take();
            if packets.is_empty() {
                return false;
            }
            assert!(let [packet] = packets.as_slice(), "{now_ms} ms: Alice -> Bob expected one PUSH");
            // Команда идёт после четырёх байтов номера разговора.
            assert!(packet[4] == PUSH, "{now_ms} ms: Alice -> Bob expected PUSH");
            assert!(get_sn(packet) == sn, "{now_ms} ms: Alice -> Bob unexpected segment");
            assert!(&packet[KCP_OVERHEAD..] == data, "{now_ms} ms: Alice -> Bob unexpected payload");
            true
        })
        .collect()
}
