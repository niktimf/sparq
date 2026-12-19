use std::fmt;
use std::time::{Duration, Instant};

use assert2::assert;
use sparq::{get_sn, Kcp, KCP_OVERHEAD};

use super::outbox::Outbox;
use super::segment::PUSH;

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
    sequence_number: u32,
    data: &[u8],
) -> Vec<u32> {
    moments_ms
        .into_iter()
        .filter(|&now_ms| {
            sender.update(now_ms).unwrap();
            pushed(output, sequence_number, data, format_args!("{now_ms} ms"))
        })
        .collect()
}

// Как push_times, но на часах Instant: смещения от start, в которые ушёл
// PUSH.
pub(crate) fn push_offsets(
    sender: &mut Kcp<Outbox>,
    output: &Outbox,
    start: Instant,
    offsets: impl IntoIterator<Item = Duration>,
    sequence_number: u32,
    data: &[u8],
) -> Vec<Duration> {
    offsets
        .into_iter()
        .filter(|&offset| {
            sender.update_at(start + offset).unwrap();
            pushed(output, sequence_number, data, format_args!("{offset:?}"))
        })
        .collect()
}

#[track_caller]
fn pushed(output: &Outbox, sequence_number: u32, data: &[u8], at: fmt::Arguments<'_>) -> bool {
    let packets = output.take();
    if packets.is_empty() {
        return false;
    }
    assert!(let [packet] = packets.as_slice(), "{at}: Alice -> Bob expected one PUSH");
    // Команда идёт после четырёх байтов номера разговора.
    assert!(packet[4] == PUSH, "{at}: Alice -> Bob expected PUSH");
    assert!(
        get_sn(packet).get() == sequence_number,
        "{at}: Alice -> Bob unexpected segment"
    );
    assert!(
        &packet[KCP_OVERHEAD..] == data,
        "{at}: Alice -> Bob unexpected payload"
    );
    true
}
