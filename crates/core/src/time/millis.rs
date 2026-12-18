use std::time::Duration;

/// `duration` without its fraction of a millisecond.
pub(super) fn whole_millis(duration: Duration) -> Duration {
    const NANOS_PER_MILLI: u32 = 1_000_000;
    let nanos = duration.subsec_millis() * NANOS_PER_MILLI;
    Duration::new(duration.as_secs(), nanos)
}

/// `wait` in milliseconds, rounded up and capped at `u32::MAX`.
// Rounding up lets an update at the returned time find the deadline reached.
pub(crate) fn ceil_millis(wait: Duration) -> u32 {
    const NANOS_PER_MILLI: u128 = 1_000_000;
    let millis = wait.as_nanos().div_ceil(NANOS_PER_MILLI);
    u32::try_from(millis).unwrap_or(u32::MAX)
}

/// `duration / divisor` rounded down to whole milliseconds, as KCP divides
/// its millisecond counters.
pub(crate) fn div_millis(duration: Duration, divisor: u32) -> Duration {
    whole_millis(duration / divisor)
}
