use std::time::Duration;

/// `duration` without its fraction of a millisecond.
pub(super) fn whole_millis(duration: Duration) -> Duration {
    const NANOS_PER_MILLI: u32 = 1_000_000;
    let nanos = duration.subsec_millis() * NANOS_PER_MILLI;
    Duration::new(duration.as_secs(), nanos)
}

/// `duration / divisor` rounded down to whole milliseconds, as KCP divides
/// its millisecond counters.
pub(crate) fn div_millis(duration: Duration, divisor: u32) -> Duration {
    whole_millis(duration / divisor)
}
