use std::time::Instant;

use assert2::{assert, check};
use sparq::{QueueStats, Stats};

use crate::support::segment::{numbers, Segment, PUSH};
use crate::support::sessions::{drain, ms, one, small, stream};

#[derive(Debug, PartialEq, Eq)]
struct SendLog {
    queued: QueueStats,
    waiting: QueueStats,
    span: u16,
    first: u64,
    timeouts: u64,
}

impl From<Stats> for SendLog {
    fn from(stats: Stats) -> Self {
        Self {
            queued: stats.queued,
            waiting: stats.in_flight,
            span: stats.flight_size,
            first: stats.first_transmissions,
            timeouts: stats.timeout_retransmissions,
        }
    }
}

fn slots(segments: usize, bytes: usize) -> QueueStats {
    QueueStats { segments, bytes }
}

#[test]
fn the_send_log_tracks_payload_bytes_through_cancellation_selective_and_cumulative_acks() {
    let now = Instant::now();
    let mut sut = stream(small(4), now);
    sut.write(&[1; 51]).unwrap();
    sut.write(&[2; 4]).unwrap();

    let queued = sut.stats();
    {
        let mut flush = sut.flush_at(now);
        flush.advance(now);
        assert!(flush.datagram().is_some());
    }
    let partial = sut.stats();
    assert!(numbers(&drain(sut.flush_at(now), now), PUSH) == [1, 2]);
    let sent = sut.stats();
    sut.input_at(now, &Segment::ack(1, 0).encode()).unwrap();
    let selective = sut.stats();
    sut.input_at(now, &Segment::window(32, 1).encode()).unwrap();
    let cumulative = sut.stats();
    let later = now + ms(200);
    one(sut.flush_at(later), later);
    let retry = sut.stats();
    sut.input_at(later, &Segment::window(32, 3).encode())
        .unwrap();
    let done = sut.stats();

    let log = [queued, partial, sent, selective, cumulative, retry, done].map(SendLog::from);
    check!(
        log == [
            SendLog {
                queued: slots(3, 55),
                waiting: slots(0, 0),
                span: 0,
                first: 0,
                timeouts: 0
            },
            SendLog {
                queued: slots(2, 29),
                waiting: slots(1, 26),
                span: 1,
                first: 1,
                timeouts: 0
            },
            SendLog {
                queued: slots(0, 0),
                waiting: slots(3, 55),
                span: 3,
                first: 3,
                timeouts: 0
            },
            SendLog {
                queued: slots(0, 0),
                waiting: slots(2, 29),
                span: 3,
                first: 3,
                timeouts: 0
            },
            SendLog {
                queued: slots(0, 0),
                waiting: slots(1, 3),
                span: 1,
                first: 3,
                timeouts: 0
            },
            SendLog {
                queued: slots(0, 0),
                waiting: slots(1, 3),
                span: 1,
                first: 3,
                timeouts: 1
            },
            SendLog {
                queued: slots(0, 0),
                waiting: slots(0, 0),
                span: 0,
                first: 3,
                timeouts: 1
            },
        ]
    );
    check!(done.remote_window == 32);
    check!(done.send_window == 32);
    check!(done.receive_window == 128);
}

#[test]
fn closing_a_gap_moves_only_unread_bytes_and_keeps_the_receive_history() {
    let now = Instant::now();
    let mut sut = stream(small(2), now);
    for seq in [2, 2, 128] {
        sut.input_at(now, &Segment::push(seq, b"ef").encode())
            .unwrap();
    }
    sut.input_at(now, &Segment::push(0, b"abc").encode())
        .unwrap();
    sut.read(&mut [0]).unwrap();
    let gap = sut.stats();

    sut.input_at(now, &Segment::push(1, b"d").encode()).unwrap();
    let complete = sut.stats();
    sut.read(&mut [0; 3]).unwrap();
    drain(sut.flush_acks_at(now), now);
    let after_read = sut.stats();

    check!(gap.ready == slots(1, 2));
    check!(gap.deferred == slots(1, 2));
    check!(gap.pending_acks == 3);
    check!(complete.ready == slots(3, 5));
    check!(complete.deferred == slots(0, 0));
    check!(complete.pending_acks == 4);
    check!(after_read.ready == slots(1, 2));
    check!(after_read.unused_window == 127);
    check!(after_read.pending_acks == 0);
    check!(after_read.duplicates == 1);
    check!(after_read.reordered == 1);
}
