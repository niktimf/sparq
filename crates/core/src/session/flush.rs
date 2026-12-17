use super::{timediff, KcpSegment, Session, KCP_RTO_MAX, KCP_THRESH_MIN};

// Each segment is prepared only when the writer reaches it. An I/O error
// must leave later segments pending and skip the congestion window update.
#[derive(Debug)]
pub(super) struct SendBatch {
    current: u32,
    wnd: u16,
    una: u32,
    rx_rto: u32,
    first_resend_ts: u32,
    nodelay: bool,
    fastlimit: u32,
    fast_threshold: u32,
    send_window: u16,
    lost: bool,
    fast_resent: bool,
}

impl SendBatch {
    pub(super) fn prepare(&mut self, segment: &mut KcpSegment, timeouts: &mut u32) -> bool {
        if segment.xmit == 0 {
            segment.xmit = 1;
            segment.rto = self.rx_rto;
            segment.resendts = self.first_resend_ts;
        } else if timediff(self.current, segment.resendts) >= 0 {
            segment.xmit += 1;
            *timeouts = timeouts.wrapping_add(1);
            let backoff = if self.nodelay {
                segment.rto / 2
            } else {
                segment.rto.max(self.rx_rto)
            };
            segment.rto = (segment.rto + backoff).min(KCP_RTO_MAX);
            segment.resendts = self.current.wrapping_add(segment.rto);
            self.lost = true;
        } else if segment.fastack >= self.fast_threshold
            && (segment.xmit <= self.fastlimit || self.fastlimit == 0)
        {
            segment.xmit += 1;
            segment.fastack = 0;
            segment.resendts = self.current.wrapping_add(segment.rto);
            self.fast_resent = true;
        } else {
            return false;
        }

        segment.header.ts = self.current;
        segment.header.wnd = self.wnd;
        segment.header.una = self.una;
        true
    }
}

impl Session {
    pub(super) fn flush_deadline(&self, current: u32) -> u32 {
        // KCP resets the schedule after a clock jump of about ten seconds.
        const CLOCK_JUMP_MS: i32 = 10_000;
        let delta = timediff(current, self.ts_flush);
        if !self.updated || !(-CLOCK_JUMP_MS..CLOCK_JUMP_MS).contains(&delta) {
            current
        } else {
            self.ts_flush
        }
    }

    pub(super) fn advance_clock(&mut self, current: u32) -> bool {
        self.current = current;
        let deadline = self.flush_deadline(current);
        self.updated = true;
        if timediff(current, deadline) < 0 {
            return false;
        }

        self.ts_flush = deadline.wrapping_add(self.interval);
        if timediff(current, self.ts_flush) >= 0 {
            self.ts_flush = current.wrapping_add(self.interval);
        }
        true
    }

    pub(super) fn begin_send(&mut self, wnd: u16) -> SendBatch {
        let mut send_window = self.snd_wnd.min(self.rmt_wnd);
        if !self.nocwnd {
            send_window = send_window.min(self.cwnd);
        }

        let end = self.snd_una.wrapping_add(u32::from(send_window));
        while timediff(self.snd_nxt, end) < 0 {
            let Some(mut segment) = self.snd_queue.pop_front() else {
                break;
            };
            segment.header.conv = self.conv;
            segment.header.wnd = wnd;
            segment.header.ts = self.current;
            segment.header.sn = self.snd_nxt;
            self.snd_nxt = self.snd_nxt.wrapping_add(1);
            segment.header.una = self.rcv_nxt;
            segment.resendts = self.current;
            segment.rto = self.rx_rto;
            segment.fastack = 0;
            segment.xmit = 0;
            self.snd_buf.push_back(segment);
        }

        let fast_threshold = if self.fastresend > 0 {
            self.fastresend
        } else {
            u32::MAX
        };
        SendBatch {
            current: self.current,
            wnd,
            una: self.rcv_nxt,
            rx_rto: self.rx_rto,
            first_resend_ts: self.first_resend_ts(),
            nodelay: self.nodelay,
            fastlimit: self.fastlimit,
            fast_threshold,
            send_window,
            lost: false,
            fast_resent: false,
        }
    }

    pub(super) fn finish_send(&mut self, batch: SendBatch) {
        let mss = self.mss as u64;
        if batch.fast_resent {
            let inflight = self.snd_nxt.wrapping_sub(self.snd_una);
            self.ssthresh = (inflight as u16 / 2).max(KCP_THRESH_MIN);
            self.cwnd = self
                .ssthresh
                .saturating_add(u16::try_from(batch.fast_threshold).unwrap_or(u16::MAX));
            self.incr = u64::from(self.cwnd) * mss;
        }

        if batch.lost {
            self.ssthresh = (batch.send_window / 2).max(KCP_THRESH_MIN);
            self.cwnd = 1;
            self.incr = mss;
        }

        if self.cwnd < 1 {
            self.cwnd = 1;
            self.incr = mss;
        }
    }
}
