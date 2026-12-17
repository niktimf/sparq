use std::cmp;

use log::{debug, trace};
use sparq_wire::{Command, Header, Segment};

use super::{
    timediff, KcpSegment, Session, KCP_ASK_SEND, KCP_PROBE_INIT, KCP_PROBE_LIMIT, KCP_RTO_MAX,
    KCP_WND_RCV,
};
use crate::{Error, KcpResult};

impl Session {
    /// Queues data for transmission and returns the number of bytes accepted.
    ///
    /// In stream mode, a large write may only fill the last queued segment.
    /// After a short write of `n` bytes, retry `&buf[n..]` in smaller chunks.
    ///
    /// # Errors
    ///
    /// Returns [`Error::UserBufTooBig`] if the write needs 128 or more new
    /// segments and no bytes were accepted.
    pub fn send(&mut self, mut buf: &[u8]) -> KcpResult<usize> {
        let mut sent_size = 0;

        if self.stream {
            if let Some(old) = self.snd_queue.back_mut() {
                let len = old.data.len();
                if len < self.mss {
                    let capacity = self.mss - len;
                    let extend = cmp::min(buf.len(), capacity);

                    trace!(
                        "send stream mss={} last length={} extend={}",
                        self.mss,
                        len,
                        extend
                    );

                    let (lf, rt) = buf.split_at(extend);
                    old.data.extend_from_slice(lf);
                    buf = rt;

                    old.header.frg = 0;
                    sent_size += extend;
                }
            }

            if buf.is_empty() {
                return Ok(sent_size);
            }
        }

        // An empty message still has a PUSH header.
        let count = buf.len().div_ceil(self.mss).max(1);
        if count >= usize::from(KCP_WND_RCV) {
            if sent_size > 0 {
                return Ok(sent_size);
            }
            debug!("send bufsize={} mss={} too large", buf.len(), self.mss);
            return Err(Error::UserBufTooBig);
        }

        let count = u8::try_from(count).map_err(|_| Error::UserBufTooBig)?;
        for remaining in (0..count).rev() {
            let size = cmp::min(self.mss, buf.len());
            let (fragment, rest) = buf.split_at(size);
            buf = rest;
            let frg = if self.stream { 0 } else { remaining };
            let header = Header {
                conv: self.conv,
                cmd: Command::Push,
                frg,
                wnd: 0,
                ts: 0,
                sn: 0,
                una: 0,
            };
            self.snd_queue
                .push_back(KcpSegment::new(header, fragment.into()));
            sent_size += size;
        }

        Ok(sent_size)
    }

    pub(super) fn first_resend_ts(&self) -> u32 {
        // KCP adds one eighth of the RTO on the first send in normal mode.
        const MARGIN_DIVISOR: u32 = 8;
        let margin = if self.nodelay {
            0
        } else {
            self.rx_rto / MARGIN_DIVISOR
        };
        let delay = self.rx_rto.saturating_add(margin).min(KCP_RTO_MAX);
        self.current.wrapping_add(delay)
    }

    pub(super) fn wnd_unused(&self) -> u16 {
        let used = u16::try_from(self.rcv_queue.len()).unwrap_or(u16::MAX);
        self.rcv_wnd.saturating_sub(used)
    }

    pub(super) fn probe_wnd_size(&mut self) {
        if self.rmt_wnd == 0 {
            if self.probe_wait == 0 {
                self.probe_wait = KCP_PROBE_INIT;
                self.ts_probe = self.current.wrapping_add(self.probe_wait);
            } else {
                if timediff(self.current, self.ts_probe) >= 0 {
                    if self.probe_wait < KCP_PROBE_INIT {
                        self.probe_wait = KCP_PROBE_INIT;
                    }

                    self.probe_wait += self.probe_wait / 2;

                    if self.probe_wait > KCP_PROBE_LIMIT {
                        self.probe_wait = KCP_PROBE_LIMIT;
                    }

                    self.ts_probe = self.current.wrapping_add(self.probe_wait);
                    self.probe |= KCP_ASK_SEND;
                }
            }
        } else {
            self.ts_probe = 0;
            self.probe_wait = 0;
        }
    }

    pub(super) fn ack_segment(&self) -> KcpResult<Segment<'static>> {
        if !self.updated {
            debug!("flush updated() must be called at least once");
            return Err(Error::NeedUpdate);
        }

        let header = Header {
            conv: self.conv,
            cmd: Command::Ack,
            frg: 0,
            wnd: self.wnd_unused(),
            ts: 0,
            sn: 0,
            una: self.rcv_nxt,
        };
        Ok(Segment {
            header,
            payload: &[],
        })
    }

    /// Return the delay in milliseconds until the next [`Self::update`].
    /// Recompute after receiving a datagram or queuing more data.
    pub fn check(&self, current: u32) -> u32 {
        let ts_flush = self.flush_deadline(current);
        let mut tm_packet = u32::MAX;

        if timediff(current, ts_flush) >= 0 {
            return 0;
        }

        let tm_flush = timediff(ts_flush, current) as u32;
        for seg in &self.snd_buf {
            let diff = timediff(seg.resendts, current);
            if diff <= 0 {
                // update resends only at ts_flush; ikcp.c returns 0 here
                return cmp::min(tm_flush, self.interval);
            }
            if (diff as u32) < tm_packet {
                tm_packet = diff as u32;
            }
        }

        tm_packet.min(tm_flush).min(self.interval)
    }
}
