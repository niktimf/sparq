use std::cmp;

use bytes::BytesMut;
use log::{debug, trace};
use sparq_wire::{decode, get_conv, Command, Header, Segment, KCP_OVERHEAD};

use super::{timediff, KcpSegment, Session, KCP_ASK_TELL, KCP_RTO_MAX};
use crate::{Error, KcpResult};

#[inline]
fn bound(lower: u32, v: u32, upper: u32) -> u32 {
    cmp::min(cmp::max(lower, v), upper)
}

impl Session {
    fn update_ack(&mut self, rtt: u32) {
        if self.rx_srtt == 0 {
            self.rx_srtt = rtt;
            self.rx_rttval = rtt / 2;
        } else {
            let delta = rtt.abs_diff(self.rx_srtt);
            self.rx_rttval = self.rx_rttval.saturating_mul(3).saturating_add(delta) / 4;
            self.rx_srtt = self.rx_srtt.saturating_mul(7).saturating_add(rtt) / 8;
            if self.rx_srtt < 1 {
                self.rx_srtt = 1;
            }
        }
        let rto = self
            .rx_srtt
            .saturating_add(cmp::max(self.interval, self.rx_rttval.saturating_mul(4)));
        self.rx_rto = bound(self.rx_minrto, rto, KCP_RTO_MAX);
    }

    #[inline]
    fn shrink_buf(&mut self) {
        self.snd_una = match self.snd_buf.front() {
            Some(seg) => seg.header.sn,
            None => self.snd_nxt,
        };
    }

    fn parse_ack(&mut self, sn: u32) {
        if timediff(sn, self.snd_una) < 0 || timediff(sn, self.snd_nxt) >= 0 {
            return;
        }

        let acked = self
            .snd_buf
            .iter()
            .take_while(|seg| timediff(sn, seg.header.sn) >= 0)
            .position(|seg| seg.header.sn == sn);
        if let Some(i) = acked {
            self.snd_buf.remove(i);
        }
    }

    fn parse_una(&mut self, una: u32) {
        while let Some(seg) = self.snd_buf.front() {
            if timediff(una, seg.header.sn) > 0 {
                self.snd_buf.pop_front();
            } else {
                break;
            }
        }
    }

    fn parse_fastack(&mut self, sn: u32, _ts: u32) {
        if timediff(sn, self.snd_una) < 0 || timediff(sn, self.snd_nxt) >= 0 {
            return;
        }

        for seg in &mut self.snd_buf {
            if timediff(sn, seg.header.sn) < 0 {
                break;
            } else if sn != seg.header.sn {
                #[cfg(not(feature = "fastack-conserve"))]
                {
                    seg.fastack = seg.fastack.wrapping_add(1);
                }
                #[cfg(feature = "fastack-conserve")]
                if timediff(_ts, seg.header.ts) >= 0 {
                    seg.fastack = seg.fastack.wrapping_add(1);
                }
            }
        }
    }

    #[inline]
    fn ack_push(&mut self, sn: u32, ts: u32) {
        self.acklist.push_back((sn, ts));
    }

    fn parse_data(&mut self, new_segment: Segment<'_>) {
        let sn = new_segment.header.sn;

        if timediff(sn, self.rcv_nxt) < 0 {
            return;
        }

        let mut repeat = false;
        let mut new_index = self.rcv_buf.len();

        for segment in self.rcv_buf.iter().rev() {
            if segment.header.sn == sn {
                repeat = true;
                break;
            }
            if timediff(sn, segment.header.sn) > 0 {
                break;
            }
            new_index -= 1;
        }

        if !repeat {
            let data = BytesMut::from(new_segment.payload);
            let segment = KcpSegment::new(new_segment.header, data);
            self.rcv_buf.insert(new_index, segment);
        }

        self.move_buf();
    }

    /// Accept the next different conversation ID in a complete header.
    /// The change takes effect even if decoding that segment later fails.
    #[inline]
    pub fn input_conv(&mut self) {
        self.input_conv = true;
    }

    /// Whether a different conversation ID is expected.
    #[inline]
    pub fn waiting_conv(&self) -> bool {
        self.input_conv
    }

    /// Process one datagram and return the number of bytes consumed.
    /// A trailing partial header after a complete segment is ignored.
    ///
    /// # Errors
    /// A short datagram, unexpected conversation ID, invalid segment length
    /// or unknown command stops processing. Earlier segments remain applied.
    pub fn input(&mut self, buf: &[u8]) -> KcpResult<usize> {
        let input_size = buf.len();

        trace!("[RI] {} bytes", buf.len());

        if buf.len() < KCP_OVERHEAD {
            debug!(
                "input bufsize={} too small, at least {}",
                buf.len(),
                KCP_OVERHEAD
            );
            return Err(Error::InvalidSegmentSize(buf.len()));
        }

        let mut flag = false;
        let mut max_ack = 0;
        let old_una = self.snd_una;
        let mut latest_ts = 0;

        let mut remaining = buf;
        while remaining.len() >= KCP_OVERHEAD {
            // A new conversation takes effect even if decoding later fails.
            let conv = get_conv(remaining);
            if conv != self.conv {
                if self.input_conv {
                    debug!("input conv={} updated, original conv={}", conv, self.conv);
                    self.conv = conv;
                    self.input_conv = false;
                } else {
                    debug!("input conv={} expected conv={} not match", conv, self.conv);
                    return Err(Error::ConvInconsistent(self.conv, conv));
                }
            }

            let (segment, rest) =
                decode(remaining).inspect_err(|err| debug!("input bufsize={input_size} {err}"))?;
            remaining = rest;
            let Header {
                cmd,
                wnd,
                ts,
                sn,
                una,
                ..
            } = segment.header;
            self.rmt_wnd = wnd;

            self.parse_una(una);
            self.shrink_buf();

            match cmd {
                Command::Ack => {
                    let rtt = timediff(self.current, ts);
                    if let Ok(rtt) = u32::try_from(rtt) {
                        self.update_ack(rtt);
                    }
                    self.parse_ack(sn);
                    self.shrink_buf();

                    if !flag {
                        flag = true;
                        max_ack = sn;
                        latest_ts = ts;
                    } else if timediff(sn, max_ack) > 0 {
                        #[cfg(not(feature = "fastack-conserve"))]
                        {
                            max_ack = sn;
                            latest_ts = ts;
                        }
                        #[cfg(feature = "fastack-conserve")]
                        if timediff(ts, latest_ts) > 0 {
                            max_ack = sn;
                            latest_ts = ts;
                        }
                    }

                    trace!(
                        "input ack: sn={} rtt={} rto={}",
                        sn,
                        timediff(self.current, ts),
                        self.rx_rto
                    );
                }
                Command::Push => {
                    trace!("input psh: sn={} ts={}", sn, ts);

                    if timediff(sn, self.rcv_nxt.wrapping_add(u32::from(self.rcv_wnd))) < 0 {
                        self.ack_push(sn, ts);
                        self.parse_data(segment);
                    }
                }
                Command::Wask => {
                    trace!("input probe");
                    self.probe |= KCP_ASK_TELL;
                }
                Command::Wins => {
                    trace!("input wins: {}", wnd);
                }
            }
        }

        if flag {
            self.parse_fastack(max_ack, latest_ts);
        }

        if timediff(self.snd_una, old_una) > 0 && self.cwnd < self.rmt_wnd {
            // set_mtu bounds MSS to u32, so its square fits in u64.
            let mss = self.mss as u64;
            if self.cwnd < self.ssthresh {
                self.cwnd += 1;
                self.incr += mss;
            } else {
                if self.incr < mss {
                    self.incr = mss;
                }
                self.incr += (mss * mss) / self.incr + (mss / 16);
                if (u64::from(self.cwnd) + 1) * mss <= self.incr {
                    // Cap bytes before converting the segment count to u16.
                    let limit = u64::from(self.rmt_wnd) * mss;
                    self.incr = self.incr.min(limit);
                    let cwnd = self.incr.div_ceil(mss);
                    self.cwnd = u16::try_from(cwnd).unwrap_or(self.rmt_wnd);
                }
            }
        }

        Ok(input_size - remaining.len())
    }
}
