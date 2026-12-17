use log::{debug, trace};

use super::{Session, KCP_ASK_TELL};
use crate::{Error, KcpResult};

impl Session {
    /// Move contiguous segments into the receive queue while space remains.
    pub fn move_buf(&mut self) {
        while let Some(next) = self.rcv_buf.front() {
            if next.header.sn != self.rcv_nxt || self.rcv_queue.len() >= usize::from(self.rcv_wnd) {
                break;
            }
            if let Some(segment) = self.rcv_buf.pop_front() {
                self.rcv_nxt = self.rcv_nxt.wrapping_add(1);
                self.rcv_queue.push_back(segment);
            }
        }
    }

    /// Copy the next message into `buf` and return its size in bytes.
    ///
    /// # Errors
    /// If the message is incomplete, the queue is empty, or `buf` is too
    /// small, the receive queue remains unchanged.
    pub fn recv(&mut self, buf: &mut [u8]) -> KcpResult<usize> {
        let peeksize = self.peeksize()?;

        if peeksize > buf.len() {
            debug!("recv peeksize={} bufsize={} too small", peeksize, buf.len());
            return Err(Error::UserBufTooSmall);
        }

        let recover = self.rcv_queue.len() >= usize::from(self.rcv_wnd);

        let mut remaining = &mut buf[..peeksize];
        while let Some(seg) = self.rcv_queue.pop_front() {
            let (fragment, rest) = remaining.split_at_mut(seg.data.len());
            fragment.copy_from_slice(&seg.data);
            remaining = rest;

            trace!("recv sn={}", seg.header.sn);

            if seg.header.frg == 0 {
                break;
            }
        }

        self.move_buf();

        // Tell the peer that a previously full window has reopened.
        if self.rcv_queue.len() < usize::from(self.rcv_wnd) && recover {
            self.probe |= KCP_ASK_TELL;
        }

        Ok(peeksize)
    }

    /// Return the size of the next message in bytes without consuming it.
    ///
    /// # Errors
    /// Returns [`Error::RecvQueueEmpty`] for an empty queue or
    /// [`Error::ExpectingFragment`] while more fragments are needed.
    pub fn peeksize(&self) -> KcpResult<usize> {
        let first = self.rcv_queue.front().ok_or(Error::RecvQueueEmpty)?;
        if first.header.frg == 0 {
            return Ok(first.data.len());
        }
        if self.rcv_queue.len() <= usize::from(first.header.frg) {
            return Err(Error::ExpectingFragment);
        }

        let mut len = 0;
        for segment in &self.rcv_queue {
            len += segment.data.len();
            if segment.header.frg == 0 {
                break;
            }
        }
        Ok(len)
    }
}
