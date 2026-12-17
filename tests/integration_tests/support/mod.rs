pub(crate) mod delivery;
pub(crate) mod fragments;
pub(crate) mod limits;
pub(crate) mod segment;
pub(crate) mod timers;
#[cfg(feature = "tokio")]
pub(crate) mod writer;

use std::cell::RefCell;
use std::io::{self, Write};
use std::rc::Rc;

use sparq::Kcp;

#[derive(Clone, Default)]
pub(crate) struct Outbox(Rc<RefCell<Vec<Vec<u8>>>>);

impl Outbox {
    pub(crate) fn is_empty(&self) -> bool {
        self.0.borrow().is_empty()
    }

    pub(crate) fn take(&self) -> Vec<Vec<u8>> {
        self.0.take()
    }
}

impl Write for Outbox {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        self.0.borrow_mut().push(data.to_vec());
        Ok(data.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub(crate) fn session() -> (Kcp<Outbox>, Outbox) {
    let output = Outbox::default();
    (Kcp::new(7, output.clone()), output)
}
