use assert2::{assert, check};
use sparq_core::{ConversationId, Session};

use crate::support::{read_all, transfer};

#[test]
fn a_partial_stream_write_reports_the_prefix_so_only_the_rest_is_retried() {
    let mut sut = Session::new_stream(ConversationId::new(7));
    let mut peer = Session::new_stream(ConversationId::new(7));
    sut.set_mtu(256).unwrap();
    sut.set_wndsize(1024, 1024);
    peer.set_wndsize(1024, 1024);
    sut.set_nodelay(true, 20, 0, true);
    sut.send(b"A").unwrap();
    let data: Vec<_> = (0..=u8::MAX).cycle().take(231 + 129 * 232).collect();

    let result = sut.send(&data);
    transfer(sut.update(0).unwrap(), &mut peer);

    let mut received = read_all(&mut peer, 1);
    check!(received == [b"A".as_slice(), &data[..231]].concat());
    assert!(let Ok(accepted) = result);
    assert!(accepted == 231);

    transfer(peer.update(0).unwrap(), &mut sut);
    // Each retry must fit the 127-segment limit.
    let (first, last) = data[accepted..].split_at(127 * 232);
    sut.send(first).unwrap();
    sut.send(last).unwrap();
    transfer(sut.flush().unwrap(), &mut peer);
    received.extend(read_all(&mut peer, 129));
    assert!(received == [b"A".as_slice(), &data].concat());
}
