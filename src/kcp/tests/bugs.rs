mod exchange;

use assert2::{assert, check};

use super::support::Datagrams;
use crate::Kcp;
use exchange::{read_all, transfer};

#[test]
#[ignore = "bug: congestion window wraps to zero on ACK at the u16 limit"]
fn a_maximum_advertised_window_keeps_multiple_messages_flowing_after_ack() {
    let mut sut = Kcp::new(7, Datagrams::default());
    let mut peer = Kcp::new(7, Datagrams::default());
    sut.set_mtu(256).unwrap();
    sut.set_wndsize(u16::MAX, u16::MAX);
    peer.set_wndsize(u16::MAX, u16::MAX);
    // Last step before the overflow in docs/kcp-comparison.md.
    sut.cwnd = 65_534;
    sut.incr = 15_204_110;
    sut.send(b"A").unwrap();
    sut.update(0).unwrap();
    transfer(&mut sut, &mut peer);
    assert!(read_all(&mut peer) == b"A");
    peer.update(0).unwrap();
    sut.send(b"B").unwrap();
    sut.send(b"C").unwrap();

    transfer(&mut peer, &mut sut);
    assert!(sut.rmt_wnd() == u16::MAX);
    assert!(sut.wait_snd() == 2);
    sut.flush().unwrap();

    transfer(&mut sut, &mut peer);
    assert!(read_all(&mut peer) == b"BC");
}

#[test]
#[ignore = "bug: stream accepts a prefix but reports UserBufTooBig"]
fn a_partial_stream_write_reports_the_prefix_so_only_the_rest_is_retried() {
    let mut sut = Kcp::new_stream(7, Datagrams::default());
    let mut peer = Kcp::new_stream(7, Datagrams::default());
    sut.set_mtu(256).unwrap();
    sut.set_wndsize(1024, 1024);
    peer.set_wndsize(1024, 1024);
    sut.set_nodelay(true, 20, 0, true);
    sut.send(b"A").unwrap();
    let data: Vec<_> = (0..=u8::MAX).cycle().take(231 + 129 * 232).collect();

    let result = sut.send(&data);
    sut.update(0).unwrap();
    transfer(&mut sut, &mut peer);

    let mut received = read_all(&mut peer);
    check!(received == [b"A".as_slice(), &data[..231]].concat());
    assert!(let Ok(accepted) = result);
    assert!(accepted == 231);

    peer.update(0).unwrap();
    transfer(&mut peer, &mut sut);
    // Each retry must fit the 127-segment limit.
    let (first, last) = data[accepted..].split_at(127 * 232);
    sut.send(first).unwrap();
    sut.send(last).unwrap();
    sut.flush().unwrap();
    transfer(&mut sut, &mut peer);
    received.extend(read_all(&mut peer));
    assert!(received == [b"A".as_slice(), &data].concat());
}
