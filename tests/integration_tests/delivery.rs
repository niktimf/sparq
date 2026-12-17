use assert2::{assert, check};
use rstest::rstest;

use crate::support::delivery::{
    configure, expect_empty, expect_message, messages, one_packet, retry, Link, Mode,
};
use crate::support::session;

#[test]
fn only_bob_receives_ping_and_only_alice_receives_pong() {
    let (mut alice, to_bob) = session();
    let (mut bob, to_alice) = session();
    alice.update(0).unwrap();
    bob.update(0).unwrap();

    alice.send(b"ping").unwrap();
    alice.flush().unwrap();
    expect_empty(&mut alice);
    expect_empty(&mut bob);
    assert!(alice.wait_snd() == 1);

    bob.input(&one_packet(&to_bob)).unwrap();
    expect_message(&mut bob, b"ping");
    expect_empty(&mut bob);
    expect_empty(&mut alice);

    bob.send(b"pong").unwrap();
    bob.flush().unwrap();
    assert!(bob.wait_snd() == 1);
    alice.input(&one_packet(&to_alice)).unwrap();
    expect_message(&mut alice, b"pong");

    alice.flush().unwrap();
    bob.input(&one_packet(&to_bob)).unwrap();
    check!(alice.wait_snd() == 0);
    check!(bob.wait_snd() == 0);
    expect_empty(&mut alice);
    expect_empty(&mut bob);
}

#[rstest]
#[case::zero(0)]
#[case::signed_boundary((1 << 31) - 100)]
#[case::clock_wrap(u32::MAX - 99)]
fn losing_the_request_and_then_its_ack_still_delivers_one_copy(#[case] start: u32) {
    let (mut alice, to_bob) = session();
    let (mut bob, to_alice) = session();
    alice.update(start).unwrap();
    bob.update(start).unwrap();
    alice.send(b"ping").unwrap();
    alice.flush().unwrap();

    drop(one_packet(&to_bob));
    expect_empty(&mut bob);
    let first_retry = retry(&mut alice, &to_bob, start);
    bob.update(first_retry).unwrap();
    bob.input(&one_packet(&to_bob)).unwrap();
    expect_message(&mut bob, b"ping");
    bob.flush().unwrap();

    drop(one_packet(&to_alice));
    assert!(alice.wait_snd() == 1);
    let second_retry = retry(&mut alice, &to_bob, first_retry);
    bob.update(second_retry).unwrap();
    bob.input(&one_packet(&to_bob)).unwrap();
    expect_empty(&mut bob);
    bob.flush().unwrap();
    alice.input(&one_packet(&to_alice)).unwrap();

    check!(alice.wait_snd() == 0);
    check!(bob.wait_snd() == 0);
    alice.update(second_retry.wrapping_add(2_000)).unwrap();
    check!(to_bob.take().is_empty());
    expect_empty(&mut alice);
}

#[test]
fn a_duplicated_second_packet_waits_for_the_first_and_is_delivered_once() {
    let (mut alice, to_bob) = session();
    let (mut bob, to_alice) = session();
    alice.set_nodelay(false, 20, 0, true);
    alice.update(0).unwrap();
    bob.update(0).unwrap();
    alice.send(b"first").unwrap();
    alice.flush().unwrap();
    alice.send(b"second").unwrap();
    alice.flush().unwrap();
    let packets = to_bob.take();
    assert!(let [first, second] = packets.as_slice());

    bob.input(second).unwrap();
    bob.input(second).unwrap();
    expect_empty(&mut bob);
    bob.input(first).unwrap();

    expect_message(&mut bob, b"first");
    expect_message(&mut bob, b"second");
    expect_empty(&mut bob);

    alice.send(b"third").unwrap();
    alice.flush().unwrap();
    bob.input(&one_packet(&to_bob)).unwrap();
    expect_message(&mut bob, b"third");
    expect_empty(&mut bob);
    bob.flush().unwrap();
    alice.input(&one_packet(&to_alice)).unwrap();
    assert!(alice.wait_snd() == 0);
}

#[rstest]
#[case::default(Mode::Default, 20)]
#[case::normal(Mode::Normal, 20)]
#[case::fast(Mode::Fast, 20)]
#[case::heavy_loss_default(Mode::Default, 4)]
#[case::heavy_loss_normal(Mode::Normal, 4)]
#[case::heavy_loss_fast(Mode::Fast, 4)]
fn both_peers_receive_a_thousand_messages_in_order_despite_loss(
    #[case] mode: Mode,
    #[case] lose_every: usize,
) {
    let (mut alice, to_bob) = session();
    let (mut bob, to_alice) = session();
    configure(&mut alice, &mut bob, mode);
    let requests = messages(b"ping");
    let replies = messages(b"pong");
    let mut forward = Link::new("Alice -> Bob", to_bob);
    let mut backward = Link::new("Bob -> Alice", to_alice);

    for request in &requests {
        alice.send(request).unwrap();
    }
    for now in (0..120_000).step_by(10) {
        alice.update(now).unwrap();
        bob.update(now).unwrap();
        let before = forward.received.len();
        forward.deliver(&mut bob, now, lose_every);
        backward.deliver(&mut alice, now, lose_every);
        for reply in &replies[before..forward.received.len()] {
            bob.send(reply).unwrap();
        }
        if alice.wait_snd() == 0 && bob.wait_snd() == 0 {
            break;
        }
    }

    check!(forward.received == requests);
    check!(backward.received == replies);
    check!(forward.transmitted >= lose_every);
    check!(backward.transmitted >= lose_every);
    check!(alice.wait_snd() == 0);
    check!(bob.wait_snd() == 0);
    expect_empty(&mut alice);
    expect_empty(&mut bob);
}
