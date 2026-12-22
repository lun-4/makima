use std::{net::Ipv4Addr, time::Duration};

use ukai_net::{Link, Net, Options, Relay};

const PATIENCE: Duration = Duration::from_secs(20);

fn node(seed: u8) -> Net {
    Net::start(Options {
        secret: [seed; 32],
        relay: Relay::Off,
        discovery: false,
        bind: Some((Ipv4Addr::LOCALHOST, 0).into()),
    })
    .unwrap()
}

fn connect(from: &Net, to: &Net) -> (Link, Link) {
    from.learn(to.address());
    let dialed = from.dial(to.address().node());
    let dialed = dialed.recv_timeout(PATIENCE).unwrap().unwrap();
    dialed.outgoing.send("first\n".to_owned()).unwrap();
    let accepted = to.links().recv_timeout(PATIENCE).unwrap();
    assert_eq!(accepted.incoming.recv_timeout(PATIENCE).unwrap(), "first\n");
    (dialed, accepted)
}

#[test]
fn lines_cross_both_ways_and_name_the_peer() {
    let (desk, phone) = (node(1), node(2));
    let (at_desk, at_phone) = connect(&desk, &phone);
    assert_eq!(at_phone.peer, desk.address().node());
    assert_eq!(at_desk.peer, phone.address().node());
    at_phone.outgoing.send("answer\n".to_owned()).unwrap();
    assert_eq!(at_desk.incoming.recv_timeout(PATIENCE).unwrap(), "answer\n");
}

#[test]
fn a_dropped_link_delivers_what_was_sent_and_then_ends() {
    let (desk, phone) = (node(1), node(2));
    let (at_desk, at_phone) = connect(&desk, &phone);
    for number in 0..100 {
        at_phone.outgoing.send(format!("{number}\n")).unwrap();
    }
    drop(at_phone);
    let received: Vec<String> = at_desk.incoming.iter().collect();
    assert_eq!(received.len(), 100);
    assert_eq!(received[99], "99\n");
}

#[test]
fn a_node_that_stops_ends_its_links() {
    let (desk, phone) = (node(1), node(2));
    let (at_desk, _at_phone) = connect(&desk, &phone);
    drop(phone);
    assert!(at_desk.incoming.recv_timeout(PATIENCE).is_err());
    assert!(at_desk.incoming.is_disconnected());
}
