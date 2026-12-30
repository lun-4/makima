use std::{
    io::{Read, Write},
    net::Ipv4Addr,
    thread,
    time::Duration,
};

use ukai_net::{ByteStream, Link, Net, Options, Relay};

const PATIENCE: Duration = Duration::from_secs(20);
const BIG: usize = 8 << 20;
/// Far more than the network and both queues hold.
const MORE_THAN_FITS: usize = 64 << 20;

fn node(seed: u8) -> Net {
    Net::start(Options {
        secret: [seed; 32],
        relay: Relay::Off,
        discovery: false,
        local_discovery: false,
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

#[test]
fn a_link_tells_whether_it_goes_through_a_relay() {
    let (desk, phone) = (node(1), node(2));
    let (at_desk, at_phone) = connect(&desk, &phone);
    let directness = at_phone.streams.directness();
    while !directness.recv_timeout(PATIENCE).unwrap() {}
    drop(at_desk);
    assert!(
        directness.iter().all(|is_direct| is_direct),
        "nobody uses a relay"
    );
}

fn open(from: &Link, accepted: &flume::Receiver<ByteStream>) -> (ByteStream, ByteStream) {
    let mut opened = from.streams.open().recv_timeout(PATIENCE).unwrap().unwrap();
    opened.writer.write_all(b"ask").unwrap();
    let mut taken = accepted.recv_timeout(PATIENCE).unwrap();
    let mut ask = [0; 3];
    taken.reader.read_exact(&mut ask).unwrap();
    assert_eq!(&ask, b"ask");
    (opened, taken)
}

#[test]
fn a_stream_carries_bytes_beside_the_lines() {
    let (desk, phone) = (node(1), node(2));
    let (at_desk, at_phone) = connect(&desk, &phone);
    let (opened, mut taken) = open(&at_desk, &at_phone.streams.accept());
    let sent: Vec<u8> = (0..BIG).map(|at| (at % 251) as u8).collect();
    let expected = sent.clone();
    let writer = thread::spawn(move || {
        taken.writer.write_all(&sent).unwrap();
        taken.writer.finish().unwrap();
    });
    at_phone.outgoing.send("line\n".to_owned()).unwrap();
    assert_eq!(at_desk.incoming.recv_timeout(PATIENCE).unwrap(), "line\n");
    let mut received = Vec::new();
    let mut reader = opened.reader;
    reader.read_to_end(&mut received).unwrap();
    assert!(received == expected);
    writer.join().unwrap();
}

#[test]
fn a_stream_that_is_cut_off_is_an_error_and_not_an_end() {
    let (desk, phone) = (node(1), node(2));
    let (at_desk, at_phone) = connect(&desk, &phone);
    let accepted = at_phone.streams.accept();
    let (mut opened, taken) = open(&at_desk, &accepted);
    drop(taken.writer);
    assert!(opened.reader.read_to_end(&mut Vec::new()).is_err());

    let (mut opened, _taken) = open(&at_desk, &accepted);
    phone.close();
    assert!(opened.reader.read_to_end(&mut Vec::new()).is_err());
}

#[test]
fn a_writer_waits_for_its_reader_and_stops_with_it() {
    let (desk, phone) = (node(1), node(2));
    let (at_desk, at_phone) = connect(&desk, &phone);
    let (opened, mut taken) = open(&at_desk, &at_phone.streams.accept());
    let (written, progress) = flume::unbounded();
    let writer = thread::spawn(move || {
        let chunk = vec![0; 1 << 20];
        for _ in 0..MORE_THAN_FITS / chunk.len() {
            taken.writer.write_all(&chunk)?;
            let _ = written.send(());
        }
        taken.writer.finish()
    });
    progress.recv_timeout(PATIENCE).unwrap();
    drop(opened.reader);
    assert!(writer.join().unwrap().is_err());
}

/// It could keep the link, and all that waits in it, for as long as it likes.
#[test]
fn a_dropped_link_ends_though_its_peer_reads_nothing() {
    const FILLS_THE_QUEUE: usize = 1024;
    let (desk, phone) = (node(1), node(2));
    let (at_desk, at_phone) = connect(&desk, &phone);
    let small = std::iter::repeat_n("x\n".to_owned(), FILLS_THE_QUEUE);
    let big = std::iter::repeat_n(format!("{}\n", "x".repeat(BIG)), 3);
    for line in small.chain(big) {
        at_desk.outgoing.send(line).unwrap();
    }
    drop(at_desk);
    // Fewer than a link takes streams that nobody accepts.
    let (_waits, never) = flume::bounded::<()>(0);
    let ended = (0..80).any(|_| {
        let _ = never.recv_timeout(PATIENCE / 80);
        let opened = at_phone.streams.open().recv_timeout(PATIENCE).unwrap();
        opened.is_err()
    });
    assert!(ended, "the link is still open");
}

#[test]
fn a_first_line_without_an_end_is_not_kept() {
    let (desk, phone) = (node(1), node(2));
    desk.learn(phone.address());
    let dialed = desk.dial(phone.address().node());
    let dialed = dialed.recv_timeout(PATIENCE).unwrap().unwrap();
    dialed.outgoing.send("x".repeat(BIG) + "\n").unwrap();
    let accepted = phone.links().recv_timeout(PATIENCE).unwrap();
    let heard = accepted.incoming.recv_timeout(PATIENCE);
    assert_eq!(heard, Err(flume::RecvTimeoutError::Disconnected));
}
