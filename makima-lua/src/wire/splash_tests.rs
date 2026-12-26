use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use makima_agent::{SnapshotLine, SpanStyle};
use makima_protocol::buffer::{BufferSnapshot, BufferUpdate};
use makima_protocol::method::{
    SPLASH_HIDE, SPLASH_SHOW, SPLASH_TAKEN, SPLASH_UPDATE, SYNC as SYNC_METHOD,
};
use makima_protocol::rpc::Request as RpcRequest;
use makima_protocol::splash::{SplashHide, SplashShow, SplashTaken, SplashUpdate};
use serde_json::{Value, from_value, json};
use test_case::test_case;

use super::*;
use crate::bundle::BUNDLE;
use crate::runtime::Request;
use crate::test_support::{
    EventHandleTestExt, HANG_GUARD, InMemoryFs, TEST_STATE_DIR, hostless_handle, poll_until,
    spawn_host_with_fs_for_tests,
};
use crate::{SPLASH_FADE, SplashFrame, SplashRow, SplashStyle};

const WIDTH: u16 = 4;
const HEIGHT: u16 = 1;
const FIRST: &str = "one ";
const SECOND: &str = "two ";
const NOT_A_FRAME: &str = "expected a splash frame";
const PACED: &str = "nobody took the frame before";

/// A worker in front of a host that is only its request queue. The test is
/// the client.
struct Probe {
    to_worker: flume::Sender<String>,
    lines: flume::Receiver<String>,
    requests: flume::Receiver<Request>,
    _host: flume::Sender<UiAction>,
}

/// What the host was asked to draw.
struct Asked {
    size: (u16, u16),
    elapsed_secs: f32,
    fade: f32,
}

impl Probe {
    fn start() -> Self {
        let (tx, requests) = flume::unbounded();
        let (host, actions) = flume::unbounded();
        let end = HostEnd {
            events: hostless_handle(tx.clone(), tx),
            ..HostEnd::from(actions)
        };
        let (to_worker, lines) = serve(end);
        Self {
            to_worker,
            lines,
            requests,
            _host: host,
        }
    }

    fn show(&self, show: u64, elapsed_secs: f32) {
        self.send(
            SPLASH_SHOW,
            &SplashShow {
                show,
                width: WIDTH,
                height: HEIGHT,
                elapsed_secs,
                animate: true,
            },
        );
    }

    fn take(&self, show: u64, version: Option<u64>) {
        self.send(SPLASH_TAKEN, &SplashTaken { show, version });
    }

    fn send(&self, method: &str, params: &impl Serialize) {
        let line = encode_notification(method, params).unwrap();
        self.to_worker.send(line).unwrap();
    }

    /// Has the host draw {frame}, or drop the request unanswered.
    fn draw(&self, frame: Result<Option<&str>, ()>) -> Asked {
        draw(&self.requests, frame)
    }

    fn update(&self) -> SplashUpdate {
        decode_update(&self.lines.recv_timeout(HANG_GUARD).unwrap())
    }

    /// Whether the host is asked for nothing once the worker is done with
    /// every message so far.
    fn is_quiet(&self) -> bool {
        let id = RequestId::Number(1);
        let request = RpcRequest::new(id, SYNC_METHOD, &()).unwrap();
        let line = Message::Request(request).encode().unwrap();
        self.to_worker.send(line).unwrap();
        let answer = self.lines.recv_timeout(HANG_GUARD).unwrap();
        assert!(matches!(
            Message::decode(&answer).unwrap(),
            Message::Response(_)
        ));
        self.requests.is_empty()
    }
}

fn serve(end: HostEnd) -> (flume::Sender<String>, flume::Receiver<String>) {
    let (to_client, lines) = flume::unbounded();
    let (to_worker, from_client) = flume::unbounded();
    thread::spawn(move || {
        smol::block_on(Worker::with_lines(end, from_client, to_client).serve());
    });
    (to_worker, lines)
}

fn draw(requests: &flume::Receiver<Request>, frame: Result<Option<&str>, ()>) -> Asked {
    let Request::SplashFrame(work) = requests.recv_timeout(HANG_GUARD).unwrap() else {
        panic!("{NOT_A_FRAME}");
    };
    let asked = Asked {
        size: (work.value().width, work.value().height),
        elapsed_secs: work.value().elapsed_secs,
        fade: work.value().fade,
    };
    work.finish(|request| {
        if let Ok(text) = frame {
            let _ = request.reply.send(text.map(|text| SplashFrame {
                width: WIDTH,
                height: HEIGHT,
                rows: vec![SplashRow {
                    glyphs: text.into(),
                    style: SplashStyle::Rgba {
                        fg: None,
                        bold: false,
                    },
                }],
            }));
        }
    });
    asked
}

fn decode_update(line: &str) -> SplashUpdate {
    let Ok(Message::Notification(notification)) = Message::decode(line) else {
        panic!("{NOT_A_FRAME}: {line}");
    };
    assert_eq!(notification.method, SPLASH_UPDATE);
    from_value(notification.params).unwrap()
}

fn is_snapshot(update: &SplashUpdate) -> bool {
    matches!(update.update, BufferUpdate::Snapshot(_))
}

fn text(lines: &[SnapshotLine]) -> String {
    lines
        .iter()
        .flat_map(|line| &line.spans)
        .map(|span| {
            assert_eq!(span.style, SpanStyle::Default);
            span.text.as_str()
        })
        .collect()
}

/// A client that stopped looking takes nothing, so it costs one frame.
#[test]
fn a_frame_waits_until_the_one_before_was_taken() {
    let probe = Probe::start();
    probe.show(1, 0.0);
    let first = probe.draw(Ok(Some(FIRST)));
    assert_eq!(first.size, (WIDTH, HEIGHT));
    assert!(first.fade < 1.0);
    assert!(is_snapshot(&probe.update()));
    assert!(probe.is_quiet(), "{PACED}");

    probe.take(1, Some(0));
    let second = probe.draw(Ok(Some(SECOND)));
    assert!(second.elapsed_secs > first.elapsed_secs);
    let BufferUpdate::Diff(diff) = probe.update().update else {
        panic!("the client has the first frame");
    };
    assert_eq!((diff.base, diff.version), (0, 1));
    assert!(probe.is_quiet(), "{PACED}");
}

/// The client paces the worker by taking frames, so it hears of one that
/// looks the same too.
#[test]
fn an_unchanged_frame_is_sent_without_lines() {
    let probe = Probe::start();
    probe.show(1, 0.0);
    probe.draw(Ok(Some(FIRST)));
    probe.update();
    probe.take(1, Some(0));
    probe.draw(Ok(Some(FIRST)));
    let BufferUpdate::Diff(diff) = probe.update().update else {
        panic!("the client has the first frame");
    };
    assert_eq!((diff.base, diff.version, diff.splices.len()), (0, 0, 0));
}

#[test]
fn a_hidden_splash_is_not_drawn() {
    let probe = Probe::start();
    probe.show(1, 0.0);
    probe.draw(Ok(Some(FIRST)));
    probe.update();
    probe.send(SPLASH_HIDE, &SplashHide { show: 1 });
    probe.take(1, Some(0));
    assert!(probe.is_quiet());
}

/// A tab that hides its splash late must not hide the next tab's.
#[test]
fn a_shown_splash_replaces_the_one_before() {
    let probe = Probe::start();
    probe.show(1, 0.0);
    probe.draw(Ok(Some(FIRST)));
    probe.update();
    probe.show(2, SPLASH_FADE.as_secs_f32());
    probe.send(SPLASH_HIDE, &SplashHide { show: 1 });
    let asked = probe.draw(Ok(Some(SECOND)));
    assert!(asked.elapsed_secs >= SPLASH_FADE.as_secs_f32());
    assert_eq!(asked.fade, 1.0);
    let update = probe.update();
    assert_eq!(update.show, 2);
    assert!(is_snapshot(&update));
}

#[test]
fn an_update_that_did_not_fit_is_followed_by_a_snapshot() {
    let probe = Probe::start();
    probe.show(1, 0.0);
    probe.draw(Ok(Some(FIRST)));
    probe.update();
    probe.take(1, None);
    probe.draw(Ok(Some(FIRST)));
    assert!(is_snapshot(&probe.update()));
}

/// A starved renderer misses a frame. One without anything to draw blanks
/// the splash and is left alone until it is shown again.
#[test]
fn a_slow_renderer_is_asked_again_and_a_dead_one_is_not() {
    let probe = Probe::start();
    probe.show(1, 0.0);
    probe.draw(Err(()));
    probe.draw(Ok(None));
    let SplashUpdate { update, .. } = probe.update();
    assert_eq!(
        update,
        BufferUpdate::Snapshot(BufferSnapshot {
            version: 0,
            lines: Vec::new(),
        })
    );
    probe.take(1, Some(0));
    assert!(probe.is_quiet());

    probe.show(2, 0.0);
    probe.draw(Ok(Some(FIRST)));
    assert_eq!(probe.update().show, 2);
}

#[test]
fn a_feed_brings_the_frames_and_hides_the_splash_once_dropped() {
    let (tx, requests) = flume::unbounded();
    let (_host, actions) = flume::unbounded();
    let loopback = Loopback::spawn(HostEnd {
        events: hostless_handle(tx.clone(), tx),
        ..HostEnd::from(actions)
    })
    .unwrap();
    let port = loopback.port();
    let settle = || port.sync().unwrap().recv_timeout(HANG_GUARD).unwrap();
    let mut feed = port.show_splash(WIDTH, HEIGHT, 0.0, true).unwrap();
    for shown in [FIRST, SECOND, SECOND] {
        draw(&requests, Ok(Some(shown)));
        settle();
        assert!(requests.is_empty(), "{PACED}");
        let lines = poll_until(NOT_A_FRAME, || feed.take());
        assert_eq!(text(&lines), shown);
    }
    draw(&requests, Ok(Some(FIRST)));
    drop(feed);
    settle();
    assert!(requests.is_empty());

    let feed = port.show_splash(WIDTH, HEIGHT, 0.0, true).unwrap();
    drop(loopback);
    assert!(feed.is_closed());
    assert!(port.show_splash(WIDTH, HEIGHT, 0.0, true).is_none());
}

/// The traffic of a bundled splash, for a client that takes each frame at
/// once.
#[test_case("default", 80, 24 ; "default_80x24")]
#[test_case("default", 200, 60 ; "default_200x60")]
#[test_case("matrix", 80, 24 ; "matrix_80x24")]
#[test_case("matrix", 200, 60 ; "matrix_200x60")]
#[test_case("aurora", 80, 24 ; "aurora_80x24")]
#[test_case("aurora", 200, 60 ; "aurora_200x60")]
#[ignore = "a measurement, run alone in an optimised build"]
fn splash_traffic(name: &str, width: u16, height: u16) {
    const MEASURED: Duration = Duration::from_secs(5);
    const SELECTION: &str = "splashes/selection.json";
    let fs = Arc::new(InMemoryFs::new());
    fs.seed(
        &Path::new(TEST_STATE_DIR).join(SELECTION),
        format!(r#"{{"name":"{name}"}}"#).into_bytes(),
    );
    let (handle, guard) =
        spawn_host_with_fs_for_tests(BUNDLE, &["splashes", "splashes_default"], fs, None);
    handle.wait_for_splash_frame(None);
    let (to_worker, lines) = serve(guard.host().into());
    let send = |method: &str, params: Value| {
        let line = encode_notification(method, &params).unwrap();
        to_worker.send(line).unwrap();
    };
    let show = SplashShow {
        show: 1,
        width,
        height,
        elapsed_secs: SPLASH_FADE.as_secs_f32(),
        animate: true,
    };
    send(SPLASH_SHOW, serde_json::to_value(show).unwrap());
    let started = Instant::now();
    let (mut frames, mut bytes, mut largest) = (0, 0, 0);
    while started.elapsed() < MEASURED {
        let line = lines.recv_timeout(HANG_GUARD).unwrap();
        let Message::Notification(notification) = Message::decode(&line).unwrap() else {
            panic!("{NOT_A_FRAME}");
        };
        if notification.method != SPLASH_UPDATE {
            continue;
        }
        frames += 1;
        bytes += line.len();
        largest = largest.max(line.len());
        let update = &notification.params["update"];
        send(
            SPLASH_TAKEN,
            json!({ "show": 1, "version": update["version"] }),
        );
    }
    let secs = started.elapsed().as_secs_f64();
    println!(
        "{name} {width}x{height}: {} bytes/frame (largest {largest}), {:.1} frames/s, {:.2} MB/s",
        bytes / frames,
        frames as f64 / secs,
        bytes as f64 / secs / 1e6,
    );
}
