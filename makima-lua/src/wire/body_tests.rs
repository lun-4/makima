use std::sync::atomic::{AtomicBool, Ordering};

use makima_agent::session::SessionEventPump;
use makima_agent::test_util::MockBackend;
use makima_agent::tools::ToolRegistry;
use makima_agent::{
    AgentEvent, AgentLimits, AgentManagerHandle, BufferSnapshot, Envelope, EventSender, SpanStyle,
};
use makima_config::ToolOutputLines;
use makima_highlight::{HighlightTheme, Rgb, Theme, current_theme, set_theme};
use makima_protocol::method::APPEARANCE;
use makima_protocol::rpc::Notification;
use makima_providers::{ContentBlock, Message as ModelMessage, Role};
use serde_json::json;
use test_case::test_case;

use super::call::HostBridge;
use super::convert::wire_appearance;
use super::*;
use crate::bundle::BUNDLE;
use crate::test_support::{HANG_GUARD, hostless_handle, poll_until};
use crate::{SessionSource, ToolBodyRequest};

const PLUGIN: &str = "painter";
const SESSION: &str = "session";
const CALL: &str = "call-1";
const UNKNOWN: &str = "call-2";
const OUTPUT: &str = "painted";
const ACCENT: &str = "accent";
const RED: Rgb = (255, 0, 0);
const BLUE: Rgb = (0, 0, 255);

/// Draws its output in the accent colour. A click appends the clicked row.
const PAINTER: &str = r##"
makima.api.register_tool({
  name = "paint", description = "paints", schema = { type = "object", properties = {} },
  audiences = { "main" },
  handler = function() return "" end,
  restore = function(_, output)
    local buf = makima.ui.buf()
    buf:line({ { output, { fg = makima.ui.theme_color("accent") } } })
    buf:on("click", function(ev) buf:line({ { "row " .. ev.row } }) end)
    return buf
  end,
})
"##;

/// A real host with a session that finished one call.
struct Fixture {
    loopback: Loopback,
    received: flume::Receiver<Envelope>,
    event_tx: EventSender,
    _host: PluginHost,
    _stream: flume::Sender<Envelope>,
}

impl Fixture {
    fn new() -> Self {
        let host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
        host.load_source(PLUGIN, PAINTER).unwrap();
        let loopback = Loopback::spawn(&host).unwrap();
        let history = vec![
            ModelMessage {
                role: Role::Assistant,
                content: vec![ContentBlock::tool_use(CALL, "paint", json!({}))],
                ..Default::default()
            },
            ModelMessage {
                role: Role::User,
                content: vec![ContentBlock::ToolResult {
                    tool_use_id: CALL.into(),
                    content: OUTPUT.into(),
                    is_error: false,
                }],
                ..Default::default()
            },
        ];
        let manager = AgentManagerHandle::new(AgentLimits::default()).unwrap();
        let root =
            smol::block_on(manager.create_root(history, None, Box::new(MockBackend::STRICT)))
                .unwrap();
        let (stream, raw) = flume::unbounded();
        loopback.port().serve_for_test(
            SESSION.into(),
            SessionSource::new(root, &SessionEventPump::new(raw)),
        );
        let (event_tx, received) = flume::unbounded();
        Self {
            loopback,
            received,
            event_tx: EventSender::new(event_tx),
            _host: host,
            _stream: stream,
        }
    }

    fn set_accent(&self, accent: Rgb) {
        set_theme(themed(accent));
        self.loopback
            .port()
            .set_appearance(ToolOutputLines::DEFAULT);
    }

    /// The flag that is set until the request is over.
    fn request(&self, id: &str, theme: u64) -> Arc<AtomicBool> {
        let restoring = Arc::new(AtomicBool::new(true));
        self.loopback.port().request_tool_body(
            request(id, Vec::new(), theme),
            self.event_tx.clone().into(),
            Some(RestoreBatch::new(Arc::clone(&restoring))),
        );
        restoring
    }

    fn next_body(&self) -> (BufferSnapshot, Option<u64>) {
        loop {
            if let AgentEvent::ToolSnapshot {
                call,
                snapshot,
                theme_gen,
            } = self.received.recv_timeout(HANG_GUARD).unwrap().event
            {
                assert_eq!(call.id, CALL);
                return (snapshot, theme_gen);
            }
        }
    }
}

fn themed(accent: Rgb) -> HighlightTheme {
    HighlightTheme::new(Theme::default(), [(ACCENT.to_owned(), accent)])
}

fn request(id: &str, clicks: Vec<usize>, theme: u64) -> ToolBodyRequest {
    ToolBodyRequest {
        id: id.into(),
        agent: None,
        clicks,
        theme,
        header_only: false,
    }
}

fn accent_of(body: &BufferSnapshot) -> Option<Rgb> {
    match &body.lines[0].spans[0].style {
        SpanStyle::Inline(style) => style.fg,
        SpanStyle::Default | SpanStyle::Named(_) => None,
    }
}

#[test]
fn a_body_requested_twice_arrives_twice_and_the_same() {
    let fixture = Fixture::new();
    for theme in [1, 2] {
        fixture.request(CALL, theme);
    }
    let (first, first_theme) = fixture.next_body();
    let (second, second_theme) = fixture.next_body();
    assert_eq!(first.text(), OUTPUT);
    assert_eq!(second.text(), OUTPUT);
    let mut themes = [first_theme, second_theme];
    themes.sort();
    assert_eq!(themes, [Some(1), Some(2)]);
}

#[test]
fn a_body_for_an_unknown_call_ends_without_one() {
    let fixture = Fixture::new();
    let restoring = fixture.request(UNKNOWN, 0);
    poll_until("the restore spinner to stop", || {
        (!restoring.load(Ordering::Relaxed)).then_some(())
    });
    assert!(fixture.received.is_empty());
}

#[test]
fn a_theme_change_redraws_the_body_in_the_new_colours() {
    let fixture = Fixture::new();
    for (theme, accent) in [(1, RED), (2, BLUE)] {
        fixture.set_accent(accent);
        fixture.request(CALL, theme);
        let (body, drawn_for) = fixture.next_body();
        assert_eq!(accent_of(&body), Some(accent));
        assert_eq!(drawn_for, Some(theme));
    }
}

/// Nothing keeps the call warm here, so the click comes back as a body with
/// every click replayed.
#[test_case(false ; "following_the_buffer")]
#[test_case(true ; "detached")]
fn a_click_on_a_cold_call_comes_back_as_a_fresh_body(detached: bool) {
    const THEME: u64 = 7;
    let fixture = Fixture::new();
    fixture.loopback.port().click_tool(
        ToolClickRequest {
            row: 2,
            body: request(CALL, vec![1, 2], THEME),
            detached,
        },
        fixture.event_tx.clone().into(),
    );
    let (body, theme) = fixture.next_body();
    assert_eq!(body.text(), format!("{OUTPUT}\nrow 1\nrow 2"));
    assert_eq!(theme, Some(THEME));
}

/// The client may be a theme ahead of its messages, which must not undo it
/// when both share a process.
#[test_case(true, RED ; "worker_of_its_own")]
#[test_case(false, BLUE ; "in_the_clients_process")]
fn an_appearance_installs_only_a_theme_of_its_own(own_theme: bool, expected: Rgb) {
    let (requests, _requests) = flume::unbounded();
    let host = hostless_handle(requests.clone(), requests);
    let mut worker = HostBridge::new(host, SessionHost::default(), own_theme);
    let sent = wire_appearance(&themed(RED), ToolOutputLines::DEFAULT).unwrap();
    set_theme(themed(BLUE));
    let told = Notification::new(APPEARANCE, &sent).unwrap();
    worker.perform(None, told).unwrap();
    assert_eq!(current_theme().colors().get(ACCENT), Some(&expected));
}
