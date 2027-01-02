use std::sync::Arc;
use std::time::Duration;

use crossterm::event::{KeyCode, KeyModifiers};
use makima_agent::ModeDefSpec;
use makima_agent::tools::ToolRegistry;
use makima_agent::types::InlineStyle;
use makima_agent::{AgentId, SnapshotLine, SpanStyle};
use makima_commands::{
    ArgumentKind, CommandArguments, CommandBehavior, CommandDocs, CommandError, CommandFuture,
    CommandInvocation, CommandOutcome, CommandRegistry, CommandSpec, CompletionPolicy,
    PositionalArgument, Producer, ProducerPrecedence, Registration, TargetCapabilities,
};
use makima_protocol::method::{BAR, COMMANDS_LIST, HINTS, KEYMAPS, MODES_LIST, TOAST, UI_ACTION};
use test_case::test_case;

use super::surface::mode_list;
use super::*;
use crate::api::keymap::{KeymapRhs, KeymapWriter};
use crate::api::ui::bar::BarWriter;
use crate::api::ui::toast::ToastWriter;
use crate::api::util::command::{HintEntries, HintWriter};
use crate::bundle::BUNDLE;
use crate::command_menu::MenuSource;
use crate::published::Published;
use crate::test_support::{
    HANG_GUARD, RequestProbe, block_on_bounded, poll_until, probed_event_handle, run_command,
};
use crate::ui_sink::NO_UI_ERR;
use crate::{
    BarEntry, BarItem, BarRow, BarScope, BarSide, BarSpan, BarSpanKind, BarTruncate, BuiltinAction,
    HintReader, KeymapEntry, NoticeLevel, ToastEntry, ToastEvent, ToastScope, ToastSpec,
};

const PLUGIN: &str = "owner";
const OLD: &str = "old";
const NEW: &str = "new";
const HANDLE: u32 = 6;
const TOAST_ID: u32 = 9;
const TOASTY: &str = "toasty";
const TOAST_BODY: &str = "saved";
const OPENED: &str = "opened";
/// Opens a toast and shows the outcome as a hint.
const TOASTY_SOURCE: &str = r#"
makima.api.register_command({
  name = "/toasty",
  description = "opens a toast",
  tui_only = false,
  handler = function()
    local toast, err = makima.ui.toast({ body = "saved" })
    makima.ui.set_status_hint({ { "toast", toast and "opened" or err } })
  end,
})
"#;

/// A host without surfaces, for the tests that are about actions alone.
impl From<flume::Receiver<UiAction>> for HostEnd {
    fn from(actions: flume::Receiver<UiAction>) -> Self {
        Self {
            actions,
            pushed: Vec::new(),
            toasts: ToastReader::empty(),
            events: probed_event_handle().0,
            sessions: SessionHost::default(),
            provider_stale: Arc::default(),
            own_theme: false,
            edits_in_place: false,
        }
    }
}

/// The Lua thread's ends of every surface.
struct Host {
    actions: flume::Sender<UiAction>,
    actions_rx: flume::Receiver<UiAction>,
    keymaps: KeymapWriter,
    hints: HintWriter,
    bars: BarWriter,
    toasts: ToastWriter,
    commands: Producer,
    readers: Surfaces,
    events: EventHandle,
    probe: RequestProbe,
}

impl Host {
    fn new() -> Self {
        let (actions, actions_rx) = flume::unbounded();
        let (keymaps, keymap_reader) = KeymapWriter::new();
        let (hints, hint_reader) = HintWriter::new();
        let (bars, bar_reader) = BarWriter::new();
        let (toasts, toast_reader) = ToastWriter::new();
        let registry = CommandRegistry::new();
        let (events, probe) = probed_event_handle();
        Self {
            actions,
            actions_rx,
            keymaps,
            hints,
            bars,
            toasts,
            commands: registry.create_producer(ProducerPrecedence::Plugin),
            readers: Surfaces {
                mcp: McpReader::default(),
                keymaps: keymap_reader,
                hints: hint_reader,
                bars: bar_reader,
                toasts: toast_reader,
                commands: CommandMenuReader::of(registry),
            },
            events,
            probe,
        }
    }

    fn end(&self) -> HostEnd {
        HostEnd::new(self.actions_rx.clone(), &self.readers, self.events.clone())
    }

    fn attach(&self) -> Loopback {
        Loopback::spawn(self.end()).unwrap()
    }

    fn publish_all(&self, text: &str) {
        self.keymaps.publish(keymaps(text));
        self.hints.publish(hints(text));
        self.bars.publish(bars(text));
        self.toasts.publish(toasts(text));
        self.commands.replace(commands(text)).unwrap();
    }

    fn define_mode(&self, name: &str) {
        let spec = ModeDefSpec {
            name: name.into(),
            tools: Some(vec![name.into()]),
            ..ModeDefSpec::default()
        };
        self.events.mode_registry().define(spec).unwrap();
    }

    fn publish(&self, method: &str, text: &str) {
        match method {
            KEYMAPS => self.keymaps.publish(keymaps(text)),
            HINTS => self.hints.publish(hints(text)),
            BAR => self.bars.publish(bars(text)),
            TOAST => self.toasts.publish(toasts(text)),
            COMMANDS_LIST => self.commands.replace(commands(text)).unwrap(),
            MODES_LIST => self.define_mode(text),
            _ => panic!("{method} is no surface"),
        }
    }
}

fn keymaps(desc: &str) -> Vec<KeymapEntry> {
    [
        (KeyCode::Char('t'), KeyModifiers::CONTROL),
        (KeyCode::Tab, KeyModifiers::SHIFT),
        (KeyCode::F(5), KeyModifiers::ALT | KeyModifiers::CONTROL),
        (KeyCode::Char('A'), KeyModifiers::NONE),
    ]
    .into_iter()
    .zip(1..)
    .map(|((key, modifiers), id)| KeymapEntry {
        key,
        modifiers,
        desc: desc.into(),
        plugin: PLUGIN.into(),
        id,
        wakes_agent: id == 1,
        rhs: match id {
            2 => KeymapRhs::Action(BuiltinAction::ToggleMode),
            4 => KeymapRhs::Released,
            _ => KeymapRhs::Callback,
        },
    })
    .collect()
}

fn hints(label: &str) -> HintEntries {
    vec![(PLUGIN.into(), vec![("q".into(), label.into())])]
}

fn bars(text: &str) -> Vec<Arc<BarEntry>> {
    let full = BarItem {
        bar: BarRow::Top,
        side: BarSide::Right,
        order: -3,
        content: vec![
            BarSpan {
                kind: BarSpanKind::Text(text.into()),
                style: SpanStyle::Named("accent".into()),
                bold: true,
                dim: false,
                id: Some("segment".into()),
            },
            BarSpan {
                kind: BarSpanKind::Spinner,
                style: SpanStyle::Default,
                bold: false,
                dim: true,
                id: None,
            },
            BarSpan {
                kind: BarSpanKind::CountdownTo(1_700_000_000_123),
                style: SpanStyle::Inline(InlineStyle {
                    fg: Some((1, 2, 3)),
                    bold: true,
                    ..InlineStyle::default()
                }),
                bold: false,
                dim: false,
                id: None,
            },
            BarSpan {
                kind: BarSpanKind::ElapsedSince(7),
                style: SpanStyle::Default,
                bold: false,
                dim: false,
                id: None,
            },
        ],
        shorter: vec![vec![BarSpan {
            kind: BarSpanKind::Text("short".into()),
            style: SpanStyle::Default,
            bold: false,
            dim: false,
            id: Some("segment".into()),
        }]],
        joined: true,
        over_tasks: true,
        priority: 70,
        truncate: Some(BarTruncate::Start),
        min_width: 8,
        pinned: true,
        scope: BarScope::Session("session".into()),
        provider_scoped: true,
    };
    let plain = BarItem {
        bar: BarRow::Bottom,
        side: BarSide::Left,
        truncate: None,
        scope: BarScope::Agent(AgentId::generate()),
        ..full.clone()
    };
    [full, plain]
        .into_iter()
        .zip(HANDLE..)
        .map(|(item, handle)| {
            Arc::new(BarEntry {
                handle,
                plugin: PLUGIN.into(),
                id: handle.to_string(),
                clickable: handle == HANDLE,
                item,
            })
        })
        .collect()
}

fn toasts(text: &str) -> Vec<Arc<ToastEntry>> {
    let full = ToastSpec {
        level: NoticeLevel::Warn,
        title: Some(text.into()),
        body: SnapshotLine::plain(text.into()),
        timeout: Some(Duration::from_millis(4500)),
        dismissible: false,
        scope: ToastScope::Session("session".into()),
    };
    let lasting = ToastSpec {
        title: None,
        timeout: None,
        dismissible: true,
        scope: ToastScope::Global,
        ..full.clone()
    };
    [full, lasting]
        .into_iter()
        .zip(TOAST_ID..)
        .map(|(spec, id)| Arc::new(ToastEntry { id, epoch: 2, spec }))
        .collect()
}

struct Nothing;

impl CommandBehavior for Nothing {
    fn execute(&self, _: CommandInvocation) -> CommandFuture<Result<CommandOutcome, CommandError>> {
        Box::pin(async { Ok(CommandOutcome::Completed) })
    }
}

/// Every kind of argument, with a policy the wire keeps as it is.
fn commands(summary: &str) -> Vec<Registration> {
    let choices: Arc<[Arc<str>]> = [OLD.into(), NEW.into()].into();
    let mut arguments: Vec<_> = [
        ArgumentKind::String,
        ArgumentKind::Integer,
        ArgumentKind::Enum(Arc::clone(&choices)),
        ArgumentKind::enum_with_default(choices, OLD),
        ArgumentKind::File,
        ArgumentKind::Directory,
        ArgumentKind::Model,
    ]
    .into_iter()
    .map(|kind| {
        PositionalArgument::required(
            kind.type_name().to_owned() + kind.default_value().unwrap_or_default(),
            kind,
        )
    })
    .collect();
    arguments[0].completion = CompletionPolicy::Disabled;
    if let Some(last) = arguments.last_mut() {
        last.optional = true;
        last.variadic = true;
    }
    let count = arguments.len();
    let registration = |name: &str, arguments, argument_completions| Registration {
        spec: CommandSpec {
            name: name.into(),
            aliases: [Arc::from(format!("{name}-alias"))].into(),
            arguments,
            docs: CommandDocs {
                summary: summary.into(),
                argument_hint: None,
            },
            required_capabilities: TargetCapabilities::ALL,
        },
        behavior: Arc::new(Nothing),
        argument_completions,
    };
    vec![
        registration(
            "/typed",
            CommandArguments::Positional(arguments.into()),
            vec![None; count],
        ),
        registration(
            "/raw",
            CommandArguments::named_raw(true, "text"),
            Vec::new(),
        ),
    ]
}

fn assert_same(shown: &Surfaces, published: &Surfaces) {
    assert_eq!(
        shown.keymaps.load().entries,
        published.keymaps.load().entries
    );
    assert_eq!(
        shown.hints.load_full().entries,
        published.hints.load_full().entries
    );
    assert_eq!(shown.bars.load_full(), published.bars.load_full());
    assert_eq!(
        shown.toasts.load_full().entries,
        published.toasts.load_full().entries
    );
    assert_eq!(shown.commands.load(), published.commands.load());
}

fn wait_for<T>(published: &Published<T>, done: impl Fn(&T) -> bool) {
    block_on_bounded(async {
        loop {
            let changed = published.changed();
            if done(&published.load()) {
                return;
            }
            changed.await;
        }
    });
}

/// Nothing is awaited after `attach`: this is what the first frame reads.
#[test]
fn a_client_that_attaches_late_starts_with_every_surface() {
    let host = Host::new();
    host.publish_all(OLD);
    host.publish_all(NEW);
    assert_same(&host.attach().surfaces(), &host.readers);
}

#[test]
fn each_surface_follows_its_plugin() {
    let host = Host::new();
    let loopback = host.attach();
    let shown = loopback.surfaces();
    host.publish_all(NEW);
    wait_for(&shown.keymaps.0, |keymaps| !keymaps.entries.is_empty());
    wait_for(&shown.hints.0, |hints| !hints.entries.is_empty());
    wait_for(&shown.bars.0, |bars| !bars.items.is_empty());
    wait_for(&shown.toasts.snapshot, |toasts| !toasts.entries.is_empty());
    let MenuSource::Sent(menu) = &shown.commands.0 else {
        panic!("a client has no registry");
    };
    wait_for(menu, |menu| !menu.commands.is_empty());
    assert_same(&shown, &host.readers);
}

#[test]
fn the_modes_follow_their_registry() {
    let host = Host::new();
    let loopback = host.attach();
    let port = loopback.port();
    let registered = || mode_list(&host.events);
    assert_eq!(*port.modes(), registered());
    host.define_mode(NEW);
    poll_until("the client has the new mode", || {
        port.modes()
            .modes
            .iter()
            .any(|mode| mode.id == NEW)
            .then_some(())
    });
    assert_eq!(*port.modes(), registered());
}

/// `/reload` builds a new host and a new loopback while the old ones may
/// still wind down.
#[test]
fn a_new_host_never_shows_what_the_old_one_published() {
    let old = Host::new();
    old.publish_all(OLD);
    let old_loopback = old.attach();
    let new = Host::new();
    new.publish_all(NEW);
    let new_loopback = new.attach();
    old.publish_all(OLD);
    let shown = old_loopback.surfaces();
    let latest = old.readers.bars.load_full().generation;
    wait_for(&shown.bars.0, |bars| bars.generation == latest);
    assert_same(&new_loopback.surfaces(), &new.readers);
}

fn next_method(from_worker: &flume::Receiver<String>) -> String {
    let line = from_worker.recv_timeout(HANG_GUARD).unwrap();
    match Message::decode(&line).unwrap() {
        Message::Notification(notification) => notification.method,
        other => panic!("expected a notification: {other:?}"),
    }
}

#[test_case(KEYMAPS)]
#[test_case(HINTS)]
#[test_case(BAR)]
#[test_case(TOAST)]
#[test_case(COMMANDS_LIST)]
#[test_case(MODES_LIST)]
fn only_a_changed_surface_is_sent(method: &str) {
    let host = Host::new();
    host.publish_all(OLD);
    let (to_client, from_worker) = flume::unbounded();
    let (_to_worker, from_client) = flume::unbounded();
    let end = host.end();
    thread::spawn(move || {
        smol::block_on(Worker::with_lines(end, from_client, to_client).serve());
    });
    // The worker looks at every surface before it sends an action, so a
    // notice marks the point where whatever was due has been sent.
    let mark = || {
        let notice = UiAction::Notice {
            text: String::new(),
            level: NoticeLevel::Info,
        };
        host.actions.send(notice).unwrap();
    };
    let mut greeting: Vec<String> = (0..6).map(|_| next_method(&from_worker)).collect();
    greeting.sort();
    let mut every = [KEYMAPS, HINTS, BAR, TOAST, COMMANDS_LIST, MODES_LIST];
    every.sort();
    assert_eq!(greeting, every);

    host.keymaps.publish(keymaps(OLD));
    host.hints.publish(hints(OLD));
    host.toasts.publish(toasts(OLD));
    host.commands.replace(commands(OLD)).unwrap();
    mark();
    assert_eq!(next_method(&from_worker), UI_ACTION);

    host.publish(method, NEW);
    mark();
    assert_eq!(next_method(&from_worker), method);
    assert_eq!(next_method(&from_worker), UI_ACTION);
}

/// A menu opens at the bar item it names.
#[test]
fn bars_arrive_before_the_action_that_follows_them() {
    let host = Host::new();
    let loopback = host.attach();
    let (shown, actions) = (loopback.surfaces(), loopback.actions());
    for _ in 0..50 {
        host.bars.publish(Vec::new());
        let bar_generation = host.readers.bars.load_full().generation;
        host.actions
            .send(UiAction::Notice {
                text: NEW.into(),
                level: NoticeLevel::Info,
            })
            .unwrap();
        actions.recv_timeout(HANG_GUARD).unwrap();
        assert_eq!(shown.bars.load_full().generation, bar_generation);
    }
}

#[test]
fn bar_clicks_reach_the_host() {
    let host = Host::new();
    let loopback = host.attach();
    let span = Some("segment".to_owned());
    loopback.port().click_region(HANDLE, span.clone());
    let clicked = poll_until("bar click", || host.probe.try_recv_bar_click());
    assert_eq!(clicked, (HANDLE, span));
}

#[test_case(ToastEvent::Dismissed ; "dismissed")]
#[test_case(ToastEvent::Expired { epoch: 3 } ; "expired")]
fn toast_events_reach_the_host(event: ToastEvent) {
    let host = Host::new();
    let loopback = host.attach();
    loopback.port().toast_event(TOAST_ID, event.clone());
    let reported = poll_until("toast event", || host.probe.try_recv_toast_event());
    assert_eq!(reported, (TOAST_ID, event));
}

#[test]
fn a_dropped_client_leaves_the_surfaces_for_the_next_one() {
    let host = Host::new();
    let gone = host.attach();
    let handle = gone.port();
    drop(gone);
    handle.click_region(HANDLE, None);
    host.publish_all(NEW);
    assert_same(&host.attach().surfaces(), &host.readers);
}

fn hint_after_toasty(host: &PluginHost, hints: &HintReader) -> String {
    run_command(&host.command_registry(), "/toasty", 0, None)
        .recv_timeout(HANG_GUARD)
        .expect("command finished")
        .expect("command succeeded");
    let shown = hints.load_full();
    shown.entries[0].1[0].1.clone()
}

/// Without a client, `makima.ui.toast` answers as it does without a renderer.
#[test]
fn lua_opens_toasts_only_while_a_client_is_attached() {
    let host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
    host.load_source(TOASTY, TOASTY_SOURCE).unwrap();
    let hints = host.hint_reader();
    assert_eq!(hint_after_toasty(&host, &hints), NO_UI_ERR);

    let loopback = Loopback::spawn(&host).unwrap();
    let shown = loopback.surfaces().toasts;
    assert_eq!(hint_after_toasty(&host, &hints), OPENED);
    wait_for(&shown.snapshot, |toasts| toasts.entries.len() == 1);
    let toast = Arc::clone(&shown.load_full().entries[0]);
    assert_eq!(toast.spec.body, SnapshotLine::plain(TOAST_BODY.into()));

    loopback.port().toast_event(toast.id, ToastEvent::Dismissed);
    wait_for(&shown.snapshot, |toasts| toasts.entries.is_empty());

    drop(loopback);
    poll_until("the toast refused", || {
        (hint_after_toasty(&host, &hints) == NO_UI_ERR).then_some(())
    });
}
