use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::AtomicUsize;

use makima_agent::RetryInfo;
use makima_config::project::GatedFile;
use makima_config::{PluginFileConfig, PluginsConfig};
use makima_lua::test_support::{PluginHostTestExt, poll_until};
use makima_lua::{BarEntry, BarScope};
use makima_storage::trusted_folders::CanonicalFolder;
use ratatui::buffer::Buffer;
use ratatui::layout::{Position, Rect};
use ratatui::style::{Color, Modifier};
use test_case::test_case;
use unicode_width::UnicodeWidthStr;

use super::views::spawn_child_chat;
use super::*;
use crate::app::App;
use crate::click::ClickTarget;
use crate::components::bar::{self, BarRows, CUT_MARK};
use crate::theme::{self, Theme};

const WIDE: u16 = 200;
pub(super) const HEIGHT: u16 = 24;
/// The narrowest frame the guarantees are checked at.
const NARROWEST: u16 = 10;
const GIT_DIR: &str = ".git";
const HEAD_FILE: &str = "HEAD";
const BRANCH: &str = "golden";
const BRANCH_ITEM: &str = "branch";
/// Wider than the `min_width` of its bar item.
const LONG_BRANCH: &str = "philpax.452-task-breadcrumb";
const PROMPT_LINE: &str = "bill this turn\n";
/// Taller than the chat, so it scrolls and auto-scroll can pause.
const PROMPT_LINES: usize = 3 * HEIGHT as usize;
/// Bills the turn `$1.500` at the test model's price.
const INPUT_TOKENS: u32 = 500_000;
const CHAT_COST: f64 = 0.25;
const CONTEXT_SIZE: u32 = 12_000;
const SAVE_ERROR: &str = "Session not saved";
pub(super) const BARS_PLUGIN: &str = "bars";
const USAGE_PLUGIN: &str = "usage";
const ITEM_ID_SEPARATOR: char = '/';
const STAND_IN_PLUGIN: &str = "stand_in";
/// Stands in for the plugin items (usage, goal), at usage's order and
/// priority.
const STAND_IN: &str = r#"
assert(makima.ui.bar.set("usage", {
  bar = "bottom", side = "right", order = 50, priority = 20, truncate = "end", content = "PLUGIN",
}))
"#;
const STAND_IN_TEXT: &str = "PLUGIN";
const BASH_INPUT: &str = "!ls";
const BASH_LABEL: &str = "[BASH]";
const BUILD_LABEL: &str = "[BUILD]";
const REPLACEMENT_PLUGIN: &str = "replacement";
/// Replaces the bars: the chat count on top, the model at the bottom.
const REPLACEMENT: &str = r#"
makima.api.create_autocmd("SessionViewChanged", { callback = function(ev)
  assert(makima.ui.bar.set("chats", {
    bar = "top", side = "left", order = 1, content = "chats:" .. ev.data.chat_count,
    scope = { session = ev.data.session_id },
  }))
end })
makima.api.create_autocmd("AgentViewChanged", { callback = function(ev)
  assert(makima.ui.bar.set("model", {
    bar = "bottom", side = "right", order = 1, content = "model:" .. ev.data.model.id,
    scope = { agent = assert(ev.agent:ref()) },
  }))
end })
"#;
const REPLACEMENT_TOP: &str = "chats:1";
const MAIN_NAME: &str = "Main";
const REPLACEMENT_BOTTOM: &str = "model:anthropic/test-model";

/// The top bar at 200 columns, whitespace runs collapsed. The working
/// directory, new on every run, stands at [`CWD_MARK`].
const GOLDEN_TOP: &str = "Main Session not saved Σ$1.500 [restricted] [normal] {cwd}";
const CWD_MARK: &str = "{cwd}";
const HOME_MARK: &str = "~";
/// The bottom bar at 200 columns, whitespace runs collapsed, with the plugin
/// item stand-in between auto-scroll and workflow.
const GOLDEN_BOTTOM: &str = "anthropic/test-model [thinking: high] [fast] 12.0k/200.0k (6%) $0.250 auto-scroll paused PLUGIN [workflow] [BUILD]";
/// The bars' click targets, top bar first and left to right: the text each
/// covers, trimmed, and the action a click on it runs.
const GOLDEN_CLICKS: [(&str, BuiltinAction); 6] = [
    ("Main", BuiltinAction::Tasks),
    ("[normal]", BuiltinAction::PermissionMenu),
    ("anthropic/test-model", BuiltinAction::ModelPicker),
    ("[thinking: high]", BuiltinAction::ThinkingMenu),
    ("auto-scroll paused", BuiltinAction::ResumeAutoScroll),
    ("[BUILD]", BuiltinAction::ModeMenu),
];
/// The bottom bar's items left to right while a restore spins and a retry
/// waits.
const BUSY_BOTTOM: [&str; 11] = [
    "model",
    "thinking",
    "fast",
    "context",
    "cost",
    "spinner",
    "retry",
    "auto_scroll",
    "usage",
    "workflow",
    "mode",
];
/// The bottom bar on a terminal too short for the top bar: the pinned
/// `[restricted]` and permission join it at the right edge.
const SHORT_BOTTOM: &str = "anthropic/test-model [thinking: high] [fast] 12.0k/200.0k (6%) $0.250 auto-scroll paused PLUGIN [workflow] [BUILD] [restricted] [normal]";
/// Too few rows for the top bar beside the bottom bar and the chat.
const SHORT_HEIGHT: u16 = 3;
const RETRY_MESSAGE: &str = "rate limited";
const RETRY_ATTEMPT: u32 = 2;
/// Long past, so the countdown reads `0s` however long the test runs.
const RETRY_DEADLINE_MS: u64 = 0;
const CURRENT: &str = "current";
const CLOSE_PROBE_PLUGIN: &str = "close_probe";
const CLOSE_PROBE_ITEM: &str = "closed";
/// Shows an item once the host has handled an `AgentClosed`.
const CLOSE_PROBE: &str = r#"
makima.api.create_autocmd("AgentClosed", { callback = function()
  assert(makima.ui.bar.set("closed", { bar = "top", side = "right", order = 0, content = "closed" }))
end })
"#;
const STICKY_PLUGIN: &str = "sticky";
/// Sets a clickable item for each open chat and never clears one, so only
/// the host can take a closed chat's item away.
const STICKY: &str = r#"
makima.api.create_autocmd("AgentViewChanged", { callback = function(ev)
  if not ev.data.closed then
    assert(makima.ui.bar.set(ev.data.agent, {
      bar = "bottom", side = "left", order = 0, content = "sticky",
      scope = { agent = assert(ev.agent:ref()) },
      on_click = function() end,
    }))
  end
end })
"#;
/// The items the bars show for every chat, whatever its state.
const CHAT_ITEMS: [&str; 2] = ["model", MODE];

/// Each bar's items, lowest priority first; the items of one group share
/// their priority.
const BOTTOM_GIVE_WAY: [&[&str]; 9] = [
    &["usage"],
    &["retry"],
    &["cost"],
    &["context"],
    &["auto_scroll"],
    &["thinking", "fast", "workflow"],
    &["spinner"],
    &["model"],
    &["mode"],
];
const TOP_GIVE_WAY: [&[&str]; 7] = [
    &["total_cost"],
    &["storage", "save_error"],
    &["folder"],
    &["ancestors"],
    &["branch"],
    &[CURRENT],
    &["restricted", "permission"],
];
const SPINNER: &str = "spinner";
const MODE: &str = "mode";
const PERMISSION: &str = "permission";
const NEVER_CUT: [&str; 2] = [MODE, PERMISSION];
/// Items that shrink from the start, keeping their tail and at least
/// [`MIN_TAIL_WIDTH`] columns.
const TAIL_KEEPERS: [&str; 2] = ["model", "folder"];
const MIN_TAIL_WIDTH: usize = 8;
/// The items the sweep sees cut: every one that truncates.
const TRUNCATED: [&str; 5] = ["usage", "retry", "save_error", "model", "folder"];

/// Puts {harness}'s working directory on {branch}.
fn check_out(harness: &RuntimeHarness, branch: &str) {
    let git = harness._temp_dir.path().join(GIT_DIR);
    fs::create_dir_all(&git).unwrap();
    fs::write(git.join(HEAD_FILE), format!("ref: refs/heads/{branch}\n")).unwrap();
}

/// A runtime billing {INPUT_TOKENS} a turn, in a working directory on branch
/// {BRANCH}.
fn full_order_runtime(
    harness: &mut RuntimeHarness,
    requests: flume::Sender<ModelId>,
) -> SessionRuntime {
    check_out(harness, BRANCH);
    harness
        .ctx()
        .spawn_runtime_with_provider(
            harness.session(),
            Some(PreparedProvider {
                model: crate::components::test_model(),
                provider: Arc::new(AnsweringProvider {
                    requests,
                    usage: TokenUsage {
                        input: INPUT_TOKENS,
                        ..TokenUsage::default()
                    },
                }),
            }),
        )
        .unwrap()
}

/// Shows every item the bars order: a paused chat with a cost, beside a
/// running subagent, on a model with thinking, fast and workflow on, in a
/// restricted folder whose session failed to save.
fn full_order(event_loop: &mut EventLoop<'_>) {
    event_loop
        .submit_text(0, PROMPT_LINE.repeat(PROMPT_LINES))
        .unwrap();
    pump_until(event_loop, |event_loop| {
        let app = &event_loop.sessions[0].app;
        matches!(app.status, Status::Idle) && app.chats[0].cost.is_some()
    });
    let (manager, root) = event_loop.sessions[0].handles.manager_and_root();
    let actor = manager.actor(root).unwrap();
    let config = actor.effective_config().unwrap();
    let mut model = config.model.clone();
    model.fast_support = Some(FastSupport::Supported);
    let ticket = actor.reserve_prepared_operation(None).unwrap();
    smol::block_on(
        ticket.commit_when_ready(Some(ConfigChange::Patch(ConfigPatch {
            model: Some(PreparedProvider {
                model,
                provider: Arc::clone(&config.settings.provider),
            }),
            thinking: Some(DomainThinkingConfig::Effort(Effort::High)),
            fast: Some(true),
            workflow: Some(true),
            ..Default::default()
        }))),
    )
    .unwrap();
    spawn_child_chat(event_loop);
    event_loop.sessions[0].app.active_chat = 0;
    event_loop.sync_orchestration();
    let (manager, _) = event_loop.sessions[0].handles.manager_and_root();
    manager
        .journal()
        .set_checkpoint_error(Some(SAVE_ERROR.into()));
    let app = &mut event_loop.sessions[0].app;
    app.chats[0].cost = Some(CHAT_COST);
    app.chats[0].context_size = CONTEXT_SIZE;
    app.chats[0].restore_scroll(0, false);
    app.trust_question = Some(TrustQuestion {
        folder: CanonicalFolder::resolve(&app.focused_cwd()).unwrap(),
        present: vec![GatedFile::InitLua],
        added: Vec::new(),
    });
}

/// Publishes the views and waits for the plugins to answer them.
pub(super) fn publish(event_loop: &mut EventLoop<'_>, host: &PluginHost) {
    event_loop.settle_calls();
    event_loop.hear_unshown();
    event_loop.mark_views_dirty();
    event_loop.publish_views();
    event_loop.settle_calls();
    host.drain_tasks_for_test();
}

/// Waits for the branch that the worker reads off the loop, once it follows the session's folder.
fn wait_for_branch(event_loop: &mut EventLoop<'_>, host: &PluginHost) {
    let deadline = Instant::now() + PUMP_TIMEOUT;
    loop {
        host.drain_tasks_for_test();
        let (top, _) = shown_items(&mut event_loop.sessions[0].app, WIDE, HEIGHT);
        if names(&top).contains(&BRANCH_ITEM) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "the worker never read the branch"
        );
        std::thread::yield_now();
    }
}

pub(super) fn load_builtins(harness: &mut RuntimeHarness, names: &[&str]) {
    harness
        ._host
        .load_builtins(&PluginsConfig {
            enabled: true,
            names: names.iter().map(|name| (*name).to_owned()).collect(),
            opts: HashMap::new(),
        })
        .unwrap();
}

/// Runs {test} on the full-order state, with the `bars` plugin and the
/// plugin item stand-in.
fn with_full_order(test: impl FnOnce(&mut EventLoop<'_>, &PluginHost)) {
    let (requests, _requests_rx) = flume::unbounded();
    let mut harness = RuntimeHarness::new();
    load_builtins(&mut harness, &[BARS_PLUGIN]);
    harness
        ._host
        .load_source(STAND_IN_PLUGIN, STAND_IN)
        .unwrap();
    run_event_loop_with_host(
        harness,
        |harness| full_order_runtime(harness, requests),
        |event_loop, host| {
            full_order(event_loop);
            publish(event_loop, host);
            wait_for_branch(event_loop, host);
            test(event_loop, host);
        },
    );
}

pub(super) fn draw(app: &mut App, width: u16) -> Buffer {
    draw_sized(app, width, HEIGHT)
}

pub(super) fn draw_sized(app: &mut App, width: u16, height: u16) -> Buffer {
    let _ = app.reconcile_bar();
    let mut terminal = Terminal::new(TestBackend::new(width, height)).unwrap();
    terminal.draw(|frame| app.view(frame)).unwrap();
    terminal.backend().buffer().clone()
}

pub(super) fn covered(buffer: &Buffer, rect: Rect) -> String {
    (rect.x..rect.right())
        .map(|x| buffer[(x, rect.y)].symbol())
        .collect()
}

pub(super) fn row(buffer: &Buffer, y: u16) -> String {
    covered(buffer, Rect::new(0, y, buffer.area.width, 1))
}

fn collapse(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// The click targets {pick} keeps, top row first and left to right, each
/// with the text it covers, trimmed.
fn targets(
    app: &App,
    buffer: &Buffer,
    pick: fn(ClickTarget) -> bool,
) -> Vec<(Rect, ClickTarget, String)> {
    let mut found: Vec<(Rect, ClickTarget)> = Vec::new();
    for y in 0..buffer.area.height {
        for x in 0..buffer.area.width {
            let Some(target) = app
                .screen
                .pointer
                .hits
                .target_at(Position::new(x, y))
                .filter(|t| pick(*t))
            else {
                continue;
            };
            match found.last_mut() {
                Some((rect, last)) if *last == target && rect.y == y && rect.right() == x => {
                    rect.width += 1;
                }
                _ => found.push((Rect::new(x, y, 1, 1), target)),
            }
        }
    }
    found
        .into_iter()
        .map(|(rect, target)| (rect, target, covered(buffer, rect).trim().to_owned()))
        .collect()
}

fn is_bar_item(target: ClickTarget) -> bool {
    matches!(
        target,
        ClickTarget::BarItem(_) | ClickTarget::BarSpan { .. }
    )
}

/// [`GOLDEN_TOP`] in {app}'s working directory, with the home directory as
/// `~`.
fn golden_top(app: &App) -> String {
    let cwd = app.focused_cwd();
    let cwd = cwd.to_string_lossy();
    let home = makima_storage::paths::home().map(|home| home.to_string_lossy().into_owned());
    let cwd = home
        .and_then(|home| {
            cwd.strip_prefix(home.as_str())
                .map(|rest| format!("{HOME_MARK}{rest}"))
        })
        .unwrap_or_else(|| cwd.into_owned());
    GOLDEN_TOP.replace(CWD_MARK, &format!("{cwd}:{BRANCH}"))
}

fn golden_clicks() -> Vec<(String, BuiltinAction)> {
    GOLDEN_CLICKS
        .iter()
        .map(|(text, action)| ((*text).to_owned(), *action))
        .collect()
}

fn click(app: &mut App, rect: Rect) {
    let (column, row) = (rect.x + rect.width / 2, rect.y);
    for kind in [
        MouseEventKind::Down(MouseButton::Left),
        MouseEventKind::Up(MouseButton::Left),
    ] {
        let _ = app.update(Msg::Mouse(CtMouseEvent {
            kind,
            column,
            row,
            modifiers: KeyModifiers::NONE,
        }));
    }
}

/// The name and text of each bar item, left to right.
type Shown = Vec<(String, String)>;

/// What the bar items show in a frame {width} by {height}: the top row's,
/// then the bottom row's.
fn shown_items(app: &mut App, width: u16, height: u16) -> (Shown, Shown) {
    let buffer = draw_sized(app, width, height);
    let mut placed: Vec<(Rect, String, String)> = app
        .screen
        .pointer
        .drawn_bar_items()
        .map(|(drawn, entry)| (drawn.rect, item_name(entry), covered(&buffer, drawn.rect)))
        .collect();
    placed.sort_by_key(|(rect, ..)| (rect.y, rect.x));
    let (bottom, top): (Vec<_>, Vec<_>) = placed
        .into_iter()
        .partition(|(rect, ..)| rect.y == height - 1);
    let strip = |row: Vec<(Rect, String, String)>| -> Shown {
        row.into_iter()
            .map(|(_, name, text)| (name, text))
            .collect()
    };
    (strip(top), strip(bottom))
}

fn names(shown: &Shown) -> Vec<&str> {
    shown.iter().map(|(name, _)| name.as_str()).collect()
}

fn item_name(entry: &BarEntry) -> String {
    entry
        .id
        .rsplit(ITEM_ID_SEPARATOR)
        .next()
        .unwrap()
        .to_owned()
}

/// The names of the items {plugin} scopes to {agent}.
fn agent_items(host: &PluginHost, plugin: &str, agent: AgentId) -> BTreeSet<String> {
    host.bar_reader()
        .load_full()
        .items
        .iter()
        .filter(|entry| &*entry.plugin == plugin && entry.item.scope == BarScope::Agent(agent))
        .map(|entry| item_name(entry))
        .collect()
}

/// The names of the items scoped to {agent} that the last frame placed.
fn placed_agent_items(app: &App, agent: AgentId) -> BTreeSet<String> {
    app.screen
        .pointer
        .drawn_bar_items()
        .filter(|(_, entry)| entry.item.scope == BarScope::Agent(agent))
        .map(|(_, entry)| item_name(entry))
        .collect()
}

/// Spins a restore and waits on a retry in the main chat.
fn busy(event_loop: &mut EventLoop<'_>, host: &PluginHost) {
    let app = &mut event_loop.sessions[0].app;
    app.restoring.store(true, Ordering::Relaxed);
    app.chats[0].retry_info = Some(RetryInfo {
        attempt: RETRY_ATTEMPT,
        message: RETRY_MESSAGE.into(),
        deadline_ms: RETRY_DEADLINE_MS,
    });
    publish(event_loop, host);
}

/// Checks one bar {width} columns wide against its {groups}, lowest priority
/// first: while an item shows, every higher one shows whole, and the
/// `start`-truncated items keep their tail and [`MIN_TAIL_WIDTH`] columns.
/// Returns the items shown cut.
fn check_give_way(
    groups: &[&[&str]],
    full: &BTreeMap<String, String>,
    shown: &Shown,
    width: u16,
) -> Vec<String> {
    let rank = |name: &str| {
        groups
            .iter()
            .position(|group| group.contains(&name))
            .unwrap_or_else(|| panic!("{name} has no priority"))
    };
    let shown_by_name: BTreeMap<&str, &str> = shown
        .iter()
        .map(|(name, text)| (name.as_str(), text.as_str()))
        .collect();
    let whole = |name: &str| {
        shown_by_name
            .get(name)
            .is_some_and(|text| text.width() == full[name].width())
    };
    let context = format!("{width}: {shown:?}");
    if let Some(lowest) = shown.iter().map(|(name, _)| rank(name)).min() {
        for name in full.keys().filter(|name| rank(name) > lowest) {
            assert!(whole(name), "{name} gives way out of order at {context}");
        }
    }
    for name in NEVER_CUT.iter().filter(|name| full.contains_key(**name)) {
        assert!(whole(name), "{name} is never cut at {context}");
    }
    for name in TAIL_KEEPERS {
        if let Some(text) = shown_by_name.get(name) {
            assert!(text.width() >= MIN_TAIL_WIDTH, "{name} at {context}");
            assert!(
                full[name].ends_with(text.trim_start_matches(CUT_MARK)),
                "{name} keeps its tail at {context}"
            );
        }
    }
    shown
        .iter()
        .filter(|(name, _)| !whole(name))
        .map(|(name, _)| name.clone())
        .collect()
}

#[test]
fn bars_new_layout_order_wide() {
    with_full_order(|event_loop, host| {
        let actions = host.ui_action_rx();
        let app = &mut event_loop.sessions[0].app;
        let buffer = draw(app, WIDE);
        assert_eq!(collapse(&row(&buffer, 0)), golden_top(app));
        assert_eq!(collapse(&row(&buffer, HEIGHT - 1)), GOLDEN_BOTTOM);
        let (_, idle) = shown_items(app, WIDE, HEIGHT);
        assert!(
            !names(&idle).contains(&SPINNER),
            "an idle chat shows no spinner: {idle:?}"
        );

        let mut clicks = Vec::new();
        for (rect, target, text) in targets(app, &buffer, is_bar_item) {
            let (ClickTarget::BarItem(handle) | ClickTarget::BarSpan { handle, .. }) = target
            else {
                unreachable!("only bar items are picked");
            };
            click(app, rect);
            settle(&app.lua_event_handle);
            host.drain_tasks_for_test();
            let action = loop {
                if let UiAction::Builtin { action, anchor, .. } = actions
                    .recv_timeout(PUMP_TIMEOUT)
                    .expect("the click ran no action")
                {
                    assert_eq!(anchor, Some(handle), "{text} anchors its action");
                    break action;
                }
            };
            clicks.push((text, action));
        }
        assert_eq!(clicks, golden_clicks());

        busy(event_loop, host);
        let app = &mut event_loop.sessions[0].app;
        let (_, busy) = shown_items(app, WIDE, HEIGHT);
        assert_eq!(names(&busy), BUSY_BOTTOM);
    });
}

#[test]
fn bars_new_layout_narrow_priorities() {
    with_full_order(|event_loop, host| {
        busy(event_loop, host);
        let app = &mut event_loop.sessions[0].app;
        let (top, bottom) = shown_items(app, WIDE, HEIGHT);
        let (full_top, full_bottom): (BTreeMap<_, _>, BTreeMap<_, _>) =
            (top.into_iter().collect(), bottom.into_iter().collect());
        let mut cut = BTreeSet::new();
        for width in (NARROWEST..WIDE).rev() {
            let (top, bottom) = shown_items(app, width, HEIGHT);
            cut.extend(check_give_way(&TOP_GIVE_WAY, &full_top, &top, width));
            cut.extend(check_give_way(
                &BOTTOM_GIVE_WAY,
                &full_bottom,
                &bottom,
                width,
            ));
        }
        let (top, bottom) = shown_items(app, NARROWEST, HEIGHT);
        assert_eq!(
            (names(&top), names(&bottom)),
            (vec![PERMISSION], vec![MODE])
        );
        assert_eq!(cut, BTreeSet::from(TRUNCATED.map(str::to_owned)));
    });
}

#[test]
fn bars_pinned_fallback_on_short_terminal() {
    with_full_order(|event_loop, _| {
        let app = &mut event_loop.sessions[0].app;
        let (top, _) = shown_items(app, WIDE, SHORT_HEIGHT);
        assert_eq!(top, Shown::new(), "the top bar takes no row");
        let buffer = draw_sized(app, WIDE, SHORT_HEIGHT);
        assert_eq!(collapse(&row(&buffer, SHORT_HEIGHT - 1)), SHORT_BOTTOM);
    });
}

#[test]
fn bars_disabled_top_row_absent_and_plugin_items_render() {
    let mut harness = RuntimeHarness::new();
    let plugins = HashMap::from([(
        BARS_PLUGIN.to_owned(),
        PluginFileConfig {
            enabled: Some(false),
            ..Default::default()
        },
    )]);
    harness
        ._host
        .load_builtins(&PluginsConfig::from_plugins(plugins))
        .unwrap();
    run_event_loop_with_host(
        harness,
        |harness| harness.runtime(harness.session()),
        |event_loop, host| {
            publish(event_loop, host);
            let rows = |host: &PluginHost| bar::rows(&host.bar_reader().load_full().items, HEIGHT);
            assert_eq!(rows(host), BarRows::default());

            host.load_source(STAND_IN_PLUGIN, STAND_IN).unwrap();
            publish(event_loop, host);
            assert_eq!(
                rows(host),
                BarRows {
                    top: false,
                    bottom: true
                }
            );
            let buffer = draw(&mut event_loop.sessions[0].app, WIDE);
            assert_eq!(collapse(&row(&buffer, HEIGHT - 1)), STAND_IN_TEXT);
        },
    );
}

/// They share a host, and so its plugins and the quota.
#[test]
fn tabs_that_come_to_the_front_ask_for_the_quota_once() {
    let mut harness = RuntimeHarness::new();
    load_builtins(&mut harness, &[USAGE_PLUGIN]);
    let actions = harness._host.ui_action_rx();
    let asked = Arc::new(AtomicUsize::new(0));
    let asking = Arc::clone(&asked);
    std::thread::spawn(move || {
        for action in actions {
            if matches!(action, UiAction::UsageFetch { .. }) {
                asking.fetch_add(1, Ordering::Relaxed);
            }
        }
    });
    let other = Cell::new(None);
    run_event_loop_with_host(
        harness,
        |harness| {
            other.set(Some(harness.runtime(harness.session())));
            harness.runtime(harness.session())
        },
        |event_loop, host| {
            event_loop.sessions.extend(other.take());
            for tab in [0, 1, 0] {
                event_loop.set_focused(tab);
                publish(event_loop, host);
                event_loop.emit_focus_change();
                event_loop.settle_calls();
                host.drain_tasks_for_test();
            }
            assert_eq!(asked.load(Ordering::Relaxed), 1);
        },
    );
}

#[test]
fn replacement_bar_plugin_renders() {
    let harness = RuntimeHarness::new();
    harness
        ._host
        .load_source(REPLACEMENT_PLUGIN, REPLACEMENT)
        .unwrap();
    run_event_loop_with_host(
        harness,
        |harness| harness.runtime(harness.session()),
        |event_loop, host| {
            publish(event_loop, host);
            let buffer = draw(&mut event_loop.sessions[0].app, WIDE);
            assert_eq!(collapse(&row(&buffer, 0)), REPLACEMENT_TOP);
            assert_eq!(collapse(&row(&buffer, HEIGHT - 1)), REPLACEMENT_BOTTOM);
        },
    );
}

/// Clicks the breadcrumb segment {name}, lets the plugin and the loop act on
/// it, and returns the redrawn top row.
fn click_segment(event_loop: &mut EventLoop<'_>, host: &PluginHost, name: &str) -> Buffer {
    let app = &mut event_loop.sessions[0].app;
    let buffer = draw(app, WIDE);
    let (rect, ..) = targets(app, &buffer, is_bar_item)
        .into_iter()
        .find(|(.., text)| text == name)
        .unwrap_or_else(|| panic!("no segment {name}: {}", row(&buffer, 0)));
    click(app, rect);
    event_loop.settle_calls();
    host.drain_tasks_for_test();
    let action = host
        .ui_action_rx()
        .recv_timeout(PUMP_TIMEOUT)
        .expect("the click ran no action");
    event_loop.render_in(0, action);
    publish(event_loop, host);
    draw(&mut event_loop.sessions[0].app, WIDE)
}

/// The text of the bold cells of the top row: the lit segment.
fn lit(buffer: &Buffer) -> String {
    (0..buffer.area.width)
        .map(|x| &buffer[(x, 0)])
        .filter(|cell| cell.modifier.contains(Modifier::BOLD))
        .map(|cell| cell.symbol())
        .collect()
}

/// The open chat's segment opens the switcher, whose preview lights another
/// segment of the same path, and a click on an ancestor switches to it.
#[test]
fn breadcrumb_segments_switch_chats() {
    let mut harness = RuntimeHarness::new();
    load_builtins(&mut harness, &[BARS_PLUGIN]);
    run_event_loop_with_host(
        harness,
        |harness| harness.runtime(harness.session()),
        |event_loop, host| {
            let child = spawn_child_chat(event_loop);
            publish(event_loop, host);
            let app = &event_loop.sessions[0].app;
            let child_chat = app.agent_chat_index[&child];
            let child_name = app.chats[child_chat].name.clone();
            let path = format!("{MAIN_NAME} › {child_name} ");
            let state = |event_loop: &EventLoop<'_>| {
                let app = &event_loop.sessions[0].app;
                (app.task_picker.is_open(), app.resolve_render_chat())
            };
            let buffer = draw(&mut event_loop.sessions[0].app, WIDE);
            assert!(row(&buffer, 0).starts_with(&path), "{}", row(&buffer, 0));
            assert_eq!(lit(&buffer), child_name);

            click_segment(event_loop, host, &child_name);
            assert_eq!(state(event_loop), (true, child_chat));
            let app = &mut event_loop.sessions[0].app;
            assert!(app.task_picker.select(0));
            publish(event_loop, host);
            let buffer = draw(&mut event_loop.sessions[0].app, WIDE);
            assert_eq!(state(event_loop), (true, 0));
            assert!(
                row(&buffer, 0).starts_with(&path),
                "a preview leaves the path alone: {}",
                row(&buffer, 0)
            );
            assert_eq!(lit(&buffer), MAIN_NAME);

            click_segment(event_loop, host, &child_name);
            assert_eq!(state(event_loop), (false, child_chat));

            let buffer = click_segment(event_loop, host, MAIN_NAME);
            assert_eq!(state(event_loop), (false, 0));
            assert_eq!(event_loop.sessions[0].app.active_chat, 0);
            assert!(!row(&buffer, 0).contains(&child_name));
            assert_eq!(lit(&buffer), MAIN_NAME);
        },
    );
}

/// As the bar narrows, what matters least goes first: the folder, the
/// ancestors, the branch, then the open chat's name, which is only ever cut in
/// a full bar.
#[test]
fn nested_path_gives_way_in_order() {
    const NAME_WIDTH: usize = 72;
    let mut harness = RuntimeHarness::new();
    load_builtins(&mut harness, &[BARS_PLUGIN]);
    run_event_loop_with_host(
        harness,
        |harness| {
            check_out(harness, LONG_BRANCH);
            harness.runtime(harness.session())
        },
        |event_loop, host| {
            let child = spawn_child_chat(event_loop);
            let app = &mut event_loop.sessions[0].app;
            let chat = app.agent_chat_index[&child];
            app.chats[chat].name = "n".repeat(NAME_WIDTH);
            publish(event_loop, host);
            wait_for_branch(event_loop, host);
            let app = &mut event_loop.sessions[0].app;
            let (top, _) = shown_items(app, WIDE, HEIGHT);
            assert_eq!(
                names(&top),
                ["ancestors", CURRENT, PERMISSION, "folder", "branch"]
            );
            let full: BTreeMap<_, _> = top.into_iter().collect();
            let mut cut = BTreeSet::new();
            for width in (NARROWEST..WIDE).rev() {
                let (top, _) = shown_items(app, width, HEIGHT);
                let cut_here = check_give_way(&TOP_GIVE_WAY, &full, &top, width);
                if cut_here.iter().any(|name| name == CURRENT) {
                    let texts: usize = top.iter().map(|(_, text)| text.width()).sum();
                    let gaps = top.len() - 1;
                    assert_eq!(texts + gaps, usize::from(width), "{top:?}");
                }
                cut.extend(cut_here);
            }
            assert_eq!(
                cut,
                BTreeSet::from(["folder", "ancestors", "branch", CURRENT].map(str::to_owned))
            );
        },
    );
}

/// Every mode label is bold in its mode's colour, `[BASH]` included.
#[test_case(BASH_INPUT, BASH_LABEL, |theme| theme.mode_bash ; "bash")]
#[test_case("", BUILD_LABEL, |theme| theme.mode_build ; "build")]
fn bars_mode_label_is_bold_in_its_colour(input: &str, label: &str, color: fn(&Theme) -> Color) {
    let mut harness = RuntimeHarness::new();
    load_builtins(&mut harness, &[BARS_PLUGIN]);
    run_event_loop_with_host(
        harness,
        |harness| harness.runtime(harness.session()),
        |event_loop, host| {
            event_loop.sessions[0]
                .app
                .input_box
                .buffer
                .replace_text(input, input.len());
            publish(event_loop, host);
            let buffer = draw(&mut event_loop.sessions[0].app, WIDE);
            let bottom = row(&buffer, HEIGHT - 1);
            let start = bottom.find(label).expect("the mode label shows") as u16;
            let expected = color(&theme::current());
            for x in start..start + label.width() as u16 {
                let cell = &buffer[(x, HEIGHT - 1)];
                assert!(cell.modifier.contains(Modifier::BOLD), "{bottom}");
                assert_eq!(cell.fg, expected, "{bottom}");
            }
        },
    );
}

/// A stopped subagent's chat stays on screen, and so do its items.
#[test]
fn stopped_subagent_chat_keeps_bar_items() {
    let mut harness = RuntimeHarness::new();
    load_builtins(&mut harness, &[BARS_PLUGIN]);
    harness
        ._host
        .load_source(CLOSE_PROBE_PLUGIN, CLOSE_PROBE)
        .unwrap();
    run_event_loop_with_host(
        harness,
        |harness| harness.runtime(harness.session()),
        |event_loop, host| {
            let child = spawn_child_chat(event_loop);
            publish(event_loop, host);
            let items = agent_items(host, BARS_PLUGIN, child);
            assert!(
                CHAT_ITEMS.iter().all(|name| items.contains(*name)),
                "{items:?}"
            );

            let (manager, _) = event_loop.sessions[0].handles.manager_and_root();
            manager.close_subtree(child).unwrap();
            poll_until("the host handled AgentClosed", || {
                host.drain_tasks_for_test();
                host.bar_reader()
                    .load_full()
                    .items
                    .iter()
                    .any(|entry| {
                        &*entry.plugin == CLOSE_PROBE_PLUGIN && entry.id == CLOSE_PROBE_ITEM
                    })
                    .then_some(())
            });
            assert_eq!(agent_items(host, BARS_PLUGIN, child), items);

            pump_until(event_loop, |_| true);
            publish(event_loop, host);
            let app = &mut event_loop.sessions[0].app;
            assert_eq!(app.active_chat, app.agent_chat_index[&child]);
            draw(app, WIDE);
            let placed = placed_agent_items(app, child);
            assert!(
                CHAT_ITEMS.iter().all(|name| placed.contains(*name)),
                "{placed:?}"
            );
        },
    );
}

/// Closing a chat takes its items away, even those its plugin never clears.
#[test]
fn closed_chat_drops_agent_items() {
    let mut harness = RuntimeHarness::new();
    load_builtins(&mut harness, &[BARS_PLUGIN]);
    harness._host.load_source(STICKY_PLUGIN, STICKY).unwrap();
    run_event_loop_with_host(
        harness,
        |harness| harness.runtime(harness.session()),
        |event_loop, host| {
            let child = spawn_child_chat(event_loop);
            let app = &mut event_loop.sessions[0].app;
            app.active_chat = 0;
            let (root, child_chat) = (app.chats[0].agent_id.unwrap(), app.agent_chat_index[&child]);
            publish(event_loop, host);
            for plugin in [STICKY_PLUGIN, BARS_PLUGIN] {
                assert!(!agent_items(host, plugin, child).is_empty(), "{plugin}");
            }

            event_loop.sessions[0].app.chats.remove(child_chat);
            publish(event_loop, host);

            for plugin in [STICKY_PLUGIN, BARS_PLUGIN] {
                assert_eq!(
                    agent_items(host, plugin, child),
                    BTreeSet::new(),
                    "{plugin}"
                );
                assert!(!agent_items(host, plugin, root).is_empty(), "{plugin}");
            }
        },
    );
}
