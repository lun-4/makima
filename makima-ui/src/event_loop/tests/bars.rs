use std::collections::{BTreeMap, HashMap};

use makima_config::project::GatedFile;
use makima_config::{PluginFileConfig, PluginsConfig};
use makima_lua::test_support::PluginHostTestExt;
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
const HEIGHT: u16 = 24;
/// The narrowest frame the guarantees are checked at.
const NARROWEST: u16 = 10;
const GIT_DIR: &str = ".git";
const HEAD_FILE: &str = "HEAD";
const BRANCH: &str = "golden";
const PROMPT_LINE: &str = "bill this turn\n";
/// Taller than the chat, so it scrolls and auto-scroll can pause.
const PROMPT_LINES: usize = 3 * HEIGHT as usize;
/// Bills the turn `$1.500` at the test model's price.
const INPUT_TOKENS: u32 = 500_000;
const CHAT_COST: f64 = 0.25;
const CONTEXT_SIZE: u32 = 12_000;
const SAVE_ERROR: &str = "Session not saved";
const BARS_PLUGIN: &str = "bars";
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
const REPLACEMENT_BOTTOM: &str = "model:anthropic/test-model";

/// Today's top bar at 200 columns, whitespace runs collapsed. The working
/// directory, new on every run, stands at [`CWD_MARK`].
const GOLDEN_TOP: &str = "[Main] (Ctrl+X to see 1 tasks) {cwd}";
const CWD_MARK: &str = "{cwd}";
/// Today's bottom bar at 200 columns, whitespace runs collapsed. Plugin
/// content no longer renders in the Rust bar, so [`PLUGIN_SLOT`] marks where
/// it did: between the session total and the model.
const GOLDEN_BOTTOM: &str = "[BUILD] auto-scroll paused Session not saved 12.0k/200.0k (6%) $0.250 Σ$1.500 PLUGIN anthropic/test-model [thinking: high] [fast] [workflow] [restricted] [normal]";
const PLUGIN_SLOT: &str = " PLUGIN";
/// Today's click targets, top bar first and left to right: the text each
/// covers, trimmed, and the action a click on it runs.
const GOLDEN_CLICKS: [(&str, BuiltinAction); 7] = [
    ("[Main]", BuiltinAction::Tasks),
    ("(Ctrl+X to see 1 tasks)", BuiltinAction::Tasks),
    ("[BUILD]", BuiltinAction::ModeMenu),
    ("auto-scroll paused", BuiltinAction::ResumeAutoScroll),
    ("anthropic/test-model", BuiltinAction::ModelPicker),
    ("[thinking: high]", BuiltinAction::ThinkingMenu),
    ("[normal]", BuiltinAction::PermissionMenu),
];

const PERMISSION: &str = "permission";
const MODEL: &str = "model";
const MODEL_MIN_WIDTH: usize = 8;
const NOTICES: [&str; 2] = ["storage", "save_error"];
const FIGURES: [&str; 3] = ["context", "cost", "total_cost"];
const SETTINGS: [&str; 4] = ["thinking", "fast", "workflow", "restricted"];

/// A runtime billing {INPUT_TOKENS} a turn, in a working directory on branch
/// {BRANCH}.
fn full_order_runtime(
    harness: &mut RuntimeHarness,
    requests: flume::Sender<ModelId>,
) -> SessionRuntime {
    let git = harness._temp_dir.path().join(GIT_DIR);
    fs::create_dir_all(&git).unwrap();
    fs::write(git.join(HEAD_FILE), format!("ref: refs/heads/{BRANCH}\n")).unwrap();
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
    let app = &mut event_loop.sessions[0].app;
    app.chats[0].cost = Some(CHAT_COST);
    app.chats[0].context_size = CONTEXT_SIZE;
    app.chats[0].restore_scroll(0, false);
    app.trust_question = Some(TrustQuestion {
        folder: CanonicalFolder::resolve(app.git_branch.cwd()).unwrap(),
        present: vec![GatedFile::InitLua],
        added: Vec::new(),
    });
    let _ = app.status_bar.set_writer_warning(Some(SAVE_ERROR.into()));
}

/// Publishes the views and waits for the plugins to answer them.
fn publish(event_loop: &mut EventLoop<'_>, host: &PluginHost) {
    event_loop.mark_views_dirty();
    event_loop.publish_views();
    host.drain_tasks_for_test();
}

fn load_builtins(harness: &mut RuntimeHarness, names: &[&str]) {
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
/// plugin item stand-in when {bars} says so.
fn with_full_order(bars: bool, test: impl FnOnce(&mut EventLoop<'_>, &PluginHost)) {
    let (requests, _requests_rx) = flume::unbounded();
    let mut harness = RuntimeHarness::new();
    if bars {
        load_builtins(&mut harness, &[BARS_PLUGIN]);
        harness
            ._host
            .load_source(STAND_IN_PLUGIN, STAND_IN)
            .unwrap();
    }
    run_event_loop_with_host(
        harness,
        |harness| full_order_runtime(harness, requests),
        |event_loop, host| {
            full_order(event_loop);
            publish(event_loop, host);
            test(event_loop, host);
        },
    );
}

fn draw(app: &mut App, width: u16) -> Buffer {
    let _ = app.reconcile_bar();
    let mut terminal = Terminal::new(TestBackend::new(width, HEIGHT)).unwrap();
    terminal.draw(|frame| app.view(frame)).unwrap();
    terminal.backend().buffer().clone()
}

fn covered(buffer: &Buffer, rect: Rect) -> String {
    (rect.x..rect.right())
        .map(|x| buffer[(x, rect.y)].symbol())
        .collect()
}

fn row(buffer: &Buffer, y: u16) -> String {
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
            let Some(target) = app.hits.target_at(Position::new(x, y)).filter(|t| pick(*t)) else {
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

/// The action a click on each of today's chips runs (`App::dispatch_click`).
fn chip_action(target: ClickTarget) -> Option<BuiltinAction> {
    Some(match target {
        ClickTarget::AgentChip | ClickTarget::TasksHint => BuiltinAction::Tasks,
        ClickTarget::ModeChip => BuiltinAction::ModeMenu,
        ClickTarget::AutoScrollChip => BuiltinAction::ResumeAutoScroll,
        ClickTarget::ModelChip => BuiltinAction::ModelPicker,
        ClickTarget::ThinkingChip => BuiltinAction::ThinkingMenu,
        ClickTarget::PermissionChip => BuiltinAction::PermissionMenu,
        _ => return None,
    })
}

fn is_bar_item(target: ClickTarget) -> bool {
    matches!(target, ClickTarget::BarItem(_))
}

fn golden_top(app: &App) -> String {
    GOLDEN_TOP.replace(CWD_MARK, &app.git_branch.cwd_branch_label())
}

fn golden_clicks() -> Vec<(String, BuiltinAction)> {
    GOLDEN_CLICKS
        .iter()
        .map(|(text, action)| ((*text).to_owned(), *action))
        .collect()
}

/// The collapsed text of the first and last rows {items} sit on.
fn bar_rows(buffer: &Buffer, items: &[(Rect, ClickTarget, String)]) -> (String, String) {
    let (first, last) = (items.first().unwrap().0.y, items.last().unwrap().0.y);
    (collapse(&row(buffer, first)), collapse(&row(buffer, last)))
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

/// What each bottom bar item shows in a frame {width} wide, by its name.
fn bottom_items(app: &mut App, host: &PluginHost, width: u16) -> BTreeMap<String, String> {
    let buffer = draw(app, width);
    let snapshot = host.bar_reader().load_full();
    app.bar_rects
        .iter()
        .filter(|(_, rect)| rect.y == HEIGHT - 1)
        .map(|(handle, rect)| {
            let entry = snapshot
                .items
                .iter()
                .find(|entry| entry.handle == *handle)
                .unwrap();
            let name = entry.id.rsplit(ITEM_ID_SEPARATOR).next().unwrap();
            (name.to_owned(), covered(&buffer, *rect))
        })
        .collect()
}

/// Records the goldens the parity tests hold the `bars` plugin to, from the
/// Rust bars it replaces.
#[test]
fn golden_matches_todays_rust_bars() {
    with_full_order(false, |event_loop, _| {
        let app = &mut event_loop.sessions[0].app;
        let buffer = draw(app, WIDE);
        let chips = targets(app, &buffer, |target| chip_action(target).is_some());
        let (top, bottom) = bar_rows(&buffer, &chips);
        assert!(
            app.git_branch
                .cwd_branch_label()
                .ends_with(&format!(":{BRANCH}"))
        );
        assert_eq!(top, golden_top(app));
        assert_eq!(bottom, GOLDEN_BOTTOM.replace(PLUGIN_SLOT, ""));
        let clicks: Vec<_> = chips
            .into_iter()
            .map(|(_, target, text)| (text, chip_action(target).unwrap()))
            .collect();
        assert_eq!(clicks, golden_clicks());
    });
}

#[test]
fn bars_parity_golden_wide() {
    with_full_order(true, |event_loop, _| {
        let app = &mut event_loop.sessions[0].app;
        let buffer = draw(app, WIDE);
        let items = targets(app, &buffer, is_bar_item);
        let (top, bottom) = bar_rows(&buffer, &items);
        assert_eq!((items[0].0.y, items.last().unwrap().0.y), (0, HEIGHT - 1));
        assert_eq!(top, golden_top(app));
        assert_eq!(bottom, GOLDEN_BOTTOM);
    });
}

#[test]
fn bars_parity_click_targets() {
    with_full_order(true, |event_loop, host| {
        let actions = host.ui_action_rx();
        let app = &mut event_loop.sessions[0].app;
        let buffer = draw(app, WIDE);
        let mut clicks = Vec::new();
        for (rect, target, text) in targets(app, &buffer, is_bar_item) {
            let ClickTarget::BarItem(handle) = target else {
                unreachable!("only bar items are picked");
            };
            click(app, rect);
            host.drain_tasks_for_test();
            let action = loop {
                if let UiAction::Builtin { action, anchor } = actions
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
    });
}

#[test]
fn bars_parity_narrow_guarantees() {
    with_full_order(true, |event_loop, host| {
        let app = &mut event_loop.sessions[0].app;
        let full = bottom_items(app, host, WIDE);
        let (mut cut_model, mut cut_notice) = (false, false);
        for width in NARROWEST..WIDE {
            let shown = bottom_items(app, host, width);
            let whole = |name: &&str| shown.get(*name) == full.get(*name);
            let context = format!("{width}: {shown:?}");
            assert!(
                whole(&PERMISSION),
                "the permission is never cut at {context}"
            );
            if FIGURES.iter().any(|name| shown.contains_key(*name)) {
                assert!(
                    SETTINGS.iter().all(whole),
                    "figures give way before the settings at {context}"
                );
            }
            if let Some(model) = shown.get(MODEL) {
                assert!(model.width() >= MODEL_MIN_WIDTH, "{context}");
                assert!(
                    full[MODEL].ends_with(model.trim_start_matches(CUT_MARK)),
                    "the model keeps its tail at {context}"
                );
                cut_model |= model != &full[MODEL];
            }
            let notice_shown = NOTICES.iter().any(|name| shown.contains_key(*name));
            if notice_shown {
                assert!(whole(&MODEL), "{context}");
            }
            if full
                .keys()
                .any(|name| !NOTICES.contains(&name.as_str()) && !whole(&name.as_str()))
            {
                assert!(!notice_shown, "notices shrink first at {context}");
            }
            cut_notice |= NOTICES.iter().any(|name| {
                shown
                    .get(*name)
                    .is_some_and(|text| text.ends_with(CUT_MARK))
            });
        }
        assert!(cut_model && cut_notice, "the model and a notice shrank");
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
