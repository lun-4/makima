//! Every centered window on a real screen. The rule they share is tested in
//! `makima-lua/src/api/util/window.rs`; this is about windows following it.

use arc_swap::ArcSwapOption;
use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use makima_agent::{McpServerInfo, McpServerStatus, McpSnapshot, McpSnapshotReader};
use makima_commands::CommandOutcome;
use makima_lua::{PickerConfig, PickerItemSpec};
use makima_providers::login::{ChoiceOption, InteractionRequest};
use ratatui::layout::Rect;
use strum::IntoEnumIterator;
use test_case::test_case;

use super::bars::{draw_sized, load_builtins, publish, row};
use super::input_history::{run_until, send_elsewhere};
use super::views::spawn_child_chat;
use super::*;
use crate::app::App;
use crate::click::{ClickTarget, PickerId, Surface};
use crate::components::mcp_picker::McpPicker;
use crate::components::model_picker::ModelPicker;
use crate::components::{TEST_MODEL_PROVIDER, key};

const PLUGINS: [&str; 5] = ["btw", "history", "sessions", "thinking", "usage"];
const ENTRY: &str = "entry";
const ENTRIES: usize = 4;
const NO_SUCH_ENTRY: &str = "qqqq";
const NO_MATCHES: &str = "no matches";
const LOADING: &str = "loading";
/// Every list, the help included, needs less than 40% of the first frame and
/// more than 70% of the second.
const TALL: (u16, u16) = (200, 300);
const TALL_LIST: Rect = Rect::new(35, 90, 130, 120);
const LOW: (u16, u16) = (60, 8);
const LOW_LIST: Rect = Rect::new(10, 1, 39, 5);
const TINY: u16 = 7;
/// What the plugin host takes for a terminal that has no size.
const NO_TERMINAL: (u16, u16) = (80, 24);
const PROBE_PLUGIN: &str = "window_probe";

/// A new [`PickerId`] is in this list by itself. A new list window that has
/// none belongs here too.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ListWindow {
    Picker(PickerId),
    Help,
    History,
    Sessions,
}

impl ListWindow {
    fn all() -> impl Iterator<Item = Self> {
        PickerId::iter()
            .map(Self::Picker)
            .chain([Self::Help, Self::History, Self::Sessions])
    }

    /// Opens the window with a few entries, and returns a text it shows then.
    fn open(self, event_loop: &mut EventLoop<'_>) -> &'static str {
        let app = &mut event_loop.sessions[0].app;
        match self {
            Self::Help => {
                app.help_modal.toggle();
                "Keybindings"
            }
            Self::History => {
                press_ctrl(event_loop, 'r');
                ENTRY
            }
            Self::Sessions => {
                press_ctrl(event_loop, 'p');
                "new session"
            }
            Self::Picker(PickerId::Rewind) => {
                event_loop.dispatch(0, vec![Action::BeginRewind]);
                ENTRY
            }
            Self::Picker(PickerId::Model) => {
                let models = (0..ENTRIES)
                    .map(|n| ModelId::new(TEST_MODEL_PROVIDER, format!("{ENTRY}-{n}")))
                    .collect();
                app.model_picker = ModelPicker::new(
                    Arc::new(ArcSwapOption::from_pointee(Some(models))),
                    Arc::clone(&event_loop.ctx.providers),
                    Arc::clone(&event_loop.ctx.model_capabilities),
                );
                builtin(event_loop, BuiltinAction::ModelPicker);
                ENTRY
            }
            Self::Picker(PickerId::Task) => {
                builtin(event_loop, BuiltinAction::Tasks);
                "Tasks"
            }
            Self::Picker(PickerId::Theme) => {
                app.theme_picker.open();
                "Themes"
            }
            Self::Picker(PickerId::Login) => {
                app.login_picker.ask_for_test(InteractionRequest::Choice {
                    prompt: ENTRY.into(),
                    options: (0..ENTRIES)
                        .map(|n| ChoiceOption {
                            id: n.to_string(),
                            label: format!("{ENTRY} {n}"),
                            section: None,
                            detail: None,
                        })
                        .collect(),
                });
                ENTRY
            }
            Self::Picker(PickerId::Mcp) => {
                app.mcp_picker = McpPicker::new(
                    McpSnapshotReader::from_snapshot(McpSnapshot {
                        infos: (0..ENTRIES).map(mcp_server).collect(),
                        prompts: vec![],
                        pids: vec![],
                        generation: 0,
                    }),
                    McpConfigErrors::new(Default::default()),
                );
                app.mcp_picker.open();
                ENTRY
            }
            Self::Picker(PickerId::Lua) => {
                let items = (0..ENTRIES)
                    .map(|n| PickerItemSpec {
                        label: format!("{ENTRY} {n}"),
                        detail: None,
                        section: None,
                        section_detail: None,
                        age: None,
                    })
                    .collect();
                let (reply_tx, _) = flume::bounded(1);
                app.lua_picker
                    .open(0, items, PickerConfig::default(), reply_tx);
                ENTRY
            }
            Self::Picker(PickerId::Search) => {
                builtin(event_loop, BuiltinAction::Search);
                event_loop.handle_input(Event::Paste(ENTRY.into()));
                ENTRY
            }
            Self::Picker(PickerId::File) => {
                for n in 0..ENTRIES {
                    let file = format!("{ENTRY}_{n}");
                    fs::write(Path::new(&event_loop.ctx.workspace_cwd).join(file), "").unwrap();
                }
                builtin(event_loop, BuiltinAction::FilePicker);
                ENTRY
            }
        }
    }
}

fn mcp_server(n: usize) -> McpServerInfo {
    McpServerInfo {
        name: format!("{ENTRY}{n}"),
        transport_kind: "stdio",
        tool_count: 0,
        prompt_count: 0,
        status: McpServerStatus::Disabled,
        config_path: Default::default(),
        url: None,
        oauth: None,
    }
}

fn press_ctrl(event_loop: &mut EventLoop<'_>, letter: char) {
    event_loop.handle_input(Event::Key(KeyEvent::new(
        KeyCode::Char(letter),
        KeyModifiers::CONTROL,
    )));
}

fn builtin(event_loop: &mut EventLoop<'_>, action: BuiltinAction) {
    event_loop.render(UiAction::Builtin {
        target: None,
        action,
        anchor: None,
    });
}

/// The rectangle of the window in front on a terminal of {size}.
fn window_rect(app: &mut App, (width, height): (u16, u16)) -> Option<Rect> {
    draw_sized(app, width, height);
    app.hits.modal().map(|(_, rect)| rect)
}

fn shows(app: &mut App, text: &str) -> bool {
    let screen = draw_sized(app, TALL.0, TALL.1);
    app.hits.modal().is_some_and(|(_, window)| {
        (window.y..window.bottom()).any(|y| row(&screen, y).to_lowercase().contains(text))
    })
}

pub(super) fn click(event_loop: &mut EventLoop<'_>, x: u16, y: u16) {
    for kind in [MouseEventKind::Down, MouseEventKind::Up] {
        event_loop.handle_input(Event::Mouse(CtMouseEvent {
            kind: kind(MouseButton::Left),
            column: x,
            row: y,
            modifiers: KeyModifiers::NONE,
        }));
    }
}

/// Runs {test} on a session with a few prompts and the plugins that open
/// windows.
fn with_windows(test: impl FnOnce(&mut EventLoop<'_>, &PluginHost, &flume::Receiver<UiAction>)) {
    let mut harness = RuntimeHarness::new();
    load_builtins(&mut harness, &PLUGINS);
    run_event_loop_with_host(
        harness,
        |harness| {
            harness.ctx.as_mut().unwrap().keymap_reader = harness._host.keymap_reader();
            let mut session = harness.session();
            for n in 0..ENTRIES {
                let prompt = format!("{ENTRY} {n}");
                send_elsewhere(&harness.ctx().storage, &prompt);
                session.push_message(Message::user(prompt));
            }
            let mut runtime = harness.runtime(session);
            runtime.app.restore_display();
            runtime
        },
        |event_loop, host| {
            host.event_handle()
                .install_orchestration_services(event_loop.orchestration.clone());
            publish(event_loop, host);
            let plugin_actions = host.ui_action_rx();
            event_loop.sessions[0].app.wait_for_stored_state();
            test(event_loop, host, &plugin_actions);
        },
    );
}

#[test]
fn every_list_window_has_the_same_rectangle() {
    with_windows(|event_loop, _, plugin_actions| {
        spawn_child_chat(event_loop);
        event_loop.sessions[0].app.active_chat = 0;

        for window in ListWindow::all() {
            let text = window.open(event_loop).to_lowercase();
            run_until(event_loop, plugin_actions, |app| {
                shows(app, &text) && !shows(app, LOADING)
            });
            let app = &mut event_loop.sessions[0].app;
            assert_eq!(window_rect(app, TALL), Some(TALL_LIST), "{window:?}");
            assert_eq!(window_rect(app, LOW), Some(LOW_LIST), "{window:?}");
            for (width, height) in (0..=TINY).flat_map(|w| (0..=TINY).map(move |h| (w, h))) {
                if let Some(rect) = window_rect(app, (width, height)) {
                    assert!(
                        rect.right() <= width && rect.bottom() <= height,
                        "{window:?} at {rect} on {width}x{height}"
                    );
                }
            }

            if window != ListWindow::Help {
                window_rect(app, TALL);
                let below_the_entries = TALL_LIST.y + TALL_LIST.height * 3 / 4;
                click(event_loop, TALL.0 / 2, below_the_entries);
                for letter in NO_SUCH_ENTRY.chars() {
                    event_loop.handle_input(Event::Key(key(KeyCode::Char(letter))));
                }
                run_until(event_loop, plugin_actions, |app| shows(app, NO_MATCHES));
                let app = &mut event_loop.sessions[0].app;
                assert_eq!(window_rect(app, LOW), Some(LOW_LIST), "{window:?} filtered");
            }
            event_loop.sessions[0].app.close_all_overlays();
        }
    });
}

/// Like a long prompt pasted into the filter to find it again.
#[test_case(ListWindow::History ; "filter_below_the_list")]
#[test_case(ListWindow::Sessions ; "filter_above_the_list")]
fn the_end_of_a_filter_taller_than_its_window_stays_on_screen(window: ListWindow) {
    const PASTED_ROWS: usize = 60;
    const TYPED: &str = "typed after it";
    with_windows(|event_loop, _, plugin_actions| {
        let text = window.open(event_loop).to_lowercase();
        run_until(event_loop, plugin_actions, |app| {
            shows(app, &text) && !shows(app, LOADING)
        });

        event_loop.handle_input(Event::Paste("pasted\n".repeat(PASTED_ROWS)));
        event_loop.handle_input(Event::Paste(TYPED.into()));

        run_until(event_loop, plugin_actions, |app| shows(app, TYPED));
        let app = &mut event_loop.sessions[0].app;
        for (width, height) in [(140, 50), (80, 24), LOW] {
            let screen = draw_sized(app, width, height);
            let shown = (0..height).any(|y| row(&screen, y).contains(TYPED));
            assert!(shown, "not on a terminal of {width}x{height}");
        }
    });
}

/// Rows a dialog takes on a terminal of 140 by 50, for its shortest content.
#[test]
fn dialogs_fit_their_content() {
    const SIZE: (u16, u16) = (140, 50);
    const QUESTION: &str = "why";
    const LEAST_HEIGHT: u16 = 20;
    type Open = fn(&mut EventLoop<'_>);
    let dialogs: [(&str, Open, Option<u16>); 4] = [
        ("Usage", |event_loop| slash(event_loop, "/usage"), None),
        (
            QUESTION,
            |event_loop| {
                slash(event_loop, "/btw why");
                start_background_command(event_loop);
            },
            Some(5),
        ),
        (
            "Waiting",
            |event_loop| event_loop.sessions[0].app.login_picker.wait_for_test(),
            Some(3),
        ),
        (
            "Thinking",
            |event_loop| slash(event_loop, "/thinking"),
            Some(3),
        ),
    ];
    with_windows(|event_loop, _, plugin_actions| {
        for (text, open, height) in dialogs {
            open(event_loop);
            let text = text.to_lowercase();
            run_until(event_loop, plugin_actions, |app| shows(app, &text));
            let app = &mut event_loop.sessions[0].app;
            let rect = window_rect(app, SIZE).unwrap();
            assert_eq!((rect.x, rect.width), (24, 91), "{text}");
            assert!(rect.height < LEAST_HEIGHT, "{text}: {rect}");
            assert!(
                rect.y.abs_diff(SIZE.1 - rect.bottom()) <= 1,
                "{text}: {rect}"
            );
            if let Some(height) = height {
                assert_eq!(rect.height, height, "{text}");
            }
            app.close_all_overlays();
        }
    });
}

/// The outcomes of commands that ran before can still be in the queue.
pub(super) fn start_background_command(event_loop: &mut EventLoop<'_>) {
    let runtime = Arc::clone(&event_loop.ctx.command_runtime);
    let mut started = false;
    while !started {
        let event = runtime.recv_for_test().expect("a background command");
        started = matches!(
            event,
            CommandEvent::Outcome {
                outcome: CommandOutcome::Background(_),
                ..
            }
        );
        event_loop.handle_command(event);
    }
}

pub(super) fn slash(event_loop: &mut EventLoop<'_>, command: &str) {
    event_loop.sync_orchestration();
    let runtime = Arc::clone(&event_loop.ctx.command_runtime);
    runtime.dispatch_input(&event_loop.sessions[0].app.command_target, command.into());
}

/// What a plugin reads right after opening, and after its buffer has grown.
#[test]
fn a_plugin_reads_the_size_that_is_drawn() {
    const REPORT: &str = "size ";
    let probe = |options: &str, rows: usize| {
        format!(
            r#"makima.async.run(function()
  local buf = makima.ui.buf()
  buf:line("first")
  local win = makima.ui.open_win(buf, {{ {options} }})
  local function report()
    makima.notify("{REPORT}" .. win.width .. "x" .. win.height)
  end
  report()
  win:recv()
  local lines = {{}}
  for n = 1, {rows} do lines[n] = {{ {{ "row " .. n }} }} end
  buf:set_lines(lines)
  while win:recv().type ~= "resize" do end
  report()
  win:recv()
end)"#
        )
    };
    let terminal = crossterm::terminal::size().unwrap_or(NO_TERMINAL);
    let taller = usize::from(terminal.1 / 2);
    with_windows(|event_loop, host, plugin_actions| {
        for options in [
            r#"kind = "list""#,
            r#"kind = "list", border = "none""#,
            r#"kind = "dialog""#,
            r#"kind = "dialog", content_rows = 4"#,
        ] {
            host.load_source(PROBE_PLUGIN, &probe(options, taller))
                .unwrap();
            let mut drawn = Vec::new();
            let mut read = Vec::new();
            let deadline = Instant::now() + PUMP_TIMEOUT;
            while read.len() < 2 {
                assert!(Instant::now() < deadline, "{options}: only {read:?}");
                for action in plugin_actions.try_iter() {
                    match action {
                        UiAction::Notice { text, .. } if text.starts_with(REPORT) => {
                            read.push(text[REPORT.len()..].to_owned());
                        }
                        action => event_loop.render(action),
                    }
                }
                pump_until(event_loop, |_| true);
                let app = &mut event_loop.sessions[0].app;
                window_rect(app, terminal);
                if let Some((Surface::Float(id), _)) = app.hits.modal()
                    && let Some(content) = app.hits.rect_of(ClickTarget::WindowContent(id))
                {
                    drawn.push(format!("{}x{}", content.width, content.height));
                }
            }
            drawn.dedup();
            assert_eq!(read, drawn, "{options}");
            event_loop.sessions[0].app.close_all_overlays();
        }
    });
}
