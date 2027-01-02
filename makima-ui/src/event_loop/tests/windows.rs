//! Every centered window on a real screen. The rule they share is tested in
//! `makima-lua/src/api/util/window.rs`; this is about windows following it.

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use makima_lua::{
    LoginNews, LoginOption, LoginPrompt, McpList, McpReader, McpServer, McpStatus, PickerConfig,
    PickerItemSpec,
};
use ratatui::layout::Rect;
use strum::VariantArray;
use test_case::test_case;

use super::bars::{covered, draw_sized, load_builtins, publish, row};
use super::input_history::{run_until, send_elsewhere};
use super::views::spawn_child_chat;
use super::*;
use crate::app::App;
use crate::click::{ClickTarget, PickerId, Surface};
use crate::components::mcp_picker::McpPicker;
use crate::components::model_picker::ModelPicker;
use crate::components::{TEST_MODEL_PROVIDER, key};
use crate::model_facts::ModelFacts;

const DIAGRAM_REPLY: &str = "Like this:\n```mermaid\ngraph LR\n  one --> two\n```";
const DRAWN_EDGE: &str = "│ one ├──▶│ two │";
const GANTT_REPLY: &str = "Like this:\n```mermaid\ngantt\n  title launch plan\n```";
const GANTT_LINE: &str = "title launch plan";
const PLUGINS: [&str; 7] = [
    "btw", "context", "diagram", "history", "sessions", "thinking", "usage",
];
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
        PickerId::VARIANTS.iter().copied().map(Self::Picker).chain([
            Self::Help,
            Self::History,
            Self::Sessions,
        ])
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
                app.models = ModelFacts::default();
                app.models.store(Some(Arc::new(models)));
                app.model_picker = ModelPicker::new(app.models.clone());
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
                app.login_picker.hear_for_test(LoginNews::Asked {
                    question: 0,
                    prompt: LoginPrompt::Choice {
                        prompt: ENTRY.into(),
                        options: (0..ENTRIES)
                            .map(|n| LoginOption {
                                id: n.to_string(),
                                label: format!("{ENTRY} {n}"),
                                section: None,
                                detail: None,
                            })
                            .collect(),
                    },
                });
                ENTRY
            }
            Self::Picker(PickerId::Mcp) => {
                app.mcp_picker = McpPicker::new(McpReader::of(McpList {
                    servers: (0..ENTRIES).map(mcp_server).collect(),
                    config_error: None,
                }));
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

fn mcp_server(n: usize) -> McpServer {
    McpServer {
        name: format!("{ENTRY}{n}"),
        transport: "stdio".into(),
        tools: 0,
        prompts: 0,
        status: McpStatus::Disabled,
    }
}

fn press_ctrl(event_loop: &mut EventLoop<'_>, letter: char) {
    event_loop.handle_input(Event::Key(KeyEvent::new(
        KeyCode::Char(letter),
        KeyModifiers::CONTROL,
    )));
}

fn builtin(event_loop: &mut EventLoop<'_>, action: BuiltinAction) {
    let action = UiAction::Builtin {
        asker: None,
        action,
        anchor: None,
    };
    event_loop.render_in(event_loop.focused, action);
}

/// The rectangle of the window in front on a terminal of {size}.
fn window_rect(app: &mut App, (width, height): (u16, u16)) -> Option<Rect> {
    draw_sized(app, width, height);
    app.screen.pointer.hits.modal().map(|(_, rect)| rect)
}

/// Whether the window in front has {text}, and not only the rows beside it.
fn window_shows(app: &mut App, text: &str) -> bool {
    let screen = draw_sized(app, TALL.0, TALL.1);
    app.screen.pointer.hits.modal().is_some_and(|(_, window)| {
        (window.y..window.bottom())
            .any(|y| covered(&screen, Rect::new(window.x, y, window.width, 1)).contains(text))
    })
}

fn shows(app: &mut App, text: &str) -> bool {
    let screen = draw_sized(app, TALL.0, TALL.1);
    app.screen.pointer.hits.modal().is_some_and(|(_, window)| {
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
    with_reply(DIAGRAM_REPLY, test);
}

/// Like [`with_windows`], with {reply} as the last message.
fn with_reply(
    reply: &str,
    test: impl FnOnce(&mut EventLoop<'_>, &PluginHost, &flume::Receiver<UiAction>),
) {
    let mut harness = RuntimeHarness::new();
    load_builtins(&mut harness, &PLUGINS);
    let loopback = harness.connect_loopback();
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
            session.push_message(Message {
                role: Role::Assistant,
                content: vec![ContentBlock::Text { text: reply.into() }],
                ..Default::default()
            });
            harness.runtime(session)
        },
        |event_loop, host| {
            host.event_handle()
                .install_orchestration_services(event_loop.ctx.orchestration.clone());
            publish(event_loop, host);
            let plugin_actions = loopback.actions();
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
    let dialogs: [(&str, Open, Option<u16>); 5] = [
        ("Usage", |event_loop| slash(event_loop, "/usage"), None),
        ("Context", |event_loop| slash(event_loop, "/context"), None),
        (
            QUESTION,
            |event_loop| {
                run_command(event_loop, 0, "/btw why").unwrap();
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

#[test_case(DIAGRAM_REPLY, DRAWN_EDGE ; "a_flowchart_is_drawn")]
#[test_case(GANTT_REPLY, GANTT_LINE ; "a_gantt_shows_its_source")]
fn the_diagram_of_a_reply_is_in_its_window(reply: &str, expected: &str) {
    with_reply(reply, |event_loop, _, plugin_actions| {
        slash(event_loop, "/diagram");
        run_until(event_loop, plugin_actions, |app| {
            window_shows(app, expected)
        });
    });
}

fn slash(event_loop: &mut EventLoop<'_>, command: &str) {
    event_loop.sync_orchestration();
    start_command(event_loop, 0, command);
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
                        action => event_loop.render_in(event_loop.focused, action),
                    }
                }
                pump_until(event_loop, |_| true);
                let app = &mut event_loop.sessions[0].app;
                window_rect(app, terminal);
                if let Some((Surface::Float(id), _)) = app.screen.pointer.hits.modal()
                    && let Some(content) = app
                        .screen
                        .pointer
                        .hits
                        .rect_of(ClickTarget::WindowContent(id))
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
