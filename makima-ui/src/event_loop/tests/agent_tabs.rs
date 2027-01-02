//! What an agent opens belongs to its tab, whichever tab is on screen by then.

use std::cell::Cell;

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use makima_agent::{AgentRef, plan_state};
use makima_config::ToolKey;
use makima_lua::orchestration::OrchestrationServices;
use makima_lua::session_snapshot::STATUS_NEEDS_INPUT;
use makima_lua::test_support::PluginHostTestExt;
use makima_lua::{
    AnswerKey, AskNews, Asked, AskedFor, Asker, FloatConfig, PickerConfig, PickerItemSpec,
    PickerResult, Split, WinCommand, WinEvent,
};
use makima_providers::StopReason;
use test_case::test_case;

use super::bars::{draw_sized, load_builtins, publish, row};
use super::input_history::send_elsewhere;
use super::views::spawn_child_chat;
use super::windows::click;
use super::*;
use crate::app::App;
use crate::components::key;
use crate::input::InputReader;

const PROMPTS: [&str; 2] = ["delete the first?", "delete the second?"];
const ANSWER: &str = "Go ahead";
const OTHER_ANSWER: &str = "Leave it";
const SUBMIT_KEY: &str = "Enter";
const SUBMIT_LABEL: &str = "submit";
const QUESTION: &str = "question";
const BATCH: &str = "batch";
const SCRIPT: &str = "code_execution";
const LATE_COMMAND: &str = "/open-late";
const LATE_EVENT: &str = "OpenLate";
const LATE_PLUGIN: &str = "opens_late";
const CLOSED: &str = "closed";
const SUBMITTED: &str = "Plan submitted for review.";
/// The first row of the plan form.
const PLAN_FORM_ROW: &str = "Refine plan";
const SCREEN: (u16, u16) = (80, 24);

/// Calls {tool} on its first request, with the input {input} makes of the
/// prompt. Sends what it is told then to {answers} and ends the turn.
struct CallsOnce {
    tool: &'static str,
    input: fn(&str) -> serde_json::Value,
    answers: flume::Sender<String>,
}

impl Provider for CallsOnce {
    fn stream_message<'a>(
        &'a self,
        _: &'a Model,
        messages: &'a [Message],
        _: &'a str,
        _: &'a serde_json::Value,
        _: &'a flume::Sender<makima_providers::ProviderEvent>,
        _: ModelSettings,
        _: Option<&'a SessionRef>,
        _: &'a Invocation,
        _: RequestDelivery,
    ) -> BoxFuture<'a, Result<StreamResponse, AgentError>> {
        Box::pin(async move {
            let (block, stop_reason) = if let [prompt] = messages {
                let call = ContentBlock::ToolUse {
                    id: "call".into(),
                    name: self.tool.into(),
                    input: (self.input)(prompt.user_text().unwrap()),
                    thought_signature: None,
                };
                (call, StopReason::ToolUse)
            } else {
                let told = serde_json::to_string(messages.last().unwrap()).unwrap();
                self.answers.send(told).unwrap();
                let text = ContentBlock::Text {
                    text: "done".into(),
                };
                (text, StopReason::EndTurn)
            };
            Ok(StreamResponse {
                message: Message {
                    role: Role::Assistant,
                    content: vec![block],
                    ..Default::default()
                },
                usage: TokenUsage::default(),
                stop_reason: Some(stop_reason),
            })
        })
    }
}

/// Runs {test} on {count} tabs that share the bundled {plugins}, and on what
/// the plugins ask of the loop.
fn with_tabs(
    count: usize,
    plugins: &[&str],
    prepare: impl FnOnce(&mut RuntimeHarness),
    test: impl FnOnce(&mut EventLoop<'_>, &PluginHost, &flume::Receiver<UiAction>),
) {
    let mut harness = RuntimeHarness::new();
    load_builtins(&mut harness, plugins);
    prepare(&mut harness);
    let loopback = harness.connect_loopback();
    let keymaps = harness._host.keymap_reader();
    let ctx = harness.ctx.as_mut().unwrap();
    ctx.keymap_reader = keymaps;
    ctx.worker = WorkerLink::unattached(loopback.actions());
    let others = Cell::new(Vec::new());
    run_event_loop_with_host(
        harness,
        |harness| {
            others.set(
                (1..count)
                    .map(|_| harness.runtime(harness.session()))
                    .collect(),
            );
            harness.runtime(harness.session())
        },
        |event_loop, host| {
            event_loop.sessions.extend(others.take());
            for runtime in &mut event_loop.sessions {
                runtime.app.wait_for_stored_state();
            }
            host.event_handle()
                .install_orchestration_services(event_loop.ctx.orchestration.clone());
            host.wait_for_worker_barrier_for_test();
            event_loop.sync_orchestration();
            test(event_loop, host, &loopback.actions());
        },
    );
}

/// Runs {test} on {count} tabs whose agents call {tool} once.
fn with_agents(
    count: usize,
    plugins: &[&str],
    tool: &'static str,
    input: fn(&str) -> serde_json::Value,
    test: impl FnOnce(
        &mut EventLoop<'_>,
        &PluginHost,
        &flume::Receiver<UiAction>,
        &flume::Receiver<String>,
    ),
) {
    let (answers, answered) = flume::unbounded();
    with_tabs(
        count,
        plugins,
        |harness| {
            harness.change_host(|ctx| {
                let provider = Arc::new(CallsOnce {
                    tool,
                    input,
                    answers,
                });
                let model = ctx.model_slot.load().model.clone();
                ctx.model_slot = ProviderSlot::new(model, provider).0;
            });
        },
        |event_loop, host, actions| test(event_loop, host, actions, &answered),
    );
}

/// What a plugin asks of the loop next. The worker also tells how it stands.
fn next_action(actions: &flume::Receiver<UiAction>) -> UiAction {
    loop {
        match actions.recv_timeout(PUMP_TIMEOUT).unwrap() {
            UiAction::Storage(_) => {}
            action => return action,
        }
    }
}

fn serve_until(
    event_loop: &mut EventLoop<'_>,
    actions: &flume::Receiver<UiAction>,
    done: impl Fn(&mut EventLoop<'_>) -> bool,
) {
    let deadline = Instant::now() + PUMP_TIMEOUT;
    while !done(event_loop) {
        assert!(Instant::now() < deadline, "it never happened");
        for action in actions.try_iter() {
            render(event_loop, action);
        }
        pump_until(event_loop, |_| true);
    }
}

/// Runs turns of the real loop, without the paint, until {done} holds after
/// one.
fn turn_until(event_loop: &mut EventLoop<'_>, mut done: impl FnMut(&mut EventLoop<'_>) -> bool) {
    let (_keyboard, input) = flume::unbounded();
    event_loop.input = InputReader::from_receiver(input);
    let deadline = Instant::now() + PUMP_TIMEOUT;
    loop {
        event_loop.sync_orchestration();
        let _ = event_loop.tick();
        let _ = event_loop.drain_channels().unwrap();
        if done(event_loop) {
            return;
        }
        assert!(Instant::now() < deadline, "it never happened");
        std::thread::yield_now();
    }
}

fn lists_sessions(event_loop: &mut EventLoop<'_>, tab: usize) -> bool {
    shows(&mut event_loop.sessions[tab].app, "current")
}

fn press(event_loop: &mut EventLoop<'_>, code: KeyCode, modifiers: KeyModifiers) {
    event_loop.handle_input(Event::Key(KeyEvent::new(code, modifiers)));
}

fn shows(app: &mut App, text: &str) -> bool {
    let screen = draw_sized(app, SCREEN.0, SCREEN.1);
    (0..SCREEN.1).any(|y| row(&screen, y).contains(text))
}

fn tabs_that(event_loop: &mut EventLoop<'_>, check: impl Fn(&mut App) -> bool) -> Vec<usize> {
    let tabs = event_loop.sessions.iter_mut().enumerate();
    tabs.filter_map(|(tab, runtime)| check(&mut runtime.app).then_some(tab))
        .collect()
}

fn status(event_loop: &EventLoop<'_>, tab: usize) -> String {
    let row = live_session_row(&event_loop.sessions[tab].app, tab == event_loop.focused);
    row["status"].as_str().unwrap().to_owned()
}

fn root(event_loop: &EventLoop<'_>, tab: usize) -> AgentRef {
    let (manager, root) = event_loop.sessions[tab].handles.manager_and_root();
    manager.lookup(root).unwrap()
}

fn asker(event_loop: &EventLoop<'_>, tab: usize) -> Asker {
    Asker {
        session_id: Some(event_loop.sessions[tab].id()),
        agent: root(event_loop, tab).id(),
    }
}

/// Hands the loop {action} as the worker of the tab on screen does.
fn render(event_loop: &mut EventLoop<'_>, action: UiAction) {
    event_loop.render_in(event_loop.focused, action);
}

fn question(prompt: &str) -> serde_json::Value {
    let options = [json!({ "label": ANSWER })];
    json!({ "questions": [{ "question": prompt, "header": prompt, "options": options }] })
}

fn question_in_a_batch(prompt: &str) -> serde_json::Value {
    json!({ "tool_calls": [{ "tool": QUESTION, "parameters": question(prompt) }] })
}

#[test_case(QUESTION, question ; "direct_call")]
#[test_case(BATCH, question_in_a_batch ; "call_in_a_batch")]
fn questions_wait_in_the_tabs_of_the_agents_that_ask(
    tool: &'static str,
    input: fn(&str) -> serde_json::Value,
) {
    const ON_SCREEN: usize = 2;
    with_agents(
        3,
        &[QUESTION, BATCH],
        tool,
        input,
        |event_loop, _, actions, answered| {
            event_loop.set_focused(ON_SCREEN);
            for (tab, prompt) in PROMPTS.into_iter().enumerate() {
                event_loop.submit_text(tab, prompt.into()).unwrap();
            }
            serve_until(event_loop, actions, |event_loop| {
                tabs_that(event_loop, |app| shows(app, ANSWER)).len() == PROMPTS.len()
            });

            for (tab, prompt) in PROMPTS.into_iter().enumerate() {
                assert_eq!(status(event_loop, tab), STATUS_NEEDS_INPUT);
                assert!(shows(&mut event_loop.sessions[tab].app, prompt));
            }
            assert_eq!(status(event_loop, ON_SCREEN), STATUS_IDLE);
            press(event_loop, KeyCode::Char('x'), KeyModifiers::NONE);
            let input = &event_loop.sessions[ON_SCREEN].app.input_box;
            assert_eq!(input.buffer.value(), "x");

            event_loop.set_focused(1);
            read_the_screen(event_loop);
            press(event_loop, KeyCode::Enter, KeyModifiers::NONE);
            serve_until(event_loop, actions, |_| !answered.is_empty());
            let told = answered.recv().unwrap();
            let answer = format!("{}: {ANSWER}", PROMPTS[1]);
            assert!(told.contains(&answer), "{told}");
            serve_until(event_loop, actions, |event_loop| {
                tabs_that(event_loop, |app| app.awaiting_input()) == [0]
            });
            assert!(answered.is_empty(), "nobody answered the first question");
        },
    );
}

/// The user typed in the tab, and left it before the agent asked.
#[test]
fn a_question_held_back_by_typing_is_announced_from_the_background() {
    with_tabs(
        2,
        &[],
        |_| {},
        |event_loop, _, _| {
            press(event_loop, KeyCode::Char('x'), KeyModifiers::NONE);
            event_loop.set_focused(1);
            let _question = ask(event_loop);
            assert_eq!(status(event_loop, 0), STATUS_IDLE);

            event_loop.sessions[0].app.pause();
            let _ = event_loop.tick();

            assert_eq!(status(event_loop, 0), STATUS_NEEDS_INPUT);
        },
    );
}

/// The two ends of a window that its plugin holds. The window closes with them.
struct PluginWindow {
    events: flume::Receiver<WinEvent>,
    commands: flume::Sender<WinCommand>,
}

impl PluginWindow {
    fn keys(&self) -> Vec<String> {
        let events = self.events.try_iter();
        events
            .filter_map(|event| match event {
                WinEvent::Key { key } => Some(key),
                _ => None,
            })
            .collect()
    }
}

/// Opens a window of the main agent of {tab}.
fn open_window(event_loop: &mut EventLoop<'_>, tab: usize, config: FloatConfig) -> PluginWindow {
    let (event_tx, events) = flume::unbounded();
    let (commands, cmd_rx) = flume::unbounded();
    let window = UiAction::OpenWin {
        asker: Some(asker(event_loop, tab)),
        buf: Arc::new(makima_agent::SharedBuf::new()),
        config,
        focus: true,
        event_tx,
        cmd_rx,
    };
    render(event_loop, window);
    PluginWindow { events, commands }
}

/// A plugin closes its window and opens a list. Both arrive after the windows
/// were looked at, and the user presses a key as soon as the list is drawn.
#[test]
fn a_list_has_the_first_key_when_a_window_closed_before_it() {
    const ITEMS: [&str; 2] = ["alpha", "beta"];
    with_event_loop(|event_loop| {
        let window = open_window(event_loop, 0, FloatConfig::default());
        let _ = event_loop.tick();
        window.commands.send(WinCommand::Close).unwrap();
        let (reply_tx, reply) = flume::bounded(1);
        let items = ITEMS.map(|label| PickerItemSpec {
            label: label.into(),
            ..Default::default()
        });
        render(
            event_loop,
            UiAction::OpenListPicker {
                asker: None,
                id: 1,
                items: items.into(),
                config: PickerConfig::default(),
                reply_tx,
            },
        );
        event_loop.paint().unwrap();

        for code in [KeyCode::Down, KeyCode::Enter] {
            event_loop.handle_input(Event::Key(key(code)));
            let _ = event_loop.tick();
        }

        assert_eq!(window.keys(), Vec::<String>::new());
        assert_eq!(reply.try_recv(), Ok(PickerResult::Choice(1)));
    });
}

fn ask(event_loop: &mut EventLoop<'_>) -> PluginWindow {
    ask_in(event_loop, 0)
}

fn ask_in(event_loop: &mut EventLoop<'_>, tab: usize) -> PluginWindow {
    let config = FloatConfig {
        split: Split::Below,
        needs_input: true,
        footer: vec![(SUBMIT_KEY.into(), SUBMIT_LABEL.into())],
        ..Default::default()
    };
    open_window(event_loop, tab, config)
}

/// Until what is on screen takes answers, unless the user writes.
pub(super) fn read_the_screen(event_loop: &mut EventLoop<'_>) {
    event_loop.sync_front();
    event_loop.paint().unwrap();
    let focused = event_loop.focused;
    event_loop.sessions[focused].app.read_asks();
}

fn ask_behind_another_tab(event_loop: &mut EventLoop<'_>) -> PluginWindow {
    event_loop.set_focused(1);
    read_the_screen(event_loop);
    ask(event_loop)
}

fn switch_to_its_tab(event_loop: &mut EventLoop<'_>) -> PluginWindow {
    let question = ask_behind_another_tab(event_loop);
    event_loop.set_focused(0);
    question
}

/// Each tab counts its windows from the start, so both have the same id.
fn switch_from_the_question_of_another_tab(event_loop: &mut EventLoop<'_>) -> PluginWindow {
    event_loop.set_focused(1);
    let _other = ask_in(event_loop, 1);
    read_the_screen(event_loop);
    let question = ask(event_loop);
    event_loop.set_focused(0);
    question
}

fn close_the_tab_in_front(event_loop: &mut EventLoop<'_>) -> PluginWindow {
    let question = ask_behind_another_tab(event_loop);
    release_runtime(event_loop.remove_runtime(1));
    question
}

/// The question came up while the user moved through the task list.
fn pick_a_subagent_in_the_task_list(event_loop: &mut EventLoop<'_>) -> PluginWindow {
    spawn_child_chat(event_loop);
    let app = &mut event_loop.sessions[0].app;
    app.run_builtin(BuiltinAction::PrevChat);
    read_the_screen(event_loop);
    press(event_loop, KeyCode::Char('x'), KeyModifiers::CONTROL);
    press(event_loop, KeyCode::Down, KeyModifiers::NONE);
    keep_typing(event_loop);
    let question = ask(event_loop);
    press(event_loop, KeyCode::Enter, KeyModifiers::NONE);
    assert!(!event_loop.sessions[0].app.is_main_chat());
    event_loop.sessions[0].app.stop_writing();
    question
}

fn ask_while_idle(event_loop: &mut EventLoop<'_>) -> PluginWindow {
    read_the_screen(event_loop);
    ask(event_loop)
}

fn ask_and_let_the_user_read(event_loop: &mut EventLoop<'_>) -> PluginWindow {
    let question = ask_while_idle(event_loop);
    read_the_screen(event_loop);
    question
}

fn ask_while_the_user_types(event_loop: &mut EventLoop<'_>) -> PluginWindow {
    keep_typing(event_loop);
    let question = ask_while_idle(event_loop);
    read_the_screen(event_loop);
    event_loop.sessions[0].app.stop_writing();
    question
}

fn put_it_off_until_the_next_prompt(event_loop: &mut EventLoop<'_>) -> PluginWindow {
    let question = ask_and_let_the_user_read(event_loop);
    press(event_loop, KeyCode::Char('m'), KeyModifiers::ALT);
    press(event_loop, KeyCode::Char('x'), KeyModifiers::NONE);
    read_the_screen(event_loop);
    press(event_loop, KeyCode::Enter, KeyModifiers::NONE);
    question
}

fn ask_again_after_an_answer(event_loop: &mut EventLoop<'_>) -> PluginWindow {
    drop(ask_and_let_the_user_read(event_loop));
    let _ = event_loop.tick();
    assert!(!event_loop.sessions[0].app.question_active());
    ask(event_loop)
}

fn ask_in_place_of_another_question(event_loop: &mut EventLoop<'_>) -> PluginWindow {
    let _first = ask_and_let_the_user_read(event_loop);
    let question = ask(event_loop);
    let _ = event_loop.tick();
    question
}

fn close_a_window_above_it(event_loop: &mut EventLoop<'_>) -> PluginWindow {
    let question = ask_and_let_the_user_read(event_loop);
    let window = open_window(event_loop, 0, FloatConfig::default());
    event_loop.paint().unwrap();
    press(event_loop, KeyCode::Enter, KeyModifiers::NONE);
    assert_eq!(window.keys(), ["enter"]);
    drop(window);
    let _ = event_loop.tick();
    question
}

fn close_the_help_above_it(event_loop: &mut EventLoop<'_>) -> PluginWindow {
    let question = ask_and_let_the_user_read(event_loop);
    event_loop.sessions[0].app.help_modal.toggle();
    event_loop.paint().unwrap();
    press(event_loop, KeyCode::Esc, KeyModifiers::NONE);
    question
}

fn close_the_rewind_list_above_it(event_loop: &mut EventLoop<'_>) -> PluginWindow {
    let question = ask_and_let_the_user_read(event_loop);
    let list = &mut event_loop.sessions[0].app.rewind_picker;
    list.open(Vec::new(), ANSWER);
    event_loop.paint().unwrap();
    press(event_loop, KeyCode::Esc, KeyModifiers::NONE);
    question
}

/// Presses Enter on a {question} that no frame has shown with the keys yet.
fn only_an_enter_after_the_pause_answers(event_loop: &mut EventLoop<'_>, question: &PluginWindow) {
    assert!(event_loop.sessions[0].app.question_active());
    press(event_loop, KeyCode::Enter, KeyModifiers::NONE);
    assert!(question.keys().is_empty(), "before the first frame");

    event_loop.paint().unwrap();
    press(event_loop, KeyCode::Enter, KeyModifiers::NONE);
    assert!(question.keys().is_empty(), "right after the first frame");
    assert!(event_loop.sessions[0].app.question_active());

    read_the_screen(event_loop);
    for _ in 0..2 {
        press(event_loop, KeyCode::Enter, KeyModifiers::NONE);
        event_loop.paint().unwrap();
    }
    assert_eq!(question.keys(), ["enter"; 2], "one form can ask twice");
}

#[test_case(switch_to_its_tab ; "another_tab")]
#[test_case(switch_from_the_question_of_another_tab ; "another_tab_with_a_question")]
#[test_case(close_the_tab_in_front ; "closed_tab")]
#[test_case(pick_a_subagent_in_the_task_list ; "task_list")]
#[test_case(ask_while_idle ; "idle_user")]
#[test_case(ask_while_the_user_types ; "typing_user_who_pauses")]
#[test_case(put_it_off_until_the_next_prompt ; "put_off")]
#[test_case(ask_again_after_an_answer ; "second_question")]
#[test_case(ask_in_place_of_another_question ; "replaced_question")]
#[test_case(close_a_window_above_it ; "window_above")]
#[test_case(close_the_help_above_it ; "help_above")]
#[test_case(close_the_rewind_list_above_it ; "rewind_list_above")]
fn an_enter_right_after_a_question_gets_the_keys_does_not_answer(
    ask: fn(&mut EventLoop<'_>) -> PluginWindow,
) {
    with_tabs(
        2,
        &[],
        |_| {},
        |event_loop, _, _| {
            let question = ask(event_loop);
            only_an_enter_after_the_pause_answers(event_loop, &question);
        },
    );
}

#[test]
fn a_second_enter_in_a_list_above_a_question_does_not_answer() {
    with_tabs(
        1,
        &["sessions"],
        |_| {},
        |event_loop, _, _| {
            press(event_loop, KeyCode::Char('p'), KeyModifiers::CONTROL);
            turn_until(event_loop, |event_loop| lists_sessions(event_loop, 0));
            let question = ask_while_idle(event_loop);
            press(event_loop, KeyCode::Enter, KeyModifiers::NONE);
            turn_until(event_loop, |event_loop| {
                !lists_sessions(event_loop, 0) && event_loop.sessions[0].app.question_active()
            });
            only_an_enter_after_the_pause_answers(event_loop, &question);
        },
    );
}

fn go_to_the_previous_chat(event_loop: &mut EventLoop<'_>) {
    let action = UiAction::Builtin {
        asker: None,
        action: BuiltinAction::PrevChat,
        anchor: None,
    };
    render(event_loop, action);
}

fn open_the_chat_of_the_main_agent(event_loop: &mut EventLoop<'_>) {
    let main = root(event_loop, 0).id();
    render(event_loop, UiAction::FocusAgent(main));
}

/// The question is on screen in every chat of its tab.
#[test_case(go_to_the_previous_chat ; "previous_chat")]
#[test_case(open_the_chat_of_the_main_agent ; "chat_of_an_agent")]
fn an_enter_answers_right_after_a_change_of_the_chat(change: fn(&mut EventLoop<'_>)) {
    with_tabs(
        1,
        &[],
        |_| {},
        |event_loop, _, _| {
            spawn_child_chat(event_loop);
            let question = ask_and_let_the_user_read(event_loop);
            change(event_loop);
            assert!(event_loop.sessions[0].app.is_main_chat());
            event_loop.paint().unwrap();
            press(event_loop, KeyCode::Enter, KeyModifiers::NONE);
            assert_eq!(question.keys(), ["enter"]);
        },
    );
}

/// The user goes on typing in the first tab.
fn keep_typing(event_loop: &mut EventLoop<'_>) {
    event_loop.sessions[0].app.keep_writing();
}

/// Opens the session list over a question that waits for the user to stop
/// typing, and has {close} close it.
fn close_the_session_list_over_a_held_question(
    event_loop: &mut EventLoop<'_>,
    close: fn(&mut EventLoop<'_>),
) -> PluginWindow {
    press(event_loop, KeyCode::Char('n'), KeyModifiers::NONE);
    keep_typing(event_loop);
    let question = ask(event_loop);
    press(event_loop, KeyCode::Char('p'), KeyModifiers::CONTROL);
    turn_until(event_loop, |event_loop| lists_sessions(event_loop, 0));
    close(event_loop);
    keep_typing(event_loop);
    turn_until(event_loop, |event_loop| !lists_sessions(event_loop, 0));
    assert!(!event_loop.sessions[0].app.question_active());
    question
}

#[test]
fn a_held_question_does_not_take_the_keys_of_a_closed_session_list() {
    with_tabs(
        1,
        &["sessions"],
        |_| {},
        |event_loop, _, _| {
            let question = close_the_session_list_over_a_held_question(event_loop, |event_loop| {
                press(event_loop, KeyCode::Esc, KeyModifiers::NONE);
            });
            press(event_loop, KeyCode::Char('o'), KeyModifiers::NONE);
            assert!(question.keys().is_empty());
            assert_eq!(event_loop.sessions[0].app.input_box.buffer.value(), "no");

            event_loop.sessions[0].app.pause();
            press(event_loop, KeyCode::Down, KeyModifiers::NONE);
            assert_eq!(question.keys(), ["down"], "the pause gave it the keys");
        },
    );
}

#[test]
fn a_held_question_gets_no_enter_after_a_round_trip_through_the_session_list() {
    with_tabs(
        2,
        &["sessions"],
        |_| {},
        |event_loop, _, _| {
            let question =
                close_the_session_list_over_a_held_question(event_loop, pick_the_next_tab);
            assert_eq!(event_loop.focused, 1);
            press(event_loop, KeyCode::Char('p'), KeyModifiers::CONTROL);
            turn_until(event_loop, |event_loop| lists_sessions(event_loop, 1));
            pick_the_next_tab(event_loop);
            turn_until(event_loop, |event_loop| event_loop.focused == 0);
            press(event_loop, KeyCode::Enter, KeyModifiers::NONE);
            assert!(question.keys().is_empty());
        },
    );
}

/// asks-10: the user may have meant it for the other tab.
#[test_case(KeyCode::Down, KeyModifiers::NONE, "down" ; "arrow")]
#[test_case(KeyCode::Char('2'), KeyModifiers::NONE, "2" ; "number")]
#[test_case(KeyCode::Esc, KeyModifiers::NONE, "esc" ; "escape")]
#[test_case(KeyCode::Enter, KeyModifiers::SHIFT, "shift+enter" ; "newline")]
fn keys_reach_a_question_a_moment_after_a_switch(
    code: KeyCode,
    modifiers: KeyModifiers,
    key: &str,
) {
    with_tabs(
        2,
        &[],
        |_| {},
        |event_loop, _, _| {
            let question = switch_to_its_tab(event_loop);
            event_loop.paint().unwrap();
            press(event_loop, code, modifiers);
            assert!(question.keys().is_empty());
            event_loop.sessions[0].app.pause();
            press(event_loop, code, modifiers);
            assert_eq!(question.keys(), [key]);
        },
    );
}

#[test]
fn a_click_answers_a_question_after_a_switch() {
    with_tabs(
        2,
        &[],
        |_| {},
        |event_loop, _, _| {
            let question = switch_to_its_tab(event_loop);
            read_the_screen(event_loop);
            let screen = draw_sized(&mut event_loop.sessions[0].app, SCREEN.0, SCREEN.1);
            let (x, y) = (0..SCREEN.1)
                .find_map(|y| {
                    let row = row(&screen, y);
                    let start = row.find(SUBMIT_LABEL)?;
                    Some((row[..start].chars().count() as u16, y))
                })
                .unwrap();
            click(event_loop, x, y);
            assert_eq!(question.keys(), ["enter"]);
        },
    );
}

/// The main agent of the first tab asks for {question}, not in a window.
fn asks(event_loop: &mut EventLoop<'_>, question: AskedFor) {
    let key = AnswerKey {
        agent_id: root(event_loop, 0).id(),
        ask_id: MakimaId::generate(),
    };
    let asked = Asked {
        key,
        subagent: None,
        question,
    };
    let app = &mut event_loop.sessions[0].app;
    app.update(Msg::Ask(AskNews::Asked(Box::new(asked))));
}

/// The form of the `question` tool is not a window.
#[test]
fn each_question_of_the_tool_takes_an_enter_after_its_own_pause() {
    with_tabs(
        1,
        &[],
        |_| {},
        |event_loop, _, _| {
            read_the_screen(event_loop);
            for prompt in PROMPTS {
                asks(
                    event_loop,
                    AskedFor::Answers(question(prompt)["questions"].take()),
                );
            }
            for prompt in PROMPTS {
                let _ = event_loop.tick();
                press(event_loop, KeyCode::Enter, KeyModifiers::NONE);
                assert!(shows(&mut event_loop.sessions[0].app, prompt), "{prompt}");

                event_loop.paint().unwrap();
                press(event_loop, KeyCode::Enter, KeyModifiers::NONE);
                assert!(shows(&mut event_loop.sessions[0].app, prompt), "{prompt}");

                read_the_screen(event_loop);
                press(event_loop, KeyCode::Enter, KeyModifiers::NONE);
                assert!(!shows(&mut event_loop.sessions[0].app, prompt), "{prompt}");
            }
        },
    );
}

#[test]
fn a_permission_prompt_takes_its_keys_a_moment_after_a_switch() {
    with_tabs(
        2,
        &[],
        |_| {},
        |event_loop, _, _| {
            event_loop.set_focused(1);
            read_the_screen(event_loop);
            let permission = AskedFor::Permission {
                tool: ToolKey::native(LATE_TOOL),
                scopes: Vec::new(),
            };
            asks(event_loop, permission);
            event_loop.set_focused(0);
            event_loop.paint().unwrap();

            press(event_loop, KeyCode::Enter, KeyModifiers::NONE);
            assert!(event_loop.sessions[0].app.permission_active());
            read_the_screen(event_loop);
            press(event_loop, KeyCode::Char('y'), KeyModifiers::NONE);
            assert!(!event_loop.sessions[0].app.permission_active());
        },
    );
}

fn two_answers(prompt: &str) -> serde_json::Value {
    let mut input = question(prompt);
    let options = input["questions"][0]["options"].as_array_mut().unwrap();
    options.push(json!({ "label": OTHER_ANSWER }));
    input
}

/// The steps of the report: the session list, and Enter twice.
#[test]
fn a_second_enter_in_the_session_list_does_not_answer() {
    with_agents(
        2,
        &[QUESTION, "sessions"],
        QUESTION,
        two_answers,
        |event_loop, _, actions, answered| {
            event_loop.set_focused(1);
            event_loop.submit_text(0, PROMPTS[0].into()).unwrap();
            serve_until(event_loop, actions, |event_loop| {
                shows(&mut event_loop.sessions[0].app, OTHER_ANSWER)
            });
            read_the_screen(event_loop);
            press(event_loop, KeyCode::Char('p'), KeyModifiers::CONTROL);
            turn_until(event_loop, |event_loop| lists_sessions(event_loop, 1));
            pick_the_next_tab(event_loop);
            turn_until(event_loop, |event_loop| event_loop.focused == 0);

            press(event_loop, KeyCode::Enter, KeyModifiers::NONE);
            read_the_screen(event_loop);
            press(event_loop, KeyCode::Down, KeyModifiers::NONE);
            press(event_loop, KeyCode::Enter, KeyModifiers::NONE);

            serve_until(event_loop, actions, |_| !answered.is_empty());
            let told = answered.recv().unwrap();
            let answer = format!("{}: {OTHER_ANSWER}", PROMPTS[0]);
            assert!(told.contains(&answer), "{told}");
        },
    );
}

/// Puts the agent of the chat in front in {tab} in plan mode, with {plan} in its
/// plan file.
fn write_plan(event_loop: &mut EventLoop<'_>, tab: usize, plan: &str) {
    // A new subagent takes no mode before its tab has heard that it is live.
    pump_until(event_loop, |event_loop| {
        event_loop.sessions[tab].selected_live_agent().is_some()
    });
    let app = &event_loop.sessions[tab].app;
    let (manager, root) = event_loop.sessions[tab].handles.manager_and_root();
    let agent = manager.reference(app.selected_agent_id().unwrap_or(root));
    let plan_path = || {
        let config = agent.effective_config().unwrap().unwrap();
        config.mode.plan_path().map(Path::to_path_buf)
    };
    let change = Action::ChangeMode(ModeId::Plan.key().into());
    event_loop.dispatch(tab, vec![change]);
    pump_until(event_loop, |_| plan_path().is_some());
    let path = plan_path().unwrap();
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, plan).unwrap();
    let agent = agent.id();
    pump_until(event_loop, |event_loop| {
        let config = event_loop.sessions[tab].app.agent_config(agent);
        config.is_some_and(|config| config.plan_path().is_some())
    });
}

/// {plan} is in the chat that {turn} brings to the front, not in the one there
/// now.
fn shows_only_in(
    event_loop: &mut EventLoop<'_>,
    actions: &flume::Receiver<UiAction>,
    turn: BuiltinAction,
    plan: &str,
) {
    serve_until(event_loop, actions, |event_loop| {
        let chats = event_loop.sessions[0].app.chats.iter();
        let mut messages = chats.flat_map(|chat| chat.messages());
        messages.any(|message| message.text.contains(plan))
    });
    let app = &mut event_loop.sessions[0].app;
    assert_eq!(app.last_notice(), None);
    assert!(!shows(app, plan));
    app.run_builtin(turn);
    assert!(shows(app, plan));
}

#[test]
fn plan_submit_shows_the_plan_of_its_agent_behind_another_chat() {
    const PLAN: &str = "plan of the main agent";
    with_agents(
        1,
        &["plan_submit_tool"],
        "plan_submit",
        no_input,
        |event_loop, _, actions, answered| {
            write_plan(event_loop, 0, PLAN);
            spawn_child_chat(event_loop);
            assert!(!event_loop.sessions[0].app.is_main_chat());
            event_loop.submit_text(0, PROMPTS[0].into()).unwrap();
            serve_until(event_loop, actions, |_| !answered.is_empty());

            assert!(answered.recv().unwrap().contains(SUBMITTED));
            shows_only_in(event_loop, actions, BuiltinAction::PrevChat, PLAN);
            event_loop.sync_plan_forms();
            assert!(shows(&mut event_loop.sessions[0].app, PLAN_FORM_ROW));
        },
    );
}

#[test]
fn plan_submit_of_a_subagent_shows_its_plan_in_its_chat() {
    const PLAN: &str = "plan of the subagent";
    with_tabs(
        1,
        &[],
        |_| {},
        |event_loop, _, actions| {
            let subagent = spawn_child_chat(event_loop);
            write_plan(event_loop, 0, PLAN);
            event_loop.sessions[0]
                .app
                .run_builtin(BuiltinAction::PrevChat);

            let asker = Asker {
                agent: subagent,
                ..asker(event_loop, 0)
            };
            render(
                event_loop,
                UiAction::Builtin {
                    asker: Some(asker),
                    action: BuiltinAction::PlanSubmit,
                    anchor: None,
                },
            );

            shows_only_in(event_loop, actions, BuiltinAction::NextChat, PLAN);
        },
    );
}

#[test]
fn plan_submit_tells_the_model_that_there_is_no_plan() {
    const BLANK: &str = " \n";
    with_agents(
        1,
        &["plan_submit_tool"],
        "plan_submit",
        no_input,
        |event_loop, _, actions, answered| {
            write_plan(event_loop, 0, BLANK);
            event_loop.submit_text(0, PROMPTS[0].into()).unwrap();
            serve_until(event_loop, actions, |_| !answered.is_empty());
            let told = answered.recv().unwrap();
            assert!(!told.contains(SUBMITTED), "{told}");
            assert!(told.contains("\"is_error\":true"), "{told}");
        },
    );
}

#[test]
fn plan_submit_tells_the_model_that_the_submission_was_not_recorded() {
    with_agents(
        1,
        &["plan_submit_tool"],
        "plan_submit",
        no_input,
        |event_loop, _, actions, answered| {
            write_plan(event_loop, 0, "a plan");
            let access = root(event_loop, 0).state_access();
            let slot = plan_state::slot(&access).unwrap();
            let current = slot.get(&access).unwrap();
            let mut plans = current.value.unwrap();
            plans
                .values_mut()
                .for_each(|plan| plan.path = "/another-plan.md".into());
            slot.set(&access, plans, Some(current.revision)).unwrap();
            event_loop.submit_text(0, PROMPTS[0].into()).unwrap();
            serve_until(event_loop, actions, |_| !answered.is_empty());
            let told = answered.recv().unwrap();
            assert!(!told.contains(SUBMITTED), "{told}");
            assert!(told.contains("\"is_error\":true"), "{told}");
        },
    );
}

#[test]
fn plan_submit_shows_the_plan_of_the_tab_of_its_agent() {
    const PLANS: [&str; 2] = ["plan of the first tab", "plan of the second tab"];
    with_agents(
        2,
        &["plan_submit_tool"],
        "plan_submit",
        no_input,
        |event_loop, _, actions, _| {
            for (tab, plan) in PLANS.into_iter().enumerate() {
                write_plan(event_loop, tab, plan);
            }
            event_loop.set_focused(1);
            event_loop.submit_text(0, PROMPTS[0].into()).unwrap();
            let plans_shown = |event_loop: &mut EventLoop<'_>| {
                PLANS.map(|plan| tabs_that(event_loop, |app| shows(app, plan)))
            };
            serve_until(event_loop, actions, |event_loop| {
                !plans_shown(event_loop).concat().is_empty()
            });

            assert_eq!(plans_shown(event_loop), [vec![0], vec![]]);
        },
    );
}

/// Runs a command in the first of two tabs that waits for a reply and then
/// runs {open}. {meanwhile} happens before the reply arrives.
fn open_late(
    open: &str,
    meanwhile: impl FnOnce(&mut EventLoop<'_>),
    test: impl FnOnce(&mut EventLoop<'_>, UiAction, &flume::Receiver<UiAction>),
) {
    with_tabs(
        2,
        &[],
        |_| {},
        |event_loop, host, actions| {
            let source = format!(
                r#"
                makima.api.register_command({{
                    name = "{LATE_COMMAND}", tui_only = false,
                    handler = function()
                        assert(makima.fn.winsaveview())
                        {open}
                    end,
                }})
                "#
            );
            host.load_source(LATE_PLUGIN, &source).unwrap();
            super::start_command(event_loop, 0, LATE_COMMAND);
            let gate = next_action(actions);
            meanwhile(event_loop);
            render(event_loop, gate);
            let action = next_action(actions);
            test(event_loop, action, actions);
        },
    );
}

const WINDOW: &str = "makima.ui.open_win(makima.ui.buf(), { focus = true }):recv()";
const LIST: &str = "makima.ui.open_list_picker({ 'item' })";
const SEARCH: &str = "makima.ui.action('search')";

fn something_is_open(app: &mut App) -> bool {
    app.any_overlay_open()
}

#[test_case(WINDOW, true ; "window")]
#[test_case(LIST, true ; "list_picker")]
#[test_case(SEARCH, false ; "builtin_action")]
fn a_command_opens_in_the_tab_it_ran_in(open: &str, announced: bool) {
    open_late(
        open,
        |event_loop| event_loop.set_focused(1),
        |event_loop, action, _| {
            render(event_loop, action);
            assert_eq!(tabs_that(event_loop, something_is_open), [0]);
            let expected = if announced {
                STATUS_NEEDS_INPUT
            } else {
                STATUS_IDLE
            };
            assert_eq!(status(event_loop, 0), expected);
            event_loop.set_focused(0);
            assert_eq!(status(event_loop, 0), STATUS_IDLE);
        },
    );
}

/// The window of `/btw` opens from a command in the background, and the user can
/// be in another tab by then.
#[test]
fn btw_opens_in_the_tab_it_was_asked_in() {
    with_tabs(
        2,
        &["btw"],
        |_| {},
        |event_loop, host, actions| {
            publish(event_loop, host);
            run_command(event_loop, 0, "/btw why").unwrap();
            event_loop.set_focused(1);
            serve_until(event_loop, actions, |event_loop| {
                !tabs_that(event_loop, something_is_open).is_empty()
            });
            assert_eq!(tabs_that(event_loop, something_is_open), [0]);
        },
    );
}

#[test_case("makima.async.run(open)", 0 ; "async_task_of_the_command")]
#[test_case("makima.defer_fn(open, 0)", 1 ; "timer_without_an_agent")]
fn a_callback_opens_in_the_tab_of_its_agent_or_on_screen(later: &str, tab: usize) {
    open_late(
        &format!("local function open() {WINDOW} end {later}"),
        |event_loop| event_loop.set_focused(1),
        |event_loop, action, _| {
            render(event_loop, action);
            assert_eq!(tabs_that(event_loop, something_is_open), [tab]);
        },
    );
}

const LATE_TOOL: &str = "late_tool";

/// Plugin code around a tool call that is not its handler.
#[test_case("start = open", "" ; "start_callback")]
#[test_case("", "makima.api.set_slot('tool.late_tool.input', open)" ; "slot_layer")]
fn code_around_a_tool_call_opens_in_the_tab_of_its_agent(field: &str, layer: &str) {
    let source = format!(
        r#"
        local function open() {WINDOW} end
        makima.api.register_tool({{
            name = "{LATE_TOOL}", description = "opens late", kind = "read",
            schema = {{ type = "object", properties = {{}} }},
            handler = function() return "" end,
            {field}
        }})
        {layer}
        "#
    );
    with_agents(
        2,
        &[],
        LATE_TOOL,
        |_| json!({}),
        |event_loop, host, actions, answered| {
            host.load_source(LATE_PLUGIN, &source).unwrap();
            event_loop.set_focused(1);
            event_loop.submit_text(0, PROMPTS[0].into()).unwrap();
            serve_until(event_loop, actions, |event_loop| {
                !tabs_that(event_loop, something_is_open).is_empty()
            });
            assert_eq!(tabs_that(event_loop, something_is_open), [0]);

            event_loop.set_focused(0);
            press(event_loop, KeyCode::Enter, KeyModifiers::NONE);
            serve_until(event_loop, actions, |_| !answered.is_empty());
        },
    );
}

fn no_input(_: &str) -> serde_json::Value {
    json!({})
}

fn late_tool_in_a_batch(_: &str) -> serde_json::Value {
    json!({ "tool_calls": [{ "tool": LATE_TOOL, "parameters": {} }] })
}

fn late_tool_in_a_script(_: &str) -> serde_json::Value {
    json!({ "code": format!("print(await {LATE_TOOL}())") })
}

/// In the background, the turn of the call is over when its window opens.
#[test_case(LATE_TOOL, no_input, true ; "call_in_the_background")]
#[test_case(BATCH, late_tool_in_a_batch, false ; "call_in_a_batch")]
#[test_case(BATCH, late_tool_in_a_batch, true ; "call_in_a_batch_in_the_background")]
#[test_case(SCRIPT, late_tool_in_a_script, false ; "call_in_a_script")]
#[test_case(SCRIPT, late_tool_in_a_script, true ; "call_in_a_script_in_the_background")]
fn a_call_opens_in_the_tab_of_its_agent_wherever_it_runs(
    tool: &'static str,
    input: fn(&str) -> serde_json::Value,
    in_background: bool,
) {
    const PRESSED: &str = "pressed enter";
    let source = format!(
        r#"
        makima.api.register_tool({{
            name = "{LATE_TOOL}", description = "opens late", kind = "read",
            schema = {{ type = "object", properties = {{}} }},
            audiences = {{ "main", "interpreter" }},
            handler = function()
                assert(makima.fn.winsaveview())
                return "pressed " .. {WINDOW}.key
            end,
        }})
        "#
    );
    with_agents(
        2,
        &[BATCH, SCRIPT],
        tool,
        input,
        |event_loop, host, actions, answered| {
            host.load_source(LATE_PLUGIN, &source).unwrap();
            event_loop.submit_text(0, PROMPTS[0].into()).unwrap();
            let gate = loop {
                pump_until(event_loop, |_| !actions.is_empty());
                match actions.recv().unwrap() {
                    UiAction::Storage(_) => {}
                    action => break action,
                }
            };
            assert!(matches!(gate, UiAction::WinSaveView { .. }));
            event_loop.set_focused(1);
            if in_background {
                let agent = root(event_loop, 0);
                agent.manager().move_latest_call(None).unwrap();
                serve_until(event_loop, actions, |_| !answered.is_empty());
                assert!(!answered.recv().unwrap().contains(PRESSED));
                serve_until(event_loop, actions, |event_loop| {
                    event_loop.sessions[0].app.status == Status::Idle
                });
            }

            render(event_loop, gate);
            serve_until(event_loop, actions, |event_loop| {
                !tabs_that(event_loop, something_is_open).is_empty()
            });

            assert_eq!(tabs_that(event_loop, something_is_open), [0]);
            assert_eq!(status(event_loop, 0), STATUS_NEEDS_INPUT);
            event_loop.set_focused(0);
            press(event_loop, KeyCode::Enter, KeyModifiers::NONE);
            serve_until(event_loop, actions, |_| !answered.is_empty());
            let told = answered.recv().unwrap();
            assert!(told.contains(PRESSED), "{told}");
        },
    );
}

fn pick_the_next_tab(event_loop: &mut EventLoop<'_>) {
    press(event_loop, KeyCode::Down, KeyModifiers::NONE);
    press(event_loop, KeyCode::Enter, KeyModifiers::NONE);
}

fn open_a_new_tab(event_loop: &mut EventLoop<'_>) {
    press(event_loop, KeyCode::Char('n'), KeyModifiers::CONTROL);
}

/// The list still has the keys of the tab it was opened in when the other tab
/// comes to the front.
#[test_case(pick_the_next_tab ; "another_tab")]
#[test_case(open_a_new_tab ; "new_tab")]
fn leaving_a_tab_with_the_session_list_does_not_mark_it(leave: fn(&mut EventLoop<'_>)) {
    with_tabs(
        2,
        &["sessions"],
        |_| {},
        |event_loop, _, _| {
            press(event_loop, KeyCode::Char('p'), KeyModifiers::CONTROL);
            turn_until(event_loop, |event_loop| lists_sessions(event_loop, 0));
            leave(event_loop);
            turn_until(event_loop, |event_loop| {
                assert!(event_loop.sessions[0].last_status != SessionStatus::NeedsInput);
                event_loop.focused != 0 && !something_is_open(&mut event_loop.sessions[0].app)
            });
        },
    );
}

/// The window gets the keys when the one that had them closes.
#[test]
fn a_window_that_did_not_ask_for_the_keys_does_not_mark_its_tab() {
    const SIDE_WINDOW: &str = r#"
        makima.keymap.set("n", "<C-y>", function()
            local opts = { split = "right", width = 20, focus = false }
            local win = makima.ui.open_win(makima.ui.buf(), opts)
            while win:recv() do end
        end)
    "#;
    with_tabs(
        2,
        &["sessions"],
        |_| {},
        |event_loop, host, actions| {
            host.load_source(LATE_PLUGIN, SIDE_WINDOW).unwrap();
            press(event_loop, KeyCode::Char('y'), KeyModifiers::CONTROL);
            render(event_loop, next_action(actions));
            assert!(!something_is_open(&mut event_loop.sessions[0].app));
            press(event_loop, KeyCode::Char('p'), KeyModifiers::CONTROL);
            turn_until(event_loop, |event_loop| lists_sessions(event_loop, 0));

            pick_the_next_tab(event_loop);
            turn_until(event_loop, |event_loop| {
                event_loop.focused == 1 && !lists_sessions(event_loop, 0)
            });

            assert!(something_is_open(&mut event_loop.sessions[0].app));
            assert_eq!(status(event_loop, 0), STATUS_IDLE);
        },
    );
}

/// What the handler of a tool can put between itself and the window.
#[test_case("makima.api.exec_autocmds('Open')" ; "its_own_event")]
#[test_case("makima.api.exec_autocmds('Relay')" ; "an_event_that_fires_another")]
#[test_case("makima.notify('open')" ; "a_notify_handler")]
fn a_detour_of_a_tool_opens_in_the_tab_of_its_agent(detour: &str) {
    let source = format!(
        r#"
        local function open() {WINDOW} end
        makima.api.create_autocmd("Open", {{ callback = open }})
        makima.api.create_autocmd("Relay", {{ callback = function()
            makima.api.exec_autocmds("Open")
        end }})
        makima.set_notify_handler(function() makima.async.run(open) end)
        makima.api.register_tool({{
            name = "{LATE_TOOL}", description = "opens late", kind = "read",
            schema = {{ type = "object", properties = {{}} }},
            handler = function() {detour} return "" end,
        }})
        "#
    );
    with_agents(
        2,
        &[],
        LATE_TOOL,
        no_input,
        |event_loop, host, actions, _| {
            host.load_source(LATE_PLUGIN, &source).unwrap();
            event_loop.set_focused(1);
            event_loop.submit_text(0, PROMPTS[0].into()).unwrap();
            serve_until(event_loop, actions, |event_loop| {
                !tabs_that(event_loop, something_is_open).is_empty()
            });
            assert_eq!(tabs_that(event_loop, something_is_open), [0]);
        },
    );
}

fn close_tab(event_loop: &mut EventLoop<'_>) {
    event_loop.set_focused(1);
    release_runtime(event_loop.remove_runtime(0));
}

fn replace_tab(event_loop: &mut EventLoop<'_>) {
    let session = blank(event_loop);
    let runtime = event_loop.ctx.spawn_active_runtime(session).unwrap();
    replace_runtime(event_loop, 0, runtime);
}

#[test_case(WINDOW, close_tab ; "window_of_a_closed_tab")]
#[test_case(WINDOW, replace_tab ; "window_of_a_replaced_tab")]
#[test_case(LIST, close_tab ; "list_picker_of_a_closed_tab")]
#[test_case(LIST, replace_tab ; "list_picker_of_a_replaced_tab")]
#[test_case(SEARCH, close_tab ; "builtin_action_of_a_closed_tab")]
#[test_case(SEARCH, replace_tab ; "builtin_action_of_a_replaced_tab")]
fn nothing_opens_for_an_agent_without_a_tab(open: &str, meanwhile: fn(&mut EventLoop<'_>)) {
    open_late(
        &format!(
            "local answer = {open}
            makima.notify('{CLOSED}:' .. tostring(type(answer) == 'table' and answer.type or answer))"
        ),
        meanwhile,
        |event_loop, action, actions| {
            render(event_loop, action);
            assert!(tabs_that(event_loop, something_is_open).is_empty());
            let UiAction::Notice { text, .. } = next_action(actions) else {
                panic!("expected the answer the plugin got");
            };
            let answer = if open == SEARCH { "true" } else { "close" };
            assert_eq!(text, format!("{CLOSED}:{answer}"));
        },
    );
}

fn start_command(event_loop: &EventLoop<'_>, _: &PluginHost, agent: TrustedTarget) {
    let commands = &event_loop.ctx.command_runtime;
    let tab = &commands.bind_target();
    let command = LATE_COMMAND.into();
    let registry = &commands.registry;
    smol::spawn(registry.dispatch_input_with_admission(tab, command, Arc::new(agent))).detach();
}

fn start_key(_: &EventLoop<'_>, host: &PluginHost, agent: TrustedTarget) {
    let id = host.keymap_reader().load().entries[0].id;
    host.event_handle().run_keybind_callback(id, Some(agent));
}

fn start_event(_: &EventLoop<'_>, host: &PluginHost, agent: TrustedTarget) {
    host.event_handle()
        .fire_agent_autocmd(LATE_EVENT, agent.target, json!({}));
}

/// The command, key or event was on its way to the plugin when the tab closed.
#[test_case(start_command ; "command")]
#[test_case(start_key ; "key")]
#[test_case(start_event ; "event")]
fn code_that_starts_after_its_tab_closed_opens_nothing(
    start: fn(&EventLoop<'_>, &PluginHost, TrustedTarget),
) {
    let source = format!(
        r#"
        local function open() makima.notify({WINDOW}.type) end
        makima.api.register_command({{ name = "{LATE_COMMAND}", tui_only = false, handler = open }})
        makima.keymap.set("n", "<C-y>", open)
        makima.api.create_autocmd("{LATE_EVENT}", {{ callback = open }})
        "#
    );
    with_tabs(
        2,
        &[],
        |_| {},
        |event_loop, host, actions| {
            host.load_source(LATE_PLUGIN, &source).unwrap();
            let target = root(event_loop, 0);
            let template =
                OrchestrationServices::template(&*event_loop.ctx.orchestration, &target).unwrap();
            close_tab(event_loop);
            event_loop.sync_orchestration();

            start(event_loop, host, TrustedTarget { target, template });
            render(event_loop, next_action(actions));

            assert!(tabs_that(event_loop, something_is_open).is_empty());
            assert!(matches!(
                next_action(actions),
                UiAction::Notice { text, .. } if text == "close"
            ));
        },
    );
}

#[test]
fn a_late_prompt_list_opens_and_recalls_in_the_tab_it_was_asked_in() {
    const PROMPT: &str = "an earlier prompt";
    fn ctrl_r(event_loop: &mut EventLoop<'_>) {
        press(event_loop, KeyCode::Char('r'), KeyModifiers::CONTROL);
    }
    with_tabs(
        2,
        &["history"],
        |harness| send_elsewhere(&harness.ctx().storage, PROMPT),
        |event_loop, _, actions| {
            ctrl_r(event_loop);
            let listing = next_action(actions);
            event_loop.set_focused(1);
            render(event_loop, listing);
            serve_until(event_loop, actions, |event_loop| {
                !tabs_that(event_loop, |app| shows(app, PROMPT)).is_empty()
            });
            assert_eq!(tabs_that(event_loop, |app| shows(app, PROMPT)), [0]);

            ctrl_r(event_loop);
            serve_until(event_loop, actions, |event_loop| {
                tabs_that(event_loop, |app| shows(app, PROMPT)) == [0, 1]
            });

            event_loop.set_focused(0);
            event_loop.handle_input(Event::Key(key(KeyCode::Enter)));
            serve_until(event_loop, actions, |event_loop| {
                event_loop.sessions[0].app.input_box.buffer.value() == PROMPT
            });
            assert!(event_loop.sessions[1].app.input_box.is_empty());
        },
    );
}

/// The list goes down with the tab it was opened in, and comes back in the one
/// that is on screen then.
#[test]
fn the_session_list_outlives_the_tab_it_deletes() {
    const TITLE: &str = " Sessions ";
    with_tabs(
        2,
        &["sessions"],
        |_| {},
        |event_loop, _, actions| {
            let kept = event_loop.sessions[1].id();
            press(event_loop, KeyCode::Char('p'), KeyModifiers::CONTROL);
            serve_until(event_loop, actions, |event_loop| {
                shows(&mut event_loop.sessions[0].app, "current")
            });
            for _ in 0..2 {
                press(event_loop, KeyCode::Char('d'), KeyModifiers::CONTROL);
            }
            serve_until(event_loop, actions, |event_loop| {
                event_loop.sessions.len() == 1 && shows(&mut event_loop.sessions[0].app, TITLE)
            });
            assert_eq!(event_loop.sessions[0].id(), kept);
        },
    );
}

/// The host keeps the last tool calls, so that their output still answers
/// clicks. A call must not keep its session that long.
#[test]
fn a_session_ends_before_its_last_tool_call_is_forgotten() {
    const CLICKABLE: &str = "clickable";
    with_agents(
        1,
        &[],
        CLICKABLE,
        |_| json!({}),
        |event_loop, host, actions, answered| {
            host.load_source(
                CLICKABLE,
                &format!(
                    r#"
                    makima.api.register_tool({{
                        name = "{CLICKABLE}", description = "answers clicks",
                        schema = {{ type = "object", properties = {{}} }},
                        handler = function(_, ctx)
                            ctx:live_buf(makima.ui.buf())
                            return "done"
                        end,
                    }})
                    "#
                ),
            )
            .unwrap();
            event_loop.submit_text(0, PROMPTS[0].into()).unwrap();
            serve_until(event_loop, actions, |_| !answered.is_empty());
            let (manager, _) = event_loop.sessions[0].handles.manager_and_root();
            let journal = Arc::downgrade(&manager.journal());
            drop(manager);

            replace_tab(event_loop);
            event_loop.sync_orchestration();
            host.collect_garbage_for_test().unwrap();

            pump_until(event_loop, |_| journal.strong_count() == 0);
        },
    );
}

const RENDERERS_PLUGIN: &str = "renders_references";
const RENDERERS: &str = r#"
makima.api.register_expander("t", function(ref) return "<t:" .. ref.value .. ">" end)
makima.api.register_reference_renderer("t", function(ref)
    return { text = "@t:" .. ref.value, spans = { { "T" }, { ref.value } }, chip = true }
end)
makima.api.register_reference_renderer("boom", function() error("boom") end)
"#;
const TYPED_WITH_REFERENCES: &str = "@t:x and <nope:y> <boom:z>";
const EXPANDED_TOKEN: &str = "<t:x>";
const AFTER_THE_CHIP: &str = " and <nope:y> <boom:z>";
const CHIP_PARTS: [&str; 2] = [" T ", " x "];

/// A prompt typed with a reference goes through the real worker: the transcript draws the chip that
/// the plugin renders for its token, a token without a renderer and one whose renderer throws stay
/// as they are, and the tab's title has the typed form.
#[test]
fn rendered_references_reach_transcript_and_title_through_the_worker() {
    let (requests, _requested) = flume::unbounded();
    with_tabs(
        1,
        &[],
        |harness| {
            harness
                ._host
                .load_source(RENDERERS_PLUGIN, RENDERERS)
                .unwrap();
            harness.change_host(|ctx| {
                let provider = Arc::new(AnsweringProvider {
                    requests,
                    usage: TokenUsage::default(),
                });
                let model = ctx.model_slot.load().model.clone();
                ctx.model_slot = ProviderSlot::new(model, provider).0;
            });
        },
        |event_loop, _, actions| {
            event_loop.handle_input(Event::Paste(TYPED_WITH_REFERENCES.into()));
            press(event_loop, KeyCode::Enter, KeyModifiers::NONE);
            let said_row = |app: &mut App| {
                let screen = draw_sized(app, SCREEN.0, SCREEN.1);
                (0..SCREEN.1)
                    .map(|y| row(&screen, y))
                    .find(|row| row.contains(AFTER_THE_CHIP))
            };
            serve_until(event_loop, actions, |event_loop| {
                let app = &mut event_loop.sessions[0].app;
                shows(app, PREPARED_ANSWER)
                    && app.title() == TYPED_WITH_REFERENCES
                    && said_row(app)
                        .is_some_and(|row| CHIP_PARTS.iter().all(|part| row.contains(part)))
            });

            let app = &mut event_loop.sessions[0].app;
            let said = said_row(app).unwrap();
            assert!(!said.contains(EXPANDED_TOKEN), "{said}");
            assert!(!shows(app, EXPANDED_TOKEN));
            assert_eq!(app.title(), TYPED_WITH_REFERENCES);
        },
    );
}
