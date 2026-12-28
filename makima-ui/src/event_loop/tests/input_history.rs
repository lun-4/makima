//! What a tab does with the stored prompts. Listing and deleting them is the
//! work of its worker.

use std::cell::Cell;

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use makima_lua::test_support::PluginHostTestExt;
use makima_storage::store::fault::FaultStore;
use makima_storage::store::{HistoryEntry, install};
use test_case::test_case;

use super::bars::{draw, load_builtins, row};
use super::views::spawn_child_chat;
use super::*;
use crate::app::{RECALLED_PREFIX, UNKNOWN_PROMPT_ERR};
use crate::components::key;
use crate::components::keybindings::key as kb;

const HISTORY_PLUGIN: &str = "history";
const SCREEN_WIDTH: u16 = 80;
const CAP: usize = 100;
const DRAFT: &str = "draft";

/// Two tabs that opened on a store holding {prompts}.
fn with_tabs(prompts: &[&str], test: impl FnOnce(&mut EventLoop<'_>)) {
    let second = Cell::new(None);
    with_event_loop_runtime(
        |harness| {
            for prompt in prompts {
                send_elsewhere(&harness.ctx().storage, prompt);
            }
            second.set(Some(harness.runtime(harness.session())));
            harness.runtime(harness.session())
        },
        |event_loop| {
            event_loop.sessions.extend(second.take());
            for runtime in &mut event_loop.sessions {
                runtime.app.wait_for_stored_state();
            }
            test(event_loop);
        },
    );
}

/// What another makima on the same store leaves there.
pub(super) fn send_elsewhere(storage: &StateDir, prompt: &str) {
    let store = storage.store().unwrap();
    store.push_input_history(prompt, CAP).unwrap();
}

fn list(event_loop: &EventLoop<'_>) -> Vec<HistoryEntry> {
    let port = &event_loop.ctx.lua_event_handle;
    assert!(port.settle_saves(Instant::now() + PUMP_TIMEOUT));
    smol::block_on(port.input_history(CAP)).unwrap()
}

fn id_of(listed: &[HistoryEntry], prompt: &str) -> u64 {
    let entry = listed.iter().find(|entry| entry.text == prompt);
    entry.expect("a listed prompt").id
}

/// Hands the loop {action} as the worker of the focused tab does.
fn act(event_loop: &mut EventLoop<'_>, action: UiAction) {
    let _ui = ForbidStoreCalls::on_this_thread();
    event_loop.render_in(event_loop.focused, action);
}

/// Recalls prompt {id} into the chat of {asked}, or into the input on screen.
fn recall(
    event_loop: &mut EventLoop<'_>,
    asked: Option<(MakimaId, AgentId)>,
    id: u64,
    listed: &[HistoryEntry],
) -> Result<(), String> {
    let (reply_tx, reply) = flume::bounded(1);
    let action = UiAction::RecallPrompt {
        session_id: asked.map(|(session, _)| session),
        agent: asked.map(|(_, agent)| agent),
        id,
        listed: listed.to_vec(),
        reply_tx,
    };
    act(event_loop, action);
    reply.recv().unwrap()
}

fn remove(event_loop: &mut EventLoop<'_>, id: u64) -> bool {
    let removed = event_loop.ctx.lua_event_handle.remove_prompt(id);
    let found = smol::block_on(removed).unwrap();
    act(event_loop, UiAction::PromptRemoved(id));
    found
}

fn input(event_loop: &EventLoop<'_>, tab: usize) -> String {
    event_loop.sessions[tab].app.input_box.buffer.value()
}

fn press(event_loop: &mut EventLoop<'_>, tab: usize, code: KeyCode) -> String {
    event_loop.sessions[tab].app.update(Msg::Key(key(code)));
    input(event_loop, tab)
}

/// The list also has what was sent in this tab a moment ago, and in another
/// makima since this one started.
#[test]
fn arrows_go_on_from_a_prompt_recalled_from_the_shared_list() {
    const HERE: &str = "sent here";
    const ELSEWHERE: &str = "sent elsewhere";
    const EARLIER: &str = "sent before the start";
    with_tabs(&[EARLIER], |event_loop| {
        send_elsewhere(&event_loop.ctx.storage, ELSEWHERE);
        let input_box = &mut event_loop.sessions[0].app.input_box;
        input_box.record_and_discard(HERE.into());
        input_box.set_input(DRAFT.into());

        let listed = list(event_loop);
        assert_eq!(input(event_loop, 0), DRAFT);
        recall(event_loop, None, id_of(&listed, ELSEWHERE), &listed).unwrap();

        assert_eq!(input(event_loop, 0), ELSEWHERE);
        assert_eq!(input(event_loop, 1), "");
        for (code, expected) in [
            (KeyCode::Up, EARLIER),
            (KeyCode::Down, ELSEWHERE),
            (KeyCode::Down, HERE),
            (KeyCode::Down, DRAFT),
        ] {
            assert_eq!(press(event_loop, 0, code), expected);
        }
    });
}

#[test_case(|event_loop| event_loop.sessions[0].handles.manager_and_root().1 ; "main_chat")]
#[test_case(spawn_child_chat ; "subagent_chat")]
fn recall_fills_the_input_of_the_tab_that_asked(agent: fn(&mut EventLoop<'_>) -> AgentId) {
    const PROMPT: &str = "stored";
    with_tabs(&[PROMPT], |event_loop| {
        let listed = list(event_loop);
        let asked = (event_loop.sessions[0].id(), agent(event_loop));
        event_loop.focused = 1;

        recall(event_loop, Some(asked), id_of(&listed, PROMPT), &listed).unwrap();

        assert_eq!(input(event_loop, 0), PROMPT);
        assert_eq!(input(event_loop, 1), "");
    });
}

/// The list was opened in one chat, and the other one came to the front before
/// a prompt was picked.
#[test_case(true ; "subagent_chat_asked")]
#[test_case(false ; "main_chat_asked")]
fn recall_fills_the_input_of_the_chat_that_asked(subagent_asked: bool) {
    const PROMPT: &str = "stored";
    const OTHER_DRAFT: &str = "typed in front";
    with_tabs(&[PROMPT], |event_loop| {
        let listed = list(event_loop);
        let child = spawn_child_chat(event_loop);
        let session = event_loop.sessions[0].id();
        let (_, root) = event_loop.sessions[0].handles.manager_and_root();
        let app = &mut event_loop.sessions[0].app;
        let (asking, leave, come_back) = if subagent_asked {
            (child, BuiltinAction::PrevChat, BuiltinAction::NextChat)
        } else {
            app.run_builtin(BuiltinAction::PrevChat);
            (root, BuiltinAction::NextChat, BuiltinAction::PrevChat)
        };
        app.update(Msg::Paste(DRAFT.into()));
        let notice = format!("{RECALLED_PREFIX}{}", app.chats[app.active_chat].name);
        app.run_builtin(leave);
        app.update(Msg::Paste(OTHER_DRAFT.into()));

        let asked = (session, asking);
        recall(event_loop, Some(asked), id_of(&listed, PROMPT), &listed).unwrap();

        assert_eq!(input(event_loop, 0), OTHER_DRAFT);
        let app = &mut event_loop.sessions[0].app;
        assert_eq!(app.last_notice(), Some(notice.as_str()));
        app.run_builtin(come_back);
        assert_eq!(app.input_box.buffer.value(), PROMPT);
        app.update(Msg::Key(kb::UNDO.to_key_event()));
        assert_eq!(app.input_box.buffer.value(), DRAFT);
    });
}

#[test]
fn a_deleted_prompt_is_gone_from_every_tab_and_the_store() {
    const DELETED: &str = "deleted";
    with_tabs(&["a", DELETED, "b"], |event_loop| {
        let id = id_of(&list(event_loop), DELETED);
        assert_eq!(press(event_loop, 0, KeyCode::Up), "b");

        assert!(remove(event_loop, id));

        assert_eq!(press(event_loop, 0, KeyCode::Up), "a");
        assert_eq!(press(event_loop, 1, KeyCode::Up), "b");
        assert_eq!(press(event_loop, 1, KeyCode::Up), "a");
        let left = list(event_loop);
        assert_eq!(
            recall(event_loop, None, id, &left),
            Err(UNKNOWN_PROMPT_ERR.to_owned())
        );
        assert!(!remove(event_loop, id));
        let left: Vec<_> = left.iter().map(|entry| &*entry.text).collect();
        assert_eq!(left, ["a", "b"]);
    });
}

#[test_case(KeyCode::Up, "a" ; "older")]
#[test_case(KeyCode::Down, "b" ; "newer")]
fn a_prompt_deleted_under_a_parked_chat_keeps_its_text_and_place(step: KeyCode, next: &str) {
    const DELETED: &str = "deleted";
    with_tabs(&["a", DELETED, "b"], |event_loop| {
        let id = id_of(&list(event_loop), DELETED);
        event_loop.handle_input(Event::Paste(DRAFT.into()));
        press(event_loop, 0, KeyCode::Up);
        assert_eq!(press(event_loop, 0, KeyCode::Up), DELETED);
        spawn_child_chat(event_loop);
        assert_eq!(input(event_loop, 0), "");

        assert!(remove(event_loop, id));
        event_loop.sessions[0]
            .app
            .run_builtin(BuiltinAction::PrevChat);

        assert_eq!(input(event_loop, 0), DELETED);
        assert_eq!(press(event_loop, 0, step), next);
        for expected in [DELETED, "b", DRAFT] {
            event_loop.sessions[0]
                .app
                .update(Msg::Key(kb::UNDO.to_key_event()));
            assert_eq!(input(event_loop, 0), expected);
        }
    });
}

/// A plugin can focus an agent and go on with its input at once.
#[test]
fn an_agent_focused_by_a_plugin_brings_its_own_input() {
    const PROMPT: &str = "stored";
    with_tabs(&[PROMPT], |event_loop| {
        let child = spawn_child_chat(event_loop);
        let (_, root) = event_loop.sessions[0].handles.manager_and_root();
        event_loop.render_in(0, UiAction::FocusAgent(root));
        event_loop.sessions[0].app.update(Msg::Paste(DRAFT.into()));

        event_loop.render_in(0, UiAction::FocusAgent(child));
        event_loop.render_in(
            0,
            UiAction::Builtin {
                asker: None,
                action: BuiltinAction::HistoryPrev,
                anchor: None,
            },
        );
        assert_eq!(input(event_loop, 0), PROMPT);

        event_loop.render_in(0, UiAction::FocusAgent(root));
        assert_eq!(input(event_loop, 0), DRAFT);
    });
}

/// Runs {test} with a store that fails when told to.
fn with_fault_store(
    event_loop: &mut EventLoop<'_>,
    test: impl FnOnce(&mut EventLoop<'_>, &FaultStore),
) {
    let storage = event_loop.ctx.storage.clone();
    let store = storage.store().unwrap();
    let fault = Arc::new(FaultStore::new(Arc::clone(&store)));
    install(&storage, Arc::clone(&fault) as Arc<dyn Store>);
    test(event_loop, &fault);
    install(&storage, store);
}

/// It was listed before the store went away.
#[test]
fn a_recall_needs_no_store() {
    const KEPT: &str = "kept";
    with_tabs(&[KEPT], |event_loop| {
        let listed = list(event_loop);
        with_fault_store(event_loop, |event_loop, store| {
            store.fail_reads(Some(StoreError::Disconnected));
            store.fail_writes(Some(StoreError::Disconnected));

            recall(event_loop, None, id_of(&listed, KEPT), &listed).unwrap();

            assert_eq!(input(event_loop, 0), KEPT);
        });
    });
}

/// The store never got the prompt between the two, so it has them as one.
#[test]
fn deleting_a_prompt_drops_both_times_it_was_sent_around_an_unsaved_one() {
    const DELETED: &str = "deleted";
    const UNSAVED: &str = "unsaved";
    with_tabs(&[], |event_loop| {
        with_fault_store(event_loop, |event_loop, store| {
            for (prompt, failure) in [
                (DELETED, None),
                (UNSAVED, Some(StoreError::Disconnected)),
                (DELETED, None),
            ] {
                store.fail_writes(failure);
                let input_box = &mut event_loop.sessions[0].app.input_box;
                input_box.record_and_discard(prompt.into());
                list(event_loop);
            }

            let id = id_of(&list(event_loop), DELETED);
            assert!(remove(event_loop, id));

            for _ in 0..2 {
                assert_eq!(press(event_loop, 0, KeyCode::Up), UNSAVED);
            }
        });
    });
}

/// Runs the loop, and what the plugin asks of it, until {done} holds.
pub(super) fn run_until(
    event_loop: &mut EventLoop<'_>,
    plugin_actions: &flume::Receiver<UiAction>,
    done: impl Fn(&mut App) -> bool,
) {
    let deadline = Instant::now() + PUMP_TIMEOUT;
    while !done(&mut event_loop.sessions[0].app) {
        assert!(Instant::now() < deadline, "the plugin never got there");
        for action in plugin_actions.try_iter() {
            event_loop.render_in(event_loop.focused, action);
        }
        pump_until(event_loop, |_| true);
    }
}

#[test]
fn plugin_keys_list_filter_recall_and_step() {
    const MATCHED: &str = "fix this\nin login.rs";
    const NEWEST: &str = "write docs";
    let mut harness = RuntimeHarness::new();
    load_builtins(&mut harness, &[HISTORY_PLUGIN]);
    let loopback = harness.connect_loopback();
    run_event_loop_with_host(
        harness,
        |harness| {
            harness.ctx.as_mut().unwrap().keymap_reader = harness._host.keymap_reader();
            for prompt in [MATCHED, NEWEST] {
                send_elsewhere(&harness.ctx().storage, prompt);
            }
            harness.runtime(harness.session())
        },
        |event_loop, host| {
            host.event_handle()
                .install_orchestration_services(event_loop.ctx.orchestration.clone());
            host.wait_for_worker_barrier_for_test();
            let plugin_actions = loopback.actions();
            let app = &mut event_loop.sessions[0].app;
            app.wait_for_stored_state();
            app.input_box.set_input(DRAFT.into());

            event_loop.handle_input(Event::Key(KeyEvent::new(
                KeyCode::Char('r'),
                KeyModifiers::CONTROL,
            )));
            run_until(event_loop, &plugin_actions, |app| {
                let screen = draw(app, SCREEN_WIDTH);
                (0..screen.area.height).any(|y| row(&screen, y).contains(NEWEST))
            });
            for c in "login".chars() {
                event_loop.handle_input(Event::Key(key(KeyCode::Char(c))));
            }
            event_loop.handle_input(Event::Key(key(KeyCode::Enter)));
            // The prompt and the end of the window come over two channels, and
            // the window takes the keys until it is gone.
            run_until(event_loop, &plugin_actions, |app| {
                app.input_box.buffer.value() == MATCHED && !app.screen.floats.is_focused()
            });

            for (letter, expected) in [('n', NEWEST), ('n', DRAFT), ('p', NEWEST)] {
                event_loop.handle_input(Event::Key(KeyEvent::new(
                    KeyCode::Char(letter),
                    KeyModifiers::ALT,
                )));
                run_until(event_loop, &plugin_actions, |app| {
                    app.input_box.buffer.value() == expected
                });
            }
        },
    );
}
