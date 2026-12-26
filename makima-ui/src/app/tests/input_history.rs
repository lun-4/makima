use makima_storage::store::HistoryEntry;
use test_case::test_case;

use super::*;
use crate::app::queue::CLOSED_AGENT_ERR;
use makima_agent::journal::Draft;
use makima_domain::id::MakimaId;
use makima_lua::LuaPort;

const OLDER: &str = "older\nprompt";
const NEWER: &str = "newer\nprompt";
const DRAFT: &str = "a draft\nof two lines";
const COMMAND: &str = "/help";
const ID: u64 = 1;

fn listed(text: &str) -> [HistoryEntry; 1] {
    [HistoryEntry {
        id: ID,
        text: text.into(),
        sent_at_ms: None,
    }]
}

fn step(app: &mut App, action: BuiltinAction) -> String {
    assert!(app.run_anchored_builtin(action, None).is_empty());
    app.input_box.buffer.value()
}

#[test]
fn history_actions_move_by_whole_prompts() {
    let mut app = test_app();
    for entry in [OLDER, NEWER] {
        app.input_box.record_and_discard(entry.into());
    }
    app.update(Msg::Paste(DRAFT.into()));

    for (action, expected) in [
        (BuiltinAction::HistoryNext, DRAFT),
        (BuiltinAction::HistoryPrev, NEWER),
        (BuiltinAction::HistoryPrev, OLDER),
        (BuiltinAction::HistoryNext, NEWER),
        (BuiltinAction::HistoryNext, DRAFT),
    ] {
        assert_eq!(step(&mut app, action), expected);
    }
    app.update(Msg::Key(key::UNDO.to_key_event()));
    assert_eq!(app.input_box.buffer.value(), NEWER);
}

#[test_case(|app| { step(app, BuiltinAction::HistoryPrev); } ; "history_prev")]
#[test_case(|app| { app.recall_prompt(None, ID, &listed(COMMAND)).unwrap(); } ; "recall")]
fn a_command_put_in_the_input_closes_the_palette(put: fn(&mut App)) {
    let mut app = test_app();
    app.wait_for_stored_state();
    app.input_box.record_and_discard(COMMAND.into());
    for c in "/he".chars() {
        app.update(Msg::Key(key(KeyCode::Char(c))));
    }
    settle_command_palette(&mut app);
    assert!(app.command_palette.is_active());

    put(&mut app);

    assert_eq!(app.input_box.buffer.value(), COMMAND);
    assert!(!app.command_palette.is_active());
}

#[test]
fn a_prompt_waiting_for_its_agent_stays_in_the_input() {
    let (mut app, _input_rx) = app_with_subagent_actor(TASK_ID);
    app.input_box.record_and_discard(OLDER.into());
    app.update(Msg::Paste(DRAFT.into()));
    let agent = app.selected_agent_id().unwrap();
    app.waking_agents.insert(agent);

    assert_eq!(step(&mut app, BuiltinAction::HistoryPrev), DRAFT);
    let refused = app.recall_prompt(None, ID, &listed(OLDER)).err();

    assert_eq!(refused, Some(INPUT_WAITING_ERR));
    assert_eq!(app.input_box.buffer.value(), DRAFT);
}

/// The subagent asked, and the main chat is in front. The chat of the subagent
/// was not, so its draft is only in the session yet.
#[test_case(|_, _| () => Ok(OLDER.to_owned()) ; "running")]
#[test_case(|app, _| {
    let main = app.chats[0].agent_id.unwrap();
    app.waking_agents.insert(main);
} => Ok(OLDER.to_owned()) ; "main_agent_waking")]
#[test_case(|app, child| {
    app.waking_agents.insert(child);
} => Err(INPUT_WAITING_ERR) ; "waking")]
#[test_case(|app, child| {
    let info = subagent_info_for_agent(child, TASK_ID, "research");
    app.active_chat = 1;
    close_input_child(app, &info);
    app.active_chat = 0;
} => Err(CLOSED_AGENT_ERR) ; "closed")]
#[test_case(|app, child| {
    app.chats.retain(|chat| chat.agent_id != Some(child));
    app.agent_chat_index.remove(&child);
} => Err(FLASH_NO_AGENT_CHAT) ; "without_a_chat")]
fn recall_behind_the_front_chat_depends_on_the_agent_that_asked(
    change: fn(&mut App, AgentId),
) -> Result<String, &'static str> {
    let (mut app, _input_rx) = app_with_subagent_actor(TASK_ID);
    let child = app.selected_agent_id().unwrap();
    app.chats[0].agent_id.get_or_insert_with(AgentId::generate);
    let journal = app.journal().unwrap();
    journal.set_draft(MakimaId::generate(), Some(child), Some(DRAFT.into()), None);
    app.refresh_session_projection();
    app.active_chat = 0;
    app.sync_focused_queue();
    for c in "/he".chars() {
        app.update(Msg::Key(key(KeyCode::Char(c))));
    }
    settle_command_palette(&mut app);
    change(&mut app, child);

    let recalled = app.recall_prompt(Some(child), ID, &listed(OLDER));

    assert_eq!(app.input_box.buffer.value(), "/he");
    assert!(app.command_palette.is_active());
    let _ = recalled?;
    app.run_builtin(BuiltinAction::NextChat);
    let shown = app.input_box.buffer.value();
    app.persist_input();
    app.refresh_session_projection();
    let saved = app.session_projection();
    assert_eq!(saved.draft(Some(child)).map(Draft::text), Some(DRAFT));
    Ok(shown)
}

#[test]
fn recall_needs_the_stored_history_to_have_loaded() {
    let mut app = test_app();
    let (loaded, stored) = flume::bounded(1);
    app.input_box
        .connect(LuaPort::disconnected_for_test(), stored);
    let refused = app.recall_prompt(None, ID, &listed(OLDER)).err();
    assert_eq!(refused, Some(HISTORY_LOADING_ERR));

    loaded.send(InputHistory::default()).unwrap();
    app.recall_prompt(None, ID, &listed(OLDER)).unwrap();

    assert_eq!(app.input_box.buffer.value(), OLDER);
}
