use super::*;
use crate::app::shell::ShellEvent;
use crate::components::ToolStatus;
use makima_storage::calls::{CallEnd, CallOp, CallStart};
use test_case::test_case;

const OLD_ANSWER: &str = "old answer";

#[test]
fn double_esc_cancels_flushes_and_fails_tools() {
    let mut app = streaming_app();
    app.update(agent_msg(AgentEvent::TextDelta {
        text: "partial".into(),
    }));
    app.update(agent_msg(AgentEvent::ToolStart(Box::new(ToolStartEvent {
        call: "t1".into(),
        tool: "bash".into(),
        summary: "running".into(),
        annotation: None,
        input: None,
        raw_input: None,
        output: None,
        render_header: None,
        children: None,
    }))));

    let actions = app.update(Msg::Key(key(KeyCode::Esc)));
    assert!(actions.is_empty());

    app.last_esc = Some(Instant::now());
    let actions = app.update(Msg::Key(key(KeyCode::Esc)));
    assert!(matches!(&actions[0], Action::CancelAgent));
    assert_eq!(app.status, Status::Idle);
    assert_eq!(app.chats[0].in_progress_count(), 0);
}

#[test]
fn double_esc_idle_without_runtime_reports_unavailable() {
    let mut app = test_app();
    app.last_esc = Some(Instant::now());
    let actions = app.update(Msg::Key(key(KeyCode::Esc)));
    assert!(actions.is_empty());
    assert!(!app.rewind_picker.is_open());
    assert!(!app.phase.is_rewinding());
}

#[test]
fn rewind_entries_list_the_newest_prompt_first_and_planning_last() {
    const OLDEST: &str = "oldest prompt";
    const CUT: &str = "cut prompt";
    const NEWEST: &str = "newest prompt";
    let prompt = |text: &str, cut_off: bool| RewindTarget::Prompt {
        text: Some(text.into()),
        cut_off,
    };
    let targets = [
        prompt(OLDEST, false),
        prompt(CUT, true),
        prompt(NEWEST, false),
        RewindTarget::PlanningSession,
    ];
    let order: Vec<_> = rewind_entries(&targets)
        .into_iter()
        .map(|entry| (entry.index, entry.label, entry.planning))
        .collect();
    assert_eq!(
        order,
        [
            (2, NEWEST.to_owned(), false),
            (1, CUT.to_owned(), false),
            (0, OLDEST.to_owned(), false),
            (3, PLANNING_LABEL.to_owned(), true),
        ]
    );
}

#[test]
fn a_prompt_of_only_images_is_not_the_planning_session() {
    let target = RewindTarget::Prompt {
        text: None,
        cut_off: false,
    };
    let entries = rewind_entries(&[target]);
    assert_eq!(entries[0].label, IMAGE_PLACEHOLDER);
    assert!(!entries[0].planning);
}

#[test]
fn rewind_picker_groups_targets_warns_and_routes_selection() {
    let mut app = test_app();
    app.input_box.set_input("keep draft".into());
    app.rewind_picker.open(
        vec![
            RewindEntry {
                index: 0,
                label: "Current prompt".into(),
                section: "Current context".into(),
                planning: false,
            },
            RewindEntry {
                index: 1,
                label: "Cut prompt".into(),
                section: "Rewound".into(),
                planning: false,
            },
            RewindEntry {
                index: 2,
                label: "Back to planning session".into(),
                section: "Planning".into(),
                planning: true,
            },
        ],
        REWIND_WARNING,
    );
    assert_eq!(
        app.rewind_picker.item(1).unwrap().section(),
        Some("Rewound")
    );
    assert_eq!(
        app.rewind_picker.item(2).unwrap().detail(),
        Some(PLANNING_WARNING)
    );
    let actions = app.dispatch_click(
        ClickTarget::PickerRow {
            picker: PickerId::Rewind,
            index: 2,
        },
        Position::default(),
    );
    assert!(matches!(actions.as_slice(), [Action::CommitRewind(2)]));
    assert!(app.phase.is_rewinding());
    assert_eq!(app.input_box.buffer.value(), "keep draft");
}

#[test]
fn committed_rewind_rebuilds_only_root_context_and_restores_input() {
    const FIRST: &str = "first prompt";
    const CUT: &str = "cut prompt";
    const NOTE: &str = "Files stay changed; tasks keep running.";
    let mut app = test_app();
    let mut session = app.session_fixture();
    session.push_message(Message::user(FIRST.into()));
    session.push_message(Message::user(CUT.into()));
    let target = session.chat_message_ids(None)[0];
    session.fork(Some(target), NOTE.into()).unwrap();
    app.set_session_fixture(&session);
    app.main_chat().push_user_message(CUT);
    app.chats.push(Chat::new(
        "Child".into(),
        app.ui_config.clone(),
        app.lua_event_handle.clone(),
        Arc::clone(&app.theme_provider),
    ));
    app.chats[1].push_user_message("child work");
    app.finish_root_rewind(CUT.into());
    assert_eq!(app.input_box.buffer.value(), CUT);
    assert_eq!(app.chats[1].last_message_text(), "child work");
    assert_eq!(app.chats[0].message_count(), 3);
    assert_eq!(app.chats[0].message_at(0).unwrap().text, FIRST);
    assert_eq!(app.chats[0].message_at(1).unwrap().role, DisplayRole::Done);
    assert_eq!(app.chats[0].last_message_text(), NOTE);
}

/// Nobody but the client that went back is told of it, and the journal says it.
#[test]
fn a_rewind_of_another_client_redraws_the_chat() {
    const FIRST: &str = "first prompt";
    const CUT: &str = "cut prompt";
    const NOTE: &str = "Files stay changed; tasks keep running.";
    let mut app = test_app();
    let mut session = app.session_fixture();
    session.push_message(Message::user(FIRST.into()));
    session.push_message(Message::user(CUT.into()));
    app.set_session_fixture(&session);
    app.redraw_session();
    assert_eq!(app.chats[0].last_message_text(), CUT);
    app.input_box.set_input("a draft".into());
    let target = session.chat_message_ids(None)[0];
    session.fork(Some(target), NOTE.into()).unwrap();
    app.fixture.journal = Some(Arc::new(SessionJournal::from_session(&session).unwrap()));

    app.refresh_session_projection();

    assert_eq!(app.chats[0].message_at(0).unwrap().text, FIRST);
    assert_eq!(app.chats[0].last_message_text(), NOTE);
    assert_eq!(app.input_box.buffer.value(), "a draft");
}

/// A resend redraws the chat of its agent from the history it kept, streams
/// the new answer below, and leaves the other chats alone. Whichever chat is
/// in {front}, both keep their drafts.
#[test_case(None, 0 ; "root")]
#[test_case(None, 1 ; "root_behind_the_child")]
#[test_case(Some(TASK_ID), 1 ; "child")]
#[test_case(Some(TASK_ID), 0 ; "child_behind_the_root")]
fn a_resend_redraws_only_the_chat_of_its_agent(child: Option<&str>, front: usize) {
    const PROMPT: &str = "prompt whose request goes out again";
    const NEW_ANSWER: &str = "new answer";
    const DRAFTS: [&str; 2] = ["draft for the root", "draft for the child"];
    let mut app = app_with_subagent();
    for chat in [1 - front, front] {
        app.active_chat = chat;
        app.update(Msg::Paste(DRAFTS[chat].into()));
    }
    for chat in &mut app.chats {
        chat.settle();
        chat.push_user_message(PROMPT);
        chat.push_user_message(OLD_ANSWER);
    }
    let message = |event| match child {
        Some(id) => subagent_msg(event, id, None),
        None => agent_msg(event),
    };
    app.update(message(AgentEvent::HistoryRewound {
        history: HistorySnapshot::new(vec![Message::user(PROMPT.into())]),
        context_size: 0,
    }));
    app.update(message(AgentEvent::TextDelta {
        text: NEW_ANSWER.into(),
    }));
    let redrawn = usize::from(child.is_some());
    app.chats[redrawn].settle();
    assert_eq!(app.chats[redrawn].message_count(), 2);
    assert_eq!(app.chats[redrawn].message_at(0).unwrap().text, PROMPT);
    assert_eq!(app.chats[redrawn].last_message_text(), NEW_ANSWER);
    assert_eq!(app.chats[1 - redrawn].last_message_text(), OLD_ANSWER);
    for chat in [front, 1 - front] {
        app.active_chat = chat;
        app.sync_loaded_chat();
        assert_eq!(app.input_box.buffer.value(), DRAFTS[chat]);
    }
}

/// When the request a resend repeats fails, the chat shows the old answer
/// again and not the part of a new one that arrived, as the saved session.
#[test]
fn a_failed_resend_shows_the_old_answer_again() {
    const PROMPT: &str = "prompt whose request goes out again";
    const PARTIAL: &str = "part of a new answer";
    const REQUEST_TOKENS: u32 = 10;
    const ANSWERED_TOKENS: u32 = 20;
    let mut app = streaming_app();
    let prompt = Message::user(PROMPT.into());
    let answer = Message {
        role: Role::Assistant,
        content: vec![ContentBlock::Text {
            text: OLD_ANSWER.into(),
        }],
        ..Default::default()
    };
    app.update(agent_msg(AgentEvent::HistoryRewound {
        history: HistorySnapshot::new(vec![prompt.clone()]),
        context_size: REQUEST_TOKENS,
    }));
    assert_eq!(app.chats[0].context_size, REQUEST_TOKENS);
    app.update(agent_msg(AgentEvent::TextDelta {
        text: PARTIAL.into(),
    }));
    app.update(agent_msg(AgentEvent::HistoryRewound {
        history: HistorySnapshot::new(vec![prompt, answer]),
        context_size: ANSWERED_TOKENS,
    }));
    app.main_chat().settle();
    assert_eq!(app.chats[0].message_count(), 2);
    assert_eq!(app.chats[0].last_message_text(), OLD_ANSWER);
    assert_eq!(app.chats[0].context_size, ANSWERED_TOKENS);
}

/// The history has only the calls of the model. Those inside them come from the
/// saved calls, each with its own status, also when the old answer comes back.
#[test]
fn a_resend_redraws_the_calls_inside_a_call() {
    const OUTER: &str = "outer";
    const INNER: [(&str, bool); 2] = [("passed", false), ("failed", true)];
    let mut session = AppSession::new(model_id("p/model"), "/tmp/test");
    let mut ended = |id: &str, parent: Option<&str>, is_error| {
        let start = CallStart {
            parent: parent.map(str::to_owned),
            tool: id.to_owned(),
            ..CallStart::default()
        };
        session.apply_call(id, CallOp::Opened(start));
        let end = CallEnd {
            is_error,
            ..CallEnd::of(ToolOutput::Plain(id.into()))
        };
        session.apply_call(id, CallOp::Ended(end));
    };
    ended(OUTER, None, false);
    for (id, is_error) in INNER {
        ended(id, Some(OUTER), is_error);
    }
    let mut app = streaming_app();
    app.set_session_fixture(&session);

    let round = [
        Message::user("prompt".into()),
        Message {
            role: Role::Assistant,
            content: vec![ContentBlock::tool_use(OUTER, OUTER, serde_json::json!({}))],
            ..Default::default()
        },
        Message {
            role: Role::User,
            content: vec![ContentBlock::ToolResult {
                tool_use_id: OUTER.into(),
                content: OUTER.into(),
                is_error: false,
            }],
            ..Default::default()
        },
    ];
    let answer = Message {
        role: Role::Assistant,
        content: vec![ContentBlock::Text {
            text: OLD_ANSWER.into(),
        }],
        ..Default::default()
    };
    for history in [round.to_vec(), [&round[..], &[answer]].concat()] {
        app.update(agent_msg(AgentEvent::HistoryRewound {
            history: HistorySnapshot::new(history),
            context_size: 0,
        }));
        let row = app.chats[0].message_at(1).unwrap();
        assert_eq!(row.role.tool_status(), Some(ToolStatus::Success));
        let inner: Vec<_> = row
            .calls
            .iter()
            .map(|call| {
                let failed = call.role.tool_status() == Some(ToolStatus::Error);
                (call.role.tool_id().unwrap(), failed)
            })
            .collect();
        assert_eq!(inner, INNER);
    }
    assert_eq!(app.chats[0].last_message_text(), OLD_ANSWER);
}

/// Only the chat has the rows of a `!` command, so a redraw keeps them, and
/// the output of one that still runs arrives in its row.
#[test]
fn a_resend_keeps_the_rows_of_a_running_shell_command() {
    const PROMPT: &str = "prompt whose request goes out again";
    const COMMAND: &str = "! make";
    const OUTPUT: &str = "built";
    let mut app = streaming_app();
    let agent = AgentId::generate();
    app.chats[0].agent_id = Some(agent);
    app.main_chat().push_user_message(PROMPT);
    app.main_chat().push_user_message(COMMAND);
    let id = SHELL_ID.to_owned();
    app.shell.begins(id.clone(), agent);
    app.handle_shell_event(ShellEvent::Start {
        id: id.clone(),
        command: "make".into(),
    });
    app.update(agent_msg(AgentEvent::HistoryRewound {
        history: HistorySnapshot::new(vec![Message::user(PROMPT.into())]),
        context_size: 0,
    }));
    assert_eq!(app.chats[0].in_progress_count(), 1);
    app.handle_shell_event(ShellEvent::Done {
        id,
        output: OUTPUT.into(),
        is_error: false,
    });
    assert_eq!(app.chats[0].message_count(), 3);
    assert_eq!(app.chats[0].message_at(1).unwrap().text, COMMAND);
    assert!(app.chats[0].last_message_text().contains(OUTPUT));
    assert_eq!(app.chats[0].in_progress_count(), 0);
}

/// The history does not have them, and nobody went back.
#[test]
fn a_redraw_keeps_the_rows_of_a_running_shell_command() {
    const COMMAND: &str = "! make";
    const OUTPUT: &str = "built";
    let mut app = test_app();
    app.redraw_session();
    let agent = app.chats[0].agent_id.unwrap();
    app.main_chat().push_user_message(COMMAND);
    let id = SHELL_ID.to_owned();
    app.shell.begins(id.clone(), agent);
    app.handle_shell_event(ShellEvent::Start {
        id: id.clone(),
        command: "make".into(),
    });
    app.redraw_session();
    assert_eq!(app.chats[0].in_progress_count(), 1);
    app.handle_shell_event(ShellEvent::Done {
        id,
        output: OUTPUT.into(),
        is_error: false,
    });
    assert_eq!(app.chats[0].message_at(0).unwrap().text, COMMAND);
    assert!(app.chats[0].last_message_text().contains(OUTPUT));
}

/// Its next event may be minutes away, in a long call.
#[test]
fn a_redraw_leaves_a_running_subagent_at_work() {
    let (mut app, input_rx) = app_with_subagent_actor(TASK_ID);
    app.submit_prompt(queued_msg("go on"));
    received_input(&input_rx);
    let child = app.selected_agent_id().unwrap();
    let root = bind_test_session_root(&mut app);
    register_restored_child(&mut app, child, root, TASK_ID, "research");

    app.redraw_session();

    let index = app.agent_chat_index[&child];
    assert_ne!(index, 0);
    assert!(!app.chats[index].is_finished());
}

/// Esc can overtake the redraw a resend asks for. The cut is saved, so the
/// chat still shows it, above the line that says the turn was cancelled. A
/// message that had joined the resend is saved too, and goes between them.
#[test]
fn a_cancel_does_not_hide_the_cut_of_a_resend() {
    const PROMPT: &str = "prompt whose request goes out again";
    const JOINED: &str = "message that joined the resend";
    let mut app = streaming_app();
    app.main_chat().push_user_message(PROMPT);
    app.main_chat().push_user_message(OLD_ANSWER);
    let resend = app.run_id;
    app.update(Msg::Key(key(KeyCode::Esc)));
    app.update(Msg::Key(key(KeyCode::Esc)));
    assert_eq!(app.status, Status::Idle);
    for event in [
        AgentEvent::HistoryRewound {
            history: HistorySnapshot::new(vec![Message::user(PROMPT.into())]),
            context_size: 0,
        },
        AgentEvent::QueueItemConsumed {
            text: JOINED.into(),
            images: Vec::new(),
            mcp_startup_notice: None,
            already_displayed: false,
        },
    ] {
        app.update(agent_msg_with_run_id(event, resend));
    }
    let shown: Vec<_> = (0..app.chats[0].message_count())
        .map(|index| app.chats[0].message_at(index).unwrap().text.clone())
        .collect();
    assert_eq!(shown, [PROMPT, JOINED, CANCELLED_TEXT]);
}

#[test]
fn cancelling_rewind_picker_keeps_the_draft_and_chat() {
    let mut app = test_app();
    app.input_box.set_input("keep draft".into());
    app.main_chat().push_user_message("keep chat");
    app.rewind_picker.open(
        vec![RewindEntry {
            index: 0,
            label: "prompt".into(),
            section: "Current context".into(),
            planning: false,
        }],
        "Rewind",
    );
    assert!(app.update(Msg::Key(key(KeyCode::Esc))).is_empty());
    assert!(!app.rewind_picker.is_open());
    assert!(app.rewind_offer.is_none());
    assert_eq!(app.input_box.buffer.value(), "keep draft");
    assert_eq!(app.chats[0].last_message_text(), "keep chat");
}
