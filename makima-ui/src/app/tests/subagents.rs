use super::*;
use crate::BUNDLE;
use makima_agent::actor::{ActorEvent, ChildDelivery, DeliveryEvent, DeliveryStatus, TurnResult};
use makima_agent::tools::TASK_SPAWN_TOOL_NAME;
use makima_agent::{CallRef, SnapshotLine};
use test_case::test_case;

const MAIN_CHAT_NAME: &str = "Main";

#[test]
fn main_chat_post_ignores_the_stale_run_filter() {
    let mut app = test_app();
    app.update(post_msg(None));
    assert_last_is_post(&app.chats[0]);
    assert!(app.typed_journal().posts.as_slice().is_empty());
}

#[test_case(false, false, false, false ; "live_link")]
#[test_case(true, false, false, false ; "restored_link")]
#[test_case(false, true, false, false ; "missing_target")]
#[test_case(false, false, true, false ; "drag_selects_text")]
#[test_case(false, false, false, true ; "shared_transcript_key")]
#[test_case(true, true, false, false ; "restored_missing_target")]
fn linked_post_opens_its_agent(restored: bool, missing: bool, drag: bool, shared_key: bool) {
    let mut app = test_app();
    const LABEL: &str = "reviewer";
    let info = subagent_info(TASK_ID, LABEL);
    let agent_id = info.agent_id;
    if restored {
        let root = bind_test_session_root(&mut app);
        register_restored_child(&mut app, agent_id, root, TASK_ID, LABEL);
    }
    app.resolve_or_create_chat(&info);
    if shared_key {
        app.resolve_or_create_chat(&subagent_info_for_agent(
            AgentId::generate(),
            TASK_ID,
            "other reviewer",
        ));
    }
    let post = Post {
        text: POST_TEXT.into(),
        level: PostLevel::Warn,
        agent: Some(
            if missing {
                AgentId::generate()
            } else {
                agent_id
            }
            .to_string(),
        ),
    };
    if restored {
        let journal = app.journal().unwrap();
        journal.record_post(app.typed_journal().root_agent_id().unwrap(), post);
        app.follow_saved();
        app.reset_ui_chrome();
        app.restore_display();
    } else {
        app.update(Msg::Agent(Box::new(Envelope {
            event: AgentEvent::Post(post.clone()),
            subagent: None,
            identity: None,
        })));
    }
    render_app(&mut app, 100, 40);
    let area = app.screen.pointer.conversation_area();
    let row = (area.y..area.bottom())
        .find(|&row| app.chats[0].agent_link_at(row, area).is_some())
        .expect("linked post is visible");
    let column = area.x;
    app.update(mouse_event(
        MouseEventKind::Down(MouseButton::Left),
        column,
        row,
    ));
    let end_column = if drag { column + 5 } else { column };
    if drag {
        app.update(mouse_event(
            MouseEventKind::Drag(MouseButton::Left),
            end_column,
            row,
        ));
    }
    app.update(mouse_event(
        MouseEventKind::Up(MouseButton::Left),
        end_column,
        row,
    ));
    assert_eq!(app.active_chat, usize::from(!missing && !drag));
    if missing {
        assert_eq!(app.last_notice(), Some(FLASH_NO_AGENT_CHAT));
    }
    if drag {
        assert!(matches!(
            app.screen.pointer.selection,
            Some(SelectionState::PendingCopy { .. })
        ));
    }
}

#[derive(Clone, Copy, Debug)]
enum HeaderClick {
    Header,
    MissingTarget,
    Body,
}

#[test_case(HeaderClick::Header, false ; "live_header_opens_chat")]
#[test_case(HeaderClick::Header, true ; "restored_header_opens_chat")]
#[test_case(HeaderClick::MissingTarget, false ; "missing_target_flashes")]
#[test_case(HeaderClick::Body, false ; "body_click_keeps_chat")]
fn linked_tool_header_opens_its_agent(click: HeaderClick, restored: bool) {
    const TOOL_ID: &str = "linked_tool";
    const HEADER_TEXT: &str = "reviewer";
    const BODY_LINES: [&str; 2] = ["first body line", "second body line"];
    let mut app = streaming_app();
    let info = subagent_info(TASK_ID, HEADER_TEXT);
    app.resolve_or_create_chat(&info);
    let target = match click {
        HeaderClick::MissingTarget => AgentId::generate(),
        HeaderClick::Header | HeaderClick::Body => info.agent_id,
    };
    app.update(agent_msg(tool_start(TOOL_ID, TASK_SPAWN_TOOL_NAME)));
    let body = BufferSnapshot::from_arc(Arc::new(
        BODY_LINES
            .iter()
            .map(|line| SnapshotLine::plain((*line).into()))
            .collect(),
    ));
    for event in [
        AgentEvent::ToolSnapshot {
            call: TOOL_ID.into(),
            snapshot: body,
            theme_gen: None,
        },
        AgentEvent::ToolHeaderSnapshot {
            call: TOOL_ID.into(),
            snapshot: BufferSnapshot::plain_text(HEADER_TEXT.into()),
            theme_gen: None,
            agent: Some(target.to_string()),
        },
    ] {
        if restored {
            app.show_drawn(event);
        } else {
            app.update(agent_msg(event));
        }
    }
    render_app(&mut app, 100, 40);
    let area = app.screen.pointer.conversation_area();
    let header_row = (area.y..area.bottom())
        .find(|&row| app.chats[0].agent_link_at(row, area).is_some())
        .expect("linked tool header is visible");
    assert_eq!(app.chats[0].agent_link_at(header_row, area), Some(target));
    let row = match click {
        HeaderClick::Body => header_row + 1,
        HeaderClick::Header | HeaderClick::MissingTarget => header_row,
    };
    for kind in [
        MouseEventKind::Down(MouseButton::Left),
        MouseEventKind::Up(MouseButton::Left),
    ] {
        app.update(mouse_event(kind, area.x, row));
    }
    assert_eq!(
        app.active_chat,
        usize::from(matches!(click, HeaderClick::Header))
    );
    assert_eq!(
        app.last_notice() == Some(FLASH_NO_AGENT_CHAT),
        matches!(click, HeaderClick::MissingTarget)
    );
}

#[test]
fn subagent_post_lands_in_the_child_chat() {
    let mut app = test_app();
    app.update(post_msg(Some(subagent_info(TASK_ID, "reviewer"))));
    let chat_idx = app.chat_index[TASK_ID];
    assert_ne!(chat_idx, 0);
    assert_last_is_post(&app.chats[chat_idx]);
    assert!(app.typed_journal().posts.as_slice().is_empty());
}

/// The agent reads the result between two answers.
#[test]
fn a_result_of_a_child_stands_between_the_answers() {
    const BEFORE: &str = "somebody looks";
    const AFTER: &str = "so there is nothing";
    let mut app = test_app();
    app.status = Status::Streaming;
    app.run_id = 1;
    app.update(agent_msg(AgentEvent::TextDelta {
        text: BEFORE.into(),
    }));
    let outcome = TurnOutcome::completed(
        AgentId::generate(),
        TurnId::generate(),
        Default::default(),
        1,
        DoneReason::EndTurn,
    );
    let result = TurnResult {
        outcome,
        text: "nothing there".into(),
        output: Vec::new(),
        provenance: Default::default(),
        duration_ms: 0,
        background_calls: Vec::new(),
    };
    app.stand_in_delivers(&ActorEvent::Delivery(DeliveryEvent {
        delivery: Arc::new(ChildDelivery {
            label: Some("a scout".into()),
            result,
        }),
        status: DeliveryStatus::Executed {
            parent_turn_id: TurnId::generate(),
        },
    }));
    app.update(agent_msg(AgentEvent::TextDelta { text: AFTER.into() }));
    app.main_chat().settle();
    let chat = app.main_chat();
    let shown: Vec<_> = (0..chat.message_count())
        .map(|index| chat.message_at(index).unwrap())
        .collect();
    let roles: Vec<_> = shown.iter().map(|message| &message.role).collect();
    assert_eq!(
        roles,
        [
            &DisplayRole::Assistant,
            &DisplayRole::Done,
            &DisplayRole::Assistant
        ]
    );
    assert_eq!((&*shown[0].text, &*shown[2].text), (BEFORE, AFTER));
}

/// A child chat without a live actor shows its own thinking setting, whose
/// support no model has answered yet, not the root model's.
#[test]
fn unbound_subagent_chat_marks_thinking_pending() {
    let (_tmp, mut app, _root) = model_options_app(false, false);
    assert_eq!(app.root_config().model.supports_thinking(), Some(true));
    app.update(post_msg(Some(subagent_info(TASK_ID, SUBAGENT_NAME))));
    let chat_idx = app.chat_index[TASK_ID];
    app.chats[chat_idx].opts = Some(ModelSettings {
        thinking: ThinkingConfig::Adaptive,
        fast: false,
    });
    app.active_chat = chat_idx;
    app.sync_focused_queue();
    assert!(app.focused_config().is_none());
    let view = agent_view(&app, chat_idx);
    assert_eq!(view.thinking, ThinkingConfig::Adaptive);
    assert_eq!(view.thinking_supported, None, "the level is pending");
}

/// A visible child's compaction shows the row in the child's chat, as the
/// root's does.
#[test]
fn child_compaction_shows_its_row() {
    let mut app = test_app();
    let info = subagent_info(TASK_ID, "reviewer");
    let compact = |event| {
        Msg::Agent(Box::new(Envelope {
            event,
            subagent: Some(info.clone()),
            identity: Some(makima_agent::ActorWorkIdentity::new(
                info.agent_id,
                makima_agent::ActorWorkKind::Compact { operation_id: 1 },
                1,
            )),
        }))
    };
    app.update(subagent_msg(
        AgentEvent::TextDelta {
            text: String::new(),
        },
        TASK_ID,
        Some("reviewer"),
    ));
    app.active_chat = app.chat_index[TASK_ID];
    show_old_conversation(&mut app.chats[app.active_chat]);
    app.update(compact(compaction_started()));
    let screen = compaction_screen(&mut app).0;
    assert!(screen.contains(COMPACTING_ROW), "{screen}");

    app.update(compact(compaction_done(
        CompactionStatus::Failed,
        Some(STRATEGY_FAILURE),
    )));
    assert_settled_row(
        &compaction_screen(&mut app).0,
        CompactionStatus::Failed,
        STRATEGY_FAILED_ROW,
    );
}

#[test]
fn chat_navigation_actions() {
    let mut app = streaming_app();
    app.update(subagent_msg(
        AgentEvent::TextDelta { text: "sub".into() },
        TASK_ID,
        Some("research"),
    ));
    assert_eq!(app.chats.len(), 2);
    assert_eq!(app.active_chat, 0);

    app.run_builtin(BuiltinAction::NextChat);
    assert_eq!(app.active_chat, 1);

    app.run_builtin(BuiltinAction::NextChat);
    assert_eq!(app.active_chat, 1);

    app.run_builtin(BuiltinAction::PrevChat);
    assert_eq!(app.active_chat, 0);

    app.run_builtin(BuiltinAction::PrevChat);
    assert_eq!(app.active_chat, 0);
}

#[test]
fn subagents_get_descriptive_names() {
    let mut app = streaming_app();
    app.update(subagent_msg(
        AgentEvent::TextDelta { text: "a".into() },
        TASK_ID,
        Some("first"),
    ));
    app.update(subagent_msg(
        AgentEvent::TextDelta { text: "b".into() },
        "task2",
        Some("second"),
    ));
    assert_eq!(app.chats.len(), 3);
    assert_eq!(app.chats[1].name, "first");
    assert_eq!(app.chats[2].name, "second");
}

#[test]
fn spawned_child_first_prompt_is_shown_once() {
    let mut app = streaming_app();
    app.update(subagent_msg_with_prompt(
        AgentEvent::QueueItemConsumed {
            text: CHILD_PROMPT.into(),
            images: Vec::new(),
            mcp_startup_notice: None,
            already_displayed: false,
        },
        TASK_ID,
        Some("research"),
        Some(CHILD_PROMPT),
    ));
    assert_eq!(app.chats[1].message_count(), 1);
    assert_eq!(app.chats[1].last_message_role(), Some(&DisplayRole::User));
    assert_eq!(app.chats[1].last_message_text(), CHILD_PROMPT);

    app.update(subagent_msg_with_prompt(
        AgentEvent::TextDelta {
            text: CHILD_REPLY.into(),
        },
        TASK_ID,
        Some("research"),
        Some(CHILD_PROMPT),
    ));
    app.chats[1].settle();
    assert_eq!(app.chats[1].message_count(), 2);
    assert_eq!(app.chats[1].last_message_text(), CHILD_REPLY);
}

#[test]
fn turn_complete_tracks_cost_and_context_per_chat() {
    let mut app = app_with_subagent();

    let main_usage = TokenUsage {
        input: 100,
        output: 50,
        ..Default::default()
    };
    app.update(agent_msg(turn_complete(
        main_usage,
        ModelId::new(TEST_MODEL_PROVIDER, "test"),
        MAIN_COST,
    )));

    let sub_usage = TokenUsage {
        input: 200,
        output: 75,
        ..Default::default()
    };
    app.update(subagent_msg(
        turn_complete(
            sub_usage,
            ModelId::new(TEST_MODEL_PROVIDER, "test"),
            SUB_COST,
        ),
        TASK_ID,
        None,
    ));

    assert_eq!(app.chats[0].cost, MAIN_COST);
    assert_eq!(app.chats[1].cost, SUB_COST);
    assert_eq!(app.chats[0].context_size, main_usage.context_tokens());
    assert_eq!(app.chats[1].context_size, sub_usage.context_tokens());
}

#[test]
fn subagent_turn_complete_updates_matching_parent_header_with_last_turn() {
    let mut app = streaming_app();
    app.update(agent_msg(tool_start(TASK_ID, TASK_SPAWN_TOOL_NAME)));
    app.update(agent_msg(tool_start("task2", TASK_SPAWN_TOOL_NAME)));

    app.update(sub_turn_complete());
    // The second turn's tokens differ, so a sum or a stale first turn would fail.
    let last = TokenUsage {
        input: 42,
        ..SUB_TOKENS
    };
    app.update(subagent_msg(
        turn_complete(
            last,
            ModelId::new(TEST_MODEL_PROVIDER, "child-model"),
            SUB_COST,
        ),
        TASK_ID,
        Some(SUBAGENT_NAME),
    ));

    let expected = last.format_sum_cost(SUB_COST.map(|cost| cost * 2.0));
    assert_eq!(
        app.chats[0].tool_turn_usage(TASK_ID),
        Some(expected.as_str())
    );
    assert_eq!(app.chats[0].tool_turn_usage("task2"), None);
}

/// A nested subagent describes itself on the task header in its parent's chat,
/// as a direct child does in the main chat.
#[test]
fn nested_subagent_updates_the_header_in_its_parents_chat() {
    const NESTED_ID: &str = "nested-task";
    const NESTED_NAME: &str = "grep callers";
    const NESTED_MODEL: &str = "nested-model";
    let mut app = streaming_app();
    let child = subagent_info(TASK_ID, SUBAGENT_NAME);
    let model = ModelId::new(TEST_MODEL_PROVIDER, NESTED_MODEL);
    let mut nested = subagent_info(NESTED_ID, NESTED_NAME);
    nested.parent_agent_id = Some(child.agent_id);
    nested.model = Some(model.clone());
    for (event, subagent) in [
        (tool_start(NESTED_ID, TASK_SPAWN_TOOL_NAME), child),
        (turn_complete(SUB_TOKENS, model, SUB_COST), nested),
    ] {
        app.update(Msg::Agent(Box::new(Envelope {
            event,
            subagent: Some(subagent),
            identity: Some(work_identity(1)),
        })));
    }

    let parent = &app.chats[1];
    let header = (0..parent.message_count())
        .filter_map(|index| parent.message_at(index))
        .find(|message| matches!(&message.role, DisplayRole::Tool(tool) if tool.id == NESTED_ID))
        .unwrap();
    // Its plugin heads it.
    assert_eq!(header.text, NESTED_ID);
    assert!(header.annotation.as_ref().unwrap().contains(NESTED_MODEL));
    assert_eq!(
        parent.tool_turn_usage(NESTED_ID),
        Some(sub_usage_text().as_str())
    );
}

#[test_case(false ; "plain_tool_takes_the_parent_turn")]
#[test_case(true  ; "subagent_stamp_is_not_overwritten")]
fn parent_turn_flush_stamps_the_last_unstamped_tool(subagent_ran: bool) {
    let mut app = streaming_app();
    app.update(agent_msg(turn_complete(
        MAIN_TOKENS,
        ModelId::new(TEST_MODEL_PROVIDER, "main-model"),
        MAIN_COST,
    )));
    app.update(agent_msg(tool_start(TASK_ID, TASK_SPAWN_TOOL_NAME)));
    if subagent_ran {
        app.update(sub_turn_complete());
    }

    app.update(agent_msg(tool_results_submitted()));

    let expected = if subagent_ran {
        sub_usage_text()
    } else {
        MAIN_TOKENS.format(MAIN_COST)
    };
    assert_eq!(
        app.chats[0].tool_turn_usage(TASK_ID),
        Some(expected.as_str())
    );
}

#[test]
fn tool_inside_subagent_chat_gets_its_turn_usage() {
    const TOOL_ID: &str = "sub_bash";
    let mut app = streaming_app();
    app.update(agent_msg(tool_start(TASK_ID, TASK_SPAWN_TOOL_NAME)));
    app.update(subagent_msg(
        tool_start(TOOL_ID, "bash"),
        TASK_ID,
        Some(SUBAGENT_NAME),
    ));
    app.update(sub_turn_complete());

    app.update(subagent_msg(
        tool_results_submitted(),
        TASK_ID,
        Some(SUBAGENT_NAME),
    ));

    assert_eq!(
        app.chats[1].tool_turn_usage(TOOL_ID),
        Some(SUB_TOKENS.format(SUB_COST).as_str())
    );
}

#[test]
fn cancel_preserves_descendant_chats_and_indices() {
    let mut app = app_with_subagent();
    open_tasks_picker(&mut app);
    app.update(subagent_msg(
        AgentEvent::ToolStart(Box::new(ToolStartEvent {
            call: "sub_t1".into(),
            tool: "bash".into(),
            summary: "running".into(),
            annotation: None,
            input: None,
            raw_input: None,
            output: None,
            render_header: None,
            children: None,
        })),
        TASK_ID,
        None,
    ));
    let buf = Arc::new(makima_agent::SharedBuf::new());
    app.update(subagent_msg(
        AgentEvent::LiveToolBuf {
            call: "sub_t1".into(),
            body: buf,
        },
        "task1",
        None,
    ));

    let actions = app.handle_cancel();
    assert!(matches!(actions.as_slice(), [Action::CancelAgent]));
    let agent = app.selected_agent_id().unwrap();
    hear_the_stop(&mut app, agent);
    assert!(!app.task_picker.is_open());
    assert_eq!(app.chats[0].in_progress_count(), 0);
    assert_eq!(app.chats[1].in_progress_count(), 1);
    assert!(!app.chats[1].is_finished());
    assert_eq!(app.chat_index.get(TASK_ID), Some(&1));
    app.update(subagent_msg(
        AgentEvent::TextDelta {
            text: "still running".into(),
        },
        TASK_ID,
        None,
    ));
    assert!(!app.chats[1].streaming_text_is_empty());
}

/// A completed turn ends on the reply itself, which the task switcher shows
/// as the row's snippet. A failed one adds its error.
#[test_case(false, "x", &DisplayRole::Assistant ; "task_success")]
#[test_case(true, "result", &DisplayRole::Error ; "task_failure")]
fn subagent_end_adds_a_row_only_on_failure(
    failed: bool,
    expected_text: &str,
    expected_role: &DisplayRole,
) {
    let mut app = app_with_subagent();
    finish_subagent_task(&mut app, failed);
    assert!(app.chats[1].is_finished());
    assert_eq!(app.chats[1].last_message_text(), expected_text);
    assert_eq!(app.chats[1].last_message_role(), Some(expected_role));
    let row = &app.task_entries()[1];
    assert_eq!(row.snippet, expected_text);
}

/// The row shows the reply on one line: a line break takes a column when
/// measured but none when drawn.
#[test_case("\n\n## Findings\n\tThe parser", "x ## Findings The parser".into() ; "line_breaks")]
#[test_case(&"\na".repeat(100), format!("x {}…", "a ".repeat(31)) ; "cut")]
fn task_snippet_is_one_line(reply: &str, expected: String) {
    let mut app = app_with_subagent();
    app.update(subagent_msg(
        AgentEvent::TextDelta { text: reply.into() },
        TASK_ID,
        None,
    ));
    app.chats[1].settle();
    assert_eq!(app.task_entries()[1].snippet, expected);
}

#[test_case(error_app  as fn(&mut App) ; "error")]
#[test_case(cancel_app as fn(&mut App) ; "cancel")]
fn subagent_already_done_not_double_marked(terminate: fn(&mut App)) {
    let mut app = app_with_subagent();
    finish_subagent_task(&mut app, false);
    let count_before = app.chats[1].message_count();
    terminate(&mut app);
    assert_eq!(app.chats[1].message_count(), count_before);
}

#[test]
fn ctrl_x_toggles_tasks_picker() {
    let mut app = test_app();
    app.update(Msg::Key(kb::TASKS.to_key_event()));
    assert!(app.task_picker.is_open());
    app.update(Msg::Key(kb::TASKS.to_key_event()));
    assert!(!app.task_picker.is_open());
}

#[test]
fn task_age_uses_wall_clock_start() {
    let now = SystemTime::now();
    let clock = clock_at(now);
    let entry = |started_at| TaskEntry {
        name: "task".into(),
        finished: Some(true),
        depth: 0,
        snippet: String::new(),
        context: String::new(),
        started_at,
        of: ChatTask {
            chat_index: 1,
            identity: TaskIdentity::Unidentified(1),
            parent_chat_index: None,
        },
    };

    assert_eq!(
        entry(Some(now)).age(&clock).map(makima_lua::format_ago),
        Some("0s".into())
    );
    assert_eq!(
        entry(Some(now - Duration::from_secs(5 * 60)))
            .age(&clock)
            .map(makima_lua::format_ago),
        Some("5m 0s".into())
    );
    assert_eq!(
        entry(Some(now - Duration::from_secs(2 * 60 * 60)))
            .age(&clock)
            .map(makima_lua::format_ago),
        Some("2h 0s".into())
    );
    assert_eq!(
        entry(Some(now - Duration::from_secs(3 * 24 * 60 * 60)))
            .age(&clock)
            .map(makima_lua::format_ago),
        Some("3d 0s".into())
    );
    assert_eq!(entry(None).age(&clock), None);
}

#[test]
fn task_age_counts_from_turn_admission_across_events() {
    const OLD_TURN: &str = "CNK1hV6GWoysH3KQMm5wu";
    let mut app = streaming_app();
    let agent = AgentId::generate();
    let old_turn: TurnId = OLD_TURN.parse().unwrap();
    app.update(turn_delta(agent, old_turn));
    let chat = app.agent_chat_index[&agent];
    assert_eq!(app.chats[chat].started_at(), old_turn.created_at());

    app.update(turn_delta(agent, old_turn));
    assert_eq!(
        app.chats[chat].started_at(),
        old_turn.created_at(),
        "later events of the same turn keep its age"
    );

    let next_turn = TurnId::generate();
    app.update(turn_delta(agent, next_turn));
    assert_eq!(app.chats[chat].started_at(), next_turn.created_at());
}

#[test]
fn task_entries_sorted_running_first() {
    let mut app = app_with_subagent_id("task1");
    app.update(subagent_msg(
        AgentEvent::TextDelta { text: "y".into() },
        "task2",
        Some("build"),
    ));
    finish_subagent(&mut app, "task1", false);

    let entries = app.task_entries();
    assert_eq!(entries[0].of.chat_index, 0, "main chat stays first");
    assert!(
        !entries[1].is_finished(),
        "running subagent before finished"
    );
    assert!(entries[1].is_spinning());
    assert!(entries[2].is_finished(), "finished subagent last");
}

#[test]
fn task_entries_sort_alive_then_most_recent() {
    let mut app = app_with_subagent_id("task1");
    app.update(subagent_msg(
        AgentEvent::TextDelta { text: "y".into() },
        "task2",
        Some("build"),
    ));
    app.update(subagent_msg(
        AgentEvent::TextDelta { text: "z".into() },
        "task3",
        Some("test"),
    ));

    finish_subagent(&mut app, "task3", false);

    let entries = app.task_entries();
    assert_eq!(
        entries
            .iter()
            .map(|entry| entry.of.chat_index)
            .collect::<Vec<_>>(),
        vec![0, 2, 1, 3]
    );
}

#[test]
fn task_entry_shows_context_and_age() {
    let mut app = app_with_subagent();
    app.chats[1].context_size = 5000;
    let entries = app.task_entries();

    let clock = clock_at(SystemTime::now());
    let sub = entries.iter().find(|e| e.of.chat_index == 1).unwrap();
    assert_eq!(sub.context_str(), Some("5.0k"));
    assert!(sub.age(&clock).is_some());

    let main = &entries[0];
    assert_eq!(main.context_str(), None);
    assert_eq!(main.age(&clock), None);
}

#[test]
fn finished_subagent_entry_is_finished_flag() {
    let mut app = app_with_subagent();
    let entries = app.task_entries();
    assert!(!entries[0].is_finished(), "main chat is not finished");
    assert!(
        !entries[1].is_finished(),
        "running subagent is not finished"
    );

    finish_subagent_task(&mut app, false);
    let done_entries = app.task_entries();
    let done = done_entries.iter().find(|e| e.of.chat_index == 1).unwrap();
    assert!(done.is_finished());
}

#[test]
fn focused_running_subagent_view_streams_while_main_is_idle() {
    let mut app = app_with_subagent();
    app.status = Status::Idle;
    app.active_chat = 1;
    assert!(!app.chats[1].is_finished());
    assert_eq!(
        agent_view(&app, 1).status,
        AgentStatus::Streaming,
        "the bar spins for a focused running subagent"
    );
}

#[test]
fn session_view_names_the_cwd_and_branch() {
    let app = test_app();
    let main = agent_view(&app, 0);
    assert_eq!((main.name.as_str(), main.subagent), (MAIN_CHAT_NAME, false));
    let view = session_view(&app);
    assert_eq!(view.cwd, app.focused_cwd().to_string_lossy());
}

#[test]
fn subagent_view_names_the_focused_subagent() {
    let mut app = app_with_subagent();
    app.active_chat = 1;
    let view = agent_view(&app, 1);
    assert!(view.subagent);
    assert_eq!(view.name, "research");
    let session = session_view(&app);
    assert_eq!(
        session.active_agent,
        app.chats[1].agent_id.map(|id| id.to_string())
    );
}

#[test_case(false, false; "parent_first")]
#[test_case(true, false; "parent_arrives_late")]
#[test_case(true, true; "parent_arrives_late_filtered")]
fn task_entries_preserve_hierarchy_with_unknown_ancestry(
    parent_arrives_late: bool,
    filtered: bool,
) {
    let mut app = app_with_subagent_id("unknown");
    let root = app.chats[0].agent_id.unwrap();
    let child = AgentId::generate();
    let grandchild = AgentId::generate();
    if parent_arrives_late {
        add_picker_agent(&mut app, grandchild, child, "grandchild");
        let entries = app.task_entries();
        let orphan = entries
            .iter()
            .find(|entry| entry.name == "grandchild")
            .unwrap();
        assert_eq!(orphan.depth(), 0);
        app.open_tasks();
        if filtered {
            app.task_picker.handle_paste("grandchild");
        }
        app.task_picker
            .select_item_by(|entry| entry.name == "grandchild");
    }
    add_picker_agent(&mut app, child, root, "child");
    if !parent_arrives_late {
        add_picker_agent(&mut app, grandchild, child, "grandchild");
    }
    let child_index = app.agent_chat_index[&child];
    app.chats[child_index].finish();
    add_picker_agent(&mut app, AgentId::generate(), root, "sibling");

    let entries = app.task_entries();
    assert_eq!(
        entries
            .iter()
            .map(|entry| (entry.name.as_str(), entry.depth()))
            .collect::<Vec<_>>(),
        [
            ("Main", 0),
            ("sibling", 1),
            ("child", 1),
            ("grandchild", 2),
            ("research", 0)
        ]
    );
    assert_eq!(app.chats[child_index].parent_agent_id, Some(root));
    if parent_arrives_late {
        let selected = app.task_picker.selected_item().unwrap();
        assert_eq!(selected.name, "grandchild");
        assert_eq!(selected.depth(), 2);
    }
}

/// Tool output streams into a subagent's chat while the parent chat is the one
/// on screen. Draining only the active chat would lose it, and the task picker
/// and a later switch would show nothing.
#[test]
fn tick_drains_live_bufs_of_background_chats() {
    let mut app = test_app();
    app.run_id = 1;
    app.update(agent_msg(tool_start(TASK_ID, TASK_SPAWN_TOOL_NAME)));
    app.update(subagent_msg(tool_start(SUB_TOOL_ID, "bash"), TASK_ID, None));
    let buf = Arc::new(makima_agent::SharedBuf::new());
    app.update(subagent_msg(
        AgentEvent::LiveToolBuf {
            call: SUB_TOOL_ID.into(),
            body: Arc::clone(&buf),
        },
        TASK_ID,
        None,
    ));
    assert_eq!(app.active_chat, 0, "the subagent's chat is the hidden one");
    assert_eq!(app.tick(), Dirty::YES, "the calls are new");

    assert_owes_one_frame(&mut app, || {
        buf.append(makima_agent::SnapshotLine::plain(TOOL_OUTPUT_LINE.into()));
    });
}

#[test]
fn retry_clears_subagent_in_progress_tools() {
    let mut app = streaming_app();
    app.update(subagent_msg(
        AgentEvent::ToolPending {
            call: "st1".into(),
            name: "bash".into(),
        },
        TASK_ID,
        Some("research"),
    ));
    assert_eq!(app.chats.len(), 2);
    assert_eq!(app.chats[1].in_progress_count(), 1);

    app.update(subagent_msg(
        AgentEvent::Retry {
            attempt: 1,
            message: "overloaded".into(),
            delay_ms: 1000,
        },
        TASK_ID,
        Some("research"),
    ));
    assert_eq!(app.chats[1].in_progress_count(), 0);
    assert!(app.chats[0].retry_info.is_none());
}

#[test]
fn root_cancel_preserves_subagent_auth_retry() {
    let mut app = app_with_subagent_id("sub1");
    let root = register_root_answer(&mut app);
    let answer = register_answer(&app, app.chats[1].agent_id.unwrap());
    ask(&mut app, AgentEvent::AuthRequired { ask: root.key() }, None);
    ask(
        &mut app,
        AgentEvent::AuthRequired { ask: answer.key() },
        Some(subagent_info("sub1", "research")),
    );
    assert_eq!(app.pending_auth.len(), 2);

    cancel_app(&mut app);
    assert_eq!(answer_of(&app, &root), None);
    give_up(&mut app, root);

    assert_eq!(app.pending_auth.front(), Some(&shown_key(&answer)));
    app.press_enter();
    assert_eq!(answer_of(&app, &answer).unwrap(), "");
    assert!(app.pending_auth.is_empty());
}

#[test]
fn expired_subagent_auth_retry_does_not_fall_back() {
    let mut app = app_with_subagent_id("sub1");
    let root = register_root_answer(&mut app);
    let child_id = app.chats[1].agent_id.unwrap();
    let expired = register_answer(&app, child_id);
    let next = register_answer(&app, child_id);
    ask(
        &mut app,
        AgentEvent::AuthRequired { ask: expired.key() },
        Some(subagent_info("sub1", "research")),
    );
    assert_eq!(app.pending_auth.front(), Some(&shown_key(&expired)));
    drop(expired);
    app.press_enter();

    assert!(app.pending_auth.is_empty());
    assert_eq!(answer_of(&app, &root), None);
    assert_eq!(answer_of(&app, &next), None);
}

#[test]
fn parent_done_preserves_unresolved_children_and_reconciles_own_tools() {
    let mut app = streaming_app_with_history();
    app.update(agent_msg(AgentEvent::ToolStart(Box::new(ToolStartEvent {
        call: "task1".into(),
        tool: TASK_SPAWN_TOOL_NAME.into(),
        summary: "research".into(),
        annotation: None,
        input: None,
        raw_input: None,
        output: None,
        render_header: None,
        children: None,
    }))));
    app.update(subagent_msg(
        AgentEvent::ToolStart(Box::new(ToolStartEvent {
            call: "child-tool".into(),
            tool: "read".into(),
            summary: "reading".into(),
            annotation: None,
            input: None,
            raw_input: None,
            output: None,
            render_header: None,
            children: None,
        })),
        "task1",
        Some("research"),
    ));
    let buf = Arc::new(makima_agent::SharedBuf::new());
    app.update(subagent_msg(
        AgentEvent::LiveToolBuf {
            call: "child-tool".into(),
            body: buf,
        },
        "task1",
        None,
    ));

    app.update(done_event());

    assert!(!app.chats[1].is_finished());
    assert_eq!(app.chats[0].in_progress_count(), 0);
    assert_eq!(app.chats[1].in_progress_count(), 1);
    let ended = app.chats[0].messages().last().unwrap().tool_output.clone();
    assert!(ended.unwrap().as_text().contains(MISSING_TOOL_COMPLETION));
    assert_eq!(
        app.typed_journal().root_history().unwrap().messages.len(),
        2
    );
    assert!(app.typed_journal().calls.is_empty());
    assert_eq!(app.chat_index.get("task1"), Some(&1));
}

#[test]
fn parent_error_preserves_running_and_completed_children() {
    let mut app = streaming_app_with_history();
    app.update(subagent_msg_with_model(
        AgentEvent::TextDelta { text: "one".into() },
        "task1",
        "first",
        ModelId::new(TEST_MODEL_PROVIDER, "model-a"),
    ));
    finish_subagent(&mut app, "task1", false);
    app.update(subagent_msg_with_model(
        AgentEvent::TextDelta { text: "two".into() },
        "task2",
        "second",
        ModelId::new(TEST_MODEL_PROVIDER, "model-b"),
    ));
    app.update(subagent_msg_with_model(
        AgentEvent::TextDelta {
            text: "three".into(),
        },
        "task3",
        "third",
        ModelId::new(TEST_MODEL_PROVIDER, "model-c"),
    ));
    finish_subagent(&mut app, "task3", false);
    open_tasks_picker(&mut app);

    app.update(agent_msg(AgentEvent::ControlError {
        message: "boom".into(),
    }));

    assert!(app.task_picker.is_open());
    let running = app
        .task_picker
        .items()
        .unwrap()
        .iter()
        .find(|entry| entry.of.chat_index == 2)
        .unwrap();
    assert_eq!(running.finished, Some(false));
    for (index, (id, model, finished)) in [
        ("task1", "model-a", true),
        ("task2", "model-b", false),
        ("task3", "model-c", true),
    ]
    .into_iter()
    .enumerate()
    {
        let chat_index = index + 1;
        assert_eq!(app.chat_index.get(id), Some(&chat_index));
        assert_eq!(
            app.chats[chat_index].model_id,
            Some(ModelId::new(TEST_MODEL_PROVIDER, model))
        );
        assert_eq!(app.chats[chat_index].is_finished(), finished);
    }
}

#[test]
fn child_mcp_command_preserves_full_input_while_root_busy() {
    let (mut app, rx) = app_with_subagent_actor(TASK_ID);
    let child = app.selected_agent_id().unwrap();
    app.queue_and_notify(queued_msg("root pending"));
    let producer = app
        .fixture
        .command_runtime
        .registry
        .create_producer(makima_commands::ProducerPrecedence::Plugin);
    producer
        .replace(vec![makima_commands::Registration {
            spec: makima_commands::CommandSpec {
                name: Arc::from("/fixture-review"),
                aliases: Arc::from([]),
                arguments: test_command_arguments(Some(1), false),
                docs: makima_commands::CommandDocs {
                    summary: Arc::from("MCP prompt fixture"),
                    argument_hint: None,
                },
                required_capabilities: Default::default(),
            },
            behavior: Arc::new(PromptTurnBehavior),
            argument_completions: vec![None],
        }])
        .unwrap();
    let actions = app.handle_submit(Submission {
        text: "/fixture-review subject".into(),
        images: vec![ImageSource::new(
            ImageMediaType::Png,
            Arc::from(TEST_IMAGE_DATA),
        )],
    });
    assert!(app.run_commands(actions).is_empty());
    let input = received_input(&rx);
    assert_eq!(input.images.len(), 1);
    assert_eq!(input.images[0].data.as_ref(), TEST_IMAGE_DATA);
    assert_eq!(
        input.prompt.as_ref().unwrap().qualified_name,
        "fixture/review"
    );
    assert_eq!(
        input
            .prompt
            .as_ref()
            .unwrap()
            .arguments
            .get("subject")
            .map(String::as_str),
        Some("subject")
    );
    assert_eq!(app.selected_agent_id(), Some(child));
    assert_eq!(app.status, Status::Streaming);
    assert_eq!(app.queue.root_text_messages(), ["root pending"]);
}

/// A double Escape stops a standalone `/compact` running in an idle chat.
#[test]
fn escape_cancels_standalone_compaction() {
    let (started_tx, started) = flume::bounded(1);
    let root = smol::block_on(
        AgentManagerHandle::new(Default::default())
            .unwrap()
            .create_root_with_config(Some(root_config()), Vec::new(), None, |_| {
                Ok::<_, String>(Box::new(CompactingBackend(started_tx)) as Box<dyn ActorBackend>)
            }),
    )
    .unwrap();
    let actor = root.actor().unwrap();
    let mut app = app_with_root(root);
    let compaction = actor
        .push_compact(actor.reserve_presentation(app.run_id), None)
        .unwrap();
    started.recv_timeout(SETTLE_TIMEOUT).unwrap();
    app.hear_until_now();
    app.update(Msg::Key(key(KeyCode::Esc)));
    app.update(Msg::Key(key(KeyCode::Esc)));
    let (settled_tx, settled) = flume::bounded(1);
    smol::spawn(async move { settled_tx.send(compaction.wait().await) }).detach();
    assert_eq!(
        settled.recv_timeout(SETTLE_TIMEOUT).unwrap(),
        CompactionOutcome::Cancelled
    );
}

#[test]
fn duplicate_child_labels_route_by_agent_id() {
    let mut app = streaming_app();
    let (first, first_rx) = spawn_input_child(&mut app, "duplicate", "first");
    let (second, second_rx) = spawn_input_child(&mut app, "duplicate", "second");
    let first_index = app.agent_chat_index[&first.id()];
    let second_index = app.agent_chat_index[&second.id()];
    assert_ne!(first_index, second_index);
    app.active_chat = second_index;
    bind_actor_target(&app, second.clone());
    assert!(matches!(
        app.submit_prompt(queued_msg("continue")),
        SubmitOutcome::Queued
    ));
    assert_eq!(received_input(&second_rx).message, "continue");
    assert!(first_rx.try_recv().is_err());
    app.handle_cancel();
    assert!(first.validate_live().is_ok());
    assert!(second.validate_live().is_ok());
}

#[test]
fn tasks_selection_routes_keyboard_submission_to_child() {
    const INPUT: &str = "continue child work";
    let mut app = streaming_app();
    let (target, input_rx) = spawn_input_child(&mut app, TASK_ID, "research");
    app.update(Msg::Key(kb::TASKS.to_key_event()));
    app.update(Msg::Key(key(KeyCode::Down)));
    app.press_enter();
    assert_eq!(app.selected_agent_id(), Some(target.id()));
    bind_actor_target(&app, target);
    for character in INPUT.chars() {
        assert!(
            app.update(Msg::Key(key(KeyCode::Char(character))))
                .is_empty()
        );
    }
    assert!(app.press_enter().is_empty());
    assert_eq!(received_input(&input_rx).message, INPUT);
    assert!(app.queue.root_text_messages().is_empty());
}

#[test]
fn submit_in_subagent_chat_routes_to_subagent_queue() {
    let (mut app, input_rx) = app_with_subagent_actor(TASK_ID);
    let outcome = app.submit_prompt(queued_msg("do more"));
    assert!(matches!(outcome, SubmitOutcome::Queued));
    assert_eq!(
        received_input(&input_rx).message,
        "do more",
        "message must go to the subagent queue"
    );
    assert_ne!(app.chats[1].last_message_text(), "do more");
    assert!(app.queue.text_messages().is_empty());
}

#[test_case(false; "main")]
#[test_case(true; "child")]
fn shared_submission_preserves_images(child: bool) {
    const IMAGE_BYTES: usize = 300 * 1024;
    let (mut app, input_rx) = if child {
        app_with_subagent_actor(TASK_ID)
    } else {
        let (tx, rx) = flume::unbounded();
        let root = smol::block_on(
            AgentManagerHandle::new(Default::default())
                .unwrap()
                .create_root_with_config(None, Vec::new(), None, |_| {
                    Ok::<_, String>(
                        Box::new(FocusedInputBackend(tx)) as Box<dyn makima_agent::ActorBackend>
                    )
                }),
        )
        .unwrap();
        (app_with_root(root), rx)
    };
    let data: Arc<str> = Arc::from("A".repeat(IMAGE_BYTES));
    let mut msg = queued_msg("hi");
    msg.images
        .push(ImageSource::new(ImageMediaType::Png, Arc::clone(&data)));
    let outcome = app.submit_prompt(msg);
    if child {
        assert!(matches!(outcome, SubmitOutcome::Queued));
    } else {
        assert!(matches!(outcome, SubmitOutcome::Started));
    }
    let input = received_input(&input_rx);
    assert_eq!(input.images.len(), 1);
    assert_eq!(input.images[0].data, data);
}

#[test]
fn submit_after_subagent_completion_routes_to_reusable_child() {
    let (mut app, input_rx) = app_with_subagent_actor(TASK_ID);
    let agent_id = app.chats[app.active_chat].agent_id.unwrap();
    app.update(Msg::Agent(Box::new(Envelope {
        event: AgentEvent::TurnOutcome(TurnOutcome::completed(
            agent_id,
            TurnId::generate(),
            TokenUsage::default(),
            1,
            DoneReason::EndTurn,
        )),
        subagent: Some(subagent_info_for_agent(agent_id, TASK_ID, "research")),
        identity: Some(work_identity(1)),
    })));

    assert!(app.chats[app.active_chat].is_finished());
    assert!(matches!(
        app.submit_prompt(queued_msg("continue")),
        SubmitOutcome::Queued
    ));
    assert_eq!(received_input(&input_rx).message, "continue");
}

#[test]
fn dormant_child_submission_requests_wake() {
    const INPUT: &str = "wake child";
    let (mut app, _input_rx) = app_with_subagent_actor(TASK_ID);
    let target = focused_target(&app);
    let manager = target.manager();
    follow_agents(&mut app);
    manager
        .detach_incarnation(&target.incarnation().unwrap())
        .unwrap();
    app.hear_until_now();

    let actions = app.handle_submit(Submission {
        text: INPUT.into(),
        images: Vec::new(),
    });
    assert!(matches!(
        actions.as_slice(),
        [Action::WakeForInput { agent, submission }]
            if *agent == target.id() && submission.text == INPUT
    ));
}

/// A message can also be a shell command, or carry an image.
#[test_case("answer me"; "message")]
#[test_case("!ls"; "shell_command")]
fn woken_agent_gets_the_message_of_its_own_chat(text: &str) {
    const ROOT_DRAFT: &str = "for the root";
    let (mut app, input_rx) = app_with_subagent_actor(TASK_ID);
    let child = focused_target(&app);
    app.update(Msg::Paste(text.into()));
    let image = ImageSource::new(ImageMediaType::Png, Arc::from(TEST_IMAGE_DATA));
    app.input_box.attach_image(image);
    let sub = app.input_box.current_submission().unwrap();
    let sent = sub.text.clone();
    app.waking_agents.insert(child.id());
    app.active_chat = 0;
    app.update(Msg::Paste(ROOT_DRAFT.into()));

    let actions = app.finish_input_wake(child.id(), sub, Ok(()));

    assert!(actions.is_empty());
    if text == "!ls" {
        let messages = app.chats[1].messages().iter();
        assert!(messages.rev().any(|message| message.text == "! ls"));
        // It is for the next message.
        assert_eq!(app.parked_inputs[&Some(child.id())].typed().images.len(), 1);
    } else {
        assert_eq!(received_input(&input_rx).message, sent);
    }
    assert!(!app.main_chat().last_message_text().contains("ls"));
    assert_eq!(app.input_box.buffer.value(), ROOT_DRAFT);
    app.active_chat = 1;
    app.update(Msg::Key(kb::UNDO.to_key_event()));
    let kept = if text == "!ls" { "[Image 1]" } else { "" };
    assert_eq!(app.input_box.buffer.value(), kept);
}

/// A closed agent gets no more events, and what its last call drew stays to be
/// read. Not what a hook held back.
/// The main chat has a call with the same id, which keeps its body.
#[test]
fn a_closed_subagent_shows_no_body_that_was_cleared() {
    let (mut app, _input_rx) = app_with_subagent_actor(TASK_ID);
    let (_main_body, events) = secret_drawn_by(&CallRef::outermost("call"));
    for event in events {
        app.update(agent_msg_with_run_id(event, app.run_id));
    }
    let agent_id = app.chats[app.active_chat].agent_id.unwrap();
    let info = subagent_info_for_agent(agent_id, TASK_ID, "research");
    let msg = |event| {
        Msg::Agent(Box::new(Envelope {
            event,
            subagent: Some(info.clone()),
            identity: Some(work_identity(1)),
        }))
    };
    let call = CallRef::outermost("call");
    let (_body, events) = secret_drawn_by(&call);
    for event in events {
        app.update(msg(event));
    }
    let _ = app.tick_at(Instant::now());
    assert!(rendered(&mut app).contains(DRAWN_SECRET));

    close_input_child(&mut app, &info);
    app.update(msg(AgentEvent::SubagentClosed));
    app.update(msg(AgentEvent::ToolBodyCleared { call }));

    let screen = rendered(&mut app);
    assert!(!screen.contains(DRAWN_SECRET), "{screen}");
    app.active_chat = 0;
    let _ = app.tick_at(Instant::now());
    assert!(rendered(&mut app).contains(DRAWN_SECRET));
}

#[test]
fn subagent_closed_marks_despawned_and_rejects_input() {
    const LATE_FAILURE: &str = "late failure";

    let (mut app, _input_rx) = app_with_subagent_actor(TASK_ID);
    let chat_idx = app.active_chat;
    let agent_id = app.chats[chat_idx].agent_id.unwrap();
    let info = subagent_info_for_agent(agent_id, TASK_ID, "research");
    app.open_tasks();
    assert!(!app.active_subagent_closed());
    assert!(app.task_picker.item(chat_idx).unwrap().is_spinning());
    close_input_child(&mut app, &info);
    assert!(app.active_subagent_closed());
    app.update(Msg::Agent(Box::new(Envelope {
        event: AgentEvent::SubagentClosed,
        subagent: Some(info.clone()),
        identity: Some(work_identity(1)),
    })));
    assert!(app.active_subagent_closed());
    assert!(app.chats[chat_idx].is_finished());
    assert!(app.task_picker.item(chat_idx).unwrap().is_finished());
    assert!(!app.task_picker.item(chat_idx).unwrap().is_spinning());
    assert_eq!(app.chats[chat_idx].last_message_text(), CANCELLED_TEXT);

    app.update(Msg::Agent(Box::new(Envelope {
        event: AgentEvent::TurnOutcome(TurnOutcome::failed(
            agent_id,
            TurnId::generate(),
            TokenUsage::default(),
            1,
            TurnFailure {
                kind: TurnFailureKind::Provider,
                diagnostic: LATE_FAILURE.into(),
                user_message: LATE_FAILURE.into(),
                retryable: false,
            },
        )),
        subagent: Some(info),
        identity: Some(work_identity(1)),
    })));
    assert!(app.chats[chat_idx].is_finished());
    assert_eq!(app.chats[chat_idx].last_message_text(), CANCELLED_TEXT);

    match app.submit_prompt(queued_msg("poke")) {
        SubmitOutcome::Rejected(e) => assert_eq!(e, crate::app::queue::CLOSED_AGENT_ERR),
        _ => panic!("closed subagent must reject, not start a main turn"),
    }
    assert!(
        app.queue.text_messages().is_empty(),
        "nothing may reach the main queue"
    );
}

#[test_case(false; "active_child_permission")]
#[test_case(true; "deferred_child_permission")]
fn subagent_closed_promotes_and_routes_live_root_permission(deferred: bool) {
    let (mut app, _input_rx) = app_with_subagent_actor(TASK_ID);
    let child_id = app.chats[app.active_chat].agent_id.unwrap();
    let info = subagent_info_for_agent(child_id, TASK_ID, "research");
    let root = register_root_answer(&mut app);
    let child = register_answer(&app, child_id);
    let auth = register_answer(&app, child_id);

    if deferred {
        app.keep_writing();
    }
    ask(
        &mut app,
        permission_request_event(child.key()),
        Some(info.clone()),
    );
    ask(
        &mut app,
        AgentEvent::AuthRequired { ask: auth.key() },
        Some(info.clone()),
    );
    ask(&mut app, permission_request_event(root.key()), None);
    if deferred {
        assert!(!app.permission_active());
    }
    assert_eq!(app.permission_prompt.answer_key(), Some(shown_key(&child)));
    assert_eq!(app.asks.waiting.len(), 1);

    app.update(Msg::Agent(Box::new(Envelope {
        event: AgentEvent::SubagentClosed,
        subagent: Some(info),
        identity: Some(work_identity(1)),
    })));
    give_up(&mut app, child);
    give_up(&mut app, auth);

    app.pause();
    assert!(app.permission_active());
    assert_eq!(app.permission_prompt.answer_key(), Some(shown_key(&root)));
    assert!(app.asks.waiting.is_empty());
    assert!(app.pending_auth.is_empty());

    app.update(Msg::Key(key(KeyCode::Char('y'))));
    assert!(!app.permission_active());
    assert_eq!(
        answer_of(&app, &root).unwrap(),
        PermissionAnswer::AllowOnce.encode()
    );
}

#[test_case(false, "reply", &DisplayRole::Assistant ; "completed")]
#[test_case(true, "failed", &DisplayRole::Error ; "failed")]
fn subagent_closed_preserves_terminal_status(
    failed: bool,
    expected_text: &str,
    expected_role: &DisplayRole,
) {
    let (mut app, _input_rx) = app_with_subagent_actor(TASK_ID);
    let chat_idx = app.active_chat;
    let agent_id = app.chats[chat_idx].agent_id.unwrap();
    let info = subagent_info_for_agent(agent_id, TASK_ID, "research");
    if failed {
        app.chats[chat_idx].mark_failed(expected_text);
    } else {
        app.chats[chat_idx].mark_finished(DisplayRole::Assistant, expected_text);
    }

    app.update(Msg::Agent(Box::new(Envelope {
        event: AgentEvent::SubagentClosed,
        subagent: Some(info),
        identity: Some(work_identity(1)),
    })));

    assert!(app.chats[chat_idx].is_finished());
    assert_eq!(app.chats[chat_idx].last_message_text(), expected_text);
    assert_eq!(app.chats[chat_idx].last_message_role(), Some(expected_role));
}

#[test]
fn final_history_after_subagent_closed_leaves_chat_closed() {
    const FINAL_REPLY: &str = "final reply";

    let (mut app, _input_rx) = app_with_subagent_actor(TASK_ID);
    let chat_idx = app.active_chat;
    let chat_count = app.chats.len();
    let agent_id = app.chats[chat_idx].agent_id.unwrap();
    let info = subagent_info_for_agent(agent_id, TASK_ID, "research");
    let messages = vec![Message {
        role: Role::Assistant,
        content: vec![ContentBlock::Text {
            text: FINAL_REPLY.into(),
        }],
        ..Default::default()
    }];
    app.chats[chat_idx].finish();

    close_input_child(&mut app, &info);
    app.update(Msg::Agent(Box::new(Envelope {
        event: AgentEvent::SubagentClosed,
        subagent: Some(info.clone()),
        identity: Some(work_identity(1)),
    })));
    app.update(Msg::Agent(Box::new(Envelope {
        event: AgentEvent::SubagentHistory {
            history_epoch: 0,
            conversation_id: None,
            tool_use_id: TASK_ID.into(),
            messages,
        },
        subagent: Some(info),
        identity: Some(work_identity(1)),
    })));

    assert!(
        !app.session_fixture()
            .subagent_messages()
            .contains_key(TASK_ID)
    );
    assert_eq!(app.chats.len(), chat_count);
    assert_eq!(app.agent_chat_index.get(&agent_id), Some(&chat_idx));
    assert!(app.chats[chat_idx].is_finished());
    assert!(app.active_subagent_closed());
    assert!(app.queue.text_messages().is_empty());
}

#[test]
fn turn_complete_after_subagent_closed_only_updates_chat_cost() {
    const MODEL: &str = "delayed-model";
    const COST: f64 = 0.125;

    let (mut app, _input_rx) = app_with_subagent_actor(TASK_ID);
    let chat_idx = app.active_chat;
    let chat_count = app.chats.len();
    let agent_id = app.chats[chat_idx].agent_id.unwrap();
    let info = subagent_info_for_agent(agent_id, TASK_ID, "research");
    let usage = TokenUsage {
        input: 100,
        output: 25,
        cache_creation: 10,
        cache_read: 5,
    };
    app.chats[chat_idx].finish();

    close_input_child(&mut app, &info);
    app.update(Msg::Agent(Box::new(Envelope {
        event: AgentEvent::SubagentClosed,
        subagent: Some(info.clone()),
        identity: Some(work_identity(1)),
    })));
    app.update(Msg::Agent(Box::new(Envelope {
        event: turn_complete(usage, ModelId::new(TEST_MODEL_PROVIDER, MODEL), Some(COST)),
        subagent: Some(info),
        identity: Some(work_identity(1)),
    })));

    assert_eq!(app.chats[chat_idx].cost, Some(COST));
    assert_eq!(app.chats[chat_idx].context_size, 0);
    assert_eq!(app.chats.len(), chat_count);
    assert!(app.chats[chat_idx].is_finished());
    assert!(app.active_subagent_closed());
    assert!(app.queue.text_messages().is_empty());
}

#[test]
fn turn_complete_after_root_cancel_preserves_child() {
    const MODEL: &str = "cancelled-child-model";
    const COST: f64 = 0.25;

    let (mut app, _input_rx) = app_with_subagent_actor(TASK_ID);
    let chat_idx = app.active_chat;
    let agent_id = app.chats[chat_idx].agent_id.unwrap();
    let info = subagent_info_for_agent(agent_id, TASK_ID, "research");
    let usage = TokenUsage {
        input: 80,
        output: 20,
        cache_creation: 4,
        cache_read: 2,
    };

    app.active_chat = 0;
    app.handle_cancel();
    assert!(app.agent_chat_index.contains_key(&agent_id));
    app.update(Msg::Agent(Box::new(Envelope {
        event: turn_complete(usage, ModelId::new(TEST_MODEL_PROVIDER, MODEL), Some(COST)),
        subagent: Some(info),
        identity: Some(work_identity(1)),
    })));

    assert_eq!(app.chats[chat_idx].cost, Some(COST));
    assert!(app.agent_chat_index.contains_key(&agent_id));
    assert!(!app.chats[chat_idx].is_finished());
    assert!(app.queue.text_messages().is_empty());
}

#[test_case(false; "root_history_change")]
#[test_case(true; "child_history_change")]
fn history_change_does_not_rewrite_stored_child_history(child: bool) {
    const REPLACEMENT: &str = "replacement prompt";
    let mut app = test_app();
    let root = bind_test_session_root(&mut app);
    if !child {
        app.restore_display();
    }
    let child_id = AgentId::generate();
    register_restored_child(&mut app, child_id, root, TASK_ID, "research");
    let original = HistorySnapshot::new(vec![Message::user(TASK_ID.into())]);
    commit_fixture_history(&mut app, child_id, original.clone());
    if child {
        app.restore_display();
    }
    let change = HistorySnapshot::new(vec![Message::user(REPLACEMENT.into())]);
    app.apply_history_change(HistoryChange {
        agent_id: if child { child_id } else { root },
        epoch: change.epoch,
        messages: change.messages,
        draft: Message::user(String::new()),
    });

    assert_eq!(
        app.chats[usize::from(child)].last_message_text(),
        REPLACEMENT
    );
    let projection = app.typed_journal();
    let stored = projection.histories.get(&child_id).unwrap();
    assert_eq!(stored.epoch, original.epoch);
    assert_eq!(stored.ids, original.ids);
    assert_eq!(stored.messages, original.messages);
}

#[test]
fn progress_after_subagent_closed_does_not_reopen_chat() {
    const LATE_PROGRESS: &str = "late progress";

    let (mut app, _input_rx) = app_with_subagent_actor(TASK_ID);
    let chat_idx = app.active_chat;
    let agent_id = app.chats[chat_idx].agent_id.unwrap();
    let info = subagent_info_for_agent(agent_id, TASK_ID, "research");
    app.chats[chat_idx].finish();
    app.chats[chat_idx].settle();
    let last_text = app.chats[chat_idx].last_message_text().to_owned();

    close_input_child(&mut app, &info);
    for event in [
        AgentEvent::SubagentClosed,
        AgentEvent::TextDelta {
            text: LATE_PROGRESS.into(),
        },
    ] {
        app.update(Msg::Agent(Box::new(Envelope {
            event,
            subagent: Some(info.clone()),
            identity: Some(work_identity(1)),
        })));
    }

    app.chats[chat_idx].settle();
    assert!(app.chats[chat_idx].is_finished());
    assert_eq!(app.chats[chat_idx].last_message_text(), last_text);

    app.update(post_msg(Some(info)));
    assert_last_is_post(&app.chats[chat_idx]);
    assert!(app.chats[chat_idx].is_finished());
}

#[test]
fn delayed_subagent_closed_after_root_cancel_does_not_recreate_chat() {
    const IN_PROGRESS: &str = "in progress";

    let (mut app, _input_rx) = app_with_subagent_actor(TASK_ID);
    let agent_id = app.chats[app.active_chat].agent_id.unwrap();
    let info = subagent_info_for_agent(agent_id, TASK_ID, "research");
    app.update(Msg::Agent(Box::new(Envelope {
        event: AgentEvent::TextDelta {
            text: IN_PROGRESS.into(),
        },
        subagent: Some(info.clone()),
        identity: Some(work_identity(1)),
    })));
    assert!(!app.chats[app.active_chat].is_finished());

    close_input_child(&mut app, &info);
    let child_index = app.active_chat;
    app.active_chat = 0;
    app.handle_cancel();
    assert!(!app.chats[child_index].is_finished());
    assert_eq!(app.agent_chat_index.get(&agent_id), Some(&child_index));
    let chat_count = app.chats.len();
    app.update(Msg::Agent(Box::new(Envelope {
        event: AgentEvent::SubagentClosed,
        subagent: Some(info),
        identity: Some(work_identity(1)),
    })));

    assert_eq!(app.chats.len(), chat_count);
    assert_eq!(app.agent_chat_index.get(&agent_id), Some(&child_index));
    assert!(app.chats[child_index].is_finished());
    assert!(app.agent_closed(agent_id));
}

#[test]
fn subagent_closed_prunes_only_its_presentation_state() {
    let (mut app, _input_rx) = app_with_subagent_actor(TASK_ID);
    let agent_id = app.chats[app.active_chat].agent_id.unwrap();
    let other_agent_id = AgentId::generate();
    let turn_id = TurnId::generate();
    let other_turn_id = TurnId::generate();
    app.stamped_subagent_outcomes.insert((agent_id, turn_id));
    app.stamped_subagent_outcomes
        .insert((other_agent_id, other_turn_id));
    let info = subagent_info_for_agent(agent_id, TASK_ID, "research");

    app.update(Msg::Agent(Box::new(Envelope {
        event: AgentEvent::SubagentClosed,
        subagent: Some(info),
        identity: Some(work_identity(1)),
    })));

    assert!(
        !app.stamped_subagent_outcomes
            .iter()
            .any(|(stamped_agent_id, _)| *stamped_agent_id == agent_id)
    );
    assert!(
        app.stamped_subagent_outcomes
            .contains(&(other_agent_id, other_turn_id))
    );
}

#[test]
fn typing_in_subagent_chat_edits_input_and_submits_to_subagent() {
    let (mut app, input_rx) = app_with_subagent_actor(TASK_ID);
    // Typing reaches the shared input box on a focused subagent tab.
    app.update(Msg::Key(key(KeyCode::Char('h'))));
    app.update(Msg::Key(key(KeyCode::Char('i'))));
    assert_eq!(app.input_box.buffer.value(), "hi");
    // Enter submits to the subagent's driver queue, not the main agent.
    app.press_enter();
    assert_eq!(received_input(&input_rx).message, "hi");
}

#[test]
fn paste_in_subagent_chat_edits_input_and_submits_to_subagent() {
    const PASTED: &str = "first\nsecond";

    let (mut app, input_rx) = app_with_subagent_actor(TASK_ID);
    app.update(Msg::Paste("first\r\nsecond".into()));
    assert_eq!(app.input_box.buffer.value(), PASTED);

    app.press_enter();
    assert_eq!(received_input(&input_rx).message, PASTED);
    assert!(app.chats[0].message_count() == 0);
}

#[test]
fn grandchild_history_is_visible_but_not_promoted_to_root() {
    let mut app = streaming_app();
    let parent_id = AgentId::generate();
    let grandchild_id = AgentId::generate();
    let mut grandchild = subagent_info_for_agent(grandchild_id, "grandchild-task", "grandchild");
    grandchild.parent_agent_id = Some(parent_id);
    app.update(Msg::Agent(Box::new(Envelope {
        event: AgentEvent::SubagentHistory {
            history_epoch: 0,
            conversation_id: None,
            tool_use_id: "grandchild-task".into(),
            messages: vec![Message {
                role: Role::Assistant,
                content: vec![ContentBlock::Text {
                    text: "nested answer".into(),
                }],
                ..Default::default()
            }],
        },
        subagent: Some(grandchild),
        identity: Some(work_identity(1)),
    })));

    assert_eq!(
        app.chats.len(),
        2,
        "grandchild remains visible as a flat row"
    );
    assert!(app.queue.text_messages().is_empty());
}

#[test]
fn task_picker_rows_show_snippet() {
    let (mut app, _input_rx) = app_with_subagent_actor(TASK_ID);
    let info = subagent_info_for_agent(app.selected_agent_id().unwrap(), TASK_ID, "research");
    app.update(Msg::Agent(Box::new(Envelope {
        event: AgentEvent::TextDelta {
            text: "progress line".into(),
        },
        subagent: Some(info),
        identity: Some(work_identity(1)),
    })));
    app.chats[1].settle();
    app.open_tasks();
    let entry = app.task_picker.item(1).expect("subagent row");
    assert!(
        entry.snippet.contains("progress line"),
        "snippet: {}",
        entry.snippet
    );
}

#[test]
fn turn_complete_emits_bell() {
    let mut app = streaming_app();
    let actions = app.update(done_event());
    assert!(
        actions.iter().any(|a| matches!(a, Action::Bell)),
        "default config should bell on turn complete"
    );
}

#[test]
fn turn_complete_bell_disabled() {
    let mut app = test_app();
    app.ui_config.bell.turn_complete = false;
    app.status = Status::Streaming;
    app.run_id = 1;
    let actions = app.update(done_event());
    assert!(
        !actions.iter().any(|a| matches!(a, Action::Bell)),
        "disabled turn_complete should not bell"
    );
}

#[test]
fn permission_request_emits_bell() {
    let mut app = streaming_app();
    let answer = register_root_answer(&mut app);
    let actions = ask(&mut app, permission_request_event(answer.key()), None);
    assert!(
        actions.iter().all(|a| !matches!(a, Action::Bell)),
        "bell is routed via pending_bell, not Action::Bell"
    );
    assert!(
        app.take_pending_bell(),
        "default config should bell on permission request"
    );
}

#[test]
fn permission_request_bell_disabled() {
    let mut app = test_app();
    app.ui_config.bell.permission = false;
    app.status = Status::Streaming;
    app.run_id = 1;
    let answer = register_root_answer(&mut app);
    let actions = ask(&mut app, permission_request_event(answer.key()), None);
    assert!(
        !actions.iter().any(|a| matches!(a, Action::Bell)),
        "disabled permission should not bell"
    );
    assert!(
        !app.take_pending_bell(),
        "disabled permission sets no pending bell"
    );
}

#[test]
fn test_idle_splash_pulls_lua_frame() {
    let (handle, _guard) =
        makima_lua::test_support::spawn_host_for_tests(BUNDLE, &["splashes_default"]);
    let dir = StateDir::from_path(env::temp_dir());
    let mut app = build_app_with_handle(dir, None, handle.into());
    rendered(&mut app); // assigns the splash area in view
    // Cadence is SMOOTH at startup so ticks keep pulling; the first frame or
    // two can miss the pull timeout while the Lua JIT warms up, so loop.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    let all = loop {
        let _ = app.tick();
        let Some(frame) = app.main_chat().splash_frame() else {
            assert!(
                std::time::Instant::now() < deadline,
                "no splash frame pulled"
            );
            continue;
        };
        let all: String = frame
            .iter()
            .flat_map(|line| &line.spans)
            .map(|span| span.text.as_str())
            .collect();
        if all.contains("makima") {
            break all;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "idle splash missed the logo"
        );
    };
    assert!(
        all.contains("makima"),
        "idle splash renders the bundled logo"
    );
}
