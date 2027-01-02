use super::*;
use makima_lua::{McpList, McpServer, McpStatus};
use makima_protocol::acp::SESSION_PROMPT;
use makima_protocol::method::COMMANDS_RUN;
use serde_json::json;
use std::iter;
use test_case::test_case;

#[test_case(COMPLETION_PREVIEW_CHARS - 1, false, false; "short")]
#[test_case(COMPLETION_PREVIEW_CHARS, false, false; "at_limit")]
#[test_case(COMPLETION_PREVIEW_CHARS + 1, false, true; "ui_truncated")]
#[test_case(10, true, true; "delivery_truncated")]
fn typed_completion_notices_render_once_and_skip_withdrawn(
    chars: usize,
    delivery_truncated: bool,
    truncated: bool,
) {
    use makima_agent::actor::{
        ActorEvent, ChildDelivery, DeliveryEvent, DeliveryStatus, TurnResult,
    };
    const LABEL: &str = "research child";
    const TEXT: &str = "界";
    let mut app = test_app();
    let delivery = Arc::new(ChildDelivery {
        label: Some(LABEL.into()),
        result: TurnResult {
            outcome: TurnOutcome::completed(
                AgentId::generate(),
                TurnId::generate(),
                Default::default(),
                1,
                DoneReason::EndTurn,
            ),
            text: TEXT.repeat(chars),
            output: if delivery_truncated {
                vec![serde_json::json!({
                    "truncated": true,
                    "full_result": {"lookup": "retained turn result"},
                })]
            } else {
                Vec::new()
            },
            provenance: Default::default(),
            duration_ms: 0,
            background_calls: Vec::new(),
        },
    });
    app.stand_in_delivers(&ActorEvent::Delivery(DeliveryEvent {
        delivery: Arc::clone(&delivery),
        status: DeliveryStatus::Discarded(makima_agent::TurnCancellationReason::User),
    }));
    assert_eq!(app.main_chat().message_count(), 0);
    let agent_id = delivery.result.outcome.agent_id();
    app.stand_in_delivers(&ActorEvent::Delivery(DeliveryEvent {
        delivery,
        status: DeliveryStatus::Executed {
            parent_turn_id: TurnId::generate(),
        },
    }));
    let chat = app.main_chat();
    assert_eq!(chat.message_count(), 1);
    let notice = chat.message_at(0).unwrap();
    assert_eq!(notice.role, DisplayRole::Done);
    assert!(notice.text.contains(LABEL));
    let marker = if truncated { COMPLETION_TRUNCATED } else { "" };
    let preview = TEXT.repeat(chars.min(COMPLETION_PREVIEW_CHARS));
    assert_eq!(notice.result_agent, Some(agent_id));
    assert!(
        notice
            .result_preview
            .as_ref()
            .unwrap()
            .starts_with(&format!("[Result from {LABEL}] {preview}{marker}"))
    );
    assert_eq!(
        notice.text.contains("Full result lookup:"),
        delivery_truncated
    );
}

#[test_case(0, false, false, false; "first_child")]
#[test_case(1, false, false, false; "second_child_same_label")]
#[test_case(0, true, false, false; "drag_selects_without_navigation")]
#[test_case(0, false, true, false; "child_unavailable_after_delivery")]
#[test_case(0, false, false, true; "delivery_preview_opens_full_transcript")]
fn completion_notice_navigates_to_child(
    target: usize,
    drag: bool,
    unavailable: bool,
    delivery_preview: bool,
) {
    use makima_agent::actor::{
        ActorEvent, ChildDelivery, DeliveryEvent, DeliveryStatus, TurnResult,
    };
    const LABEL: &str = "research child";
    const TAIL: &str = "full result tail";
    let mut app = app_without_splash();
    let mut children = Vec::new();
    for _ in 0..2 {
        let agent_id = AgentId::generate();
        let info = subagent_info_for_agent(agent_id, TASK_ID, LABEL);
        let index = app.resolve_or_create_chat(&info);
        let text = format!("{}{TAIL}", "界".repeat(COMPLETION_PREVIEW_CHARS + 1));
        app.chats[index].push(DisplayMessage::new(DisplayRole::Assistant, text.clone()));
        app.stand_in_delivers(&ActorEvent::Delivery(DeliveryEvent {
            delivery: Arc::new(ChildDelivery {
                label: Some(LABEL.into()),
                result: TurnResult {
                    outcome: TurnOutcome::completed(
                        agent_id,
                        TurnId::generate(),
                        Default::default(),
                        1,
                        DoneReason::EndTurn,
                    ),
                    text: if delivery_preview { LABEL.into() } else { text },
                    output: if delivery_preview {
                        vec![serde_json::json!({
                            "truncated": true,
                            "full_result": {"agent_id": agent_id},
                            "offload": {"path": IMAGE_PATH_PASTE, "complete": true},
                        })]
                    } else {
                        Vec::new()
                    },
                    provenance: Default::default(),
                    duration_ms: 0,
                    background_calls: Vec::new(),
                },
            }),
            status: DeliveryStatus::Executed {
                parent_turn_id: TurnId::generate(),
            },
        }));
        children.push((agent_id, index));
    }
    render_app(&mut app, 80, 60);
    let (agent_id, index) = children[target];
    let notice = (0..app.chats[0].message_count())
        .filter_map(|index| app.chats[0].message_at(index))
        .find(|message| message.result_agent == Some(agent_id))
        .unwrap();
    assert!(
        notice
            .result_preview
            .as_ref()
            .unwrap()
            .contains(COMPLETION_TRUNCATED)
    );
    assert!(notice.text.contains("[View child transcript]"));
    if delivery_preview {
        assert!(notice.text.contains(IMAGE_PATH_PASTE));
    }
    let area = app.screen.pointer.conversation_area();
    let row = (area.y..area.bottom())
        .find(|&row| {
            app.chats[0]
                .message_at_row(row, area)
                .is_some_and(|message| message.result_agent == Some(agent_id))
        })
        .unwrap();
    if !drag {
        for expanded in [true, false] {
            app.update(mouse_event(
                MouseEventKind::Down(MouseButton::Left),
                area.x,
                row,
            ));
            app.update(mouse_event(
                MouseEventKind::Up(MouseButton::Left),
                area.x,
                row,
            ));
            let notice = (0..app.chats[0].message_count())
                .filter_map(|index| app.chats[0].message_at(index))
                .find(|message| message.result_agent == Some(agent_id))
                .unwrap();
            assert_eq!(notice.result_expanded, expanded);
            assert_eq!(app.active_chat, 0);
            render_app(&mut app, 80, 60);
        }
    }
    if unavailable {
        app.agent_chat_index.remove(&agent_id);
    }
    if !drag {
        let action_row = (area.y..area.bottom())
            .find(|&row| app.chats[0].result_navigation_at(row, area) == Some(agent_id))
            .unwrap();
        app.update(mouse_event(
            MouseEventKind::Down(MouseButton::Left),
            area.x + 1,
            action_row,
        ));
        app.update(mouse_event(
            MouseEventKind::Up(MouseButton::Left),
            area.x + 1,
            action_row,
        ));
    } else {
        app.update(mouse_event(
            MouseEventKind::Down(MouseButton::Left),
            area.x,
            row,
        ));
        if drag {
            app.update(mouse_event(
                MouseEventKind::Drag(MouseButton::Left),
                area.x + 3,
                row,
            ));
        }
        app.update(mouse_event(
            MouseEventKind::Up(MouseButton::Left),
            area.x + if drag { 3 } else { 0 },
            row,
        ));
    }
    if drag || unavailable {
        assert_eq!(app.active_chat, 0);
    } else {
        assert_eq!(app.active_chat, index);
        assert!(app.chats[index].last_message_text().ends_with(TAIL));
    }
    if drag {
        assert!(matches!(
            app.screen.pointer.selection,
            Some(SelectionState::PendingCopy { .. })
        ));
    }
    if unavailable {
        assert_eq!(app.last_notice(), Some(FLASH_NO_AGENT_CHAT));
    }
}

#[test]
fn typing_filters_palette() {
    let mut app = test_app();
    type_slash(&mut app);
    app.update(Msg::Key(key(KeyCode::Char('n'))));
    settle_command_palette(&mut app);
    assert!(app.command_palette.is_active());

    app.update(Msg::Key(key(KeyCode::Char('z'))));
    settle_command_palette(&mut app);
    assert!(!app.command_palette.is_active());
}

#[test]
fn enter_executes_new_command() {
    let mut app = test_app();
    type_slash(&mut app);
    app.update(Msg::Key(key(KeyCode::Char('n'))));
    settle_command_palette(&mut app);
    let actions = app.press_enter();
    assert!(matches!(&actions[0], Action::ReplaceSession(_)));
    assert!(!app.command_palette.is_active());
}

#[test]
fn leading_whitespace_palette_command_preserves_arguments() {
    let (mut app, probe, _producer) = rename_app();

    type_and_submit(&mut app, "  /rename my title");

    assert_eq!(
        probe.recv_command(SETTLE_TIMEOUT),
        Some(("/rename".into(), "my title".into(), 0))
    );
}

#[test_case("/model test/some-model", "/model test/some-model" ; "name_with_argument")]
#[test_case("/he", "/help" ; "partial_name")]
#[test_case("  /rename \"two  words\" 'x'", "/rename \"two  words\" 'x'" ; "quoted_arguments")]
fn up_arrow_recalls_palette_command(typed: &str, recalled: &str) {
    let (mut app, _probe, _producer) = rename_app();

    type_and_submit(&mut app, typed);
    assert!(app.input_box.is_empty());
    app.close_all_overlays();
    app.update(Msg::Key(key(KeyCode::Up)));

    assert_eq!(app.input_box.buffer.value(), recalled);
}

#[test_case("prod" ; "single_line")]
#[test_case("'prod\neast and west'" ; "multi_line")]
fn recalled_command_keeps_history_navigation_and_runs_unchanged(args: &str) {
    const OLDER: &str = "older prompt";
    const NEWER: &str = "newer prompt";
    let (mut app, probe, _producer) = lifecycle_app();
    app.command_palette.close();
    let command = format!("/deploy {args}");
    let command = command.as_str();
    for entry in [OLDER, command, NEWER] {
        app.input_box.record_and_discard(entry.into());
    }

    let lines = command.lines().count();
    let steps = iter::once((KeyCode::Up, NEWER))
        .chain(iter::repeat_n((KeyCode::Up, command), lines))
        .chain([(KeyCode::Up, OLDER)])
        .chain(iter::repeat_n((KeyCode::Down, command), lines))
        .chain([(KeyCode::Down, NEWER), (KeyCode::Up, command)]);
    for (code, expected) in steps {
        app.update(Msg::Key(key(code)));
        settle_command_matcher(&mut app);
        assert_eq!(app.input_box.buffer.value(), expected);
    }
    app.press_enter();

    assert_eq!(
        probe.recv_command(SETTLE_TIMEOUT),
        Some(("/deploy".into(), args.into(), 0))
    );
}

#[test_case(click_end_of_input ; "mouse_click")]
#[test_case(|app| set_completion_cwd(app, Path::new("/")) ; "directory_change")]
fn recalled_command_keeps_palette_closed(event: fn(&mut App)) {
    const COMMAND: &str = "/cd src";
    let (_tmp, mut app, _backend) = completion_app();
    app.input_box.record_and_discard(COMMAND.into());
    app.update(Msg::Key(key(KeyCode::Up)));

    event(&mut app);

    assert_eq!(app.input_box.buffer.value(), COMMAND);
    assert!(!app.command_palette.is_active());
}

fn click_end_of_input(app: &mut App) {
    render_app(app, 80, 24);
    let area = app
        .screen
        .pointer
        .zones
        .find(SelectionZone::Input)
        .unwrap()
        .area;
    for kind in [
        MouseEventKind::Down(MouseButton::Left),
        MouseEventKind::Up(MouseButton::Left),
    ] {
        app.update(mouse_event(kind, area.right() - 1, area.y));
    }
}

#[test]
fn editing_recalled_command_reopens_palette() {
    let mut app = test_app();
    app.input_box.record_and_discard("/help".into());
    app.update(Msg::Key(key(KeyCode::Up)));
    assert!(!app.command_palette.is_active());

    app.update(Msg::Key(key(KeyCode::Backspace)));
    settle_command_palette(&mut app);

    assert!(app.command_palette.is_active());
}

#[test]
fn undoing_back_to_a_recalled_command_closes_the_palette() {
    const OLDER: &str = "older prompt";
    const COMMAND: &str = "/help";
    let mut app = test_app();
    for entry in [OLDER, COMMAND] {
        app.input_box.record_and_discard(entry.into());
    }
    app.update(Msg::Key(key(KeyCode::Up)));
    app.update(Msg::Key(key(KeyCode::Backspace)));
    settle_command_palette(&mut app);
    assert!(app.command_palette.is_active());

    app.update(Msg::Key(kb::UNDO.to_key_event()));

    assert_eq!(app.input_box.buffer.value(), COMMAND);
    assert!(!app.command_palette.is_active());
    app.update(Msg::Key(key(KeyCode::Up)));
    assert_eq!(app.input_box.buffer.value(), OLDER);
}

#[test]
fn undoing_ctrl_c_returns_to_the_recalled_command() {
    const OLDER: &str = "older prompt";
    const COMMAND: &str = "/help";
    const DRAFT: &str = "draft";
    let mut app = test_app();
    for entry in [OLDER, COMMAND] {
        app.input_box.record_and_discard(entry.into());
    }
    app.update(Msg::Paste(DRAFT.into()));
    app.update(Msg::Key(key(KeyCode::Up)));
    app.update(Msg::Key(kb::QUIT.to_key_event()));
    assert!(app.input_box.is_empty());

    app.update(Msg::Key(kb::UNDO.to_key_event()));

    assert!(!app.command_palette.is_active());
    for (code, expected) in [
        (KeyCode::Up, OLDER),
        (KeyCode::Down, COMMAND),
        (KeyCode::Down, DRAFT),
    ] {
        app.update(Msg::Key(key(code)));
        assert_eq!(app.input_box.buffer.value(), expected);
    }
}

#[test]
fn undoing_ctrl_c_on_a_typed_command_reopens_the_palette() {
    let mut app = test_app();
    type_slash(&mut app);
    app.update(Msg::Key(kb::QUIT.to_key_event()));
    assert!(!app.command_palette.is_active());

    app.update(Msg::Key(kb::UNDO.to_key_event()));
    settle_command_palette(&mut app);

    assert_eq!(app.input_box.buffer.value(), "/");
    assert!(app.command_palette.is_active());
}

#[test_case(KeyCode::Enter ; "enter")]
#[test_case(KeyCode::Tab ; "tab")]
fn undo_takes_back_an_accepted_argument(accept: KeyCode) {
    let (mut app, _probe, _producer) = lifecycle_app();
    let typed = app.input_box.buffer.value();
    app.update(Msg::Key(key(accept)));
    assert_eq!(app.input_box.buffer.value(), "/deploy alpha");

    app.update(Msg::Key(kb::UNDO.to_key_event()));

    assert_eq!(app.input_box.buffer.value(), typed);
    assert!(!app.command_palette.has_accepted_argument());
}

#[test]
fn argument_completion_retains_old_rows_while_request_pending() {
    let dir = StateDir::from_path(env::temp_dir());
    let (handle, probe) = makima_lua::test_support::probed_port();
    let (registry, _producer) = lua_registry(TestLuaCommand {
        handle: handle.clone(),
        name: Arc::from("/deploy"),
        plugin: Arc::from("deploy"),
        max_args: Some(1),
        completion: true,
    });
    let mut app = build_app_with_full(dir.clone(), None, registry, handle, UiConfig::default());
    app.input_box.set_input("/deploy a".into());
    let _ = app.command_palette.sync("/deploy a");
    app.command_palette.set_argument_completion(
        (8, 9),
        CommandArgumentItem {
            label: "old-result".into(),
            insertion: "old-result".into(),
            description: None,
        },
    );

    app.input_box.set_input("/deploy b".into());
    let _ = app.command_palette.sync("/deploy b");
    app.command_palette
        .sync_arguments("/deploy b", 9, app.root_mode().id_key());
    assert!(app.command_palette.completion_id().is_some());
    assert!(rendered(&mut app).contains("old-result"));
    wait_for(
        || probe.try_finish_command_arguments(Vec::new()).is_some(),
        "argument completion request was not sent",
    );
}

#[test]
fn ctrl_c_closes_palette_and_cancels_lifecycle() {
    let (mut app, probe, _producer) = lifecycle_app();

    app.update(Msg::Key(kb::QUIT.to_key_event()));

    assert!(!app.command_palette.is_active());
    assert_eq!(
        probe.try_finish_command_argument_lifecycle(SETTLE_TIMEOUT),
        Some(("cancel", None, true))
    );
}

#[test]
fn esc_closes_palette_and_cancels_lifecycle() {
    let (mut app, probe, _producer) = lifecycle_app();

    app.update(Msg::Key(key(KeyCode::Esc)));

    assert!(!app.command_palette.is_active());
    assert_eq!(
        probe.try_finish_command_argument_lifecycle(SETTLE_TIMEOUT),
        Some(("cancel", None, true))
    );
}

#[test]
fn programmatic_overlay_close_cancels_completion_lifecycle_once() {
    let (mut app, probe, _producer) = lifecycle_app();

    app.close_all_overlays();

    assert_eq!(
        probe.try_finish_command_argument_lifecycle(SETTLE_TIMEOUT),
        Some(("cancel", None, true))
    );
    assert!(
        probe
            .try_finish_command_argument_lifecycle(NO_COMMAND_WINDOW)
            .is_none()
    );
}

#[test]
fn argument_completion_enter_fills_then_next_enter_executes() {
    let dir = StateDir::from_path(env::temp_dir());
    let (handle, probe) = makima_lua::test_support::probed_port();
    let (registry, _producer) = lua_registry(TestLuaCommand {
        handle: handle.clone(),
        name: Arc::from("/rename"),
        plugin: Arc::from("sessions"),
        max_args: None,
        completion: true,
    });
    let mut app = build_app_with_full(dir.clone(), None, registry, handle, UiConfig::default());
    app.input_box.set_input("/rename dråft tail".into());
    let _ = app.command_palette.sync("/rename dråft tail");
    app.input_box.buffer.set_cursor(0, 11);
    app.command_palette.set_argument_completion(
        (8, 14),
        CommandArgumentItem {
            label: "final".into(),
            insertion: "final".into(),
            description: None,
        },
    );

    let actions = app.press_enter();

    assert!(actions.is_empty());
    assert_eq!(app.input_box.buffer.value(), "/rename final tail");
    assert_eq!(app.input_box.buffer.x(), 13);
    assert!(!app.command_palette.is_active());

    let actions = app.press_enter();

    assert!(actions.is_empty());
    assert!(app.input_box.buffer.value().is_empty());
    assert_eq!(
        probe.recv_command(SETTLE_TIMEOUT),
        Some(("/rename".into(), "final tail".into(), 0))
    );
}

#[test]
fn argument_completion_tab_preserves_command_for_next_request() {
    let dir = StateDir::from_path(env::temp_dir());
    let (handle, probe) = makima_lua::test_support::probed_port();
    let (registry, _producer) = lua_registry_with_commands(vec![
        TestLuaCommand {
            handle: handle.clone(),
            name: Arc::from("/deploy"),
            plugin: Arc::from("deploy"),
            max_args: Some(1),
            completion: true,
        },
        TestLuaCommand {
            handle: handle.clone(),
            name: Arc::from("/deployer"),
            plugin: Arc::from("deployer"),
            max_args: Some(1),
            completion: true,
        },
    ]);
    let mut app = build_app_with_full(dir.clone(), None, registry, handle, UiConfig::default());
    app.input_box.set_input("/de a".into());
    let _ = app.command_palette.sync("/de a");
    settle_command_palette(&mut app);
    app.command_palette.move_down();
    app.command_palette.set_argument_completions(
        (4, 5),
        vec![CommandArgumentItem {
            label: "candidate-0".into(),
            insertion: "candidate-0".into(),
            description: None,
        }],
    );

    app.update(Msg::Key(key(KeyCode::Tab)));
    assert_eq!(app.input_box.buffer.value(), "/de candidate-0");
    assert_eq!(
        app.command_palette
            .confirm("/de candidate-0")
            .unwrap()
            .command
            .name
            .as_ref(),
        "/deployer"
    );
    assert!(!app.command_palette.is_active());

    app.update(Msg::Key(key(KeyCode::Char('x'))));
    assert_eq!(app.input_box.buffer.value(), "/de candidate-0x");
    wait_for(
        || {
            probe
                .try_finish_command_arguments(vec![CommandArgumentItem {
                    label: "candidate-0x".into(),
                    insertion: "candidate-0x".into(),
                    description: None,
                }])
                .is_some()
        },
        "completion request was not sent",
    );
    wait_for(
        || app.command_palette.poll_arguments() == Dirty::YES,
        "completion result was not applied",
    );
    assert_eq!(
        app.command_palette
            .confirm("/de candidate-0x")
            .unwrap()
            .command
            .name
            .as_ref(),
        "/deployer"
    );

    app.press_enter();
    assert_eq!(
        probe.recv_command(SETTLE_TIMEOUT),
        Some(("/deployer".into(), "candidate-0x".into(), 0))
    );
}

#[test]
fn argument_completion_enter_on_exact_match_executes_immediately() {
    let dir = StateDir::from_path(env::temp_dir());
    let (handle, probe) = makima_lua::test_support::probed_port();
    let (registry, _producer) = lua_registry(TestLuaCommand {
        handle: handle.clone(),
        name: Arc::from("/rename"),
        plugin: Arc::from("sessions"),
        max_args: None,
        completion: true,
    });
    let mut app = build_app_with_full(dir.clone(), None, registry, handle, UiConfig::default());
    app.input_box.set_input("/rename final".into());
    let _ = app.command_palette.sync("/rename final");
    app.command_palette.set_argument_completion(
        (8, 13),
        CommandArgumentItem {
            label: "final".into(),
            insertion: "final".into(),
            description: None,
        },
    );

    let actions = app.press_enter();

    assert!(actions.is_empty());
    assert!(app.input_box.buffer.value().is_empty());
    assert!(!app.command_palette.is_active());
    assert_eq!(
        probe.recv_command(SETTLE_TIMEOUT),
        Some(("/rename".into(), "final".into(), 0))
    );
}

#[test]
fn tab_in_palette_completes_command() {
    let mut app = test_app();
    type_slash(&mut app);
    assert!(app.command_palette.is_active());

    app.update(Msg::Key(key(KeyCode::Tab)));
    let val = app.input_box.buffer.value();
    assert!(val.starts_with('/'));
}

#[test]
fn open_tasks_picker_highlights_active_chat_after_sort() {
    // task1 (chat index 1) finishes, task2 (chat index 2) stays running. The
    // picker sorts running first, so row order != chat_index; opening while
    // active on the finished task must still highlight that task, not row N.
    let mut app = app_with_subagent_id("task1");
    app.update(subagent_msg(
        AgentEvent::TextDelta { text: "y".into() },
        "task2",
        Some("build"),
    ));
    finish_subagent(&mut app, "task1", false);
    app.active_chat = 1;

    app.update(Msg::Key(kb::TASKS.to_key_event()));
    assert!(app.task_picker.is_open());
    assert_eq!(
        app.task_picker.selected_item().unwrap().of.chat_index,
        1,
        "picker highlights the active chat, not the sorted row"
    );
}

#[test]
fn task_picker_preview_tracks_selected_chat_across_concurrent_reorder() {
    let mut app = app_with_subagent_id("task1");
    app.update(subagent_msg(
        AgentEvent::TextDelta { text: "y".into() },
        "task2",
        Some("build"),
    ));
    finish_subagent(&mut app, "task1", false);
    app.active_chat = 1;
    app.open_tasks();

    assert_eq!(app.task_picker.selected_item().unwrap().of.chat_index, 1);
    assert_eq!(app.resolve_render_chat(), 1);

    finish_subagent(&mut app, "task2", false);

    assert_eq!(app.task_picker.selected_item().unwrap().of.chat_index, 1);
    assert_eq!(app.resolve_render_chat(), 1);
}

#[test]
fn task_picker_finished_ages_advance_without_row_refresh() {
    let mut app = app_with_subagent();
    finish_subagent_task(&mut app, false);
    app.open_tasks();
    let started = app.chats[1].started_at().unwrap();
    let first = clock_at(started + Duration::from_secs(5));
    let second = clock_at(started + Duration::from_secs(5) + crate::repaint::AGE_FRAME);

    let rows = picker_rows(&mut app.task_picker, &first);
    assert!(rows.iter().any(|row| row.contains("5s")));
    let selected = app.task_picker.selected_index();
    let count = app.task_picker.items().unwrap().len();
    let selected_chat = app
        .task_picker
        .selected_item()
        .map(|entry| entry.of.chat_index);

    let rows = picker_rows(&mut app.task_picker, &second);
    assert!(rows.iter().any(|row| row.contains("6s")));
    assert_eq!(app.task_picker.selected_index(), selected);
    assert_eq!(app.task_picker.items().unwrap().len(), count);
    assert_eq!(
        app.task_picker
            .selected_item()
            .map(|entry| entry.of.chat_index),
        selected_chat
    );

    let cadence = app.task_picker.cadence();
    assert_eq!(cadence.frame(), Some(crate::repaint::AGE_FRAME));
    assert!(
        cadence.moves(),
        "a finished-only task list still owes age frames"
    );
    app.task_picker.close();
    assert_eq!(app.task_picker.cadence(), Cadence::IDLE);
}

#[test]
fn task_picker_preserves_missing_and_completed_age_semantics() {
    let mut app = app_with_subagent();
    finish_subagent_task(&mut app, false);
    let started = app.chats[1].started_at().unwrap();
    let clock = clock_at(started + Duration::from_secs(5));
    let entries = app.task_entries();
    let sub = entries
        .iter()
        .find(|entry| entry.of.chat_index == 1)
        .unwrap();
    assert_eq!(sub.age(&clock), Some(Duration::from_secs(5)));
    assert!(entries[0].age(&clock).is_none(), "the main chat has no age");
    let later = clock_at(started + Duration::from_secs(6));
    assert_eq!(
        sub.age(&later),
        Some(Duration::from_secs(6)),
        "completed tasks keep aging instead of freezing their runtime"
    );
}

#[test]
fn task_picker_nested_siblings_sort_on_open_and_stay_stable_during_refresh() {
    let mut app = streaming_app();
    let root = app.chats[0].agent_id.unwrap();
    let parent = AgentId::generate();
    let older = AgentId::generate();
    let newer = AgentId::generate();
    add_picker_agent(&mut app, parent, root, "parent");
    add_picker_agent(&mut app, older, parent, "older");
    add_picker_agent(&mut app, newer, parent, "newer");
    app.chats[app.agent_chat_index[&newer]].finish();
    app.open_tasks();
    assert_eq!(app.task_picker.item(2).unwrap().name, "older");
    app.task_picker
        .select_item_by(|entry| entry.name == "newer");
    add_picker_agent(&mut app, AgentId::generate(), older, "new leaf");
    assert_eq!(app.task_picker.selected_item().unwrap().name, "newer");
    assert_eq!(app.task_picker.item(3).unwrap().name, "new leaf");

    app.chats[app.agent_chat_index[&older]].finish();
    app.sync_task_picker();
    assert_eq!(app.task_picker.item(2).unwrap().name, "older");
    app.task_picker.close();
    app.open_tasks();
    assert_eq!(app.task_picker.item(2).unwrap().name, "newer");
    assert_eq!(app.task_picker.item(3).unwrap().name, "older");
}

#[test]
fn filtered_task_picker_keeps_ancestors_in_tree_order() {
    let mut app = streaming_app();
    let root = app.chats[0].agent_id.unwrap();
    let child = AgentId::generate();
    add_picker_agent(&mut app, child, root, "branch");
    add_picker_agent(&mut app, AgentId::generate(), child, "leaf");
    add_picker_agent(&mut app, AgentId::generate(), root, "leaf sibling");
    app.open_tasks();
    app.task_picker.handle_paste("leaf");
    assert_eq!(
        app.task_picker.selected_item().unwrap().name,
        "leaf sibling"
    );
    app.task_picker.select_item_by(|entry| entry.name == "Main");

    for name in ["Main", "leaf sibling", "branch", "leaf"] {
        assert_eq!(app.task_picker.selected_item().unwrap().name, name);
        app.update(Msg::Key(key(KeyCode::Down)));
    }
}

#[test]
fn open_task_picker_refreshes_after_tool_done() {
    let mut app = app_with_subagent();
    open_tasks_picker(&mut app);
    assert!(
        app.task_picker
            .selected_item()
            .is_some_and(|entry| entry.of.chat_index == 0)
    );

    finish_subagent_task(&mut app, false);

    assert!(app.task_picker.is_open());
    assert_eq!(app.task_picker.item(1).unwrap().finished, Some(true));
}

#[test]
fn filtered_task_picker_enter_selects_entry_chat() {
    let mut app = app_with_subagent_id("task1");
    app.update(subagent_msg(
        AgentEvent::TextDelta { text: "y".into() },
        "task2",
        Some("build"),
    ));
    open_tasks_picker(&mut app);
    app.update(Msg::Key(key(KeyCode::Char('b'))));

    assert_eq!(app.task_picker.selected_item().unwrap().of.chat_index, 2);
    app.press_enter();

    assert!(!app.task_picker.is_open());
    assert_eq!(app.active_chat, 2);
}

#[test]
fn filtered_task_picker_refresh_preserves_selected_chat_identity() {
    let mut app = app_with_subagent_id("task1");
    app.update(subagent_msg(
        AgentEvent::TextDelta { text: "y".into() },
        "task2",
        Some("build"),
    ));
    open_tasks_picker(&mut app);
    app.update(Msg::Key(key(KeyCode::Char('b'))));
    assert_eq!(app.task_picker.selected_item().unwrap().of.chat_index, 2);

    app.update(subagent_msg(
        AgentEvent::TextDelta { text: "z".into() },
        "task3",
        Some("benchmark"),
    ));

    assert!(app.task_picker.is_open());
    assert_eq!(app.task_picker.selected_item().unwrap().of.chat_index, 2);
}

#[test]
fn filtered_task_picker_appends_higher_ranked_match_until_query_changes() {
    let mut app = app_with_subagent_id("task1");
    app.update(subagent_msg(
        AgentEvent::TextDelta { text: "y".into() },
        "task2",
        Some("build"),
    ));
    open_tasks_picker(&mut app);
    app.update(Msg::Key(key(KeyCode::Char('b'))));
    assert_eq!(app.task_picker.selected_item().unwrap().name, "build");

    app.update(subagent_msg(
        AgentEvent::TextDelta { text: "z".into() },
        "task3",
        Some("b"),
    ));
    assert_eq!(app.task_picker.selected_item().unwrap().name, "build");
    app.update(Msg::Key(key(KeyCode::Down)));
    assert_eq!(app.task_picker.selected_item().unwrap().name, "b");

    app.update(Msg::Key(key(KeyCode::Backspace)));
    app.update(Msg::Key(key(KeyCode::Char('b'))));
    assert_eq!(app.task_picker.selected_item().unwrap().name, "b");
    app.update(Msg::Key(key(KeyCode::Down)));
    assert_eq!(app.task_picker.selected_item().unwrap().name, "build");
}

#[test]
fn task_picker_refresh_keeps_existing_order_when_status_changes() {
    let mut app = app_with_subagent_id("task1");
    app.update(subagent_msg(
        AgentEvent::TextDelta { text: "y".into() },
        "task2",
        Some("build"),
    ));
    open_tasks_picker(&mut app);
    let initial: Vec<_> = (0..3)
        .map(|index| app.task_picker.item(index).unwrap().name.clone())
        .collect();

    finish_subagent(&mut app, "task1", false);
    finish_subagent(&mut app, "task2", false);

    let refreshed: Vec<_> = (0..3)
        .map(|index| app.task_picker.item(index).unwrap().name.clone())
        .collect();
    assert_eq!(refreshed, initial);
}

#[test]
fn open_task_picker_refreshes_after_subagent_history() {
    let mut app = app_with_subagent_id("session-abc");
    open_tasks_picker(&mut app);

    app.update(agent_msg(AgentEvent::SubagentHistory {
        history_epoch: 0,
        conversation_id: None,
        tool_use_id: "session-abc".into(),
        messages: vec![],
    }));

    assert!(app.task_picker.is_open());
    assert_eq!(app.task_picker.item(1).unwrap().finished, Some(true));
}

#[test]
fn closed_task_picker_stays_closed_after_lifecycle_events() {
    let mut app = app_with_subagent();
    finish_subagent_task(&mut app, false);
    app.update(subagent_msg(
        AgentEvent::TextDelta { text: "new".into() },
        "task2",
        Some("build"),
    ));
    assert!(!app.task_picker.is_open());
}

#[test]
fn picker_enter_stays_at_navigated() {
    let mut app = app_with_subagent();

    open_tasks_picker(&mut app);
    app.update(Msg::Key(key(KeyCode::Down)));
    app.press_enter();

    assert!(!app.task_picker.is_open());
    assert_eq!(app.active_chat, 1);
}

/// `/theme <name>` (exact) applies and persists the theme on a tempdir-backed
/// disk provider: generation bumps, the current name updates, the pick is
/// readable back from the `StateDir`, and the notice names the theme.
#[test]
fn theme_arg_exact_applies_and_persists() {
    let _guard = crate::theme::theme_test_guard();
    let (tmp, dir, _writer, mut app) = tempdir_app();
    app.theme_provider = Arc::new(crate::theme::DiskThemesProvider::new(
        Some(dir.clone()),
        tmp.path().to_path_buf(),
    ));
    let gen_before = app.theme_provider.generation();

    let actions = app.execute_command(ParsedCommand {
        name: "/theme".into(),
        args: "zenburn".into(),
    });
    assert!(actions.is_empty());
    assert!(!app.theme_picker.is_open());
    assert!(app.theme_provider.generation() > gen_before);
    assert_eq!(app.theme_provider.current_theme_name(), "zenburn");
    assert!(
        smol::block_on(poll_until(SETTLE_TIMEOUT, || {
            makima_storage::theme::read_theme_name(&dir).filter(|name| name == "zenburn")
        }))
        .is_some()
    );
    assert_eq!(
        app.last_notice().unwrap(),
        format!("{THEME_APPLIED_PREFIX}: zenburn")
    );
}

/// `/theme <fragment>` that fuzzy-resolves to a unique name applies it
/// (in-memory provider, no disk write).
#[test]
fn theme_arg_fuzzy_unique_applies() {
    let _guard = crate::theme::theme_test_guard();
    let mut app = test_app();
    let gen_before = app.theme_provider.generation();

    let actions = app.execute_command(ParsedCommand {
        name: "/theme".into(),
        args: "toky".into(),
    });
    assert!(actions.is_empty());
    assert!(!app.theme_picker.is_open());
    assert!(app.theme_provider.generation() > gen_before);
    assert_eq!(app.theme_provider.current_theme_name(), "tokyonight");
    assert_eq!(
        app.last_notice().unwrap(),
        format!("{THEME_APPLIED_PREFIX}: tokyonight")
    );
}

/// `/theme <name>` that is not in the catalog notifies with `load`'s unknown-theme
/// error and changes nothing.
#[test]
fn theme_arg_unknown_notifies() {
    let _guard = crate::theme::theme_test_guard();
    let mut app = test_app();
    let gen_before = app.theme_provider.generation();

    let actions = app.execute_command(ParsedCommand {
        name: "/theme".into(),
        args: "nonexistent".into(),
    });
    assert!(actions.is_empty());
    assert!(!app.theme_picker.is_open());
    assert_eq!(app.theme_provider.generation(), gen_before);
    assert_eq!(
        app.notices().last(),
        Some(&Notice::error(
            "command failed: theme is unknown or ambiguous: nonexistent"
        ))
    );
}

/// `/theme <fragment>` with 2+ fuzzy matches notifies and changes nothing.
#[test]
fn theme_arg_ambiguous_notifies() {
    let _guard = crate::theme::theme_test_guard();
    let mut app = test_app();
    let gen_before = app.theme_provider.generation();

    let actions = app.execute_command(ParsedCommand {
        name: "/theme".into(),
        args: "catppuccin".into(),
    });
    assert!(actions.is_empty());
    assert!(!app.theme_picker.is_open());
    assert_eq!(app.theme_provider.generation(), gen_before);
    assert_eq!(
        app.last_notice().unwrap(),
        "command failed: theme is unknown or ambiguous: catppuccin"
    );
}

/// When the picker gives up on a directory it cannot list, the notice is the
/// only trace the user gets. Forwarding it moved from `view` into `tick`, and
/// dropping that hop closes the picker with no explanation at all. The loop
/// ends the moment the walker thread answers; the deadline only turns a
/// missing hop into a failure instead of a hang.
#[test]
fn tick_forwards_the_file_picker_notice() {
    let tmp = TempDir::new().unwrap();
    let mut app = test_app();
    app.file_picker
        .open(&tmp.path().join(MISSING_DIR).to_string_lossy());

    let deadline = Instant::now() + WALK_TIMEOUT;
    while app.last_notice().is_none() {
        assert!(
            Instant::now() < deadline,
            "the picker never sent its notice"
        );
        let _ = app.tick();
        std::thread::yield_now();
    }

    assert_eq!(app.last_notice(), Some(EMPTY_DIR_MSG));
    assert!(!app.file_picker.is_open());
}

#[test]
fn help_toggles_modal() {
    let mut app = test_app();
    assert!(!app.help_modal.is_open());
    app.update(Msg::Key(kb::HELP.to_key_event()));
    assert!(app.help_modal.is_open());
    app.execute_command(cmd("/help"));
    assert!(!app.help_modal.is_open());
}

#[test]
fn help_modal_consumes_keys_and_esc_closes() {
    let mut app = test_app();
    app.update(Msg::Key(kb::HELP.to_key_event()));

    app.update(Msg::Key(key(KeyCode::Char('h'))));
    app.update(Msg::Key(key(KeyCode::Char('i'))));
    assert_eq!(app.input_box.buffer.value(), "");

    app.update(Msg::Key(key(KeyCode::Esc)));
    assert!(!app.help_modal.is_open());
}

/// An app with the Lua command `/rename`, which takes raw arguments.
fn rename_app() -> (
    App,
    makima_lua::test_support::RequestProbe,
    makima_commands::Producer,
) {
    let dir = StateDir::from_path(env::temp_dir());
    let (handle, probe) = makima_lua::test_support::probed_port();
    let (registry, producer) = lua_registry(TestLuaCommand {
        handle: handle.clone(),
        name: Arc::from("/rename"),
        plugin: Arc::from("sessions"),
        max_args: None,
        completion: false,
    });
    let app = build_app_with_full(dir, None, registry, handle, UiConfig::default());
    (app, probe, producer)
}

#[test]
fn typed_slash_command_executes() {
    let mut app = test_app();
    let actions = type_and_submit(&mut app, "/help");
    assert!(actions.is_empty());
    assert!(app.help_modal.is_open());
}

/// The palette hides a Lua command once the typed words pass its derived
/// positional bound, and a hidden command falls through to `handle_submit`,
/// so a multiword raw command must still be routed to its plugin.
#[test]
fn typed_lua_command_with_args_executes() {
    let (mut app, probe, _producer) = rename_app();

    let actions = type_and_submit(&mut app, "/rename my title");

    assert!(actions.is_empty(), "{LUA_COMMAND_NOT_SENT}");
    assert!(probe.try_recv().is_some(), "{LUA_COMMAND_RAN}");
}

/// The session that is on its way out would take it, and its answer would be cut off.
#[test_case("/new", true ; "new")]
#[test_case("/clear", true ; "clear")]
#[test_case("/help", false ; "a_command_that_changes_nothing")]
fn a_message_behind_a_command_that_runs_waits_for_the_next_session(command: &str, waits: bool) {
    const MESSAGE: &str = "hello";
    for (has_palette, is_pasted) in [(true, false), (true, true), (false, false)] {
        let mut app = test_app();
        settle_command_palette(&mut app);
        for letter in command.chars() {
            app.update(Msg::Key(key(KeyCode::Char(letter))));
        }
        if !has_palette {
            app.update(Msg::Key(key(KeyCode::Esc)));
        }
        assert_eq!(app.command_palette.is_active(), has_palette);
        let actions = app.update(Msg::Key(key(KeyCode::Enter)));
        assert!(matches!(actions[..], [Action::RunCommand { .. }]));
        assert!(app.input_box.is_empty());
        let worker = app.far_end();
        for action in actions {
            if let Action::RunCommand { text, images } = action {
                app.run_command(None, text, images);
            }
        }
        if is_pasted {
            app.update(Msg::Paste(MESSAGE.into()));
        } else {
            for letter in MESSAGE.chars() {
                app.update(Msg::Key(key(KeyCode::Char(letter))));
            }
        }
        app.update(Msg::Key(key(KeyCode::Enter)));
        assert_eq!(app.input_box.buffer.value() == MESSAGE, waits);
        let named = crate::app::waits_for(command);
        assert_eq!(app.last_notice() == Some(named.as_str()), waits);
        assert_eq!(app.refusal().is_some(), waits);
        worker.refuses(worker.asked(COMMANDS_RUN).unwrap(), "no");
        app.hear_lines();
        assert!(app.refusal().is_none());
    }
}

/// What came of another one, or of a message, comes behind it.
#[test_case(false ; "of_a_command")]
#[test_case(true ; "of_a_message")]
fn only_the_end_of_new_ends_the_wait_for_the_next_session(is_message: bool) {
    let mut app = test_app();
    let worker = app.far_end();
    let submission = |text: &str| Submission {
        text: text.to_owned(),
        ..Submission::default()
    };
    if is_message {
        let agent = app.agent_in(None);
        app.send(agent, submission("before"), true).unwrap();
    } else {
        app.run_command(None, "/yolo".to_owned(), Vec::new());
    }
    let method = if is_message {
        SESSION_PROMPT
    } else {
        COMMANDS_RUN
    };
    let before = worker.asked(method).unwrap();
    settle_command_palette(&mut app);
    assert!(app.refusal().is_none());
    for action in app.run_typed_command(submission("/new")) {
        if let Action::RunCommand { text, images } = action {
            app.run_command(None, text, images);
        }
    }
    let new = worker.asked(COMMANDS_RUN).unwrap();
    match is_message {
        true => worker.refuses(before, "no"),
        false => worker.answers(before, &json!({ "type": "completed" })),
    }
    assert!(app.hear_lines());
    assert!(app.refusal().is_some());
    worker.answers(new, &json!({ "type": "completed" }));
    assert!(app.hear_lines());
    assert!(app.refusal().is_none());
}

/// Its row comes after what the worker says of the call.
#[test]
fn an_open_task_picker_shows_the_command_that_an_agent_runs() {
    const COMMAND: &str = "make all";
    let mut app = app_with_subagent();
    open_tasks_picker(&mut app);
    app.stand_in_is_late();
    app.update(subagent_msg(
        tool_start(COMMAND, BASH_TOOL_NAME),
        TASK_ID,
        None,
    ));
    app.stand_in_catches_up();
    let entry = app.task_picker.item(1).unwrap();
    assert!(entry.snippet.contains(COMMAND), "{}", entry.snippet);
}

#[test_case("/new" ; "plain")]
#[test_case("/NEW" ; "uppercase")]
#[test_case("  /new  " ; "surrounding_whitespace")]
#[test_case("new" ; "missing_slash")]
fn run_cmdline_executes_builtin(cmdline: &str) {
    let mut app = test_app();

    let actions = app.run_cmdline(cmdline, 0).unwrap();

    assert!(matches!(&actions[..], [Action::ReplaceSession(_)]));
}

#[test]
fn run_cmdline_splits_args_off_the_name() {
    let (mut app, probe, _producer) = rename_app();

    app.run_cmdline("/rename my title", 0).unwrap();

    assert_eq!(
        probe.recv_command(SETTLE_TIMEOUT),
        Some(("/rename".into(), "my title".into(), 0))
    );
}

#[test]
fn direct_tasks_command_opens_picker() {
    let mut app = test_app();

    let actions = app.execute_command(cmd("/tasks"));

    assert!(actions.is_empty());
    assert!(app.task_picker.is_open());
}

#[test]
fn direct_login_command_opens_picker() {
    let mut app = test_app();

    let actions = app.execute_command(cmd("/login"));

    assert!(actions.is_empty());
    assert!(app.login_picker.is_open());
}

#[test]
fn direct_exit_command_requests_successful_exit() {
    let mut app = test_app();

    let actions = app.execute_command(cmd("/exit"));

    assert_eq!(app.exit_request, ExitRequest::Success);
    assert!(matches!(actions.as_slice(), [Action::ManualExit]));
}

#[test]
fn direct_custom_command_renders_args_and_starts_run() {
    let mut app = app_with_custom_commands(&[CustomCommand {
        name: "review".into(),
        description: "Code review".into(),
        content: "Review $ARGUMENTS".into(),
        scope: CommandScope::Project,
        accepts_args: true,
        argument_hint: None,
    }]);

    let (target, rx) = spawn_input_child(&mut app, TASK_ID, "reviewer");
    app.active_chat = 1;
    bind_actor_target(&app, target);
    let before = app.chats[1].message_count();
    let actions = app.execute_command(ParsedCommand {
        name: "/project:review".into(),
        args: "src/lib.rs".into(),
    });

    assert!(actions.is_empty());
    let input = received_input(&rx);
    assert_eq!(input.message, "Review src/lib.rs");
    assert_eq!(app.chats[1].message_count(), before);
    assert!(app.queue.root_text_messages().is_empty());
}

#[test]
fn run_cmdline_dispatches_custom_command() {
    let mut app = app_with_custom_commands(&[CustomCommand {
        name: "review".into(),
        description: "Code review".into(),
        content: "Review $ARGUMENTS".into(),
        scope: CommandScope::Project,
        accepts_args: true,
        argument_hint: None,
    }]);

    let (target, rx) = spawn_input_child(&mut app, TASK_ID, "reviewer");
    app.active_chat = 1;
    bind_actor_target(&app, target);
    let before = app.chats[1].message_count();
    let actions = app.run_cmdline("/project:review src/lib.rs", 0).unwrap();

    assert!(actions.is_empty());
    let input = received_input(&rx);
    assert_eq!(input.message, "Review src/lib.rs");
    assert_eq!(app.chats[1].message_count(), before);
    assert!(app.queue.root_text_messages().is_empty());
}

/// Only the typed path clears the input, so a keybind or autocmd reaching for
/// `run_command` cannot eat a half-written message.
#[test]
fn run_cmdline_keeps_typed_input() {
    let mut app = test_app();
    app.input_box.set_input("half written".into());

    app.run_cmdline("/help", 0).unwrap();

    assert_eq!(app.input_box.buffer.value(), "half written");
}

#[test]
fn run_cmdline_unknown_name_errors_without_dispatching() {
    let mut app = test_app();
    let (handle, probe) = makima_lua::test_support::probed_port();
    app.lua_event_handle = handle;

    let Err(err) = app.run_cmdline("/nope", 0) else {
        panic!("{RUN_CMDLINE_REJECTED}");
    };

    assert!(err.contains("/nope"), "err={err:?}");
    assert!(
        probe.recv_command(NO_COMMAND_WINDOW).is_none(),
        "{RUN_CMDLINE_REJECTED}"
    );
}

#[test]
fn run_cmdline_uses_registry_depth_limit() {
    let mut app = test_app();

    let too_deep = (makima_commands::MAX_COMMAND_DEPTH + 1) as u8;
    assert_eq!(
        app.run_cmdline("/new", too_deep).err().as_deref(),
        Some(MAX_COMMAND_DEPTH_ERROR)
    );
    assert!(
        app.run_cmdline("/new", makima_commands::MAX_COMMAND_DEPTH as u8)
            .is_ok(),
        "the cap itself must still run"
    );
}

/// A Lua command reached through an alias carries the hop count onward, or a
/// cycle of Lua aliases would never trip the cap. It goes out spelled as
/// registered, since only that spelling dispatches.
#[test]
fn run_cmdline_forwards_depth_to_lua_command() {
    let dir = StateDir::from_path(env::temp_dir());
    let (handle, probe) = makima_lua::test_support::probed_port();
    let (registry, _producer) = lua_registry(TestLuaCommand {
        handle: handle.clone(),
        name: Arc::from("/Sessions"),
        plugin: Arc::from("sessions"),
        max_args: Some(0),
        completion: false,
    });
    let mut app = build_app_with_full(dir.clone(), None, registry, handle, UiConfig::default());

    app.run_cmdline("/sessions", 3).unwrap();

    assert_eq!(
        probe.recv_command(SETTLE_TIMEOUT),
        Some(("/Sessions".to_string(), String::new(), 3))
    );
}

#[test]
fn slash_noncommand_is_rejected_with_notice() {
    let mut app = test_app();
    let actions = type_and_submit(&mut app, "/nonexistent");
    assert!(actions.is_empty());
    assert!(
        app.last_notice()
            .is_some_and(|text| text.contains("unknown command"))
    );
    assert!(root_submissions(&app).is_empty());
}

#[test_case("//lmao", "/lmao" ; "escaped literal strips one slash")]
#[test_case("///lmao", "//lmao" ; "triple slash strips one slash")]
fn slash_escape_sends_literal_input(text: &str, expected: &str) {
    let mut app = test_app();
    assert!(type_and_submit(&mut app, text).is_empty());
    assert_eq!(root_submissions(&app), [expected]);
}

struct OversizedTurn;

impl makima_commands::CommandBehavior for OversizedTurn {
    fn execute(
        &self,
        _: makima_commands::CommandInvocation,
    ) -> makima_commands::CommandFuture<
        Result<makima_commands::CommandOutcome, makima_commands::CommandError>,
    > {
        let content = "x".repeat(256 * 1024 + 1).as_str().into();
        let turn = makima_commands::AgentTurn {
            content,
            prompt: None,
        };
        Box::pin(async move { Ok(makima_commands::CommandOutcome::AgentTurn(turn)) })
    }
}

#[test_case(false; "child")]
#[test_case(true; "main")]
fn rejected_command_turn_notifies_error(root: bool) {
    let (mut app, _rx) = app_with_subagent_actor(TASK_ID);
    let target = selected_agent(&app);
    if root {
        app.chats[0].agent_id = Some(target.id());
    }
    drop(target);
    let producer = app
        .fixture
        .command_runtime
        .registry
        .create_producer(makima_commands::ProducerPrecedence::Plugin);
    producer
        .replace(vec![makima_commands::Registration {
            spec: makima_commands::CommandSpec {
                name: Arc::from("/oversized"),
                aliases: Arc::from([]),
                arguments: test_command_arguments(Some(0), false),
                docs: makima_commands::CommandDocs {
                    summary: Arc::from("prompts with too much text"),
                    argument_hint: None,
                },
                required_capabilities: Default::default(),
            },
            behavior: Arc::new(OversizedTurn),
            argument_completions: Vec::new(),
        }])
        .unwrap();
    app.execute_command(cmd("/oversized"));
    assert!(app.last_notice().is_some());
}

#[test]
fn mcp_command_opens_picker() {
    let mut app = test_app();
    app.execute_command(cmd("/mcp"));
    assert!(app.mcp_picker.is_open());
}

#[test]
fn mcp_toggle_dispatches_action() {
    let mut app = test_app();
    app.mcp_picker = McpPicker::new(McpReader::of(McpList {
        servers: vec![McpServer {
            name: "test-srv".into(),
            transport: "stdio".into(),
            tools: 2,
            prompts: 0,
            status: McpStatus::Running,
        }],
        config_error: None,
    }));
    app.execute_command(cmd("/mcp"));

    let actions = app.press_enter();
    assert!(matches!(
        &actions[0],
        Action::ToggleMcp(name, false) if name == "test-srv"
    ));
}

#[test_case(PlanState::None,                                       true  ; "no_plan")]
#[test_case(PlanState::Drafting(PathBuf::from("/tmp/plan.md")),     false ; "plan_drafting")]
#[test_case(PlanState::Ready(PathBuf::from("/tmp/plan.md")),       false ; "plan_ready")]
fn open_editor(plan: PlanState, expect_notice: bool) {
    let mut app = test_app();
    let root = app.chats[0].agent_id.unwrap();
    app.state.plan = plan;
    let actions = app.update(Msg::Key(kb::OPEN_EDITOR.to_key_event()));
    if expect_notice {
        assert!(actions.is_empty());
        assert_eq!(app.last_notice().unwrap(), FLASH_NO_PLAN);
        assert!(!app.plan_form.is_visible());
    } else {
        assert!(matches!(&actions[..], [Action::EditPlan(agent)] if *agent == root));
        assert!(!app.plan_form.is_visible());
    }
}

#[test]
fn alt_o_opens_editor_for_input() {
    let mut app = test_app();
    app.input_box.buffer.insert_text("hello");
    let actions = app.update(Msg::Key(kb::EDIT_INPUT.to_key_event()));
    assert!(matches!(&actions[..], [Action::EditInputInEditor]));
}

#[test_case(Phase::Ended, crate::app::LOCK_LOST_ERR; "ended")]
#[test_case(Phase::Replacing { rewinds: None }, crate::app::REPLACEMENT_IN_PROGRESS; "replacement")]
fn a_confirmed_command_waits_like_a_typed_one(phase: Phase, reason: &str) {
    const COMMAND: &str = "/help";
    let mut app = test_app();
    for character in COMMAND.chars() {
        app.update(Msg::Key(key(KeyCode::Char(character))));
    }
    settle_command_palette(&mut app);
    assert!(app.command_palette.is_active());
    app.phase = phase;
    let actions = app.update(Msg::Key(key(KeyCode::Enter)));
    assert!(actions.is_empty());
    assert_eq!(app.last_notice(), Some(reason));
    assert_eq!(app.input_box.buffer.value(), COMMAND);
}

/// A plugin's `/new` may never end. The user goes on in this session, with what they typed.
#[test_case("/new" ; "new")]
#[test_case("/clear" ; "clear")]
fn esc_twice_ends_the_wait_for_the_next_session(command: &str) {
    const MESSAGE: &str = "hello";
    let mut app = test_app();
    let worker = app.far_end();
    settle_command_palette(&mut app);
    let new = Submission {
        text: command.to_owned(),
        ..Submission::default()
    };
    for action in app.run_typed_command(new) {
        if let Action::RunCommand { text, images } = action {
            app.run_command(None, text, images);
        }
    }
    worker.asked(COMMANDS_RUN).unwrap();
    app.input_box.set_input(MESSAGE.into());
    app.update(Msg::Key(key(KeyCode::Enter)));
    let waits = crate::app::waits_for(command);
    assert_eq!(app.last_notice(), Some(waits.as_str()));
    app.update(Msg::Key(key(KeyCode::Esc)));
    let hint = format!("{}{command}", crate::app::FLASH_STAY);
    assert_eq!(app.last_notice(), Some(hint.as_str()));
    assert!(app.refusal().is_some());
    app.update(Msg::Key(key(KeyCode::Esc)));
    assert!(app.refusal().is_none());
    assert_eq!(app.input_box.buffer.value(), MESSAGE);
    app.update(Msg::Key(key(KeyCode::Enter)));
    assert!(worker.asked(SESSION_PROMPT).is_some());
}

/// The user stops the turn that runs, and the worker has `/new` still.
#[test]
fn a_stop_does_not_end_the_wait_for_the_next_session() {
    let mut app = test_app();
    let worker = app.far_end();
    settle_command_palette(&mut app);
    let new = Submission {
        text: "/new".to_owned(),
        ..Submission::default()
    };
    for action in app.run_typed_command(new) {
        if let Action::RunCommand { text, images } = action {
            app.run_command(None, text, images);
        }
    }
    let new = worker.asked(COMMANDS_RUN).unwrap();
    assert!(app.refusal().is_some());
    app.handle_cancel();
    assert!(app.refusal().is_some(), "/new still runs");
    worker.answers(new, &json!({ "type": "completed" }));
    app.hear_lines();
    assert!(app.refusal().is_none());
}
