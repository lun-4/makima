use super::*;
use test_case::test_case;

const MALFORMED_MODEL: &str = "anthropic/";
const SUBAGENT_MODEL: &str = "anthropic/claude-sonnet-4-20250514";

#[test]
fn shift_tab_toggles_mode_without_mutating_state() {
    let mut app = test_app();
    assert_eq!(app.root_mode(), Mode::Build);

    assert!(app.update(Msg::Key(key(KeyCode::Tab))).is_empty());
    assert_eq!(app.root_mode(), Mode::Build);

    let actions = app.update(Msg::Key(key(KeyCode::BackTab)));
    assert!(matches!(&actions[..], [Action::ChangeMode(id)] if id == "plan"));
    assert_eq!(app.root_mode(), Mode::Build);
}

#[test_case(ToolOutput::Plain("wrote 100 bytes to /tmp/plans/test.md".into()), Some("/tmp/plans/test.md".into()), false, true  ; "write_matching")]
#[test_case(ToolOutput::Plain("denied by a hook".into()), Some("/tmp/plans/test.md".into()), true, true ; "write_whose_output_is_denied")]
#[test_case(ToolOutput::Plain("no space left".into()), None, true, false ; "failed_write")]
#[test_case(ToolOutput::Diff { path: "/tmp/plans/test.md".into(), before: String::new(), after: String::new(), summary: String::new() }, None, false, true  ; "edit_matching")]
#[test_case(ToolOutput::Plain("wrote 100 bytes to /tmp/other.rs".into()), Some("/tmp/other.rs".into()), false, false ; "write_non_matching")]
fn tool_done_transitions_plan_to_ready(
    output: ToolOutput,
    written_path: Option<String>,
    is_error: bool,
    expect_ready: bool,
) {
    let mut app = test_app();
    set_root_mode(&mut app, Mode::Plan);
    app.state.plan = PlanState::Drafting(PathBuf::from("/tmp/plans/test.md"));
    app.status = Status::Streaming;
    app.run_id = 1;

    app.update(agent_msg(AgentEvent::ToolDone(Box::new(ToolDoneEvent {
        call: "t1".into(),
        tool: "write".into(),
        output,
        is_error,
        annotation: None,
        written_path,
        run: None,
        cut_short: false,
        answers: Default::default(),
    }))));

    assert_eq!(app.state.plan.is_ready(), expect_ready);
}

#[test]
fn reset_session_request_does_not_author_yolo_metadata() {
    let mut app = test_app();
    app.permissions.set_yolo(true);

    let actions = app.reset_session();
    let Action::ReplaceSession(request) = &actions[0] else {
        panic!("expected replacement request");
    };

    assert!(request.session.meta.yolo.is_none());
    assert!(app.permissions.is_yolo());
}

#[test]
fn reset_session_clears_plan() {
    let mut app = test_app();
    app.chats[0].context_size = 1000;
    set_root_mode(&mut app, Mode::Build);
    app.state.plan = PlanState::Ready(PathBuf::from("plan.md"));
    app.queue_and_notify(queued_msg("q"));
    app.queue.set_focus_at(0);
    app.help_modal.toggle();
    let (_tx, rx) = flume::bounded::<crate::components::btw_modal::BtwEvent>(1);
    app.btw_modal.open("q", rx);
    let old_id = app.session_projection().id;
    let old_target = app.command_target.id();
    let actions = app.reset_session();
    let Action::ReplaceSession(request) = &actions[0] else {
        panic!("expected replacement request");
    };
    assert_ne!(request.session.id, old_id);
    assert!(request.session.messages().is_empty());
    assert_eq!(request.session.meta.context_size, 0);
    assert_eq!(app.session_projection().id, old_id);
    assert_eq!(app.command_target.id(), old_target);
    assert_eq!(app.chats[0].context_size, 1000);
    assert!(!app.queue.is_empty());
    assert!(app.help_modal.is_open());
    assert!(app.btw_modal.is_open());
}

#[test]
fn reset_session_assigns_new_plan_path_in_plan_mode() {
    let mut app = test_app();
    set_root_mode(&mut app, Mode::Plan);
    app.state.plan = PlanState::Drafting(PathBuf::from("old-plan.md"));
    let actions = app.reset_session();
    let Action::ReplaceSession(request) = &actions[0] else {
        panic!("expected replacement request");
    };
    assert_eq!(app.state.plan.path(), Some(Path::new("old-plan.md")));
    assert_eq!(request.session.meta.mode, Some(StoredMode::Build));
    assert!(request.session.state().is_empty());
    assert!(
        makima_agent::plan_state::plan_entries(&request.session.latest_state().unwrap())
            .unwrap()
            .is_empty()
    );
}

#[test]
fn reset_session_clears_drafting_plan_in_build_mode() {
    let mut app = test_app();
    set_root_mode(&mut app, Mode::Build);
    app.state.plan = PlanState::Drafting(PathBuf::from("leftover.md"));
    let actions = app.reset_session();
    let Action::ReplaceSession(request) = &actions[0] else {
        panic!("expected replacement request");
    };
    assert_eq!(
        app.state.plan,
        PlanState::Drafting(PathBuf::from("leftover.md"))
    );
    assert_eq!(request.session.meta.mode, Some(StoredMode::Build));
    assert!(
        makima_agent::plan_state::plan_entries(&request.session.latest_state().unwrap())
            .unwrap()
            .is_empty()
    );
}

#[test]
fn load_session_clears_plan() {
    let (_tmp, _dir, _writer, mut app) = tempdir_app();
    app.edit_session_fixture(|session| session.push_message(Message::user("test".into())));
    app.session_fixture().save(&app.storage).unwrap();
    let id = app.session_projection().id;
    set_root_mode(&mut app, Mode::Build);
    app.state.plan = PlanState::Ready(PathBuf::from("old-plan.md"));
    let actions = app.load_loaded_session(AppSession::load(id, &app.storage).unwrap());
    let Action::ReplaceSession(request) = &actions[0] else {
        panic!("expected replacement request");
    };
    assert_eq!(
        app.state.plan,
        PlanState::Ready(PathBuf::from("old-plan.md"))
    );
    assert_eq!(app.root_config().mode, AgentMode::Build);
    assert_eq!(request.session.meta.mode, None);
    assert!(
        makima_agent::plan_state::plan_entries(&request.session.latest_state().unwrap())
            .unwrap()
            .is_empty()
    );
}

#[test_case(false, false; "normal_current_choice")]
#[test_case(false, true; "normal_to_yolo")]
#[test_case(true, true; "yolo_current_choice")]
#[test_case(true, false; "yolo_to_normal")]
fn permission_menu_sets_explicit_value(current: bool, enabled: bool) {
    let mut app = test_app();
    app.permissions.set_yolo(current);
    assert_eq!(session_view(&app).yolo, current);
    assert!(app.run_builtin(BuiltinAction::PermissionMenu).is_empty());
    assert_eq!(app.permissions.is_yolo(), current);
    assert!(app.menu.is_open());
    assert!(click_target(&mut app, ClickTarget::MenuRow(u16::from(enabled))).is_empty());
    assert_eq!(app.permissions.is_yolo(), enabled);
    assert_eq!(session_view(&app).yolo, enabled);
    assert!(!app.menu.is_open());
}

#[test]
fn menu_mode_row_emits_change_mode() {
    let mut app = test_app();
    app.run_builtin(BuiltinAction::ModeMenu);
    render_app(&mut app, 100, 40);
    let actions = click_target(&mut app, ClickTarget::MenuRow(1));
    assert!(matches!(actions.as_slice(), [Action::ChangeMode(_)]));
}

#[test]
fn model_footer_enter_does_not_answer_active_permission_confirmation() {
    let (mut app, models) = app_with_model_slot();
    models.store(Some(Arc::new(vec![
        model_id(MODEL_SPEC_GLM4),
        model_id(MODEL_SPEC_GPT9),
    ])));
    app.run_builtin(BuiltinAction::ModelPicker);
    let answer = register_root_answer(&mut app);
    app.permission_prompt.open_request(
        answer.key(),
        makima_config::ToolKey::native(PERM_TOOL),
        vec![PERM_SCOPE.into()],
        false,
    );
    app.active_input = Some(InputKind::Permission);
    assert!(app.update(Msg::Key(key(KeyCode::Char('a')))).is_empty());
    render_app(&mut app, TEST_AREA.width, TEST_AREA.height);
    let target = ClickTarget::KeyHint(key(KeyCode::Enter));
    let (x, y) = hit_center(&app, target);
    let pos = ratatui::layout::Position::new(x, y);
    assert_eq!(app.hits.target_at(pos), Some(target));
    assert_eq!(
        app.hits.surface_at(pos),
        Some(Surface::Picker(PickerId::Model))
    );
    assert!(
        app.update(mouse_event(MouseEventKind::Down(MouseButton::Left), x, y))
            .is_empty()
    );
    render_app(&mut app, TEST_AREA.width, TEST_AREA.height);
    let actions = app.update(mouse_event(MouseEventKind::Up(MouseButton::Left), x, y));
    render_app(&mut app, TEST_AREA.width, TEST_AREA.height);
    assert!(matches!(
        actions.as_slice(),
        [Action::SelectModel { .. } | Action::SelectPinnedModel { .. }]
    ));
    assert!(!app.model_picker.is_open());
    assert!(app.permission_active());
    assert!(app.permission_prompt.is_open());
    assert!(answer.is_empty());
    assert!(matches!(
        app.permission_prompt.handle_key(key(KeyCode::Enter)),
        Some(PermissionAnswer::AllowAlwaysLocal)
    ));
}

/// Providers publish their model list into a shared slot that wakes nothing,
/// so an open picker keeps showing the stale list until the user happens to
/// press a key.
#[test]
fn model_list_arriving_in_the_background_owes_a_frame() {
    let (mut app, models) = app_with_model_slot();
    app.execute_command(cmd("/model"), 0);
    assert!(app.model_picker.is_open());

    assert_owes_one_frame(&mut app, || {
        models.store(Some(Arc::new(vec![model_id(LATE_MODEL_SPEC)])));
    });
}

#[test]
fn model_arg_spec_emits_change_model() {
    let (mut app, models) = app_with_model_slot();
    models.store(Some(Arc::new(vec![model_id(LATE_MODEL_SPEC)])));

    let actions = app.execute_command(
        ParsedCommand {
            name: "/model".into(),
            args: LATE_MODEL_SPEC.into(),
        },
        0,
    );
    assert!(
        matches!(&actions[..], [Action::ChangeModel(model)] if *model == model_id(LATE_MODEL_SPEC))
    );
    assert!(!app.model_picker.is_open());

    // A spec not in the discovered list still emits ChangeModel.
    let actions = app.execute_command(
        ParsedCommand {
            name: "/model".into(),
            args: MODEL_SPEC_GPT9.into(),
        },
        0,
    );
    assert!(
        matches!(&actions[..], [Action::ChangeModel(model)] if *model == model_id(MODEL_SPEC_GPT9))
    );
    assert!(!app.model_picker.is_open());
}

#[test]
fn malformed_model_arg_notifies_invalid_model() {
    let (mut app, _models) = app_with_model_slot();
    let before = app.root_config().model.id.clone();

    let actions = app.execute_command(
        ParsedCommand {
            name: "/model".into(),
            args: MALFORMED_MODEL.into(),
        },
        0,
    );
    assert!(actions.is_empty());
    assert_eq!(app.root_config().model.id, before);
    assert_eq!(
        app.last_notice().unwrap(),
        format!(
            "invalid typed arguments for /model: argument 0 (model) expected model at bytes 0..{}: {}",
            MALFORMED_MODEL.len(),
            ModelId::parse(MALFORMED_MODEL).unwrap_err()
        )
    );
}

/// `/model` with no argument still opens the picker and refreshes the list.
#[test]
fn model_no_arg_opens_picker_and_refreshes() {
    let (mut app, _models) = app_with_model_slot();
    let actions = app.execute_command(cmd("/model"), 0);
    assert!(app.model_picker.is_open());
    assert!(matches!(&actions[..], [Action::RefreshModels]));
}

#[test]
fn resolve_or_create_chat_sets_model_id_and_annotation() {
    let mut app = streaming_app();
    app.update(agent_msg(AgentEvent::ToolStart(Box::new(ToolStartEvent {
        call: TASK_ID.into(),
        tool: TASK_SPAWN_TOOL_NAME.into(),
        summary: "research".into(),
        annotation: None,
        input: None,
        raw_input: None,
        output: None,
        render_header: None,
        children: None,
    }))));

    app.update(subagent_msg_with_model(
        AgentEvent::TextDelta { text: "hi".into() },
        TASK_ID,
        "research",
        model_id(SUBAGENT_MODEL),
    ));

    assert_eq!(app.chats.len(), 2);
    assert_eq!(app.chats[1].model_id, Some(model_id(SUBAGENT_MODEL)));
}

#[test]
fn draft_and_committed_mode_count_as_content() {
    let mut app = test_app();
    assert!(!app.has_content());
    app.update(Msg::Key(key(KeyCode::Char('x'))));
    app.persist_input();
    app.refresh_session_projection();
    assert!(app.has_content());
    app.update(Msg::Key(key(KeyCode::Backspace)));
    app.persist_input();
    app.refresh_session_projection();
    assert!(!app.has_content());

    set_root_mode(&mut app, Mode::from_id("plan"));
    let root = app
        .command_runtime
        .target_agent(&app.command_target)
        .unwrap();
    let snapshot = root.manager().journal().snapshot();
    app.edit_session_fixture(|session| {
        session.replace_state(snapshot.state.to_vec());
        session.replace_agent_revisions(snapshot.agent_revisions.to_vec());
    });
    assert!(app.state.plan.path().is_some());
    assert!(app.has_content());
}

#[test]
fn loaded_session_restores_yolo() {
    let mut app = test_app();
    app.permissions.set_yolo(false);
    let mut session = AppSession::new(test_model().id, "/tmp/test");
    session.meta.yolo = Some(true);

    let model = app.root_config().model.clone();
    app.apply_loaded_session(session, &model);

    assert!(app.permissions.is_yolo());
}

#[test]
fn yolo_toggle() {
    let mut app = test_app();
    assert!(!app.permissions.is_yolo());
    app.execute_command(cmd("/yolo"), 0);
    assert!(app.permissions.is_yolo());
    let flash = app.last_notice().unwrap();
    assert!(flash.contains("enabled"), "flash={flash:?}");
    app.execute_command(cmd("/yolo"), 0);
    assert!(!app.permissions.is_yolo());
    let flash = app.last_notice().unwrap();
    assert!(flash.contains("disabled"), "flash={flash:?}");
}

#[test]
fn focused_plan_state_is_isolated() {
    let mut app = test_app();
    set_root_mode(&mut app, Mode::Plan);
    ready_root_plan(&mut app, "root-plan.md");
    let (target, _) = spawn_input_child_with_mode(
        &mut app,
        TASK_ID,
        "planner",
        AgentMode::Plan("child-plan.md".into()),
    );
    app.active_chat = 1;
    bind_actor_target(&app, target.clone());
    app.sync_focused_queue();
    assert!(!app.plan_form.is_visible());
    assert_eq!(
        app.focused_plan_path(),
        Some(PathBuf::from("child-plan.md"))
    );
    makima_agent::plan_state::set_written(&target, Path::new("child-plan.md"), true).unwrap();
    app.plan_form.on_plan_ready();
    app.plan_approval_pending = true;
    app.update(Msg::Paste("not a draft".into()));
    assert!(app.input_box.buffer.value().is_empty());
    app.active_chat = 0;
    app.sync_focused_queue();
    assert!(app.plan_form.is_visible());
    assert!(!app.plan_approval_pending);
    assert_eq!(app.focused_plan_path(), Some(PathBuf::from("root-plan.md")));
    app.active_chat = 1;
    app.sync_focused_queue();
    assert!(app.plan_form.is_visible());
    assert!(app.plan_approval_pending);
    app.plan_approval_pending = false;
    let child_id = app.selected_agent_id().unwrap();
    let actions = app.implement_plan(false);
    assert!(matches!(actions.as_slice(), [Action::ApprovePlan {
        clear_context: false,
        selection,
        model_picked: false,
        parallel: _,
        path,
    }] if selection.is_empty() && path == Path::new("child-plan.md")));
    assert_eq!(
        app.command_runtime
            .target_agent(&app.command_target)
            .unwrap()
            .id(),
        child_id
    );
    assert!(app.plan_approval_pending);
    assert_eq!(app.state.plan.path(), Some(Path::new("root-plan.md")));
    app.active_chat = 0;
    app.sync_focused_queue();
    assert!(app.plan_form.is_visible());
    assert!(!app.plan_approval_pending);
    app.active_chat = 1;
    app.sync_focused_queue();
    assert!(app.plan_approval_pending);
    assert_eq!(app.focused_mode(), Mode::Plan);
    assert_eq!(app.focused_model(), app.focused_config().unwrap().model.id);
}
