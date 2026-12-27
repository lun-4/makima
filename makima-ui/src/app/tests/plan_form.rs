use super::*;
use crate::BUNDLE;
use crate::app::session::DRAFT_SAVE_PAUSE;
use crate::components::SessionReplacementKind;
use makima_agent::journal::Draft;
use makima_agent::plan_state;
use makima_lua::{InputPrefix, PlanContent};
use test_case::test_case;

/// Long enough that a second Esc always lands in the double-Esc window.
const LONG_FLASH_MS: u64 = 3_600_000;
const EDITED_STORED_PROMPT: &str = "a prompt from an earlier run!";
const APPROVED_PLAN: &str = "# Plan";
const REFINED_PLAN: &str = "# Refined plan";

#[test_case(Mode::Plan,  true  ; "plan_mode_tooldone_opens_form")]
#[test_case(Mode::Build, false ; "build_mode_tooldone_no_form")]
fn tool_done_write_opens_plan_form(mode: Mode, expect_form: bool) {
    let mut app = streaming_app();
    set_root_mode(&mut app, mode);
    app.state.plan = PlanState::Drafting(PathBuf::from("/tmp/plans/test.md"));
    app.update(agent_msg(AgentEvent::ToolDone(Box::new(ToolDoneEvent {
        call: "t1".into(),
        tool: "write".into(),
        output: ToolOutput::Plain("wrote 42 bytes to /tmp/plans/test.md".into()),
        is_error: false,
        annotation: None,
        written_path: Some("/tmp/plans/test.md".into()),
        run: None,
        cut_short: false,
        answers: Default::default(),
    }))));
    assert_eq!(app.plan_form.is_visible(), expect_form);
    if expect_form {
        assert!(app.state.plan.is_ready());
    }
}

#[test]
fn done_event_does_not_open_plan_form() {
    let mut app = streaming_app();
    set_root_mode(&mut app, Mode::Plan);
    app.state.plan = PlanState::Ready(PathBuf::from("test-plan.md"));
    app.update(done_event());
    assert!(!app.plan_form.is_visible());
}

#[test]
fn re_edit_keeps_plan_form_visible() {
    let mut app = plan_app();
    assert!(app.state.plan.is_ready());
    assert!(app.plan_form.is_visible());

    // Agent edits the plan again (second write to same path) — idempotent, stays Ready
    app.update(agent_msg(AgentEvent::ToolDone(Box::new(ToolDoneEvent {
        call: "t2".into(),
        tool: "write".into(),
        output: ToolOutput::Plain("wrote 50 bytes to test-plan.md".into()),
        is_error: false,
        annotation: None,
        written_path: Some("test-plan.md".into()),
        run: None,
        cut_short: false,
        answers: Default::default(),
    }))));
    assert!(matches!(app.state.plan, PlanState::Ready(_)));
    assert!(app.plan_form.is_visible());
}

#[test]
fn plan_submit_builtin_shows_form_marks_ready_pushes_message() {
    let dir = TempDir::new().unwrap();
    let plan_path = dir.path().join("plan.md");
    const PLAN_BODY: &str = "# My Plan\n\n- Step 1";

    std::fs::write(&plan_path, PLAN_BODY).unwrap();
    let mut app = test_app();
    set_root_mode(&mut app, Mode::Plan);
    let root = selected_agent(&app);
    commit_target_plan_path(&mut app, &root, plan_path.to_str().unwrap(), true);
    app.state.plan = PlanState::Drafting(plan_path);

    submit_plan_file(&mut app);
    app.sync_focused_plan_form();
    assert!(app.plan_form.is_visible());
    assert!(app.state.plan.is_ready());
    assert_eq!(app.main_chat().last_message_text(), PLAN_BODY);
    assert!(
        !app.session_projection()
            .root_history()
            .unwrap()
            .messages
            .iter()
            .any(|m| m.content.iter().any(|c| matches!(
                c,
                ContentBlock::Text { text } if text.contains(PLAN_BODY)
            ))),
        "plan body must not enter the model session context (display-only)"
    );
}

#[test_case(|_, _| {}, true ; "while_the_form_is_open")]
#[test_case(|app, _| { app.update(Msg::Key(key(KeyCode::Esc))); }, false ; "after_esc")]
#[test_case(|app, _| { app.update(Msg::Key(kb::PLAN_TOGGLE.to_key_event())); }, false ; "after_the_toggle_key")]
#[test_case(|app, path| {
    app.update(Msg::Key(key(KeyCode::Enter)));
    std::fs::write(path, REFINED_PLAN).unwrap();
}, false ; "after_refine")]
#[test_case(|app, _| app.transition_plan(PlanTrigger::InteractivePrompt), false ; "after_a_question")]
fn a_repeated_plan_submit_leaves_the_form_open(between: fn(&mut App, &Path), open_between: bool) {
    let dir = TempDir::new().unwrap();
    let plan_path = dir.path().join("plan.md");
    std::fs::write(&plan_path, "# Plan").unwrap();
    let mut app = test_app();
    set_root_mode(&mut app, Mode::Plan);
    ready_root_plan(&mut app, plan_path.to_str().unwrap());

    between(&mut app, &plan_path);
    app.sync_focused_plan_form();
    assert_eq!(app.plan_form.is_visible(), open_between);

    app.last_input = None;
    submit_plan_file(&mut app);
    app.sync_focused_plan_form();
    assert!(app.plan_form.is_visible());
}

#[test_case(APPROVED_PLAN, Some(APPROVED_PLAN) ; "of_the_approved_plan")]
#[test_case(REFINED_PLAN, None ; "of_a_plan_changed_since")]
fn a_repeated_plan_submit_keeps_only_a_current_approval(submitted: &str, kept: Option<&str>) {
    let dir = TempDir::new().unwrap();
    let plan_path = dir.path().join("plan.md");
    std::fs::write(&plan_path, submitted).unwrap();
    let mut app = test_app();
    set_root_mode(&mut app, Mode::Plan);
    ready_root_plan(&mut app, plan_path.to_str().unwrap());
    let root = selected_agent(&app);
    let approval =
        plan_state::approval_edit(&root, &plan_path, APPROVED_PLAN.into(), Default::default());
    root.manager()
        .journal()
        .commit(JournalCommit {
            state_edits: vec![approval.unwrap()],
            ..Default::default()
        })
        .unwrap();

    submit_plan_file(&mut app);
    let access = root.state_access();
    let plans = plan_state::slot(&access).unwrap().get(&access).unwrap();
    let approved = plans.value.unwrap()[&root.id()].approved.clone();
    assert_eq!(approved.map(|plan| plan.content).as_deref(), kept);
}

#[test]
fn a_repeated_plan_submit_waits_until_the_user_stops_typing() {
    const TYPED: [&str; 2] = ["drop ", "step two"];
    let type_text = |app: &mut App, text: &str| {
        for char in text.chars() {
            app.update(Msg::Key(key(KeyCode::Char(char))));
        }
    };
    let dir = TempDir::new().unwrap();
    let plan_path = dir.path().join("plan.md");
    std::fs::write(&plan_path, "# Plan").unwrap();
    let mut app = test_app();
    set_root_mode(&mut app, Mode::Plan);
    ready_root_plan(&mut app, plan_path.to_str().unwrap());
    app.update(Msg::Key(key(KeyCode::Esc)));

    type_text(&mut app, TYPED[0]);
    submit_plan_file(&mut app);
    submit_plan_file(&mut app);
    app.sync_focused_plan_form();
    type_text(&mut app, TYPED[1]);
    let _ = app.tick();
    assert!(!app.plan_form.is_visible());
    assert!(!app.plan_form.parallel());
    assert_eq!(app.input_box.buffer.value(), TYPED.concat());
    assert!(app.cadence().frame().is_some(), "wakes up to open the form");

    app.last_input = Some(Instant::now() - IDLE_AGE);
    assert_eq!(app.tick(), Dirty::YES);
    assert!(app.plan_form.is_visible());
}

#[test]
fn a_plan_submit_of_a_subagent_behind_another_chat_opens_its_form() {
    let dir = TempDir::new().unwrap();
    let plan_path = dir.path().join("plan.md");
    std::fs::write(&plan_path, "# Plan").unwrap();
    let mut app = test_app();
    let (child, _input) =
        spawn_input_child_with_mode(&mut app, TASK_ID, SUBAGENT_NAME, AgentMode::Plan(plan_path));

    let submission = app.submit_plan(Some(child.id()));
    submit_to_worker(&mut app, submission);
    app.sync_focused_plan_form();
    assert!(!app.plan_form.is_visible());

    focus_chat(&mut app, 1, &child);
    app.sync_focused_plan_form();
    assert!(app.plan_form.is_visible());
}

/// The worker saves an edit, so the file may still be the one before it.
#[test]
fn a_plan_is_not_submitted_before_its_edit_is_saved() {
    const PLAN_BODY: &str = "# Edited";
    let dir = TempDir::new().unwrap();
    let plan_path = dir.path().join("plan.md");
    let mut app = test_app();
    set_root_mode(&mut app, Mode::Plan);
    app.state.plan = PlanState::Drafting(plan_path);
    let (edit, ended) = flume::bounded(0);
    app.plan_edit = Some(ended);

    assert!(app.run_builtin(BuiltinAction::PlanSubmit).is_empty());
    assert!(!app.state.plan.is_ready());
    assert_eq!(app.last_notice().unwrap(), PLAN_EDIT_RUNS);

    drop(edit);
    submit_plan(&mut app, Ok(PLAN_BODY));
    assert!(app.state.plan.is_ready());
    assert_eq!(app.main_chat().last_message_text(), PLAN_BODY);
}

fn submit_plan_file(app: &mut App) {
    let submission = app.run_builtin(BuiltinAction::PlanSubmit);
    submit_to_worker(app, submission);
}

fn submit_to_worker(app: &mut App, submission: Vec<Action>) {
    let [Action::SubmitPlan(agent)] = submission[..] else {
        panic!("the plan was not submitted");
    };
    let session = app.queue.session().unwrap();
    let read = smol::block_on(session.carry(session.calls().read_plan(agent, true)));
    app.show_submitted_plan(agent, read);
}

/// Submits the root's plan, which the worker reads as {read}.
fn submit_plan(app: &mut App, read: Result<&str, &str>) {
    let root = app.chats[0].agent_id.unwrap();
    let actions = app.run_builtin(BuiltinAction::PlanSubmit);
    assert!(matches!(&actions[..], [Action::SubmitPlan(agent)] if *agent == root));
    let path = app.state.plan.path().unwrap().display().to_string();
    let read = read.map_err(str::to_owned).map(|content| PlanContent {
        path,
        content: content.to_owned(),
    });
    app.show_submitted_plan(root, read);
}

#[test_case(Ok(""); "empty")]
#[test_case(Err("unreadable"); "unreadable")]
fn plan_submit_builtin_empty_file_does_not_show_form(read: Result<&str, &str>) {
    let dir = TempDir::new().unwrap();
    let plan_path = dir.path().join("plan.md");

    let mut app = test_app();
    set_root_mode(&mut app, Mode::Plan);
    app.state.plan = PlanState::Drafting(plan_path);

    submit_plan(&mut app, read);
    assert!(!app.plan_form.is_visible());
    assert!(!app.state.plan.is_ready());
    assert!(app.last_notice().is_some());
}

#[test_case(None, true, &[], &[], false; "inherited_registered")]
#[test_case(None, false, &[], &[], true; "inherited_absent")]
#[test_case(None, true, &["write"], &[], true; "inherited_allowlist_excluded")]
#[test_case(None, true, &[], &[PLAN_SUBMIT_TOOL], true; "inherited_disabled")]
#[test_case(Some(vec![PLAN_SUBMIT_TOOL]), true, &[], &[], false; "explicit_registered")]
#[test_case(Some(vec![PLAN_SUBMIT_TOOL]), false, &[], &[], true; "explicit_absent")]
#[test_case(Some(vec![PLAN_SUBMIT_TOOL]), true, &[], &[PLAN_SUBMIT_TOOL], true; "explicit_disabled")]
#[test_case(Some(vec!["write"]), true, &[], &[], true; "explicit_excluded")]
#[test_case(Some(vec![]), true, &[], &[], true; "explicit_empty")]
fn plan_submit_availability_gates_auto_open(
    tools: Option<Vec<&str>>,
    registered: bool,
    allowed_tools: &[&str],
    disabled_tools: &[&str],
    expect_form: bool,
) {
    let host = makima_lua::PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
    if registered {
        host.load_source(
            "plan_submit_tool",
            include_str!("../../../../plugins/plan_submit_tool/init.lua"),
        )
        .unwrap();
    }
    host.mode_registry()
        .define(ModeDefSpec {
            name: "plan".into(),
            tools: tools.map(|tools| tools.into_iter().map(String::from).collect()),
            ..Default::default()
        })
        .unwrap();

    let mut app = streaming_app();
    app.tool_filter = ToolFilter::configured(&AgentConfig {
        allowed_tools: allowed_tools.iter().map(|name| (*name).into()).collect(),
        disabled_tools: disabled_tools.iter().map(|name| (*name).into()).collect(),
        ..Default::default()
    });
    app.lua_event_handle = host.event_handle().into();
    app.state.plan = PlanState::Drafting(PathBuf::from("/tmp/plans/test.md"));
    set_root_mode(&mut app, Mode::Plan);

    app.update(agent_msg(AgentEvent::ToolDone(Box::new(ToolDoneEvent {
        call: "t1".into(),
        tool: "write".into(),
        output: ToolOutput::Plain("wrote 42 bytes to /tmp/plans/test.md".into()),
        is_error: false,
        annotation: None,
        written_path: Some("/tmp/plans/test.md".into()),
        run: None,
        cut_short: false,
        answers: Default::default(),
    }))));
    assert_eq!(app.plan_form.is_visible(), expect_form);
    assert_eq!(app.state.plan.is_ready(), expect_form);
}

#[test_case(1, true ; "clear_and_implement")]
#[test_case(2, false ; "implement_keeps_context")]
fn plan_form_menu_options(downs: usize, has_new_session: bool) {
    let mut app = plan_app();
    assert!(app.plan_form.is_visible());

    for _ in 0..downs {
        app.update(Msg::Key(key(KeyCode::Down)));
    }
    let actions = app.press_enter();
    assert!(app.plan_form.is_visible());
    assert_eq!(app.root_mode(), Mode::Plan);
    assert!(app.state.plan.is_ready());
    assert!(app.plan_approval_pending);
    assert!(matches!(actions.as_slice(), [Action::ApprovePlan {
        clear_context, selection, model_picked: false, parallel: false, path,
    }] if *clear_context == has_new_session && selection.is_empty() && path == Path::new("test-plan.md")));
}

#[test]
fn plan_form_implement_toggled_parallel() {
    let mut app = plan_app();
    app.update(Msg::Key(key(KeyCode::Char(' '))));
    app.update(Msg::Key(key(KeyCode::Down)));
    app.update(Msg::Key(key(KeyCode::Down)));
    let actions = app.press_enter();
    assert!(matches!(
        actions.as_slice(),
        [Action::ApprovePlan {
            clear_context: false,
            parallel: true,
            ..
        }]
    ));
}

#[test_case(false, false, "high", ThinkingConfig::Effort(Effort::High), true ; "root_session_enabled")]
#[test_case(false, true, "high", ThinkingConfig::Effort(Effort::High), true ; "root_plan_enabled")]
#[test_case(true, false, "off", ThinkingConfig::Off, false ; "child_session_disabled")]
#[test_case(true, true, "off", ThinkingConfig::Off, false ; "child_plan_disabled")]
fn shared_model_picker_applies_or_stages_same_selection(
    child: bool,
    plan: bool,
    value: &str,
    thinking: ThinkingConfig,
    fast: bool,
) {
    let (_tmp, mut app, target) = model_options_app(child, plan);
    let config = target.effective_config().unwrap().unwrap();
    let original = config.model_selection();
    let root = app.root_config().model_selection();
    let persisted = model_persistence(&app);
    assert!(matches!(
        app.update(Msg::Key(kb::MODEL_PICKER.to_key_event()))
            .as_slice(),
        [Action::RefreshModels]
    ));
    edit_picker_options(&mut app, value, fast);
    let actions = app.press_enter();
    let selection = model_selection(None, Some(thinking), Some(fast));
    if plan {
        assert!(actions.is_empty());
        let staged = model_selection(None, Some(thinking), Some(fast));
        assert_eq!(app.plan_form.implementation_selection(), &staged);
        assert!(matches!(
            app.implement_plan(false).as_slice(),
            [Action::ApprovePlan { selection, .. }] if selection == &staged
        ));
    } else {
        assert!(matches!(
            actions.as_slice(),
            [Action::SelectPinnedModel { target: selected_target, selection: selected }]
                if *selected_target == target.incarnation().unwrap() && selected == &selection
        ));
        assert!(app.plan_form.implementation_selection().is_empty());
    }
    assert!(!app.model_picker.is_open());
    assert!(app.model_picker_purpose == ModelPickerPurpose::Session);
    assert_eq!(
        target
            .effective_config()
            .unwrap()
            .unwrap()
            .model_selection(),
        original
    );
    assert_eq!(app.root_config().model_selection(), root);
    assert_eq!(model_persistence(&app), persisted);
}

#[test_case(false, key(KeyCode::Esc) ; "session_escape")]
#[test_case(false, kb::QUIT.to_key_event() ; "session_ctrl_c")]
#[test_case(true, key(KeyCode::Esc) ; "plan_escape")]
#[test_case(true, kb::QUIT.to_key_event() ; "plan_ctrl_c")]
fn shared_model_picker_cancel_preserves_actor_and_storage(plan: bool, cancel: KeyEvent) {
    let (_tmp, mut app, target) = model_options_app(false, plan);
    let original = target
        .effective_config()
        .unwrap()
        .unwrap()
        .model_selection();
    let persisted = model_persistence(&app);
    app.update(Msg::Key(kb::MODEL_PICKER.to_key_event()));
    edit_picker_options(&mut app, "adaptive", true);
    assert!(app.update(Msg::Key(cancel)).is_empty());
    assert_eq!(
        target
            .effective_config()
            .unwrap()
            .unwrap()
            .model_selection(),
        original
    );
    assert_eq!(model_persistence(&app), persisted);
    assert!(app.plan_form.implementation_selection().is_empty());
    assert!(!app.model_picker.is_open());
    app.update(Msg::Key(kb::MODEL_PICKER.to_key_event()));
    let actions = app.press_enter();
    if plan {
        assert!(actions.is_empty());
        assert!(app.plan_form.implementation_selection().is_empty());
    } else {
        assert!(matches!(
            actions.as_slice(),
            [Action::SelectPinnedModel { selection, .. }]
                if selection.is_empty()
        ));
    }
}

#[test_case(false, key(KeyCode::Esc) ; "options_escape")]
#[test_case(false, kb::QUIT.to_key_event() ; "options_ctrl_c")]
#[test_case(true, key(KeyCode::Esc) ; "undiscovered_escape")]
#[test_case(true, kb::QUIT.to_key_event() ; "undiscovered_ctrl_c")]
fn plan_picker_cancel_retains_staged_options(undiscovered: bool, cancel: KeyEvent) {
    let (_tmp, mut app, target) = model_options_app(false, true);
    let staged = model_selection(
        undiscovered.then_some(PLAN_OPTIONS_LONG_MODEL),
        Some(ThinkingConfig::Off),
        Some(false),
    );
    let config = target.effective_config().unwrap().unwrap();
    let original = config.model_selection();
    app.stage_plan_selection(staged.clone());
    let persisted = model_persistence(&app);
    app.update(Msg::Key(kb::MODEL_PICKER.to_key_event()));
    app.update(Msg::Key(key(KeyCode::Tab)));
    app.update(Msg::Key(KeyEvent::new(
        KeyCode::Char('a'),
        KeyModifiers::CONTROL,
    )));
    app.update(Msg::Paste("adaptive".into()));
    app.update(Msg::Key(key(KeyCode::Tab)));
    app.update(Msg::Key(key(KeyCode::Right)));
    assert!(app.update(Msg::Key(cancel)).is_empty());
    assert_eq!(app.plan_form.implementation_selection(), &staged);
    assert_eq!(
        target
            .effective_config()
            .unwrap()
            .unwrap()
            .model_selection(),
        original
    );
    assert_eq!(model_persistence(&app), persisted);
    app.update(Msg::Key(kb::MODEL_PICKER.to_key_event()));
    assert_eq!(
        app.model_picker.highlighted_model(),
        Some(&staged.model_id().unwrap_or_else(|| original.model.clone()))
    );
    assert!(app.press_enter().is_empty());
    assert_eq!(app.plan_form.implementation_selection(), &staged);
}

#[test]
fn plan_picker_target_change_discards_draft() {
    let (_tmp, mut app, root) = model_options_app(false, true);
    let StagedForms {
        child,
        root_stage,
        child_stage,
        ..
    } = stage_root_and_child_forms(&mut app);
    focus_chat(&mut app, 0, &root);
    app.update(Msg::Key(kb::MODEL_PICKER.to_key_event()));
    edit_picker_options(&mut app, "high", true);
    focus_chat(&mut app, 1, &child);
    assert!(!app.model_picker.is_open());
    assert_eq!(app.plan_form.implementation_selection(), &child_stage);
    focus_chat(&mut app, 0, &root);
    assert_eq!(app.plan_form.implementation_selection(), &root_stage);
    app.update(Msg::Key(kb::MODEL_PICKER.to_key_event()));
    assert!(app.press_enter().is_empty());
    assert_eq!(app.plan_form.implementation_selection(), &root_stage);
}

#[test]
fn child_plan_stage_survives_focus_before_command_target_rebind() {
    let (_tmp, mut app, root) = model_options_app(false, true);
    let StagedForms {
        child,
        root_stage,
        child_stage,
        ..
    } = stage_root_and_child_forms(&mut app);
    app.plan_approval_pending = true;
    focus_chat(&mut app, 0, &root);
    assert_eq!(app.plan_form.implementation_selection(), &root_stage);
    app.active_chat = 1;
    app.sync_focused_queue();
    assert!(app.focused_config().is_some());
    assert_eq!(app.plan_form.implementation_selection(), &child_stage);
    assert!(app.plan_form.is_visible());
    assert!(app.plan_form.parallel());
    assert!(app.plan_approval_pending);
    bind_actor_target(&app, child.clone());
    app.sync_child_plan_paths();
    app.sync_focused_queue();
    assert_eq!(app.plan_form.implementation_selection(), &child_stage);
    assert!(app.plan_form.parallel());
    assert!(app.plan_approval_pending);
}

#[test]
fn staged_plan_forms_restore_from_canonical_agent_map() {
    let (_tmp, mut app, root) = model_options_app(false, true);
    let staged = stage_root_and_child_forms(&mut app);
    let access = root.state_access();
    let plans = makima_agent::plan_state::slot(&access)
        .unwrap()
        .get(&access)
        .unwrap()
        .value
        .unwrap();
    assert_eq!(
        plans[&root.id()].staged_model,
        Some(staged.root_stage.clone())
    );
    assert_eq!(
        plans[&staged.child.id()].staged_model,
        Some(staged.child_stage.clone())
    );
    app.plan_forms.clear();
    app.plan_form.reset();
    app.sync_focused_queue();
    assert_eq!(
        app.plan_form.implementation_selection(),
        &staged.child_stage
    );
    assert!(app.plan_form.is_visible());
    focus_chat(&mut app, 0, &root);
    assert_eq!(app.plan_form.implementation_selection(), &staged.root_stage);
    assert!(app.plan_form.is_visible());
}

#[test_case(false, false ; "root_active")]
#[test_case(false, true ; "root_saved")]
#[test_case(true, false ; "child_active")]
#[test_case(true, true ; "child_saved")]
fn replaced_plan_path_discards_only_owning_form_stage(child_owner: bool, saved: bool) {
    let (_tmp, mut app, root) = model_options_app(false, true);
    let StagedForms {
        child,
        root_stage,
        child_stage,
        ..
    } = stage_root_and_child_forms(&mut app);
    let owner_index = usize::from(child_owner);
    let other_index = usize::from(!child_owner);
    let owner = if child_owner { &child } else { &root };
    let other = if child_owner { &root } else { &child };
    let owner_stage = if child_owner {
        &child_stage
    } else {
        &root_stage
    };
    let other_stage = if child_owner {
        &root_stage
    } else {
        &child_stage
    };
    focus_chat(&mut app, owner_index, owner);
    app.update(Msg::Key(kb::MODEL_PICKER.to_key_event()));
    edit_picker_options(&mut app, "high", true);
    app.plan_approval_pending = true;
    if saved {
        focus_chat(&mut app, other_index, other);
        assert!(!app.model_picker.is_open());
        app.update(Msg::Key(kb::MODEL_PICKER.to_key_event()));
        assert!(app.model_picker.is_open());
    }
    commit_target_plan_path(&mut app, owner, PLAN_OPTIONS_REPLACEMENT_PATH, !child_owner);
    if child_owner {
        app.sync_child_plan_paths();
    }
    app.sync_focused_queue();
    assert!(app.plan_form.parallel());
    if saved {
        assert!(app.model_picker.is_open());
        assert_eq!(app.plan_form.implementation_selection(), other_stage);
        assert!(!app.plan_approval_pending);
        app.update(Msg::Key(key(KeyCode::Esc)));
        let (form, pending) = app
            .plan_forms
            .get(&child_owner.then_some(child.id()))
            .unwrap();
        assert!(form.implementation_selection().is_empty());
        assert!(!form.is_visible());
        assert!(form.parallel());
        assert!(!pending);
        focus_chat(&mut app, owner_index, owner);
    } else {
        assert!(!app.model_picker.is_open());
    }
    assert!(app.plan_form.implementation_selection().is_empty());
    assert!(!app.plan_form.is_visible());
    assert!(app.plan_form.parallel());
    assert!(!app.plan_approval_pending);
    assert_eq!(
        app.focused_plan_path(),
        Some(PLAN_OPTIONS_REPLACEMENT_PATH.into())
    );
    app.plan_form.on_plan_ready();
    assert!(app.plan_form.is_visible());
    assert!(app.plan_form.implementation_selection().is_empty());
    focus_chat(&mut app, other_index, other);
    assert_eq!(app.plan_form.implementation_selection(), other_stage);
    assert_ne!(app.plan_form.implementation_selection(), owner_stage);
    assert!(app.plan_form.is_visible());
    assert!(app.plan_form.parallel());
}

#[test]
fn ordinary_model_picker_keeps_owner_after_focus_change() {
    let (_tmp, mut app, child) = model_options_app(true, false);
    app.update(Msg::Key(kb::MODEL_PICKER.to_key_event()));
    edit_picker_options(&mut app, "off", false);
    app.active_chat = 0;
    app.sync_focused_queue();
    assert!(app.model_picker.is_open());
    let actions = app.press_enter();
    assert!(matches!(
        actions.as_slice(),
        [Action::SelectPinnedModel { target, selection }]
            if *target == child.incarnation().unwrap()
                && selection == &model_selection(None, Some(ThinkingConfig::Off), Some(false))
    ));
    assert_eq!(
        app.root_config().model_selection().model,
        model_id(PLAN_OPTIONS_MODEL)
    );
}

#[test_case(false, false ; "plan_retired")]
#[test_case(true, false ; "child_plan_retired")]
#[test_case(true, true ; "child_closed")]
fn plan_picker_retirement_discards_open_draft(child: bool, closed: bool) {
    let (_tmp, mut app, target) = model_options_app(child, true);
    let staged = model_selection(None, Some(ThinkingConfig::Off), Some(false));
    app.stage_plan_selection(staged);
    app.update(Msg::Key(kb::MODEL_PICKER.to_key_event()));
    edit_picker_options(&mut app, "adaptive", true);
    if closed {
        target.close_subtree().unwrap();
        assert!(target.validate_live().is_err());
        app.update(Msg::Agent(Box::new(Envelope {
            event: AgentEvent::SubagentClosed,
            subagent: Some(subagent_info_for_agent(target.id(), TASK_ID, SUBAGENT_NAME)),
            identity: Some(work_identity(1)),
        })));
        app.sync_focused_plan_form();
    } else if child {
        let mode_def = ModeDefSpec {
            name: "review".into(),
            restrict_write_to: Some(PLAN_OPTIONS_CHILD_PATH.into()),
            ..Default::default()
        }
        .build()
        .unwrap();
        smol::block_on(
            target
                .actor()
                .unwrap()
                .reserve_prepared_operation(None)
                .unwrap()
                .commit_when_ready(Some(makima_agent::actor::ConfigChange::Mode {
                    mode: AgentMode::Custom(mode_def.id.clone()),
                    mode_def: Some(mode_def),
                })),
        )
        .unwrap();
        app.sync_focused_plan_form();
    } else {
        set_root_mode(&mut app, Mode::Build);
    }
    assert!(!app.model_picker.is_open());
    assert!(app.model_picker_purpose == ModelPickerPurpose::Session);
    assert!(app.plan_form.implementation_selection().is_empty());
    assert!(!app.plan_form.is_visible());
}

#[test_case(false ; "shortcut")]
#[test_case(true ; "model_row")]
fn plan_model_picker_stages_without_switching(row: bool) {
    // `test_app` shares `$TMPDIR` as its state dir with every other test
    // process, which rewrite the model, recents and prefs this test pins.
    let (_tmp, _dir, _writer, mut app) = tempdir_app();
    let models = install_model_slot(&mut app);
    const MODEL: &str = "ollama/glm-5";
    models.store(Some(Arc::new(vec![model_id(MODEL)])));
    set_root_mode(&mut app, Mode::Plan);
    ready_root_plan(&mut app, "test-plan.md");
    let original = app.root_config().model.id.clone();
    let persisted_model = makima_storage::model::read_model(&app.storage());
    let recents = makima_storage::model::read_recents(&app.storage());
    let prefs = serde_json::to_value(makima_storage::sessions::read_prefs(&app.storage())).unwrap();
    let actions = if row {
        for _ in 0..3 {
            app.update(Msg::Key(key(KeyCode::Down)));
        }
        app.press_enter()
    } else {
        app.update(Msg::Key(kb::MODEL_PICKER.to_key_event()))
    };
    assert!(matches!(actions.as_slice(), [Action::RefreshModels]));
    assert!(
        app.active_keybind_contexts()
            .contains(&KeybindContext::ModelPicker)
    );
    app.route_paste(MODEL.split_once('/').unwrap().1);
    let actions = app.press_enter();
    assert!(actions.is_empty());
    assert_eq!(
        app.plan_form.implementation_selection(),
        &model_selection(Some(MODEL), None, None)
    );
    assert_eq!(app.root_config().model.id, original);
    assert_eq!(
        makima_storage::model::read_model(&app.storage()),
        persisted_model
    );
    assert_eq!(makima_storage::model::read_recents(&app.storage()), recents);
    assert_eq!(
        serde_json::to_value(makima_storage::sessions::read_prefs(&app.storage())).unwrap(),
        prefs
    );
    assert!(!app.plan_approval_pending);
    app.update(Msg::Key(kb::MODEL_PICKER.to_key_event()));
    app.update(Msg::Key(key(KeyCode::Esc)));
    assert_eq!(
        app.plan_form.implementation_selection(),
        &model_selection(Some(MODEL), None, None)
    );
    assert!(app.model_picker_purpose == ModelPickerPurpose::Session);
}

#[test_case(false, false, Some(ModelPickerPurpose::Session) ; "no_plan")]
#[test_case(true, false, Some(ModelPickerPurpose::PlanImplementation) ; "plan_form")]
#[test_case(true, true, None ; "approval_pending")]
fn model_picker_action_respects_plan_form(
    plan: bool,
    approval_pending: bool,
    purpose: Option<ModelPickerPurpose>,
) {
    let (_tmp, mut app, _target) = model_options_app(false, plan);
    app.plan_approval_pending = approval_pending;
    let actions = app.run_builtin(BuiltinAction::ModelPicker);
    assert_eq!(app.model_picker.is_open(), purpose.is_some());
    match purpose {
        Some(purpose) => {
            assert!(matches!(actions.as_slice(), [Action::RefreshModels]));
            assert!(app.model_picker_purpose == purpose);
        }
        None => assert!(actions.is_empty()),
    }
}

#[test_case(false ; "root")]
#[test_case(true ; "child")]
fn plan_model_picker_action_stages_without_switching(child: bool) {
    let (_tmp, mut app, target) = model_options_app(child, true);
    let original = target
        .effective_config()
        .unwrap()
        .unwrap()
        .model_selection();
    let root = app.root_config().model_selection();
    let persisted = model_persistence(&app);
    assert!(matches!(
        app.run_builtin(BuiltinAction::ModelPicker).as_slice(),
        [Action::RefreshModels]
    ));
    assert!(app.model_picker.is_open());
    assert!(app.model_picker_purpose == ModelPickerPurpose::PlanImplementation);
    let selected = if child {
        PLAN_OPTIONS_MODEL
    } else {
        PLAN_OPTIONS_OTHER
    };
    app.route_paste(selected.split_once('/').unwrap().1);
    assert_eq!(
        app.model_picker.highlighted_model(),
        Some(&model_id(selected))
    );
    assert!(click_target(&mut app, ClickTarget::KeyHint(key(KeyCode::Enter))).is_empty());
    assert_eq!(
        app.plan_form.implementation_selection(),
        &model_selection(Some(selected), None, None)
    );
    assert!(!app.model_picker.is_open());
    assert!(app.plan_form.is_visible());
    assert_eq!(
        target
            .effective_config()
            .unwrap()
            .unwrap()
            .model_selection(),
        original
    );
    assert_eq!(app.root_config().model_selection(), root);
    assert_eq!(model_persistence(&app), persisted);
}

#[test]
fn open_session_model_picker_keeps_keys_when_plan_form_appears() {
    let (mut app, models) = app_with_model_slot();
    models.store(Some(Arc::new(vec![model_id(LATE_MODEL_SPEC)])));
    set_root_mode(&mut app, Mode::Plan);
    app.update(Msg::Key(kb::MODEL_PICKER.to_key_event()));
    let path = app.state.plan.path().unwrap().display().to_string();
    ready_root_plan(&mut app, &path);
    let contexts = app.active_keybind_contexts();
    assert!(contexts.contains(&KeybindContext::ModelPicker));
    assert!(!contexts.contains(&KeybindContext::FormInput));
    app.update(Msg::Key(kb::MODEL_PICKER.to_key_event()));
    assert!(app.model_picker_purpose == ModelPickerPurpose::Session);
    app.update(Msg::Paste(
        LATE_MODEL_SPEC.split_once('/').unwrap().1.into(),
    ));
    let actions = app.press_enter();
    assert!(matches!(
        actions.as_slice(),
        [Action::SelectPinnedModel { selection, .. }]
            if selection == &model_selection(Some(LATE_MODEL_SPEC), None, None)
    ));
    assert!(app.plan_form.implementation_selection().is_empty());
    assert!(app.plan_form.is_visible());
}

#[test_case(BlockingSurface::Permission ; "permission")]
#[test_case(BlockingSurface::Question ; "question")]
#[test_case(BlockingSurface::Help ; "help")]
#[test_case(BlockingSurface::Float ; "float")]
fn plan_picker_yields_to_blocking_overlay(surface: BlockingSurface) {
    const MODEL: &str = "zai/glm-5";
    let (_tmp, mut app, _target) = model_options_app(false, true);
    assert_ne!(app.root_config().model.id, model_id(MODEL));
    let models = install_model_slot(&mut app);
    models.store(Some(Arc::new(vec![model_id(MODEL)])));
    set_root_mode(&mut app, Mode::Plan);
    ready_root_plan(&mut app, "test-plan.md");
    app.update(Msg::Key(kb::MODEL_PICKER.to_key_event()));
    app.route_paste(MODEL.split_once('/').unwrap().1);
    assert_eq!(app.model_picker.highlighted_model(), Some(&model_id(MODEL)));
    let (event_tx, event_rx) = flume::bounded::<makima_lua::WinEvent>(8);
    let (_cmd_tx, cmd_rx) = flume::bounded::<makima_lua::WinCommand>(8);
    let forwards_to_float = matches!(surface, BlockingSurface::Question | BlockingSurface::Float);
    match surface {
        BlockingSurface::Permission => {
            app.permission_prompt.open(
                makima_config::ToolKey::native("bash"),
                vec!["execute".into()],
            );
            app.active_input = Some(InputKind::Permission);
        }
        BlockingSurface::Help => app.help_modal.toggle(),
        BlockingSurface::Question | BlockingSurface::Float => {
            let question = matches!(surface, BlockingSurface::Question);
            let config = makima_lua::FloatConfig {
                needs_input: question,
                ..makima_lua::FloatConfig::default()
            };
            app.float_mgr.open(
                Arc::new(makima_agent::SharedBuf::new()),
                config,
                true,
                event_tx,
                cmd_rx,
            );
            if question {
                app.active_input = Some(InputKind::Question);
            }
        }
    }
    let contexts = app.active_keybind_contexts();
    assert!(!contexts.contains(&KeybindContext::ModelPicker));
    assert!(!contexts.contains(&KeybindContext::FormInput));
    assert!(app.update(Msg::Key(key(KeyCode::Char('x')))).is_empty());
    app.route_paste("no-such-model");
    assert!(app.model_picker.is_open());
    assert!(app.plan_form.implementation_selection().is_empty());
    if forwards_to_float {
        assert!(event_rx.try_recv().is_ok());
    }
    app.help_modal.close();
    app.permission_prompt.close();
    app.float_mgr.close_all();
    app.active_input = None;
    app.press_enter();
    assert_eq!(
        app.plan_form.implementation_selection(),
        &model_selection(Some(MODEL), None, None)
    );
}

#[test]
fn plan_form_yields_escape_to_blocking_modal() {
    let mut app = plan_app();
    app.help_modal.toggle();
    app.route_paste("blocked");
    assert!(app.update(Msg::Key(key(KeyCode::Esc))).is_empty());
    assert!(app.plan_form.is_visible());
    assert!(!app.help_modal.is_open());
}

#[test_case("build" ; "build")]
#[test_case("custom" ; "custom")]
fn plan_mode_exit_clears_staging_and_picker(mode: &str) {
    let mut app = plan_app();
    app.stage_plan_selection(model_selection(Some(LATE_MODEL_SPEC), None, None));
    app.update(Msg::Key(kb::MODEL_PICKER.to_key_event()));
    set_root_mode(&mut app, Mode::from_key(mode));
    assert!(app.plan_form.implementation_selection().is_empty());
    assert!(!app.model_picker.is_open());
    assert!(app.model_picker_purpose == ModelPickerPurpose::Session);
}

#[test_case(false ; "session_root_fallback")]
#[test_case(true ; "plan_root_fallback")]
fn model_picker_without_target_initializes_from_root(plan: bool) {
    let (_tmp, _dir, _writer, mut app) = tempdir_app();
    let models = install_model_slot(&mut app);
    let root_model = app.root_config().model.id.clone();
    models.store(Some(Arc::new(vec![model_id(MODEL_SPEC_GLM4), root_model])));
    app.open_model_picker(if plan {
        ModelPickerPurpose::PlanImplementation
    } else {
        ModelPickerPurpose::Session
    });
    assert!(matches!(
        app.model_picker.handle_key(key(KeyCode::Enter)),
        ModelPickerAction::Select(selection)
            if selection.is_empty()
    ));
}

#[test_case(false, false, true ; "live_form")]
#[test_case(true, false, true ; "restored_form")]
#[test_case(true, true, false ; "discarded_then_restored")]
fn picking_the_current_model_for_the_plan_approves_it_as_picked(
    restore: bool,
    discard: bool,
    expect_picked: bool,
) {
    let mut app = plan_app();
    let models = install_model_slot(&mut app);
    models.store(Some(Arc::new(vec![app.root_config().model.id.clone()])));
    app.open_model_picker(ModelPickerPurpose::PlanImplementation);
    assert!(app.press_enter().is_empty());
    assert!(app.plan_form.implementation_selection().is_empty());
    if discard {
        app.stage_plan_selection(ModelSelectionPatch::default());
    }
    if restore {
        app.plan_forms.clear();
        app.plan_form.reset();
        app.sync_focused_queue();
    }
    assert!(matches!(
        app.implement_plan(false).as_slice(),
        [Action::ApprovePlan { selection, model_picked, .. }]
            if selection.is_empty() && *model_picked == expect_picked
    ));
}

#[test]
fn normal_model_picker_still_requests_model_change() {
    const MODEL: &str = "zai/glm-5";
    let (_tmp, mut app, _target) = model_options_app(false, false);
    assert_ne!(app.root_config().model.id, model_id(MODEL));
    let models = install_model_slot(&mut app);
    models.store(Some(Arc::new(vec![model_id(MODEL)])));
    app.run_builtin(BuiltinAction::ModelPicker);
    app.route_paste(MODEL.split_once('/').unwrap().1);
    assert_eq!(app.model_picker.highlighted_model(), Some(&model_id(MODEL)));
    let actions = app.press_enter();
    assert!(matches!(
        actions.as_slice(),
        [Action::SelectPinnedModel { selection, .. }]
            if selection == &model_selection(Some(MODEL), None, None)
    ));
    assert!(app.plan_form.implementation_selection().is_empty());
}

#[test]
fn plan_approval_pending_blocks_edits_and_requests_cancellation() {
    let mut app = plan_app();
    app.stage_plan_selection(model_selection(Some(LATE_MODEL_SPEC), None, None));
    app.update(Msg::Key(key(KeyCode::Down)));
    app.press_enter();
    assert!(app.plan_approval_pending);
    assert!(
        app.update(Msg::Key(kb::MODEL_PICKER.to_key_event()))
            .is_empty()
    );
    assert!(!app.model_picker.is_open());
    assert!(app.press_enter().is_empty());
    app.route_paste("blocked");
    assert!(matches!(
        app.update(Msg::Key(key(KeyCode::Esc))).as_slice(),
        [Action::CancelPlanApproval]
    ));
    assert!(app.plan_approval_pending);
    assert_eq!(
        app.plan_form.implementation_selection(),
        &model_selection(Some(LATE_MODEL_SPEC), None, None)
    );
    assert!(app.state.plan.is_ready());
}

#[test]
fn pending_plan_footer_blocks_space_and_requests_cancellation() {
    let mut app = plan_app();
    let staged = model_selection(Some(LATE_MODEL_SPEC), None, None);
    app.stage_plan_selection(staged.clone());
    app.update(Msg::Key(key(KeyCode::Down)));
    app.press_enter();
    assert!(app.plan_approval_pending);
    let before = rendered_plan_rows(&mut app);
    assert!(click_target(&mut app, ClickTarget::KeyHint(key(KeyCode::Char(' ')))).is_empty());
    assert!(!app.plan_form.parallel());
    assert_eq!(rendered_plan_rows(&mut app), before);
    assert!(app.run_builtin(BuiltinAction::ModelPicker).is_empty());
    assert!(!app.model_picker.is_open());
    assert!(matches!(
        click_target(&mut app, ClickTarget::KeyHint(key(KeyCode::Esc))).as_slice(),
        [Action::CancelPlanApproval]
    ));
    assert!(app.plan_approval_pending);
    assert!(app.plan_form.is_visible());
    assert!(app.state.plan.is_ready());
    assert_eq!(app.plan_form.implementation_selection(), &staged);
}

#[test_case(0 ; "refine")]
#[test_case(2 ; "implement")]
#[test_case(3 ; "model")]
#[test_case(4 ; "use_current")]
fn pending_plan_row_cannot_change_selection_or_submit(row: u16) {
    let mut app = plan_app();
    app.stage_plan_selection(model_selection(Some(LATE_MODEL_SPEC), None, None));
    app.update(Msg::Key(key(KeyCode::Down)));
    app.press_enter();
    assert!(app.plan_approval_pending);
    let before = rendered_plan_rows(&mut app);
    assert!(click_target(&mut app, ClickTarget::PlanRow(row)).is_empty());
    assert_eq!(rendered_plan_rows(&mut app), before);
    assert!(app.plan_approval_pending);
    assert!(app.plan_form.is_visible());
    assert!(!app.model_picker.is_open());
}

#[test_case(false ; "plan_model_picker")]
#[test_case(true ; "approval_pending")]
fn image_path_paste_follows_plan_ownership(approval_pending: bool) {
    let mut app = plan_app();
    if approval_pending {
        app.update(Msg::Key(key(KeyCode::Down)));
        app.press_enter();
        assert!(app.plan_approval_pending);
    } else {
        app.update(Msg::Key(kb::MODEL_PICKER.to_key_event()));
        assert!(app.model_picker.is_open());
    }
    app.update(Msg::Paste(IMAGE_PATH_PASTE.into()));
    assert!(app.image_paste_rx.is_empty());
    assert_eq!(app.input_box.buffer.value(), "");
}

#[test]
fn staged_model_matching_session_model_approves_without_override() {
    let mut app = plan_app();
    app.stage_plan_selection(model_selection(Some(LATE_MODEL_SPEC), None, None));
    commit_root_model(&app, Model::from_id(model_id(LATE_MODEL_SPEC)));
    app.update(Msg::Key(key(KeyCode::Down)));
    app.update(Msg::Key(key(KeyCode::Down)));
    let actions = app.press_enter();
    assert!(matches!(
        actions.as_slice(),
        [Action::ApprovePlan { selection, .. }] if selection.is_empty()
    ));
}

#[test]
fn admitted_plan_run_uses_exact_run_id_without_submitting() {
    let (_tmp, mut app, target) = model_options_app(false, true);
    app.plan_approval_pending = true;
    let pending_submissions = root_submissions(&app);
    app.record_plan_implementation(
        42,
        "plan".into(),
        PLAN_OPTIONS_PATH.into(),
        "implement".into(),
    );
    app.finish_child_plan_approval(target.id());
    assert_eq!(root_submissions(&app), pending_submissions);
    assert_eq!(app.run_id, 42);
    assert_eq!(app.status, Status::Streaming);
    assert!(!app.plan_approval_pending);
    assert!(!app.plan_form.is_visible());
    assert_eq!(app.state.plan, PlanState::None);
}

#[test]
fn plan_form_open_editor() {
    let mut app = plan_app();

    let actions = app.update(Msg::Key(kb::OPEN_EDITOR.to_key_event()));
    assert!(app.plan_form.is_visible());
    let root = app.chats[0].agent_id.unwrap();
    assert!(matches!(&actions[..], [Action::EditPlan(agent)] if *agent == root));
}

#[test]
fn rewrite_does_not_reopen_after_dismiss() {
    let mut app = plan_app();
    assert!(app.plan_form.is_visible());

    dismiss_plan_esc(&mut app);
    assert!(!app.plan_form.is_visible());
    assert!(app.state.plan.is_ready());

    rewrite_plan(&mut app);
    assert!(!app.plan_form.is_visible());
    assert!(app.state.plan.is_ready());
}

#[test]
fn ctrl_t_toggles_plan_form_in_plan_mode() {
    let mut app = plan_app();
    assert!(app.plan_form.is_visible());

    app.update(Msg::Key(kb::PLAN_TOGGLE.to_key_event()));
    assert!(!app.plan_form.is_visible());

    app.update(Msg::Key(kb::PLAN_TOGGLE.to_key_event()));
    assert!(app.plan_form.is_visible());
}

#[test]
fn ctrl_t_noop_when_plan_not_ready() {
    let mut app = test_app();
    set_root_mode(&mut app, Mode::Plan);
    app.state.plan = PlanState::Drafting(PathBuf::from("test-plan.md"));
    assert!(!app.plan_form.is_visible());

    app.update(Msg::Key(kb::PLAN_TOGGLE.to_key_event()));
    assert!(!app.plan_form.is_visible());
}

#[test_case(kb::SHOW_ALL_THINKING ; "show")]
#[test_case(kb::COLLAPSE_ALL_THINKING ; "collapse")]
fn thinking_key_allows_lua_override(bind: crate::components::keybindings::Bind) {
    let mut app = test_app();
    let _probe = install_override(&mut app, bind.code, bind.modifiers);
    let actions = app.update(Msg::Key(bind.to_key_event()));
    assert!(matches!(actions[..], [Action::RunKeybind(OVERRIDE_ID)]));
}

#[test_case(false ; "key")]
#[test_case(true ; "builtin")]
fn thinking_actions_affect_only_focused_chat(builtin: bool) {
    const THINKING_TEXT: &str = "reasoning";
    let mut app = test_app();
    let mut other = Chat::new(
        "other".into(),
        app.ui_config.clone(),
        app.lua_event_handle.clone(),
        Arc::clone(&app.theme_provider),
    );
    let messages = || {
        vec![DisplayMessage::new(
            DisplayRole::Thinking,
            THINKING_TEXT.into(),
        )]
    };
    app.main_chat().load_messages(messages());
    other.load_messages(messages());
    app.chats.push(other);
    app.active_chat = 1;

    for _ in 0..2 {
        if builtin {
            app.run_builtin(BuiltinAction::ShowAllThinking);
        } else {
            app.update(Msg::Key(kb::SHOW_ALL_THINKING.to_key_event()));
        }
        assert!(!app.chats[1].message_at(0).unwrap().thinking_collapsed);
        assert!(app.chats[0].message_at(0).unwrap().thinking_collapsed);
    }
    for _ in 0..2 {
        if builtin {
            app.run_builtin(BuiltinAction::CollapseAllThinking);
        } else {
            app.update(Msg::Key(kb::COLLAPSE_ALL_THINKING.to_key_event()));
        }
        assert!(app.chats[1].message_at(0).unwrap().thinking_collapsed);
    }
}

#[test]
fn override_shadows_builtin_ctrl_when_no_overlay_open() {
    let mut app = test_app();
    let _probe = install_override(&mut app, kb::HELP.code, kb::HELP.modifiers);

    let actions = app.update(Msg::Key(kb::HELP.to_key_event()));

    assert!(
        matches!(actions[..], [Action::RunKeybind(OVERRIDE_ID)]),
        "{OVERRIDE_DISPATCHED}"
    );
    assert!(
        !app.help_modal.is_open(),
        "override must consume the key before the built-in HELP handler runs"
    );
}

#[test_case('A' ; "letter")]
#[test_case('!' ; "symbol")]
#[test_case(' ' ; "space")]
fn override_fires_when_terminal_reports_shift_with_the_typed_char(typed: char) {
    let mut app = test_app();
    let _probe = install_override(&mut app, KeyCode::Char(typed), KeyModifiers::NONE);

    let actions = app.update(Msg::Key(KeyEvent::new(
        KeyCode::Char(typed),
        KeyModifiers::SHIFT,
    )));

    assert!(
        matches!(actions[..], [Action::RunKeybind(OVERRIDE_ID)]),
        "{OVERRIDE_DISPATCHED}"
    );
}

#[test]
fn override_shadows_quit_builtin() {
    let mut app = test_app();
    app.status = Status::Idle;
    let _probe = install_override(&mut app, kb::QUIT.code, kb::QUIT.modifiers);

    let actions = app.update(Msg::Key(kb::QUIT.to_key_event()));

    assert!(
        matches!(actions[..], [Action::RunKeybind(OVERRIDE_ID)]),
        "{OVERRIDE_DISPATCHED}"
    );
    assert_eq!(
        app.exit_request,
        ExitRequest::None,
        "override must consume Ctrl+C before the built-in quit handler runs"
    );
}

#[test]
fn override_shadows_shift_tab_mode_toggle() {
    let mut app = test_app();
    let initial_mode = app.root_mode().clone();
    let _probe = install_override(&mut app, KeyCode::Tab, KeyModifiers::SHIFT);

    let actions = app.update(Msg::Key(key(KeyCode::BackTab)));

    assert!(
        matches!(actions[..], [Action::RunKeybind(OVERRIDE_ID)]),
        "{OVERRIDE_DISPATCHED}"
    );
    assert_eq!(
        app.root_mode(),
        initial_mode,
        "override must consume Shift+Tab before the built-in mode toggle runs"
    );
}

#[test]
fn override_shadows_esc_builtin() {
    let mut app = test_app();
    let _probe = install_override(&mut app, KeyCode::Esc, KeyModifiers::NONE);

    let actions = app.update(Msg::Key(key(KeyCode::Esc)));

    assert!(
        matches!(actions[..], [Action::RunKeybind(OVERRIDE_ID)]),
        "{OVERRIDE_DISPATCHED}"
    );
    assert!(
        app.last_esc.is_none(),
        "override must consume Esc before the built-in esc handler runs"
    );
}

#[cfg(unix)]
#[test]
fn override_does_not_shadow_suspend() {
    let mut app = test_app();
    let _probe = install_override(&mut app, kb::SUSPEND.code, kb::SUSPEND.modifiers);

    let actions = app.update(Msg::Key(kb::SUSPEND.to_key_event()));

    assert!(
        actions.iter().any(|a| matches!(a, Action::Suspend)),
        "suspend is non-remappable: override must not shadow Ctrl+Z"
    );
    assert!(
        !actions
            .iter()
            .any(|action| matches!(action, Action::RunKeybind(_))),
        "{OVERRIDE_NOT_DISPATCHED}"
    );
}

#[test]
fn builtin_runs_when_no_override() {
    let mut app = test_app();

    app.update(Msg::Key(kb::HELP.to_key_event()));

    assert!(app.help_modal.is_open());
}

#[test]
fn plan_toggle_beats_override_when_open_and_after_dismiss() {
    let mut app = plan_app();
    let _probe = install_override(&mut app, kb::PLAN_TOGGLE.code, kb::PLAN_TOGGLE.modifiers);
    assert!(app.plan_form.is_visible());

    let mut actions = app.update(Msg::Key(kb::PLAN_TOGGLE.to_key_event()));
    assert!(
        !app.plan_form.is_visible(),
        "open plan form must consume Ctrl+T before the override"
    );

    actions.extend(app.update(Msg::Key(kb::PLAN_TOGGLE.to_key_event())));
    assert!(
        app.plan_form.is_visible(),
        "Ctrl+T must reopen the dismissed plan form despite the override"
    );
    assert!(
        !actions
            .iter()
            .any(|action| matches!(action, Action::RunKeybind(_))),
        "{OVERRIDE_NOT_DISPATCHED}"
    );
}

#[test]
fn streaming_cancel_wins_over_quit_override() {
    let mut app = streaming_app();
    let _probe = install_override(&mut app, kb::QUIT.code, kb::QUIT.modifiers);

    let actions = app.update(Msg::Key(kb::QUIT.to_key_event()));

    assert!(
        matches!(&actions[0], Action::CancelAgent),
        "built-in cancel must win while streaming even when Ctrl+C is overridden"
    );
    assert_eq!(app.status, Status::Idle);
    assert_eq!(app.exit_request, ExitRequest::None);
    assert!(
        !actions
            .iter()
            .any(|action| matches!(action, Action::RunKeybind(_))),
        "{OVERRIDE_NOT_DISPATCHED}"
    );
}

#[test]
fn dead_host_override_falls_back_to_builtin() {
    let mut app = test_app();
    let _probe = install_override(&mut app, kb::HELP.code, kb::HELP.modifiers);
    app.lua_event_handle = makima_lua::LuaPort::disconnected_for_test();

    app.update(Msg::Key(kb::HELP.to_key_event()));

    assert!(
        app.help_modal.is_open(),
        "dead lua host must fall back to the built-in HELP handler"
    );
}

#[test]
fn streaming_cancel_wins_over_esc_override() {
    let mut app = streaming_app();
    app.ui_config.flash_duration_ms = LONG_FLASH_MS;
    app.last_esc = Some(Instant::now());
    let _probe = install_override(&mut app, KeyCode::Esc, KeyModifiers::NONE);

    let actions = app.update(Msg::Key(key(KeyCode::Esc)));

    assert!(
        matches!(&actions[0], Action::CancelAgent),
        "built-in cancel must win while streaming even when Esc is overridden"
    );
    assert_eq!(app.status, Status::Idle);
    assert!(
        !actions
            .iter()
            .any(|action| matches!(action, Action::RunKeybind(_))),
        "{OVERRIDE_NOT_DISPATCHED}"
    );
}

#[test]
fn reset_session_request_keeps_plan_form_until_commit() {
    let mut app = plan_app();
    assert!(app.plan_form.is_visible());

    app.reset_session();
    assert!(app.plan_form.is_visible());
}

#[test]
fn ctrl_c_closes_overlay_instead_of_quitting() {
    let mut app = test_app();
    app.help_modal.toggle();
    assert!(app.help_modal.is_open());

    let actions = app.update(Msg::Key(kb::QUIT.to_key_event()));
    assert_eq!(app.exit_request, ExitRequest::None);
    assert!(!app.help_modal.is_open());
    assert!(actions.is_empty());
}

#[test]
fn bash_prefix_overrides_mode() {
    let mut app = test_app();

    app.input_box.set_input("! ls".into());
    assert_eq!(session_view(&app).input_prefix, Some(InputPrefix::Bash));

    app.update(Msg::Key(key(KeyCode::BackTab)));
    assert_eq!(
        app.root_mode(),
        Mode::Build,
        "shift+tab must not toggle while bash prefix present"
    );

    app.input_box.set_input("ls".into());
    assert_eq!(session_view(&app).input_prefix, None);
    assert_eq!(agent_view(&app, 0).mode.id, Mode::Build.id_key());
}

#[test]
fn model_switch_updates_active_run_status() {
    const SWITCHED_MODEL_SPEC: &str = "anthropic/claude-opus-4-8";
    const INITIAL_CONTEXT_WINDOW: u32 = 123_456;

    let mut app = test_app();
    app.status = Status::Streaming;
    app.run_context_window = Some(INITIAL_CONTEXT_WINDOW);

    let expected_context_window = crate::components::TEST_CONTEXT_WINDOW;
    app.update(agent_msg_with_run_id(
        AgentEvent::ModelSwitched {
            model: model_id(SWITCHED_MODEL_SPEC),
            context_window: expected_context_window,
        },
        app.run_id,
    ));

    let view = agent_view(&app, 0);

    assert_eq!(view.model.id, SWITCHED_MODEL_SPEC);
    assert_eq!(view.context.window, expected_context_window);
}

/// Workflow sessions have synthetic ids that no ToolDone matches, so
/// SubagentHistory is what finishes their chat.
#[test]
fn subagent_history_finishes_workflow_chat() {
    let mut app = streaming_app();
    app.update(subagent_msg(
        AgentEvent::TextDelta { text: "sub".into() },
        "session-abc",
        Some("researcher"),
    ));
    assert_eq!(app.chats.len(), 2);
    assert!(!app.chats[1].is_finished());

    app.update(agent_msg_with_run_id(
        AgentEvent::SubagentHistory {
            history_epoch: 0,
            conversation_id: None,
            tool_use_id: "session-abc".into(),
            messages: vec![],
        },
        1,
    ));
    assert!(app.chats[1].is_finished());
}

#[test]
fn stamped_child_tool_done_does_not_finish_the_child_turn() {
    let mut app = streaming_app();
    let info = subagent_info(TASK_ID, "worker");
    app.update(Msg::Agent(Box::new(Envelope {
        event: AgentEvent::ToolStart(Box::new(ToolStartEvent {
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
        subagent: Some(info.clone()),
        identity: Some(work_identity(1)),
    })));
    app.update(Msg::Agent(Box::new(Envelope {
        event: AgentEvent::ToolDone(Box::new(ToolDoneEvent {
            call: "child-tool".into(),
            tool: "read".into(),
            output: ToolOutput::Plain("read complete".into()),
            is_error: false,
            annotation: None,
            written_path: None,
            run: None,
            cut_short: false,
            answers: Default::default(),
        })),
        subagent: Some(info.clone()),
        identity: Some(work_identity(1)),
    })));

    assert_eq!(app.chats.len(), 2);
    assert!(!app.chats[1].is_finished());
    assert_eq!(app.chats[1].in_progress_count(), 0);

    app.update(Msg::Agent(Box::new(Envelope {
        event: AgentEvent::TurnOutcome(TurnOutcome::completed(
            info.agent_id,
            TurnId::generate(),
            TokenUsage::default(),
            1,
            DoneReason::EndTurn,
        )),
        subagent: Some(info),
        identity: Some(work_identity(1)),
    })));
    assert!(app.chats[1].is_finished());
}

#[test]
fn outer_task_done_does_not_duplicate_stamped_child_completion() {
    let mut app = streaming_app();
    let info = subagent_info(TASK_ID, "worker");
    app.update(Msg::Agent(Box::new(Envelope {
        event: AgentEvent::TextDelta {
            text: "answer".into(),
        },
        subagent: Some(info.clone()),
        identity: Some(work_identity(1)),
    })));
    app.update(Msg::Agent(Box::new(Envelope {
        event: AgentEvent::TurnOutcome(TurnOutcome::completed(
            info.agent_id,
            TurnId::generate(),
            TokenUsage::default(),
            1,
            DoneReason::EndTurn,
        )),
        subagent: Some(info),
        identity: Some(work_identity(1)),
    })));
    let count_after_outcome = app.chats[1].message_count();
    app.update(agent_msg(AgentEvent::ToolDone(Box::new(ToolDoneEvent {
        call: TASK_ID.into(),
        tool: TASK_SPAWN_TOOL_NAME.into(),
        output: ToolOutput::Plain("answer".into()),
        is_error: false,
        annotation: None,
        written_path: None,
        run: None,
        cut_short: false,
        answers: Default::default(),
    }))));

    assert_eq!(app.chats[1].message_count(), count_after_outcome);
    assert_eq!(app.chats[1].last_message_text(), "answer");
}

#[test]
fn reusable_subagent_processes_distinct_turn_outcomes() {
    const FAILURE_MESSAGE: &str = "second turn failed";
    let mut app = streaming_app();
    let info = subagent_info(TASK_ID, "worker");
    let envelope = |outcome| {
        Msg::Agent(Box::new(Envelope {
            event: AgentEvent::TurnOutcome(outcome),
            subagent: Some(info.clone()),
            identity: Some(work_identity(1)),
        }))
    };
    app.update(Msg::Agent(Box::new(Envelope {
        event: AgentEvent::TextDelta {
            text: "first".into(),
        },
        subagent: Some(info.clone()),
        identity: Some(work_identity(1)),
    })));

    app.update(envelope(TurnOutcome::completed(
        AgentId::generate(),
        TurnId::generate(),
        TokenUsage::default(),
        1,
        DoneReason::EndTurn,
    )));
    app.run_id = 2;
    app.update(Msg::Agent(Box::new(Envelope {
        event: AgentEvent::TextDelta {
            text: "second turn".into(),
        },
        subagent: Some(info.clone()),
        identity: Some(work_identity(1)),
    })));
    assert!(!app.chats[1].is_finished());
    assert!(app.task_entries()[1].is_spinning());
    app.update(Msg::Agent(Box::new(Envelope {
        event: AgentEvent::SubagentHistory {
            history_epoch: 0,
            conversation_id: None,
            tool_use_id: TASK_ID.into(),
            messages: vec![Message {
                role: Role::Assistant,
                content: vec![ContentBlock::Text {
                    text: "recovered reply".into(),
                }],
                ..Default::default()
            }],
        },
        subagent: Some(info.clone()),
        identity: Some(work_identity(1)),
    })));
    assert!(app.queue.text_messages().is_empty());
    app.update(envelope(TurnOutcome::failed(
        AgentId::generate(),
        TurnId::generate(),
        TokenUsage::default(),
        1,
        TurnFailure {
            kind: TurnFailureKind::Provider,
            diagnostic: FAILURE_MESSAGE.into(),
            user_message: FAILURE_MESSAGE.into(),
            retryable: false,
        },
    )));

    assert_eq!(app.chats[1].last_message_role(), Some(&DisplayRole::Error));
    assert_eq!(app.chats[1].last_message_text(), FAILURE_MESSAGE);
}

#[test]
fn main_turn_completion_keeps_async_subagent_cancellable_and_reusable() {
    const FOLLOW_UP: &str = "follow up";
    let (mut app, input_rx) = app_with_subagent_actor(TASK_ID);
    app.update(done_event());
    assert!(!app.chats[1].is_finished());
    app.handle_cancel();
    type_and_submit(&mut app, FOLLOW_UP);
    assert_eq!(received_input(&input_rx).message, FOLLOW_UP);
}

#[test]
fn stamped_child_failure_wins_over_prior_history_snapshot() {
    let mut app = streaming_app();
    app.update(subagent_msg(
        AgentEvent::TextDelta { text: "sub".into() },
        TASK_ID,
        Some("worker"),
    ));
    app.update(subagent_msg_with_run_id(
        AgentEvent::SubagentHistory {
            history_epoch: 0,
            conversation_id: None,
            tool_use_id: TASK_ID.into(),
            messages: vec![],
        },
        TASK_ID,
        Some("worker"),
        1,
    ));
    assert!(!app.chats[1].is_finished());

    let failure = TurnFailure {
        kind: TurnFailureKind::Provider,
        diagnostic: "provider detail".into(),
        user_message: "provider unavailable".into(),
        retryable: false,
    };
    app.update(subagent_msg_with_run_id(
        AgentEvent::TurnOutcome(TurnOutcome::failed(
            AgentId::generate(),
            TurnId::generate(),
            TokenUsage::default(),
            1,
            failure,
        )),
        TASK_ID,
        Some("worker"),
        1,
    ));
    assert_eq!(app.chats[1].last_message_role(), Some(&DisplayRole::Error));
    assert_eq!(app.chats[1].last_message_text(), "provider unavailable");
}

#[test]
fn failed_subagent_is_presented_without_ui_delivery() {
    const FAILURE_MESSAGE: &str = "provider unavailable";

    let mut app = streaming_app();
    let info = subagent_info(TASK_ID, "worker");
    let outcome = TurnOutcome::failed(
        info.agent_id,
        TurnId::generate(),
        TokenUsage::default(),
        1,
        TurnFailure {
            kind: TurnFailureKind::Provider,
            diagnostic: FAILURE_MESSAGE.into(),
            user_message: FAILURE_MESSAGE.into(),
            retryable: false,
        },
    );

    app.update(Msg::Agent(Box::new(Envelope {
        event: AgentEvent::TurnOutcome(outcome),
        subagent: Some(info),
        identity: Some(work_identity(1)),
    })));

    assert_eq!(app.chats[1].last_message_role(), Some(&DisplayRole::Error));
    assert_eq!(app.chats[1].last_message_text(), FAILURE_MESSAGE);
    assert!(app.queue.text_messages().is_empty());
}

#[test]
fn agent_error_creates_synthetic_tool_done_with_message() {
    let mut app = streaming_app();

    app.update(agent_msg(AgentEvent::ToolStart(Box::new(ToolStartEvent {
        call: "t1".into(),
        tool: "bash".into(),
        summary: "echo hello".into(),
        annotation: None,
        input: None,
        raw_input: None,
        output: None,
        render_header: None,
        children: None,
    }))));
    assert_eq!(app.main_chat().in_progress_count(), 1);

    let error_msg = "Provider is overloaded";
    app.update(agent_msg(AgentEvent::ControlError {
        message: error_msg.into(),
    }));

    assert_eq!(app.main_chat().in_progress_count(), 0);
    let text = app.main_chat().last_message_text();
    assert!(
        text.contains(error_msg),
        "tool output should contain error: {text}"
    );
}

#[test]
fn ctrl_c_denies_permission_prompt() {
    let mut app = test_app();
    app.permission_prompt.open(
        makima_config::ToolKey::native("bash"),
        vec!["execute".into()],
    );
    app.active_input = Some(InputKind::Permission);
    assert!(app.permission_prompt.is_open());

    let actions = app.update(Msg::Key(kb::QUIT.to_key_event()));
    assert_eq!(app.exit_request, ExitRequest::None);
    assert!(!app.permission_prompt.is_open());
    assert!(actions.is_empty());
}

#[test]
fn attention_float_marks_app_as_awaiting_input_until_close() {
    let mut app = test_app();
    let buf = Arc::new(makima_agent::SharedBuf::new());
    let config = makima_lua::FloatConfig {
        needs_input: true,
        split: makima_lua::Split::Below,
        height: makima_lua::Dimension::Abs(4),
        ..makima_lua::FloatConfig::default()
    };
    let (event_tx, _event_rx) = flume::bounded::<makima_lua::WinEvent>(8);
    let (cmd_tx, cmd_rx) = flume::bounded::<makima_lua::WinCommand>(8);

    let active = app.handle_open_win(buf, config, true, event_tx, cmd_rx);
    assert!(active, "an idle input demand activates immediately");
    assert!(app.question_active());
    assert!(app.awaiting_input());

    cmd_tx.send(makima_lua::WinCommand::Close).unwrap();
    let _ = app.float_mgr.tick();
    app.reconcile_active();
    assert!(!app.awaiting_input());
}

#[test]
fn below_split_reserves_bottom_and_suppresses_input() {
    let mut app = test_app();
    let (msg_before, _b, _s, input_before, splits_before) = app.layout_geometry(TEST_AREA);
    assert!(
        splits_before.rect(makima_lua::Split::Below).is_none(),
        "no split open yet"
    );
    assert!(input_before.height > 0, "input box visible before split");

    open_split_window(&mut app, makima_lua::Split::Below);
    let (msg_after, _bottom, _s, input_after, splits_after) = app.layout_geometry(TEST_AREA);

    let band = splits_after
        .rect(makima_lua::Split::Below)
        .expect("below split should reserve a bottom band");
    assert_eq!(
        band.height, SPLIT_EXTENT,
        "below band reserves the requested rows",
    );
    assert!(
        msg_after.height < msg_before.height,
        "chat must shrink to make room for the below split",
    );
    assert_eq!(
        input_after.height, 0,
        "input box is suppressed under a below split"
    );
}

/// `carve` already tests the per-direction geometry; this pins the app wiring:
/// a split shrinks the chat while the full-width bottom bar stays put. Below is
/// tested separately since it also hides the input box.
#[test_case(makima_lua::Split::Above ; "above")]
#[test_case(makima_lua::Split::Left ; "left")]
#[test_case(makima_lua::Split::Right ; "right")]
fn non_below_split_reserves_band_and_keeps_bottom_bar_full_width(dir: makima_lua::Split) {
    let mut app = test_app();
    let (msg_before, _b, _s, _i, _sp) = app.layout_geometry(TEST_AREA);

    open_split_window(&mut app, dir);
    let (msg_after, _bottom, bar_after, _input, splits) = app.layout_geometry(TEST_AREA);

    assert!(splits.rect(dir).is_some(), "split must reserve a band");
    assert!(
        msg_after.area() < msg_before.area(),
        "chat must shrink to make room for the split",
    );
    assert_eq!(
        bar_after.width, TEST_AREA.width,
        "the bottom bar stays full width regardless of the split",
    );
}

#[test]
fn closing_split_restores_layout() {
    let mut app = test_app();
    let before = app.layout_geometry(TEST_AREA);

    open_split_window(&mut app, makima_lua::Split::Below);
    app.float_mgr.close_all();

    let after = app.layout_geometry(TEST_AREA);
    assert_eq!(after, before, "closing the split restores the layout");
}

#[test]
fn cancel_preserves_panel_window_and_closes_transient() {
    let mut app = test_app();

    let panel_buf = Arc::new(makima_agent::SharedBuf::new());
    let panel_config = makima_lua::FloatConfig {
        split: makima_lua::Split::Panel,
        height: makima_lua::Dimension::Abs(SPLIT_EXTENT),
        ..makima_lua::FloatConfig::default()
    };
    let (panel_tx, _panel_rx) = flume::bounded::<makima_lua::WinEvent>(8);
    let (_panel_cmd_tx, panel_cmd_rx) = flume::bounded::<makima_lua::WinCommand>(8);
    app.float_mgr
        .open(panel_buf, panel_config, false, panel_tx, panel_cmd_rx);
    assert_eq!(app.float_mgr.panel_reqs().len(), 1, "panel dock is open");

    let modal_buf = Arc::new(makima_agent::SharedBuf::new());
    let modal_config = makima_lua::FloatConfig {
        needs_input: true,
        ..makima_lua::FloatConfig::default()
    };
    let (modal_tx, _modal_rx) = flume::bounded::<makima_lua::WinEvent>(8);
    let (_modal_cmd_tx, modal_cmd_rx) = flume::bounded::<makima_lua::WinCommand>(8);
    app.float_mgr
        .open(modal_buf, modal_config, true, modal_tx, modal_cmd_rx);
    assert!(app.float_mgr.is_open(), "transient float is focused");

    app.handle_cancel();

    assert_eq!(
        app.float_mgr.panel_reqs().len(),
        1,
        "panel dock survives cancel and stays visible",
    );
    assert!(
        !app.float_mgr.is_focused(),
        "transient focused float is closed by cancel",
    );
}

#[test]
fn permission_prompt_takes_bottom_precedence_over_below_split() {
    let mut app = test_app();
    open_split_window(&mut app, makima_lua::Split::Below);
    open_split_window(&mut app, makima_lua::Split::Left);
    open_split_window(&mut app, makima_lua::Split::Above);
    app.permission_prompt
        .open(makima_config::ToolKey::native("bash"), vec!["ls".into()]);
    app.active_input = Some(InputKind::Permission);

    let (_msg, _bottom, _status, _input, splits) = app.layout_geometry(TEST_AREA);
    assert!(
        splits.rect(makima_lua::Split::Below).is_none(),
        "below split must yield the bottom area to an open permission prompt",
    );
    assert!(
        splits.rect(makima_lua::Split::Left).is_some(),
        "the prompt must leave a left split untouched",
    );
    assert!(
        splits.rect(makima_lua::Split::Above).is_some(),
        "the prompt must leave an above split untouched",
    );
}

#[test_case(false; "main")]
#[test_case(true; "child")]
fn main_child_input_interaction_parity(child: bool) {
    let mut app = app_with_subagent();
    app.active_chat = usize::from(child);
    app.update(Msg::Paste("shared draft".into()));
    app.update(Msg::Key(key(KeyCode::Left)));
    app.update(Msg::Key(key(KeyCode::Char('!'))));
    assert_eq!(app.input_box.buffer.value(), "shared draf!t");
    assert!(app.run_builtin(BuiltinAction::Search).is_empty());
    assert!(app.search_modal.is_open());
}

#[test]
fn each_chat_gets_its_own_input_back() {
    let mut app = app_with_subagent();
    app.update(Msg::Paste(TYPED_DRAFT.into()));
    app.update(Msg::Key(key(KeyCode::Left)));
    with_image(&mut app);
    let cursor = app.input_box.buffer.cursor_byte_offset();

    app.run_builtin(BuiltinAction::NextChat);
    assert!(app.input_box.is_empty());
    app.update(Msg::Paste(UNSENT_DRAFT.into()));

    app.run_builtin(BuiltinAction::PrevChat);
    assert_eq!(app.input_box.buffer.value(), TYPED_DRAFT);
    assert_eq!(app.input_box.buffer.cursor_byte_offset(), cursor);
    assert_eq!(app.input_box.take_pending_images().len(), 1);
    app.update(Msg::Key(kb::UNDO.to_key_event()));
    assert_eq!(app.input_box.buffer.value(), "");

    app.run_builtin(BuiltinAction::NextChat);
    assert_eq!(app.input_box.buffer.value(), UNSENT_DRAFT);
}

#[test]
fn a_recall_over_a_draft_comes_back_with_its_chat() {
    let mut app = app_with_subagent();
    app.input_box.record_and_discard(STORED_PROMPT.into());
    app.update(Msg::Paste(TYPED_DRAFT.into()));
    app.update(Msg::Key(key(KeyCode::Left)));
    with_image(&mut app);
    let cursor = app.input_box.buffer.cursor_byte_offset();
    app.update(Msg::Key(key(KeyCode::Up)));

    app.run_builtin(BuiltinAction::NextChat);
    assert!(app.input_box.is_empty());
    app.update(Msg::Key(kb::UNDO.to_key_event()));
    assert!(app.input_box.is_empty(), "the draft of another chat");
    app.update(Msg::Paste(UNSENT_DRAFT.into()));
    app.run_builtin(BuiltinAction::PrevChat);

    assert_eq!(app.input_box.buffer.value(), STORED_PROMPT);
    app.update(Msg::Key(kb::UNDO.to_key_event()));
    assert_eq!(app.input_box.buffer.value(), TYPED_DRAFT);
    assert_eq!(app.input_box.buffer.cursor_byte_offset(), cursor);
    assert_eq!(app.input_box.take_pending_images().len(), 1);
    app.update(Msg::Key(kb::UNDO.to_key_event()));
    assert_eq!(app.input_box.buffer.value(), "");
}

/// Its agent took a while to wake, and the user went on in another chat.
#[test]
fn a_recall_sent_from_a_parked_chat_brings_its_draft_back() {
    let mut app = app_with_subagent();
    app.input_box.record_and_discard(STORED_PROMPT.into());
    app.update(Msg::Paste(TYPED_DRAFT.into()));
    app.update(Msg::Key(key(KeyCode::Up)));
    app.run_builtin(BuiltinAction::NextChat);
    app.update(Msg::Paste(UNSENT_DRAFT.into()));

    let sent = Submission {
        text: STORED_PROMPT.into(),
        images: Vec::new(),
    };
    app.accept_submission_in(None, &sent);

    assert_eq!(app.input_box.buffer.value(), UNSENT_DRAFT);
    app.run_builtin(BuiltinAction::PrevChat);
    assert_eq!(app.input_box.buffer.value(), TYPED_DRAFT);
}

#[test]
fn switching_chats_closes_the_command_palette() {
    let mut app = app_with_subagent();
    type_slash(&mut app);
    assert!(app.command_palette.is_active());
    app.run_builtin(BuiltinAction::NextChat);
    assert!(!app.command_palette.is_active());
}

#[test]
fn submitting_clears_the_draft_of_its_own_chat() {
    let mut app = streaming_app();
    let (child, child_input) = spawn_input_child(&mut app, TASK_ID, SUBAGENT_NAME);
    app.update(Msg::Paste(TYPED_DRAFT.into()));
    focus_chat(&mut app, 1, &child);
    app.update(Msg::Paste(UNSENT_DRAFT.into()));
    app.persist_input();
    app.refresh_session_projection();
    let typed = app.session_projection();
    assert_eq!(
        typed.draft(Some(child.id())).map(Draft::text),
        Some(UNSENT_DRAFT)
    );

    app.update(Msg::Key(key(KeyCode::Enter)));
    assert_eq!(received_input(&child_input).message, UNSENT_DRAFT);
    app.refresh_session_projection();
    let sent = app.session_projection();
    assert_eq!(sent.draft(Some(child.id())).map(Draft::text), None);
    assert_eq!(sent.draft(None).map(Draft::text), Some(TYPED_DRAFT));
}

#[test_case(false; "idle_root")]
#[test_case(true; "busy_root")]
fn focused_agent_status_independent_of_root(root_busy: bool) {
    let mut app = app_with_active_subagent();
    app.status = if root_busy {
        Status::Streaming
    } else {
        Status::Idle
    };
    assert!(app.focused_streaming());
    app.chats[1].finish();
    assert!(!app.focused_streaming());
}

#[test_case(40, 12; "small")]
#[test_case(100, 35; "large")]
fn focused_agent_render_layout_matrix(width: u16, height: u16) {
    let mut app = app_with_subagent();
    let area = Rect::new(0, 0, width, height);
    let [main, child] = [0, 1].map(|chat| {
        app.active_chat = chat;
        app.sync_focused_queue();
        app.input_box.set_input("shared\nmultiline".into());
        app.layout_geometry(area)
    });
    assert_eq!(
        (main.0, main.1, main.2, main.3),
        (child.0, child.1, child.2, child.3)
    );
    let rows = rendered_rows(&mut app, width, height);
    assert!(rows.iter().any(|row| row.contains("shared")));
}

#[test_case(80, 24 ; "compact")]
#[test_case(140, 40 ; "large")]
fn normalized_focused_render_matrix(width: u16, height: u16) {
    for surface in [
        RenderSurface::Draft,
        RenderSurface::Panel,
        RenderSurface::Permission,
        RenderSurface::Question,
        RenderSurface::Plan,
    ] {
        for root_busy in [false, true] {
            for selected_busy in [false, true] {
                for closed in [false, true] {
                    if closed && (selected_busy || matches!(surface, RenderSurface::Plan)) {
                        continue;
                    }
                    let mut panels = Vec::new();
                    for child in [false, true] {
                        let mut app = test_app();
                        let mode = if matches!(surface, RenderSurface::Plan) {
                            makima_agent::AgentMode::Plan("matrix-plan.md".into())
                        } else {
                            makima_agent::AgentMode::Build
                        };
                        let (target, rx) =
                            spawn_input_child_with_mode(&mut app, TASK_ID, "matrix-agent", mode);
                        let config = target.effective_config().unwrap().unwrap();
                        commit_root_model(&app, config.model.clone());
                        if child {
                            bind_actor_target(&app, target.clone());
                        }
                        app.status = if if child { root_busy } else { selected_busy } {
                            Status::Streaming
                        } else {
                            Status::Idle
                        };
                        app.active_chat = usize::from(child);
                        if !selected_busy {
                            app.chats[1].finish();
                        }
                        app.sync_focused_queue();
                        if child && selected_busy {
                            type_and_submit(&mut app, "active");
                            received_input(&rx);
                        }
                        app.input_box.set_input("shared draft\nsecond line".into());
                        with_image(&mut app);
                        app.last_input = None;
                        match surface {
                            RenderSurface::Draft => {}
                            RenderSurface::Panel => {
                                let (tx, _rx) = flume::unbounded();
                                let (_cmd_tx, cmd_rx) = flume::unbounded();
                                app.float_mgr.open(
                                    Arc::new(makima_agent::SharedBuf::new()),
                                    makima_lua::FloatConfig {
                                        split: makima_lua::Split::Panel,
                                        height: makima_lua::Dimension::Abs(3),
                                        ..Default::default()
                                    },
                                    false,
                                    tx,
                                    cmd_rx,
                                );
                            }
                            RenderSurface::Permission => {
                                let mut demand = bash_perm_demand();
                                let asker = app.chats[app.active_chat].agent_id.unwrap();
                                demand.perm.as_mut().unwrap().ask =
                                    shown_key(&AnswerRouter::default().register(asker));
                                assert!(!app.begin_input_demand(demand));
                                assert!(app.permission_active());
                            }
                            RenderSurface::Question => {
                                let (active, _events, _commands) =
                                    open_question_win(&mut app, true);
                                assert!(active);
                                assert!(app.question_active());
                            }
                            RenderSurface::Plan => {
                                set_root_mode(&mut app, Mode::Plan);
                                app.state.plan = PlanState::Drafting("matrix-plan.md".into());
                                app.plan_form.on_plan_ready();
                                assert!(app.plan_form_active());
                            }
                        }
                        if closed {
                            follow_agents(&mut app);
                            target.close_subtree().unwrap();
                        }
                        let rows = rendered_rows(&mut app, width, height);
                        let geometry = app.layout_geometry(Rect::new(0, 0, width, height));
                        let bottom = geometry.1;
                        let start = geometry
                            .4
                            .rect(makima_lua::Split::Below)
                            .map_or(bottom.y, |below| bottom.y.min(below.y));
                        let panel: Vec<_> = rows
                            .into_iter()
                            .skip(start as usize)
                            .take(geometry.2.y.saturating_sub(start) as usize)
                            .map(|row| row.trim_end().to_owned())
                            .collect();
                        assert!(!panel.is_empty());
                        panels.push(panel);
                    }
                    assert_eq!(
                        panels[0], panels[1],
                        "{surface:?}: root_busy={root_busy}, selected_busy={selected_busy}, closed={closed}"
                    );
                }
            }
        }
    }
}

#[test_case(false, false ; "both_idle")]
#[test_case(false, true ; "child_busy")]
#[test_case(true, false ; "root_busy")]
#[test_case(true, true ; "both_busy")]
fn subagent_view_does_not_leak_root_state(root_busy: bool, child_busy: bool) {
    const CHILD_MODEL: &str = "child-model";
    let mut app = with_subagent(
        if root_busy {
            streaming_app()
        } else {
            test_app()
        },
        TASK_ID,
    );
    app.status = if root_busy {
        Status::Streaming
    } else {
        Status::error()
    };
    app.run_model = Some(ModelId::new(TEST_MODEL_PROVIDER, "old-root-model"));
    app.chats[1].model_id = Some(ModelId::new(TEST_MODEL_PROVIDER, CHILD_MODEL));
    if !child_busy {
        app.chats[1].finish();
    }
    assert_eq!(agent_view(&app, 0).model.switch_queued, root_busy);
    app.active_chat = 1;
    let child = agent_view(&app, 1);
    assert!(!child.model.switch_queued);
    assert!(child.model.id.ends_with(CHILD_MODEL), "{}", child.model.id);
    assert_eq!(
        child.status == AgentStatus::Streaming,
        child_busy,
        "{:?}",
        child.status
    );
    assert_eq!(app.focused_streaming(), child_busy);
}

#[test]
fn viewed_agent_cancel_is_local() {
    let (mut app, _input_rx) = app_with_subagent_actor(TASK_ID);
    app.chats[1].settle();
    let child_count = app.chats[1].message_count();
    let agent_id = app.chats[1].agent_id.unwrap();
    let root = register_root_answer(&mut app);
    let child = register_answer(&app, agent_id);
    let other_child_ask = register_answer(&app, agent_id);
    for pending in [&child, &root, &other_child_ask] {
        ask(
            &mut app,
            AgentEvent::AuthRequired { ask: pending.key() },
            None,
        );
    }

    app.handle_cancel();
    drop((child, other_child_ask));
    deliver_news(&mut app);

    assert_eq!(app.pending_auth.len(), 1);
    assert_eq!(app.pending_auth.front(), Some(&shown_key(&root)));
    assert_eq!(app.chats[1].message_count(), child_count);
    assert!(!app.chats[1].is_finished());
    assert!(app.observed_live_agents.contains(&agent_id));
}

#[test]
fn child_consumption_renders_user_bubble() {
    let mut app = app_with_subagent();
    app.update(subagent_msg(
        AgentEvent::QueueItemConsumed {
            text: "consumed child input".into(),
            images: Vec::new(),
            mcp_startup_notice: None,
            already_displayed: false,
        },
        TASK_ID,
        Some("research"),
    ));
    assert_eq!(app.chats[1].last_message_text(), "consumed child input");
    assert_eq!(app.chats[1].last_message_role(), Some(&DisplayRole::User));
}

#[test]
fn shell_output_renders_in_original_agent_after_focus_switch() {
    const OUTPUT: &str = "shell output after focus switch";
    let (mut app, _input_rx) = app_with_subagent_actor(TASK_ID);
    app.update(Msg::Paste(format!("! echo {}", OUTPUT.replace(' ', "  "))));
    app.update(Msg::Key(key(KeyCode::Enter)));
    app.active_chat = 0;
    let deadline = Instant::now() + SETTLE_TIMEOUT;
    while app.chats[1].in_progress_count() > 0 || !app.shell.active_ids().is_empty() {
        assert!(Instant::now() < deadline, "the command goes on");
        while let Some(news) = app.queue.session().and_then(SessionClient::try_next_shell) {
            app.handle_shell_event(news.into());
        }
        app.hear_lines();
        std::thread::yield_now();
    }
    assert!(!rendered_rows(&mut app, 100, 30).join("\n").contains(OUTPUT));
    app.active_chat = 1;
    let screen = rendered_rows(&mut app, 100, 30).join("\n");
    assert!(screen.contains(OUTPUT), "{screen}");
}

#[test]
fn double_esc_in_subagent_cancels_subagent() {
    let mut app = app_with_active_subagent();
    app.last_esc = Some(Instant::now());
    let actions = app.update(Msg::Key(key(KeyCode::Esc)));
    assert!(actions.is_empty());
    assert!(!app.chats[1].is_finished());
}

#[test]
fn single_or_stale_esc_in_subagent_notifies() {
    let mut app = app_with_active_subagent();
    let actions = app.update(Msg::Key(key(KeyCode::Esc)));
    assert!(actions.is_empty());
    assert_eq!(app.last_notice().unwrap(), FLASH_CANCEL);

    app.last_esc = Some(Instant::now().checked_sub(Duration::from_secs(10)).unwrap());
    let actions = app.update(Msg::Key(key(KeyCode::Esc)));
    assert!(actions.is_empty());
    assert!(!app.chats[1].is_finished());
}

#[test]
fn esc_in_main_chat_with_active_subagent_no_cancel() {
    let mut app = app_with_subagent();
    assert_eq!(app.active_chat, 0);
    app.last_esc = Some(Instant::now());
    let actions = app.update(Msg::Key(key(KeyCode::Esc)));
    assert_eq!(actions.len(), 1);
    assert!(matches!(&actions[0], Action::CancelAgent));
}

#[test]
fn cancel_subagent_retains_live_observation() {
    let mut app = app_with_subagent();
    assert!(!app.observed_live_agents.is_empty());
    app.run_builtin(BuiltinAction::NextChat);
    assert_eq!(app.active_chat, 1);
    app.last_esc = Some(Instant::now());
    let agent_id = app.chats[app.active_chat].agent_id.unwrap();
    app.update(Msg::Key(key(KeyCode::Esc)));
    assert!(app.observed_live_agents.contains(&agent_id));
}

#[test]
fn multiple_subagents_cancel_one_other_unaffected() {
    let mut app = app_with_subagent_id(TASK_ID);
    app.update(subagent_msg(
        AgentEvent::TextDelta { text: "y".into() },
        "task2",
        Some("build"),
    ));
    assert_eq!(app.chats.len(), 3);

    app.active_chat = *app.chat_index.get("task2").unwrap();
    app.last_esc = Some(Instant::now());
    let actions = app.update(Msg::Key(key(KeyCode::Esc)));

    assert!(actions.is_empty());
    let task1_idx = *app.chat_index.get(TASK_ID).unwrap();
    assert!(!app.chats[task1_idx].is_finished());
    assert!(!app.chats[app.active_chat].is_finished());
}

#[test]
fn double_esc_in_finished_subagent_noop() {
    let mut app = app_with_active_subagent();
    finish_subagent_task(&mut app, false);
    app.last_esc = Some(Instant::now());
    let actions = app.update(Msg::Key(key(KeyCode::Esc)));
    assert!(actions.is_empty());
}

#[test]
fn subagent_cancel_then_navigate_back_main_unaffected() {
    let mut app = app_with_active_subagent();
    app.last_esc = Some(Instant::now());
    app.update(Msg::Key(key(KeyCode::Esc)));
    assert!(!app.chats[1].is_finished());

    app.run_builtin(BuiltinAction::PrevChat);
    assert_eq!(app.active_chat, 0);
    assert_eq!(app.status, Status::Streaming);
    assert!(!app.chats[0].is_finished());
}

#[test]
fn reset_session_requests_replacement_without_mutating_the_current_session() {
    let mut app = test_app();
    app.edit_session_fixture(|session| session.push_message(Message::user(LIVE_AGENT_TEXT.into())));
    let old_id = app.session_projection().id;

    let actions = app.reset_session();
    assert!(matches!(
        actions[..],
        [Action::ReplaceSession(SessionReplacementKind::Reset)]
    ));
    assert_eq!(app.session_projection().id, old_id);

    assert_eq!(
        app.session_projection().root_history().unwrap().messages[0].user_text(),
        Some(LIVE_AGENT_TEXT)
    );
}

#[test]
fn load_session_requests_replacement_without_leaking_live_history() {
    let (_tmp, dir, _writer, mut app) = tempdir_app();
    let mut stored = AppSession::new(test_model().id, "/tmp/test");
    stored.push_message(Message::user(STORED_SESSION_TEXT.into()));
    stored.save(&dir).unwrap();

    app.edit_session_fixture(|session| session.push_message(Message::user(LIVE_AGENT_TEXT.into())));
    app.input_box.set_input(UNSENT_DRAFT.into());
    app.persist_input();
    app.refresh_session_projection();
    let live = app.session_projection();

    let actions = app.load_stored_session(stored.id);
    assert!(matches!(
        actions[..],
        [Action::ReplaceSession(SessionReplacementKind::Planning { id })] if id == stored.id
    ));
    assert!(Arc::ptr_eq(&app.session_projection(), &live));

    assert_eq!(
        app.session_projection().draft(None).map(Draft::text),
        Some(UNSENT_DRAFT)
    );
    assert_eq!(
        app.session_projection().root_history().unwrap().messages[0].user_text(),
        Some(LIVE_AGENT_TEXT)
    );
}

#[test_case(false; "typed_draft")]
#[test_case(true; "deleted_draft")]
fn draft_mutations_reach_disk(delete: bool) {
    let (_tmp, dir, writer, mut app) = tempdir_app();
    for c in TYPED_DRAFT.chars() {
        app.update(Msg::Key(key(KeyCode::Char(c))));
    }
    app.persist_input();
    app.refresh_session_projection();
    if delete {
        for _ in TYPED_DRAFT.chars() {
            app.update(Msg::Key(key(KeyCode::Backspace)));
        }
    }
    app.persist_input();
    let id = app.session_projection().id;
    drain_writer(app, writer);
    let loaded = AppSession::load(id, &dir).unwrap();
    assert_eq!(
        loaded.meta.input_draft.as_deref(),
        (!delete).then_some(TYPED_DRAFT)
    );
    assert!(loaded.messages().is_empty());
}

#[test]
fn draft_is_saved_once_typing_pauses() {
    const TICK: Duration = Duration::from_millis(1);
    let mut app = test_app();
    let start = Instant::now();
    let edited = start + DRAFT_SAVE_PAUSE - TICK;
    app.update(Msg::Paste(TYPED_DRAFT.into()));
    app.persist_typing(start);
    app.update(Msg::Paste(UNSENT_DRAFT.into()));
    app.persist_typing(edited);
    app.persist_typing(edited + DRAFT_SAVE_PAUSE - TICK);
    assert!(!app.refresh_session_projection(), "saved while typing");

    app.persist_typing(edited + DRAFT_SAVE_PAUSE);
    assert!(app.refresh_session_projection());
    let typed = format!("{TYPED_DRAFT}{UNSENT_DRAFT}");
    assert_eq!(
        app.session_projection().draft(None).map(Draft::text),
        Some(typed.as_str())
    );
}

/// A crash loses at most what one second of typing adds, and a second of
/// typing adds at most two records to the log.
#[test]
fn typing_without_a_pause_is_saved_about_once_a_second() {
    const KEYS_PER_SECOND: u32 = 20;
    const SECONDS: u32 = 10;
    let mut app = test_app();
    let start = Instant::now();
    let (mut saves, mut unsaved_keys) = (0, 0);
    for typed in 1..=KEYS_PER_SECOND * SECONDS {
        app.update(Msg::Key(key(KeyCode::Char('x'))));
        app.persist_typing(start + Duration::from_secs(1) / KEYS_PER_SECOND * typed);
        saves += u32::from(app.refresh_session_projection());
        let saved = app
            .session_projection()
            .draft(None)
            .map_or(0, |draft| draft.text().len());
        unsaved_keys = unsaved_keys.max(typed - saved as u32);
    }
    assert!(unsaved_keys <= KEYS_PER_SECOND, "{unsaved_keys} keys");
    assert!((SECONDS..=2 * SECONDS).contains(&saves), "{saves} saves");
}

/// The chat left behind is not the one the next pause in typing is about.
#[test]
fn switching_chats_saves_the_draft_at_once() {
    let mut app = app_with_subagent();
    app.update(Msg::Paste(TYPED_DRAFT.into()));
    app.run_builtin(BuiltinAction::NextChat);
    app.refresh_session_projection();
    assert_eq!(
        app.session_projection().draft(None).map(Draft::text),
        Some(TYPED_DRAFT)
    );
}

#[test]
fn drafts_of_every_chat_survive_a_reopen() {
    let mut app = test_app();
    let root = bind_test_session_root(&mut app);
    register_restored_child(&mut app, AgentId::generate(), root, TASK_ID, SUBAGENT_NAME);
    app.restore_display();
    app.update(Msg::Paste(TYPED_DRAFT.into()));
    app.run_builtin(BuiltinAction::NextChat);
    app.update(Msg::Paste(UNSENT_DRAFT.into()));
    app.persist_input();
    assert!(app.refresh_session_projection());
    app.run_builtin(BuiltinAction::PrevChat);
    app.persist_input();
    assert!(!app.refresh_session_projection(), "a switch wrote a draft");

    let saved = app.session_fixture();
    let mut app = test_app();
    app.set_session_fixture(&saved);
    app.restore_resumed_session();
    assert_eq!(app.input_box.buffer.value(), TYPED_DRAFT);
    app.run_builtin(BuiltinAction::NextChat);
    assert_eq!(app.input_box.buffer.value(), UNSENT_DRAFT);
}

#[test]
fn saved_draft_follows_ctrl_c_and_its_undo() {
    let mut app = test_app();
    for (msg, expected) in [
        (Msg::Paste(TYPED_DRAFT.into()), Some(TYPED_DRAFT)),
        (Msg::Key(kb::QUIT.to_key_event()), None),
        (Msg::Key(kb::UNDO.to_key_event()), Some(TYPED_DRAFT)),
    ] {
        app.update(msg);
        app.persist_input();
        app.refresh_session_projection();
        assert_eq!(
            app.session_projection().draft(None).map(Draft::text),
            expected
        );
    }
}

#[test_case(None, TYPED_DRAFT; "untouched")]
#[test_case(Some('!'), EDITED_STORED_PROMPT; "edited")]
fn recalled_prompt_is_the_draft_only_once_edited(edit: Option<char>, draft: &str) {
    let mut app = app_with_subagent();
    app.input_box.record_and_discard(STORED_PROMPT.into());
    app.update(Msg::Paste(TYPED_DRAFT.into()));
    app.update(Msg::Key(key(KeyCode::Up)));
    assert_eq!(app.input_box.buffer.value(), STORED_PROMPT);
    if let Some(edit) = edit {
        app.update(Msg::Key(key(KeyCode::Char(edit))));
    }
    app.persist_input();
    app.refresh_session_projection();
    assert_eq!(
        app.session_projection().draft(None).map(Draft::text),
        Some(draft)
    );

    let shown = app.input_box.buffer.value();
    app.run_builtin(BuiltinAction::NextChat);
    app.persist_input();
    assert!(!app.refresh_session_projection(), "a switch wrote a draft");
    app.run_builtin(BuiltinAction::PrevChat);
    assert_eq!(app.input_box.buffer.value(), shown);
}

#[test]
fn unchanged_input_does_not_replace_projection() {
    let mut app = test_app();
    app.input_box.set_input(TYPED_DRAFT.into());
    app.persist_input();
    assert!(app.refresh_session_projection());
    let before = app.session_projection();
    app.persist_input();
    assert!(!app.refresh_session_projection());
    assert!(Arc::ptr_eq(&before, &app.session_projection()));
}

#[test]
fn turn_end_keeps_running_and_finished_subagents() {
    let mut app = streaming_app();
    for (task_id, name) in [
        (FINISHED_TASK_ID, "finished child"),
        (UNFINISHED_TASK_ID, "open child"),
    ] {
        app.update(subagent_msg(
            AgentEvent::TextDelta { text: "x".into() },
            task_id,
            Some(name),
        ));
    }
    finish_subagent(&mut app, FINISHED_TASK_ID, false);

    app.update(done_event());

    let finished = app.chat_index[FINISHED_TASK_ID];
    let running = app.chat_index[UNFINISHED_TASK_ID];
    assert_ne!(finished, running);
    assert!(app.chats[finished].is_finished());
    assert!(!app.chats[running].is_finished());
}

#[test]
fn run_builtin_file_picker_opens_modal() {
    let mut app = test_app();
    assert!(app.run_builtin(BuiltinAction::FilePicker).is_empty());
    assert!(app.file_picker.is_open());
}
