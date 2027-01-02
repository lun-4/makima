use super::*;
use crate::image::{ATTACHED_LIMIT_ERROR, MAX_IMAGE_BYTES};
use makima_lua::orchestration::ListedModel;
use makima_lua::{LoginNews, LoginPrompt};
use test_case::test_case;

#[test_case(Status::Idle      ; "idle")]
#[test_case(Status::Streaming ; "streaming")]
fn paste_works_regardless_of_status(status: Status) {
    let mut app = test_app();
    app.status = status;
    app.update(Msg::Paste("pasted".into()));
    assert_eq!(app.input_box.buffer.value(), "pasted");
}

#[test]
fn ordinary_paste_synchronizes_argument_completion() {
    let dir = StateDir::from_path(env::temp_dir());
    let handle = makima_lua::LuaPort::disconnected_for_test();
    let (registry, _producer) = lua_registry(TestLuaCommand {
        handle,
        name: Arc::from("/deploy"),
        plugin: Arc::from("deploy"),
        max_args: Some(1),
        completion: true,
    });
    let mut app = build_app_with_registry(dir.clone(), None, registry);
    let generation = app.command_palette.argument_generation();

    app.update(Msg::Paste("/deploy staging".into()));
    settle_command_palette(&mut app);

    assert!(app.command_palette.argument_generation() > generation);
}

#[test_case("a\rb\rc",       "a\nb\nc"       ; "bare_cr")]
#[test_case("a\r\nb\r\nc",   "a\nb\nc"       ; "crlf")]
#[test_case("a\r\nb\rc\nd",  "a\nb\nc\nd"    ; "mixed")]
fn paste_normalizes_line_endings(input: &str, expected: &str) {
    let mut app = test_app();
    app.update(Msg::Paste(input.into()));
    assert_eq!(app.input_box.buffer.value(), expected);
}

#[test]
fn paste_file_path_triggers_image_load() {
    let mut app = test_app();
    app.update(Msg::Paste(IMAGE_PATH_PASTE.into()));
    assert!(!app.image_paste_rx.is_empty());
    assert_eq!(app.input_box.buffer.value(), "");
}

/// The main chat and a subagent chat, where only one of the two models
/// accepts images.
fn app_with_split_vision(child_vision: bool) -> (App, [(AgentRef, bool); 2]) {
    let mut app = test_app();
    let root = selected_agent(&app);
    let (child, _) = spawn_input_child_under(
        &mut app,
        TASK_ID,
        SUBAGENT_NAME,
        AgentMode::Build,
        Some(root.clone()),
    );
    let agents = [(root, !child_vision), (child, child_vision)];
    for (agent, vision) in &agents {
        commit_model(
            &agent.actor().unwrap(),
            Model {
                vision: Some(*vision),
                ..test_model()
            },
        );
    }
    app.hear_until_now();
    (app, agents)
}

#[test_case(true  ; "only_child_accepts_images")]
#[test_case(false ; "only_root_accepts_images")]
fn image_paste_starts_when_the_focused_model_accepts_images(child_vision: bool) {
    let (mut app, agents) = app_with_split_vision(child_vision);
    for (chat, (agent, vision)) in agents.iter().enumerate() {
        focus_chat(&mut app, chat, agent);
        app.update(Msg::Paste(IMAGE_PATH_PASTE.into()));
        assert_eq!(app.image_paste_rx.drain(..).count(), usize::from(*vision));
    }
}

#[test_case(true  ; "only_child_accepts_images")]
#[test_case(false ; "only_root_accepts_images")]
fn finished_image_read_waits_for_the_chat_it_was_pasted_in(child_vision: bool) {
    let (mut app, agents) = app_with_split_vision(child_vision);
    for (started, other) in [(0, 1), (1, 0)] {
        let (tx, rx) = flume::bounded(1);
        let (agent, vision) = &agents[started];
        focus_chat(&mut app, started, agent);
        app.image_paste_rx.push(rx);
        focus_chat(&mut app, other, &agents[other].0);
        tx.send(Ok(ImageSource::new(
            ImageMediaType::Png,
            Arc::from(TEST_IMAGE_DATA),
        )))
        .unwrap();
        assert_eq!(app.poll_image_paste(), Dirty::NO, "{QUIET}");
        focus_chat(&mut app, started, agent);
        assert_eq!(app.poll_image_paste(), Dirty::YES, "{OWED}");
        assert_eq!(
            app.input_box.take_pending_images().len(),
            usize::from(*vision)
        );
    }
}

#[test_case(true  ; "accepts_images")]
#[test_case(false ; "refuses_images")]
fn image_paste_in_a_dormant_chat_checks_the_model_it_wakes_with(child_vision: bool) {
    let (mut app, [(root, _), (child, _)]) = app_with_split_vision(child_vision);
    let model = model_id(MODEL_SPEC_GPT9);
    let models = ModelFacts::default();
    models.list_for_test(vec![ListedModel {
        id: model.clone(),
        provider_name: Arc::clone(&model.provider),
        tier: None,
        free: false,
        vision: child_vision,
        recent: false,
    }]);
    app.models = models;
    app.chats[1].model_id = Some(model);
    focus_chat(&mut app, 1, &child);
    root.manager()
        .detach_incarnation(&child.incarnation().unwrap())
        .unwrap();
    app.hear_until_now();
    assert!(app.focused_config().is_none());

    app.update(Msg::Paste(IMAGE_PATH_PASTE.into()));
    assert_eq!(app.image_paste_rx.len(), usize::from(child_vision));
}

#[test_case(false; "deferred_input_drawn_on_consumption")]
#[test_case(true; "displayed_input_not_drawn_twice")]
fn folded_tui_inputs_render_once_with_images(displayed: bool) {
    const TEXT: &str = "folded input with image";
    const IMAGE: &str = "dGVzdA==";
    let mut app = test_app();
    type_and_submit(&mut app, "initial");
    let images = vec![ImageSource::new(ImageMediaType::Png, Arc::from(IMAGE))];
    if displayed {
        app.main_chat().show_sent(TEXT.into(), images.clone(), 1);
    }
    app.update(agent_msg_with_run_id(
        AgentEvent::QueueItemConsumed {
            text: TEXT.into(),
            images,
            mcp_startup_notice: Some(2),
            already_displayed: displayed,
        },
        app.run_id,
    ));
    let chat = app.main_chat();
    assert_eq!(chat.message_count(), 2);
    let message = chat.message_at(1).unwrap();
    assert_eq!(message.role, DisplayRole::User);
    assert_eq!(message.text, TEXT);
    assert_eq!(message.images.len(), 1);
    assert_eq!(message.images[0].data.as_ref(), IMAGE);
    assert_eq!(
        message.annotation,
        Some(format!("2 {MCP_SERVERS_NOT_READY}"))
    );
}

#[test]
fn confirmed_local_builtin_leaves_pending_images_in_the_input() {
    let mut app = test_app();
    with_image(&mut app);

    let actions = type_and_submit(&mut app, "/new");

    assert!(actions.is_empty());
    assert_eq!(app.last_notice(), Some(LOCAL_COMMAND_ATTACHMENTS_ERROR));
    assert_eq!(app.input_box.buffer.value(), "");
    assert_eq!(app.input_box.pending_images().len(), 1);
}

#[test_case(
    |app: &mut App| { set_root_mode(app, Mode::Plan); app.state.plan = PlanState::Drafting("test-plan.md".into()); app.plan_form.on_plan_ready(); app.read_asks(); },
    ""
    ; "consumed_by_plan_form"
)]
#[test_case(
    |app: &mut App| { open_tasks_picker(app); },
    ""
    ; "routed_to_open_picker"
)]
#[test_case(
    |app: &mut App| { app.update(Msg::Key(kb::SEARCH.to_key_event())); },
    ""
    ; "routed_to_search_modal"
)]
#[test_case(
    |app: &mut App| {
        app.login_picker.hear_for_test(LoginNews::Asked {
            question: 1,
            prompt: LoginPrompt::Input { prompt: "Key".into(), secret: false, default: None },
        });
        app.update(Msg::Key(key(KeyCode::Enter)));
    },
    ""
    ; "kept_by_waiting_login"
)]
#[test_case(
    |app: &mut App| { app.login_picker.hear_for_test(LoginNews::Failed { message: "refused".into() }); },
    ""
    ; "kept_by_finished_login"
)]
#[test_case(
    |_: &mut App| {},
    "pasted"
    ; "falls_through_to_input"
)]
fn paste_routing(setup: fn(&mut App), expected_input: &str) {
    let mut app = test_app();
    setup(&mut app);
    app.update(Msg::Paste("pasted".into()));
    assert_eq!(app.input_box.buffer.value(), expected_input);
}

#[test]
fn an_image_too_many_is_refused_when_it_is_attached() {
    let mut app = test_app();
    let large = Arc::from("x".repeat(2 * MAX_IMAGE_BYTES));
    let large = ImageSource::new(ImageMediaType::Png, large);
    for taken in [1, 2, 2] {
        let (tx, rx) = flume::bounded(1);
        app.image_paste_rx.push(rx);
        tx.send(Ok(large.clone())).unwrap();
        assert_eq!(app.poll_image_paste(), Dirty::YES);
        assert_eq!(app.input_box.pending_images().len(), taken);
    }
    assert!(app.last_notice().unwrap().contains(ATTACHED_LIMIT_ERROR));
}

/// It would turn up in the message after that.
#[test]
fn a_message_stays_until_its_image_is_read() {
    let mut app = test_app();
    let (tx, rx) = flume::bounded(1);
    app.image_paste_rx.push(rx);
    app.update(Msg::Paste("look at it".into()));
    assert!(app.press_enter().is_empty());
    assert_eq!(app.input_box.buffer.value(), "look at it");

    tx.send(Ok(ImageSource::new(
        ImageMediaType::Png,
        Arc::from(TEST_IMAGE_DATA),
    )))
    .unwrap();
    assert_eq!(app.poll_image_paste(), Dirty::YES);
    app.press_enter();
    assert_eq!(app.input_box.buffer.value(), "");
    assert!(
        app.input_box.take_pending_images().is_empty(),
        "it went along"
    );
}
