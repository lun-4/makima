use super::*;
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
    let handle = makima_lua::EventHandle::disconnected_for_test();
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

#[test_case(false; "deferred_input_drawn_on_consumption")]
#[test_case(true; "displayed_input_not_drawn_twice")]
fn folded_tui_inputs_render_once_with_images(displayed: bool) {
    const TEXT: &str = "folded input with image";
    const IMAGE: &str = "dGVzdA==";
    let mut app = test_app();
    type_and_submit(&mut app, "initial");
    let images = vec![ImageSource::new(ImageMediaType::Png, Arc::from(IMAGE))];
    if displayed {
        app.main_chat()
            .show_user_message_with_notice(TEXT, images.clone(), None);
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
        message.annotation.as_deref(),
        Some("2 MCP servers are not ready; no MCP tools exposed")
    );
}

#[test]
fn confirmed_local_builtin_rejects_pending_images() {
    let mut app = test_app();
    with_image(&mut app);

    let actions = type_and_submit(&mut app, "/new");

    assert!(actions.is_empty());
    assert_eq!(
        app.status_bar.flash_text(),
        Some(LOCAL_COMMAND_ATTACHMENTS_ERROR)
    );
    assert!(app.input_box.is_empty());
}

#[test_case(
    |app: &mut App| { set_root_mode(app, Mode::Plan); app.state.plan = PlanState::Drafting("test-plan.md".into()); app.plan_form.on_plan_ready(); },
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
