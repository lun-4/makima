use std::io::{BufRead, BufReader, Cursor, Write};
use std::net::TcpListener;
use std::thread::{self, JoinHandle};

use ::image::{DynamicImage, ImageFormat};

use super::super::image_paste::IMAGE_NOT_SUPPORTED_MSG;
use super::*;
use crate::components::input::ImagePaste;
use crate::image::{ATTACHED_LIMIT_ERROR, MAX_IMAGE_BYTES};
use makima_lua::orchestration::ListedModel;
use makima_lua::{LoginNews, LoginPrompt};
use test_case::test_case;

const SHOT: &str = "shot.png";
const LINK_PREFIX: &str = "look ";
const LOOPBACK: &str = "127.0.0.1:0";
const PNG_SIZE: (u32, u32) = (3, 2);
const READ_WAIT: Duration = Duration::from_secs(30);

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
        app.image_paste_rx.push(rx.into());
        focus_chat(&mut app, other, &agents[other].0);
        tx.send(Ok(ImageSource::new(
            ImageMediaType::Png,
            Arc::from(TEST_IMAGE_DATA),
        )
        .into()))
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
    app.update(Msg::Key(key(KeyCode::Home)));

    let actions = type_and_submit(&mut app, "/new ");

    assert!(actions.is_empty());
    assert_eq!(app.last_notice(), Some(LOCAL_COMMAND_ATTACHMENTS_ERROR));
    assert_eq!(app.input_box.buffer.value(), "[Image 1]");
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
        app.image_paste_rx.push(rx.into());
        tx.send(Ok(large.clone().into())).unwrap();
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
    app.image_paste_rx.push(rx.into());
    app.update(Msg::Paste("look at it".into()));
    assert!(app.press_enter().is_empty());
    assert_eq!(app.input_box.buffer.value(), "look at it");

    tx.send(Ok(ImageSource::new(
        ImageMediaType::Png,
        Arc::from(TEST_IMAGE_DATA),
    )
    .into()))
        .unwrap();
    assert_eq!(app.poll_image_paste(), Dirty::YES);
    app.press_enter();
    assert_eq!(app.input_box.buffer.value(), "");
    assert!(
        app.input_box.take_pending_images().is_empty(),
        "it went along"
    );
}

/// What a text field sends for {text}, one key at a time.
fn type_text(app: &mut App, text: &str) {
    for c in text.chars() {
        app.update(Msg::Key(key(KeyCode::Char(c))));
    }
}

/// Waits for every image that is read, and attaches it.
fn finish_reading(app: &mut App) {
    for paste in mem::take(&mut app.image_paste_rx) {
        let result = paste
            .reading
            .recv_timeout(READ_WAIT)
            .expect("the image is read");
        let (read, reading) = flume::bounded(1);
        read.send(result).unwrap();
        app.image_paste_rx.push(ImagePaste { reading, ..paste });
    }
    assert_eq!(app.poll_image_paste(), Dirty::YES);
}

fn png_bytes() -> Vec<u8> {
    let mut bytes = Cursor::new(Vec::new());
    let (width, height) = PNG_SIZE;
    DynamicImage::new_rgba8(width, height)
        .write_to(&mut bytes, ImageFormat::Png)
        .unwrap();
    bytes.into_inner()
}

/// Answers one request with {body}, once {go} lets it, and gives the address
/// of {SHOT} on it. The guard lets it through when {allowed}.
fn serve_once(body: Vec<u8>, go: flume::Receiver<()>, allowed: bool) -> (String, JoinHandle<()>) {
    let listener = TcpListener::bind(LOOPBACK).unwrap();
    let authority = listener.local_addr().unwrap().to_string();
    let allowlist = if allowed {
        vec![authority.clone()]
    } else {
        Vec::new()
    };
    makima_lua::set_allowed_private_hosts(&allowlist);
    let server = thread::spawn(move || {
        let Ok((stream, _)) = listener.accept() else {
            return;
        };
        let mut reader = BufReader::new(stream);
        let mut line = String::new();
        while reader.read_line(&mut line).is_ok_and(|read| read > 2) {
            line.clear();
        }
        let _ = go.recv();
        let mut stream = reader.into_inner();
        let head = format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        );
        stream.write_all(head.as_bytes()).unwrap();
        stream.write_all(&body).unwrap();
    });
    (format!("http://{authority}/{SHOT}"), server)
}

#[test]
fn a_path_pasted_for_a_model_without_vision_stays_text() {
    let (mut app, agents) = app_with_split_vision(true);
    focus_chat(&mut app, 0, &agents[0].0);
    app.update(Msg::Paste(IMAGE_PATH_PASTE.into()));
    assert!(app.image_paste_rx.is_empty());
    assert_eq!(app.input_box.buffer.value(), IMAGE_PATH_PASTE);
    assert_eq!(app.last_notice(), Some(IMAGE_NOT_SUPPORTED_MSG));
}

#[test]
fn a_relative_path_of_an_image_in_the_working_folder_is_attached() {
    let (dir, mut app, _) = completion_app();
    std::fs::write(dir.path().join(SHOT), png_bytes()).unwrap();
    app.update(Msg::Paste(SHOT.into()));
    finish_reading(&mut app);
    assert_eq!(app.input_box.buffer.value(), "[Image 1]");
    assert_eq!(app.input_box.image_name(0).as_deref(), Some(SHOT));
}

#[test]
fn a_typed_link_is_read_once_and_sending_waits_for_it() {
    let (go, wait) = flume::bounded(1);
    let (url, server) = serve_once(png_bytes(), wait, true);
    let link = format!("![]({url})");
    let mut app = test_app();
    type_text(&mut app, &format!("{LINK_PREFIX}{link}"));
    assert_eq!(
        app.image_paste_rx.len(),
        1,
        "the closing parenthesis reads it"
    );

    assert!(app.press_enter().is_empty());
    assert_eq!(app.last_notice(), Some(IMAGE_NOT_READ));
    go.send(()).unwrap();
    finish_reading(&mut app);
    server.join().unwrap();

    assert_eq!(
        app.input_box.buffer.value(),
        format!("{LINK_PREFIX}[Image 1]")
    );
    assert_eq!(app.input_box.image_name(0).as_deref(), Some(SHOT));
    app.input_box.remove_image(0);
    type_text(&mut app, &format!(" {link}"));
    assert!(
        app.image_paste_rx.is_empty(),
        "the same address is not read again"
    );
    assert_eq!(
        app.input_box.buffer.value(),
        format!("{LINK_PREFIX}[Image 1]")
    );
    assert_eq!(app.input_box.pending_images().len(), 1);
}

#[test]
fn a_pasted_link_is_read_and_a_link_in_recalled_text_is_not() {
    let (go, wait) = flume::bounded(1);
    let (url, server) = serve_once(png_bytes(), wait, true);
    let mut app = test_app();
    app.input_box.replace(Submission {
        text: format!("![]({url})"),
        images: Vec::new(),
    });
    assert!(app.image_paste_rx.is_empty());
    app.input_box.discard();
    go.send(()).unwrap();
    app.update(Msg::Paste(format!("![]({url})")));
    finish_reading(&mut app);
    server.join().unwrap();
    assert_eq!(app.input_box.buffer.value(), "[Image 1]");
}

#[test_case(png_bytes(), false, "blocked" ; "a_private_address")]
#[test_case(b"<html></html>".to_vec(), true, crate::image::NOT_AN_IMAGE ; "no_image")]
fn a_link_that_cannot_be_read_stays_text(body: Vec<u8>, allowed: bool, error: &str) {
    let (go, wait) = flume::bounded(1);
    let (url, server) = serve_once(body, wait, allowed);
    let mut app = test_app();
    let text = format!("{LINK_PREFIX}![]({url})");
    go.send(()).unwrap();
    type_text(&mut app, &text);
    finish_reading(&mut app);
    assert_eq!(app.input_box.buffer.value(), text);
    assert!(app.input_box.pending_images().is_empty());
    let notice = app.last_notice().unwrap_or_default();
    assert!(notice.contains(error), "{notice}");
    if allowed {
        server.join().unwrap();
    }
}

#[test]
fn a_click_opens_an_image_and_its_cross_removes_it() {
    let mut app = test_app();
    with_image(&mut app);
    let at = Position::new(0, 0);
    app.dispatch_click(ClickTarget::PromptImage(0), at);
    assert!(app.image_viewer.is_open());
    app.update(Msg::Key(key(KeyCode::Esc)));
    assert!(!app.image_viewer.is_open());
    app.dispatch_click(ClickTarget::PromptImageRemove(0), at);
    assert!(app.input_box.pending_images().is_empty());
    assert_eq!(app.input_box.buffer.value(), "");
}

#[test]
fn the_same_link_twice_is_read_once_and_marked_twice() {
    let (go, wait) = flume::bounded(1);
    let (url, server) = serve_once(png_bytes(), wait, true);
    let mut app = test_app();
    app.update(Msg::Paste(format!("![]({url}) and ![]({url})")));
    assert_eq!(app.image_paste_rx.len(), 1);
    go.send(()).unwrap();
    finish_reading(&mut app);
    server.join().unwrap();
    assert_eq!(app.input_box.buffer.value(), "[Image 1] and [Image 1]");
    assert_eq!(app.input_box.pending_images().len(), 1);
}

/// The main chat and a subagent chat, both with a model that takes images.
fn app_with_two_chats() -> (App, [AgentRef; 2]) {
    let mut app = test_app();
    let root = selected_agent(&app);
    let (child, _) = spawn_input_child_under(
        &mut app,
        TASK_ID,
        SUBAGENT_NAME,
        AgentMode::Build,
        Some(root.clone()),
    );
    for agent in [&root, &child] {
        let model = Model {
            vision: Some(true),
            ..test_model()
        };
        commit_model(&agent.actor().unwrap(), model);
    }
    app.hear_until_now();
    (app, [root, child])
}

#[test]
fn a_link_in_another_chat_is_read_for_that_chat() {
    let (_go, wait) = flume::bounded(1);
    let (url, _server) = serve_once(png_bytes(), wait, true);
    let (mut app, [root, child]) = app_with_two_chats();
    let link = format!("{LINK_PREFIX}![]({url})");
    type_text(&mut app, &link);
    assert_eq!(app.image_paste_rx.len(), 1);
    focus_chat(&mut app, 1, &child);
    type_text(&mut app, &link);
    assert_eq!(app.image_paste_rx.len(), 1, "a reading of its own");
    focus_chat(&mut app, 0, &root);
    assert_eq!(app.image_paste_rx[0].links, [format!("![]({url})")]);
}

#[test]
fn a_link_that_is_read_neither_holds_back_ctrl_v_nor_a_message_without_it() {
    let (_go, wait) = flume::bounded(1);
    let (url, _server) = serve_once(png_bytes(), wait, true);
    let mut app = test_app();
    type_text(&mut app, &format!("{LINK_PREFIX}![]({url})"));
    app.run_builtin(BuiltinAction::PasteImage);
    assert_eq!(app.image_paste_rx.len(), 2, "the clipboard is read too");
    app.image_paste_rx.retain(|paste| paste.url.is_some());

    app.input_box.set_input(LINK_PREFIX.into());
    app.press_enter();
    assert!(app.image_paste_rx.is_empty(), "the link went");
    assert_ne!(app.last_notice(), Some(IMAGE_NOT_READ));
}

#[test]
fn a_prompt_that_starts_with_a_link_is_no_shell_command() {
    let (_go, wait) = flume::bounded(1);
    let (url, _server) = serve_once(png_bytes(), wait, true);
    let mut app = test_app();
    type_text(&mut app, &format!("![]({url}) what is it"));
    assert!(app.press_enter().is_empty());
    assert_eq!(
        app.last_notice(),
        Some(IMAGE_NOT_READ),
        "it waits for the image"
    );
}
