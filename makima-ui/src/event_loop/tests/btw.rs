use super::bars::{draw, load_builtins, publish, row};
use super::focus::select_restored_chat;
use super::*;
use crate::app::tests::settle_command_palette;
use makima_agent::test_util::TINY_PNG;
use makima_agent::{ImageMediaType, ImageSource};

const BTW_PLUGIN: &str = "btw";
const PROMPT: &str = "fix the build";
const COMMAND: &str = "/btw why does it fail?";
const QUESTION: &str = "why does it fail?";
const QUESTION_ROW: &str = "Q: why does it fail?";
const ANSWER_START: &str = "a missing";
const ANSWER_END: &str = " import";
const ANSWER: &str = "a missing import";
const TURN_REPLY: &str = "the build is fixed";
const NO_AGENT: &str = "this chat has no agent to ask";
const WIDTH: u16 = 100;

/// A request whose reply streams what the test sends as {text}, and ends when
/// the test drops it.
struct StreamedRequest {
    messages: Vec<Message>,
    text: flume::Sender<&'static str>,
}

struct StreamingProvider(flume::Sender<StreamedRequest>);

impl Provider for StreamingProvider {
    fn stream_message<'a>(
        &'a self,
        _: &'a Model,
        messages: &'a [Message],
        _: &'a str,
        _: &'a serde_json::Value,
        events: &'a flume::Sender<makima_providers::ProviderEvent>,
        _: ModelSettings,
        _: Option<&'a SessionRef>,
        _: &'a Invocation,
        _: RequestDelivery,
    ) -> BoxFuture<'a, Result<StreamResponse, AgentError>> {
        Box::pin(async move {
            let (text, deltas) = flume::unbounded();
            self.0
                .send(StreamedRequest {
                    messages: messages.to_vec(),
                    text,
                })
                .unwrap();
            let mut reply = String::new();
            while let Ok(delta) = deltas.recv_async().await {
                reply.push_str(delta);
                events
                    .send(makima_providers::ProviderEvent::TextDelta { text: delta.into() })
                    .unwrap();
            }
            Ok(StreamResponse {
                message: assistant_text(&reply),
                usage: TokenUsage::default(),
                stop_reason: Some(makima_providers::StopReason::EndTurn),
            })
        })
    }
}

fn assistant_text(text: &str) -> Message {
    Message {
        role: Role::Assistant,
        content: vec![ContentBlock::Text { text: text.into() }],
        ..Default::default()
    }
}

/// The TUI with the bundled `/btw`, as its user sees and drives it.
struct Tui<'a, 't> {
    event_loop: &'a mut EventLoop<'t>,
    keyboard: flume::Sender<Event>,
    requests: flume::Receiver<StreamedRequest>,
}

fn with_tui(test: impl FnOnce(Tui<'_, '_>)) {
    let (requests_tx, requests) = flume::unbounded();
    let mut harness = RuntimeHarness::new();
    load_builtins(&mut harness, &[BTW_PLUGIN]);
    run_event_loop_with_host(
        harness,
        |harness| {
            let provider = PreparedProvider {
                model: crate::components::test_model(),
                provider: Arc::new(StreamingProvider(requests_tx)),
            };
            harness
                .ctx()
                .spawn_runtime_with_provider(harness.session(), Some(provider))
                .unwrap()
        },
        |event_loop, host| {
            let (keyboard, keys) = flume::unbounded();
            event_loop.input = InputReader::from_receiver(keys);
            event_loop.ui_action_rx = host.ui_action_rx();
            host.event_handle()
                .install_orchestration_services(event_loop.orchestration.clone());
            publish(event_loop, host);
            test(Tui {
                event_loop,
                keyboard,
                requests,
            });
        },
    );
}

impl Tui<'_, '_> {
    fn press(&self, code: KeyCode) {
        let key = crate::components::key(code);
        self.keyboard.send(Event::Key(key)).unwrap();
    }

    fn enter(&mut self, text: &str) {
        for character in text.chars() {
            self.press(KeyCode::Char(character));
        }
        self.shows(text);
        settle_command_palette(&mut self.event_loop.sessions[0].app);
        self.press(KeyCode::Enter);
    }

    /// Runs the loop and draws its frames until {done} yields a value.
    fn run_until<T>(
        &mut self,
        what: &str,
        mut done: impl FnMut(&mut Self, &str) -> Option<T>,
    ) -> T {
        let deadline = Instant::now() + PUMP_TIMEOUT;
        loop {
            self.event_loop.sync_orchestration();
            let _ = self.event_loop.tick();
            while let Some(wake) = self.event_loop.next_wake(Duration::ZERO) {
                self.event_loop.handle_wake(wake).unwrap();
            }
            let frame = draw(&mut self.event_loop.sessions[0].app, WIDTH);
            let rows: Vec<_> = (0..frame.area.height).map(|y| row(&frame, y)).collect();
            let screen = rows.join("\n");
            if let Some(value) = done(self, &screen) {
                return value;
            }
            assert!(
                Instant::now() < deadline,
                "timed out: {what}\n{screen}\nnotice: {:?}",
                self.event_loop.sessions[0].app.last_notice()
            );
            std::thread::yield_now();
        }
    }

    fn shows(&mut self, text: &str) {
        self.run_until(text, |_, screen| screen.contains(text).then_some(()));
    }

    fn hides(&mut self, text: &str) {
        self.run_until(text, |_, screen| (!screen.contains(text)).then_some(()));
    }

    fn request(&mut self) -> StreamedRequest {
        self.run_until("a provider request", |tui, _| tui.requests.try_recv().ok())
    }

    fn conversation(&self) -> Vec<Message> {
        let (manager, root) = self.event_loop.sessions[0].handles.manager_and_root();
        manager.actor(root).unwrap().committed_history().to_vec()
    }
}

/// The question takes the image of the input box with it. Its answer streams
/// into a window over the running turn, which goes on after Esc, and only the
/// turn is in the conversation.
#[test]
fn btw_shows_its_answer_during_a_turn() {
    with_tui(|mut tui| {
        tui.enter(PROMPT);
        let turn = tui.request();
        let image = ImageSource::new(ImageMediaType::Png, Arc::from(TINY_PNG));
        tui.event_loop.sessions[0]
            .app
            .input_box
            .attach_image(image.clone());
        tui.enter(COMMAND);
        let btw = tui.request();
        assert!(tui.event_loop.sessions[0].app.input_box.is_empty());
        let (question, conversation) = btw.messages.split_last().unwrap();
        assert_eq!(conversation, turn.messages);
        assert!(matches!(
            question.content.as_slice(),
            [ContentBlock::Image { source }, ContentBlock::Text { text }]
                if *source == image && text.ends_with(QUESTION)
        ));

        tui.shows(QUESTION_ROW);
        btw.text.send(ANSWER_START).unwrap();
        tui.shows(ANSWER_START);
        btw.text.send(ANSWER_END).unwrap();
        drop(btw);
        tui.shows(ANSWER);
        tui.press(KeyCode::Esc);
        tui.hides(QUESTION_ROW);

        turn.text.send(TURN_REPLY).unwrap();
        drop(turn);
        tui.shows(TURN_REPLY);
        tui.run_until("the turn to end", |tui, screen| {
            assert!(!screen.contains(ANSWER));
            let app = &tui.event_loop.sessions[0].app;
            matches!(app.status, Status::Idle).then_some(())
        });
        let conversation = tui.conversation();
        assert_eq!(conversation[1..], [assistant_text(TURN_REPLY)]);
        assert_eq!(conversation[0].user_text(), Some(PROMPT));
    });
}

#[test]
fn closing_the_btw_window_drops_its_request() {
    with_tui(|mut tui| {
        tui.enter(COMMAND);
        let btw = tui.request();
        btw.text.send(ANSWER_START).unwrap();
        tui.shows(ANSWER_START);
        tui.press(KeyCode::Esc);
        tui.hides(QUESTION_ROW);
        tui.run_until("the request to end", |_, _| {
            btw.text.is_disconnected().then_some(())
        });
        assert!(tui.conversation().is_empty());
    });
}

/// The harness closes the session, and fails if an agent outlives that.
#[test]
fn closing_the_session_ends_a_running_question() {
    let mut question = None;
    with_tui(|mut tui| {
        tui.enter(COMMAND);
        question = Some(tui.request());
    });
    assert!(question.unwrap().text.is_disconnected());
}

#[test]
fn btw_on_a_chat_without_an_agent_is_an_error() {
    with_tui(|tui| {
        select_restored_chat(tui.event_loop);
        let runtime = Arc::clone(&tui.event_loop.ctx.command_runtime);
        let target = &tui.event_loop.sessions[0].app.command_target;
        runtime.dispatch_input(target, COMMAND.into());
        while tui.event_loop.sessions[0].app.last_notice().is_none() {
            let event = runtime.recv_timeout_for_test(SESSION_OP_TIMEOUT).unwrap();
            tui.event_loop.handle_command(event);
        }
        assert_eq!(
            tui.event_loop.sessions[0].app.last_notice(),
            Some(CommandError::Producer(NO_AGENT.into()).to_string().as_str())
        );
        assert!(tui.requests.is_empty());
    });
}
