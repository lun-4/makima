use super::bars::{HEIGHT, draw, load_builtins, publish, row};
use super::focus::select_restored_chat;
use super::*;
use crate::app::tests::settle_command_palette;
use crossterm::event::MouseEvent;
use makima_agent::test_util::TINY_PNG;
use makima_agent::{ImageMediaType, ImageSource, SharedBuf, SnapshotLine};
use makima_lua::{Dimension, FloatConfig};
use test_case::test_case;

const BTW_PLUGIN: &str = "btw";
const BARS_PLUGIN: &str = "bars";
const PROMPT: &str = "fix the build";
const COMMAND: &str = "/btw why does it fail?";
const QUESTION: &str = "why does it fail?";
const QUESTION_ROW: &str = "Q: why does it fail?";
const ANSWER_START: &str = "a missing";
const ANSWER_END: &str = " import";
const ANSWER: &str = "a missing import";
const TURN_REPLY: &str = "the build is fixed";
const RETRY: &str = "Connection error · retrying in ";
/// What a retry without a delay shows until its reply starts.
const FIRST_RETRY: &str = "Connection error · retrying in 0s (#1)";
const NO_AGENT: &str = "this chat has no agent to ask";
const WIDTH: u16 = 100;
const ITEM: &str = "item ";
/// The window, the first float of the session.
const FLOAT: u32 = 0;
/// The question and the empty row under it.
const QUESTION_ROWS: u32 = 2;

/// A request whose reply streams what the test sends as {text}, and ends when
/// the test drops it, with {failure} if the test sent one.
struct StreamedRequest {
    conversation: String,
    messages: Vec<Message>,
    text: flume::Sender<String>,
    failure: flume::Sender<AgentError>,
}

impl StreamedRequest {
    fn never_connects(self) {
        let failure = AgentError::Transport {
            message: String::new(),
            retry: Some(makima_providers::RetryKind::Connect),
        };
        self.failure.send(failure).unwrap();
    }
}

struct StreamingProvider {
    requests: flume::Sender<StreamedRequest>,
    /// The conversations that will never send another request.
    closed: flume::Sender<String>,
}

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
        invocation: &'a Invocation,
        delivery: RequestDelivery,
    ) -> BoxFuture<'a, Result<StreamResponse, AgentError>> {
        delivery.mark();
        Box::pin(async move {
            let (text, deltas) = flume::unbounded();
            let (failure, failed) = flume::bounded(1);
            self.requests
                .send(StreamedRequest {
                    conversation: invocation.conversation_id.to_string(),
                    messages: messages.to_vec(),
                    text,
                    failure,
                })
                .unwrap();
            let mut reply = String::new();
            while let Ok(delta) = deltas.recv_async().await {
                reply.push_str(&delta);
                events
                    .send(makima_providers::ProviderEvent::TextDelta { text: delta })
                    .unwrap();
            }
            if let Ok(failure) = failed.try_recv() {
                return Err(failure);
            }
            Ok(StreamResponse {
                message: assistant_text(&reply),
                usage: TokenUsage::default(),
                stop_reason: Some(makima_providers::StopReason::EndTurn),
            })
        })
    }

    fn end_conversation(
        &self,
        id: &str,
        reason: makima_providers::ConversationEnd,
    ) -> BoxFuture<'_, ()> {
        if reason == makima_providers::ConversationEnd::Closed {
            let _ = self.closed.send(id.into());
        }
        Box::pin(async {})
    }
}

fn assistant_text(text: &str) -> Message {
    Message {
        role: Role::Assistant,
        content: vec![ContentBlock::Text { text: text.into() }],
        ..Default::default()
    }
}

/// The TUI with the bundled `/btw` and bars, as its user sees and drives it.
struct Tui<'a, 't> {
    event_loop: &'a mut EventLoop<'t>,
    keyboard: flume::Sender<Event>,
    requests: flume::Receiver<StreamedRequest>,
    closed: flume::Receiver<String>,
}

fn with_tui(test: impl FnOnce(Tui<'_, '_>)) {
    with_tui_retrying_after(Duration::ZERO, test);
}

fn with_tui_retrying_after(delay: Duration, test: impl FnOnce(Tui<'_, '_>)) {
    let (requests_tx, requests) = flume::unbounded();
    let (closed_tx, closed) = flume::unbounded();
    let mut harness = RuntimeHarness::new();
    load_builtins(&mut harness, &[BTW_PLUGIN, BARS_PLUGIN]);
    harness.change_host(|ctx| {
        let retry = &mut ctx.timeouts.retry;
        (retry.base_delay, retry.max_delay) = (delay, delay);
    });
    let loopback = harness.connect_loopback();
    harness.ctx.as_mut().unwrap().worker = WorkerLink::unattached(loopback.actions());
    run_event_loop_with_host(
        harness,
        |harness| {
            let provider = PreparedProvider {
                model: crate::components::test_model(),
                provider: Arc::new(StreamingProvider {
                    requests: requests_tx,
                    closed: closed_tx,
                }),
            };
            harness
                .ctx()
                .spawn_runtime_with_provider(harness.session(), Some(provider))
                .unwrap()
        },
        |event_loop, host| {
            let (keyboard, keys) = flume::unbounded();
            event_loop.input = InputReader::from_receiver(keys);
            host.event_handle()
                .install_orchestration_services(event_loop.ctx.orchestration.clone());
            publish(event_loop, host);
            test(Tui {
                event_loop,
                keyboard,
                requests,
                closed,
            });
        },
    );
}

impl Tui<'_, '_> {
    fn press(&self, code: KeyCode) {
        let key = crate::components::key(code);
        self.keyboard.send(Event::Key(key)).unwrap();
    }

    fn mouse(&self, kind: MouseEventKind, column: u16, row: u16) {
        let event = MouseEvent {
            kind,
            column,
            row,
            modifiers: KeyModifiers::NONE,
        };
        self.keyboard.send(Event::Mouse(event)).unwrap();
    }

    fn wheel_up(&self) {
        self.mouse(MouseEventKind::ScrollUp, WIDTH / 2, HEIGHT / 2);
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
            self.event_loop.settle_frame(true, false);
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
        btw.text.send(ANSWER_START.into()).unwrap();
        tui.shows(ANSWER_START);
        btw.text.send(ANSWER_END.into()).unwrap();
        drop(btw);
        tui.shows(ANSWER);
        tui.press(KeyCode::Esc);
        tui.hides(QUESTION_ROW);

        turn.text.send(TURN_REPLY.into()).unwrap();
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

/// A server that cannot be reached shows in the window as it does in the bar of
/// a turn that waits for the same server, until the answer starts.
#[test]
fn btw_tells_of_a_retry_as_the_bar_does() {
    with_tui(|mut tui| {
        let retries = |tui: &mut Tui<'_, '_>, places: usize| {
            tui.run_until(FIRST_RETRY, |_, screen| {
                (screen.matches(FIRST_RETRY).count() == places).then_some(())
            });
        };
        tui.enter(PROMPT);
        tui.request().never_connects();
        let _turn = tui.request();
        retries(&mut tui, 1);

        tui.enter(COMMAND);
        tui.request().never_connects();
        let btw = tui.request();
        retries(&mut tui, 2);
        btw.text.send(ANSWER_START.into()).unwrap();
        tui.shows(ANSWER_START);
        retries(&mut tui, 1);
    });
}

/// The retry is too far off to come by itself: only a question that is given up
/// at once closes its conversation, after which it sends no request.
#[test]
fn esc_during_a_retry_stops_the_requests() {
    const NEVER: Duration = Duration::from_secs(24 * 60 * 60);
    with_tui_retrying_after(NEVER, |mut tui| {
        tui.enter(COMMAND);
        let btw = tui.request();
        let conversation = btw.conversation.clone();
        btw.never_connects();
        tui.shows(RETRY);
        tui.press(KeyCode::Esc);
        tui.hides(QUESTION_ROW);
        let closed = tui.run_until("the question to end", |tui, _| tui.closed.try_recv().ok());
        assert_eq!(closed, conversation);
        assert!(tui.requests.is_empty());
    });
}

/// The first of the numbered rows on {screen}.
fn first_item(screen: &str) -> Option<u32> {
    let (_, rest) = screen.split_once(ITEM)?;
    rest.split(|c: char| !c.is_ascii_digit())
        .next()?
        .parse()
        .ok()
}

/// Text that arrives later moves neither what the wheel nor what a key showed,
/// and the keys go on from where the wheel left the view.
#[test]
fn btw_keeps_the_place_the_user_scrolled_to() {
    const PART: u32 = 40;
    with_tui(|mut tui| {
        tui.enter(COMMAND);
        let btw = tui.request();
        let mut sent = 0;
        let mut stream = |tui: &mut Tui<'_, '_>| {
            let part: String = (sent + 1..=sent + PART)
                .map(|item| format!("- {ITEM}{item}\n"))
                .collect();
            sent += PART;
            btw.text.send(part).unwrap();
            let rows = sent + QUESTION_ROWS;
            tui.run_until("the text to show", |tui, _| {
                (tui.event_loop.sessions[0]
                    .app
                    .screen
                    .floats
                    .content_len(FLOAT)
                    == Some(rows))
                .then_some(())
            });
        };
        let place = |tui: &mut Tui<'_, '_>, what: &str, place: &dyn Fn(u32) -> bool| {
            tui.run_until(what, |_, screen| {
                first_item(screen).filter(|item| place(*item))
            })
        };
        stream(&mut tui);
        let end = place(&mut tui, "the end", &|item| item > 1);

        tui.wheel_up();
        let scrolled = place(&mut tui, "the wheel to scroll", &|item| item < end);
        stream(&mut tui);
        stream(&mut tui);
        assert_eq!(place(&mut tui, "a frame", &|_| true), scrolled);

        tui.press(KeyCode::Up);
        place(&mut tui, "the key to go on from there", &|item| {
            item == scrolled - 1
        });
        stream(&mut tui);
        stream(&mut tui);
        assert_eq!(place(&mut tui, "a frame", &|_| true), scrolled - 1);
    });
}

/// The wheel with Shift goes sideways in a window that has more there. Else it scrolls as without it.
#[test_case(None, true ; "beside_every_window")]
#[test_case(Some("a line"), false ; "over_a_window_that_has_all_on_it")]
#[test_case(Some("0123456789 0123456789 0123456789 0123456789"), false ; "over_a_wide_window")]
fn the_wheel_with_shift(window: Option<&str>, scrolls_chat: bool) {
    with_tui(|tui| {
        let app = &mut tui.event_loop.sessions[0].app;
        let lines: String = (0..200).map(|at| format!("line {at}\n")).collect();
        app.chats[0].push_user_message(lines);
        // At the end it would follow what still comes.
        app.chats[0].restore_scroll(50, false);
        let (events, _heard) = flume::unbounded();
        let (_commands, told) = flume::unbounded();
        if let Some(line) = window {
            let shown = SharedBuf::new();
            shown.set_lines(vec![SnapshotLine::plain(line.to_owned()); 40]);
            let size = |cells| Dimension::Abs(cells);
            let config = FloatConfig {
                width: size(20),
                height: size(6),
                ..FloatConfig::default()
            };
            app.screen
                .floats
                .open(Arc::new(shown), config, true, events, told);
        }
        draw(app, WIDTH);
        let is_wide = window.is_some_and(|line| line.len() > 20);
        let place = |tui: &Tui<'_, '_>| {
            let app = &tui.event_loop.sessions[0].app;
            (app.chats[0].scroll_top(), app.screen.floats.scroll_line(0))
        };
        let before = place(&tui);
        let kind = match window {
            // It is at its top.
            Some(_) => MouseEventKind::ScrollDown,
            None => MouseEventKind::ScrollUp,
        };
        tui.event_loop.handle_input(Event::Mouse(MouseEvent {
            kind,
            column: WIDTH / 2,
            row: HEIGHT / 2,
            modifiers: KeyModifiers::SHIFT,
        }));
        draw(&mut tui.event_loop.sessions[0].app, WIDTH);
        let after = place(&tui);
        assert_eq!(before.0 != after.0, scrolls_chat);
        assert_eq!(before.1 != after.1, window.is_some() && !is_wide);
        let app = &tui.event_loop.sessions[0].app;
        assert_eq!(app.screen.floats.is_moved(0), is_wide);
    });
}

#[test]
fn a_click_outside_closes_the_btw_window_and_drops_its_request() {
    with_tui(|mut tui| {
        tui.enter(COMMAND);
        let btw = tui.request();
        tui.shows(QUESTION_ROW);
        for kind in [
            MouseEventKind::Down(MouseButton::Left),
            MouseEventKind::Up(MouseButton::Left),
        ] {
            tui.mouse(kind, 0, 0);
        }
        tui.hides(QUESTION_ROW);
        tui.run_until("the request to end", |_, _| {
            btw.text.is_disconnected().then_some(())
        });
    });
}

#[test]
fn closing_the_btw_window_drops_its_request() {
    with_tui(|mut tui| {
        tui.enter(COMMAND);
        let btw = tui.request();
        btw.text.send(ANSWER_START.into()).unwrap();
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
    with_tui(|mut tui| {
        select_restored_chat(tui.event_loop);
        tui.enter(COMMAND);
        tui.shows(QUESTION_ROW);
        tui.shows(NO_AGENT);
        assert!(tui.requests.is_empty());
    });
}
