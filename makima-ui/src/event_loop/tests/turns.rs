use super::agent_tabs::read_the_screen;
use super::*;
use crate::BUNDLE;
use crate::app::NOT_SENT_PREFIX;
use crate::model_id;
use makima_agent::AgentActorHandle;
use makima_agent::SessionMailbox;
use makima_agent::SubmitWhen;
use makima_agent::TurnAdmissionOptions;
use makima_agent::actor::ActorCheckpoint;
use makima_lua::session_host::{PendingProvider, restore_warning};
use makima_lua::tool_wake::admit_tool_wake;
use makima_lua::{OpenParams, OpenReason, OpenSession, Passed};
use makima_providers::PreparedProvider;
use ratatui::style::Color;
use test_case::test_case;

struct GoalRequest {
    messages: Vec<Message>,
    tools: serde_json::Value,
    finish: flume::Sender<()>,
}

struct GoalProvider(flume::Sender<GoalRequest>);

impl Provider for GoalProvider {
    fn stream_message<'a>(
        &'a self,
        _model: &'a Model,
        messages: &'a [Message],
        _system: &'a str,
        tools: &'a serde_json::Value,
        _event_tx: &'a flume::Sender<makima_providers::ProviderEvent>,
        _opts: makima_providers::ModelSettings,
        _session_id: Option<&'a SessionRef>,
        _invocation: &'a Invocation,
        _delivery: RequestDelivery,
    ) -> makima_providers::provider::BoxFuture<
        'a,
        Result<makima_providers::StreamResponse, makima_providers::AgentError>,
    > {
        Box::pin(async move {
            let (finish, wait) = flume::bounded(1);
            self.0
                .send(GoalRequest {
                    messages: messages.to_vec(),
                    tools: tools.clone(),
                    finish,
                })
                .unwrap();
            wait.recv_async().await.unwrap();
            Ok(makima_providers::StreamResponse {
                message: Message {
                    role: makima_providers::Role::Assistant,
                    content: vec![makima_providers::ContentBlock::Text {
                        text: "working toward the objective".into(),
                    }],
                    ..Default::default()
                },
                usage: TokenUsage::default(),
                stop_reason: Some(makima_providers::StopReason::EndTurn),
            })
        })
    }
}

#[derive(Clone, Copy)]
enum GoalCompetingWork {
    Input,
    ChildDelivery,
}

/// A plugin host with the goal plugin and {probe}, a second one.
fn goal_host(probe: &str) -> PluginHost {
    let mut host = PluginHost::with_command_registry(
        BUNDLE,
        Arc::new(ToolRegistry::new()),
        makima_commands::CommandRegistry::new(),
        false,
        makima_lua::ui_sink::HostUi::Frontend,
    )
    .unwrap();
    host.load_builtins(&makima_config::PluginsConfig {
        enabled: true,
        names: vec!["goal".into()],
        opts: Default::default(),
    })
    .unwrap();
    host.load_source("goal_test_status", probe).unwrap();
    host
}

fn goal_runtime(
    harness: &mut RuntimeHarness,
    host: &PluginHost,
    requests: flume::Sender<GoalRequest>,
) -> SessionRuntime {
    let session = harness.session();
    harness.change_host(|ctx| {
        ctx.events = host.event_handle();
        ctx.commands = host.command_registry();
    });
    let ctx = harness.ctx.as_mut().unwrap();
    ctx.bar_reader = host.bar_reader();
    ctx.command_runtime = Arc::new(CommandRuntime::with_standard(
        &[],
        host.command_registry(),
        crate::theme::default_provider().clone(),
    ));
    ctx.spawn_runtime_with_provider(
        session,
        Some(PreparedProvider {
            model: crate::components::test_model(),
            provider: Arc::new(GoalProvider(requests)),
        }),
    )
    .unwrap()
}

fn run_goal_command(event_loop: &EventLoop<'_>, host: &PluginHost, text: &str) {
    let target = event_loop.sessions[0].commands.target_for_test();
    let agent = live_agent(event_loop, 0).unwrap();
    let template = event_loop.ctx.orchestration.template(&agent).unwrap();
    let admission = PinnedCommandTarget::pin(TrustedTarget {
        target: agent,
        template,
    });
    let result = smol::block_on(host.command_registry().dispatch_input_with_admission(
        target,
        text.into(),
        Arc::new(admission.unwrap()),
    ));
    assert!(
        matches!(
            result,
            makima_commands::InputDispatch::Dispatched(makima_commands::CommandOutcome::Completed)
        ),
        "{result:?}"
    );
}

/// Handles events until {turn} is over and saved.
fn settle_goal_turn(event_loop: &mut EventLoop<'_>, actor: &AgentActorHandle, turn: TurnId) {
    let drained = smol::block_on(futures_lite::future::or(actor.runtime_barrier(), async {
        smol::Timer::after(RUNTIME_SHUTDOWN_TIMEOUT).await;
        panic!("root did not settle");
    }))
    .unwrap();
    assert!(!drained.processing);
    let deadline = Instant::now() + RUNTIME_SHUTDOWN_TIMEOUT;
    let is_settled = |event_loop: &EventLoop<'_>| {
        let runtime = &event_loop.sessions[0];
        actor.snapshot().active_turn.is_none()
            && runtime.quiescent()
            && runtime.has_gone_on_with_all()
            && actor
                .latest_ticket()
                .is_some_and(|ticket| ticket.turn_id() == turn && ticket.peek_result().is_some())
    };
    while !is_settled(event_loop) {
        // As the loop does: it sleeps only if nothing waits for its turn.
        if event_loop.sessions[0].app.has_heard() {
            event_loop.go_on(0);
            continue;
        }
        let handles = &event_loop.sessions[0].handles;
        let wake = smol::block_on(or(
            async {
                match handles.events.next_line().await {
                    Some(line) => Wake::Line(0, line),
                    None => pending().await,
                }
            },
            async {
                smol::Timer::at(deadline).await;
                panic!("root did not settle");
            },
        ));
        event_loop.handle_wake(wake).unwrap();
    }
    // Journal publications finish after the turn is visible and
    // hold back the idle wake until they land.
    while smol::block_on(actor.runtime_barrier())
        .unwrap()
        .pending_publications
        != 0
    {
        assert!(
            Instant::now() < deadline,
            "root publications did not settle"
        );
    }
}

/// The wake that the goal asks for after {turn}. The worker tells the goal what
/// happened to the root by itself.
fn goal_wake_after(
    event_loop: &EventLoop<'_>,
    actions: &flume::Receiver<UiAction>,
    turn: TurnId,
) -> UiAction {
    let deadline = Instant::now() + RUNTIME_SHUTDOWN_TIMEOUT;
    loop {
        let _ = event_loop.sessions[0].handles.events.is_quiet();
        if let Ok(wake) = actions.try_recv() {
            assert!(matches!(wake, UiAction::ToolWake { after, .. } if after == turn));
            break wake;
        }
        assert!(Instant::now() < deadline, "the goal did not go on");
        std::thread::yield_now();
    }
}

fn admit(wake: &UiAction) {
    let UiAction::ToolWake {
        root,
        message,
        fence,
        after,
        plugin,
        generation,
    } = wake
    else {
        panic!("not a tool wake");
    };
    admit_tool_wake(
        root,
        message.clone(),
        fence.clone(),
        *after,
        plugin,
        *generation,
    );
}

#[test_case(GoalCompetingWork::Input; "pending_user_input_wins")]
#[test_case(GoalCompetingWork::ChildDelivery; "child_delivery_wins")]
fn goal_guarded_continuation_respects_competing_work(work: GoalCompetingWork) {
    const OBJECTIVE: &str = "Run the regression suite";
    const USER_TEXT: &str = "prioritize this first";
    const GOAL_COLOR: Color = Color::Rgb(0xFF, 0xD7, 0x00);
    const OTHER_TEXT: &str = "OTHER";
    const GOAL_PREFIX: &str = "goal:";
    let (requests_tx, requests) = flume::unbounded();
    let host = goal_host(
        r#"
            assert(makima.ui.bar.set("other", { bar = "bottom", side = "right", order = 1, content = "OTHER" }))
            makima.api.register_command({
                name = "/goal-test-child", tui_only = true,
                handler = function(_, ctx)
                    local child = assert(makima.agent.spawn(ctx, {
                        inherit_provider = true, tools = {}, show = false,
                    }))
                    assert(child:send(ctx, "child prompt", { when = "idle" }))
                end,
            })
            "#,
    );
    let actions = host.ui_action_rx();
    let request = || {
        requests
            .recv_timeout(RUNTIME_SHUTDOWN_TIMEOUT)
            .expect("provider request")
    };
    with_event_loop_runtime(
        |harness| goal_runtime(harness, &host, requests_tx),
        |event_loop| {
            host.event_handle()
                .install_orchestration_services(event_loop.ctx.orchestration.clone());
            event_loop.sync_orchestration();
            let (manager, root_id) = event_loop.sessions[0].handles.manager_and_root();
            let root = manager.lookup(root_id).unwrap();
            let actor = root.actor().unwrap();
            let command = |event_loop: &mut EventLoop<'_>, text: String| {
                run_goal_command(event_loop, &host, &text);
            };
            // The bottom bar row as drawn for the displayed chat: the global
            // item, and the goal badge in gold only on the root's chat.
            let badge_text = |event_loop: &mut EventLoop<'_>| {
                event_loop.hear_unshown();
                let app = &mut event_loop.sessions[0].app;
                let _ = app.reconcile_bar();
                let mut terminal = Terminal::new(TestBackend::new(120, 24)).unwrap();
                terminal.draw(|frame| app.view(frame)).unwrap();
                let buf = terminal.backend().buffer();
                let row = buf.area.bottom() - 1;
                let cells = || (0..buf.area.width).map(|x| &buf[(x, row)]);
                let text: String = cells().map(|cell| cell.symbol()).collect();
                assert!(text.contains(OTHER_TEXT), "{text}");
                let gold: String = cells()
                    .filter(|cell| cell.fg == GOAL_COLOR)
                    .map(|cell| cell.symbol())
                    .collect();
                if gold.is_empty() {
                    assert!(!text.contains(GOAL_PREFIX), "{text}");
                }
                gold
            };
            let badge = |event_loop: &mut EventLoop<'_>, expected: &str| {
                assert_eq!(badge_text(event_loop), expected);
            };
            // The worker tells the goal what happened to the root by itself.
            let badge_follows = |event_loop: &mut EventLoop<'_>, expected: &str| {
                let deadline = Instant::now() + RUNTIME_SHUTDOWN_TIMEOUT;
                loop {
                    let shown = badge_text(event_loop);
                    if shown == expected {
                        break;
                    }
                    assert!(Instant::now() < deadline, "the badge stays at {shown}");
                    std::thread::yield_now();
                }
            };
            let wake_after =
                |event_loop: &EventLoop<'_>, turn| goal_wake_after(event_loop, &actions, turn);
            let settle = |event_loop: &mut EventLoop<'_>, turn: TurnId| {
                settle_goal_turn(event_loop, &actor, turn);
            };

            // Hold admission before the first provider request to observe zero.
            let gate = actor.prepare_idle().unwrap();
            command(event_loop, format!("/goal {OBJECTIVE}"));
            badge(event_loop, "goal:0/10");
            drop(gate);
            let initial = request();
            assert!(
                initial
                    .tools
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|tool| tool["name"] == "goal")
            );
            assert!(
                initial
                    .messages
                    .last()
                    .unwrap()
                    .first_text_content()
                    .unwrap()
                    .contains(OBJECTIVE)
            );
            let turn = actor.snapshot().active_turn.unwrap();
            badge_follows(event_loop, "goal:1/10");
            let app = &mut event_loop.sessions[0].app;
            app.chats[0].agent_id = Some(AgentId::generate());
            badge(event_loop, "");
            event_loop.sessions[0].app.chats[0].agent_id = Some(root_id);
            initial.finish.send(()).unwrap();
            settle(event_loop, turn);
            let wake = wake_after(event_loop, turn);
            assert!(
                manager
                    .tool_lifecycle_notifications(root_id, true)
                    .is_empty()
            );
            let child = if matches!(work, GoalCompetingWork::ChildDelivery) {
                command(event_loop, "/goal-test-child".into());
                let child = request();
                assert_eq!(
                    child.messages.last().unwrap().first_text_content(),
                    Some("child prompt")
                );
                assert!(
                    !child
                        .tools
                        .as_array()
                        .unwrap()
                        .iter()
                        .any(|tool| tool["name"] == "goal")
                );
                let child_id = manager
                    .snapshot()
                    .into_iter()
                    .find(|node| node.parent_id == Some(root_id))
                    .unwrap()
                    .agent_id;
                select_child_chat(event_loop, child_id, "Goal test child");
                badge(event_loop, "");
                command(event_loop, "/goal".into());
                assert!(
                    matches!(actions.recv_timeout(RUNTIME_SHUTDOWN_TIMEOUT).unwrap(), UiAction::Notice { text, .. } if text.contains("pinned session root"))
                );
                event_loop.sessions[0].app.active_chat = 0;
                event_loop.sync_orchestration();
                badge(event_loop, "goal:1/10");
                Some(child)
            } else {
                None
            };
            let session = manager.journal().session_id().unwrap();
            // The worker would run the notification as soon as the root is free.
            let held = actor.prepare_idle().unwrap();
            SessionMailbox::notify(session, OBJECTIVE.into(), true).unwrap();
            admit(&wake);
            assert_eq!(
                actor.latest_ticket().unwrap().turn_id(),
                turn,
                "a waking notification goes first"
            );
            SessionMailbox::open(session).unwrap().drain();
            drop(held);
            admit(&wake);
            let continuation = request();
            assert!(
                continuation
                    .messages
                    .last()
                    .unwrap()
                    .first_text_content()
                    .unwrap()
                    .contains("continue toward")
            );
            let next = actor.snapshot().active_turn.unwrap();
            assert_ne!(turn, next);
            continuation.finish.send(()).unwrap();
            settle(event_loop, next);
            let stale_wake = wake_after(event_loop, next);

            if let Some(child) = child {
                child.finish.send(()).unwrap();
                let delivery = request();
                assert!(delivery.messages.iter().any(|message| {
                    message
                        .first_text_content()
                        .is_some_and(|text| text.contains("internal child-result data"))
                }));
                assert!(
                    delivery
                        .tools
                        .as_array()
                        .unwrap()
                        .iter()
                        .any(|tool| tool["name"] == "goal")
                );
                admit(&stale_wake);
                let delivery_turn = actor.snapshot().active_turn.unwrap();
                delivery.finish.send(()).unwrap();
                settle(event_loop, delivery_turn);
                wake_after(event_loop, delivery_turn);
                assert_eq!(actor.latest_ticket().unwrap().turn_id(), delivery_turn);
                command(event_loop, "/goal".into());
                assert!(
                    matches!(actions.recv_timeout(RUNTIME_SHUTDOWN_TIMEOUT).unwrap(), UiAction::Notice { text, .. } if text.contains("3/10, 3 lifetime"))
                );
            } else {
                assert_eq!(
                    event_loop.submit_text(0, USER_TEXT.into()).unwrap(),
                    "started"
                );
                let ordinary = request();
                admit(&stale_wake);
                assert_eq!(
                    ordinary
                        .messages
                        .last()
                        .unwrap()
                        .first_text_content()
                        .unwrap(),
                    USER_TEXT
                );
                let user_turn = actor.snapshot().active_turn.unwrap();
                let leave_when_done = |event_loop: &mut EventLoop<'_>, leave| {
                    event_loop.sessions[0].app.exit_on_done = leave;
                    event_loop.sessions[0].sync_hold();
                };
                leave_when_done(event_loop, true);
                ordinary.finish.send(()).unwrap();
                settle(event_loop, user_turn);
                assert!(actions.is_empty(), "the run ends the session");
                leave_when_done(event_loop, false);
                wake_after(event_loop, user_turn);
                assert_eq!(actor.latest_ticket().unwrap().turn_id(), user_turn);
            }
            command(event_loop, "/goal pause".into());
            badge(event_loop, "");
            assert!(requests.is_empty());
            host.unload("goal").unwrap();
        },
    );
}

/// Calls {ORDERED_TOOL}, then answers.
struct ToolCallProvider;

impl Provider for ToolCallProvider {
    fn stream_message<'a>(
        &'a self,
        _model: &'a Model,
        messages: &'a [Message],
        _system: &'a str,
        _tools: &'a serde_json::Value,
        _event_tx: &'a flume::Sender<makima_providers::ProviderEvent>,
        _opts: makima_providers::ModelSettings,
        _session_id: Option<&'a SessionRef>,
        _invocation: &'a Invocation,
        _delivery: RequestDelivery,
    ) -> makima_providers::provider::BoxFuture<
        'a,
        Result<makima_providers::StreamResponse, makima_providers::AgentError>,
    > {
        let called = messages
            .iter()
            .any(|message| matches!(message.role, makima_providers::Role::Assistant));
        let (block, reason) = if called {
            let text = makima_providers::ContentBlock::Text {
                text: "done".into(),
            };
            (text, makima_providers::StopReason::EndTurn)
        } else {
            let call = makima_providers::ContentBlock::tool_use(
                ORDERED_CALL,
                ORDERED_TOOL,
                serde_json::json!({}),
            );
            (call, makima_providers::StopReason::ToolUse)
        };
        Box::pin(async move {
            Ok(makima_providers::StreamResponse {
                message: Message {
                    role: makima_providers::Role::Assistant,
                    content: vec![block],
                    ..Default::default()
                },
                usage: TokenUsage::default(),
                stop_reason: Some(reason),
            })
        })
    }
}

const ORDERED_CALL: &str = "ordered-call";
const ORDERED_TOOL: &str = "ordered_probe";

/// The event loop reads none of the session's events here: the host hears of
/// them by itself, in the order of the journal.
#[test]
fn tool_autocmds_follow_the_journal_without_the_event_loop() {
    const EVENTS: [&str; 4] = ["TurnStart", "ToolStart", "ToolDone", "TurnEnd"];
    let host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
    host.load_source(
        "ordered",
        r#"
        for _, name in { "TurnStart", "ToolStart", "ToolDone", "TurnEnd" } do
            makima.api.create_autocmd(name, { callback = function() makima.notify(name) end })
        end
        makima.api.register_tool({
            name = "ordered_probe", description = "does nothing",
            schema = { type = "object", properties = {} },
            audiences = { "main" },
            handler = function() return "ok" end,
        })
        "#,
    )
    .unwrap();
    let actions = host.ui_action_rx();
    with_event_loop_runtime(
        |harness| {
            let session = harness.session();
            harness.change_host(|ctx| ctx.events = host.event_handle());
            let ctx = harness.ctx();
            ctx.spawn_runtime_with_provider(
                session,
                Some(PreparedProvider {
                    model: crate::components::test_model(),
                    provider: Arc::new(ToolCallProvider),
                }),
            )
            .unwrap()
        },
        |event_loop| {
            let (manager, _) = event_loop.sessions[0].handles.manager_and_root();
            event_loop.sessions[0].activate_deferred();
            event_loop.submit_text(0, "go".into()).unwrap();
            for expected in EVENTS {
                let fired = loop {
                    if let UiAction::Notice { text, .. } =
                        actions.recv_timeout(RUNTIME_SHUTDOWN_TIMEOUT).unwrap()
                    {
                        break text;
                    }
                };
                assert_eq!(fired, expected);
                if fired == "ToolDone" {
                    let journaled = manager.journal().projection();
                    assert!(journaled.calls.output(ORDERED_CALL).is_some());
                }
            }
        },
    );
}

/// The wakes that the goal asks for once every fact has reached it. The worker
/// tells it what it has heard of by itself, this does the rest.
fn goal_wakes(event_loop: &EventLoop<'_>, actions: &flume::Receiver<UiAction>) -> Vec<UiAction> {
    let _ = event_loop.sessions[0].handles.events.is_quiet();
    let (manager, root_id) = event_loop.sessions[0].handles.manager_and_root();
    let root = manager.lookup(root_id).unwrap();
    for (entry, trigger) in manager.tool_lifecycle_notifications(root_id, true) {
        smol::block_on(entry.tool.reconcile(root.clone(), trigger)).unwrap();
    }
    actions
        .drain()
        .filter(|action| matches!(action, UiAction::ToolWake { .. }))
        .collect()
}

const GOAL_MESSAGE: &str = "look at the logs first";
const GOAL_FOLLOW_UP: &str = "continue toward the active goal";

/// How many messages of the request hold {text}.
fn mentions(request: &GoalRequest, text: &str) -> usize {
    let texts = request.messages.iter();
    texts
        .filter_map(Message::first_text_content)
        .filter(|content| content.contains(text))
        .count()
}

/// Runs {test} on a session whose goal finished its first turn, with the root,
/// the wake for the follow-up, and what the plugin asks the TUI for.
fn with_goal_after_its_first_turn(
    host: &PluginHost,
    test: impl FnOnce(
        &mut EventLoop<'_>,
        AgentActorHandle,
        UiAction,
        &flume::Receiver<UiAction>,
        flume::Receiver<GoalRequest>,
    ),
) {
    let (requests_tx, requests) = flume::unbounded();
    let actions = host.ui_action_rx();
    with_event_loop_runtime(
        |harness| goal_runtime(harness, host, requests_tx),
        |event_loop| {
            host.event_handle()
                .install_orchestration_services(event_loop.ctx.orchestration.clone());
            event_loop.sync_orchestration();
            let (manager, root) = event_loop.sessions[0].handles.manager_and_root();
            let actor = manager.actor(root).unwrap();
            run_goal_command(event_loop, host, "/goal Run the tests");
            let initial = requests.recv_timeout(RUNTIME_SHUTDOWN_TIMEOUT).unwrap();
            let turn = actor.snapshot().active_turn.unwrap();
            initial.finish.send(()).unwrap();
            settle_goal_turn(event_loop, &actor, turn);
            let wake = goal_wake_after(event_loop, &actions, turn);
            test(event_loop, actor, wake, &actions, requests);
            host.unload("goal").unwrap();
        },
    );
}

/// The agent looks idle until the follow-up starts, and its prompt is not on
/// screen yet.
#[test]
fn a_message_typed_before_a_goal_follow_up_starts_is_drawn_once_behind_it() {
    let host = goal_host("");
    with_goal_after_its_first_turn(&host, |event_loop, actor, wake, _, requests| {
        let (popped, start) = actor.checkpoints().pause(ActorCheckpoint::AfterPop);
        admit(&wake);
        popped.recv_timeout(RUNTIME_SHUTDOWN_TIMEOUT).unwrap();
        let follow_up = actor.latest_ticket().unwrap().turn_id();
        event_loop.handle_input(Event::Paste(GOAL_MESSAGE.into()));
        event_loop.handle_input(Event::Key(crate::components::key(KeyCode::Enter)));
        assert_eq!(actor.latest_ticket().unwrap().turn_id(), follow_up);
        start.send(()).unwrap();

        let working = requests.recv_timeout(RUNTIME_SHUTDOWN_TIMEOUT).unwrap();
        assert_eq!(mentions(&working, GOAL_FOLLOW_UP), 1);
        assert_eq!(mentions(&working, GOAL_MESSAGE), 1);
        working.finish.send(()).unwrap();
        settle_goal_turn(event_loop, &actor, follow_up);
        let chat = event_loop.sessions[0].app.main_chat();
        let shown: Vec<_> = (0..chat.message_count())
            .map(|index| chat.message_at(index).unwrap().text.clone())
            .collect();
        let texts = [GOAL_FOLLOW_UP, GOAL_MESSAGE];
        let order: Vec<_> = shown
            .iter()
            .filter_map(|shown| texts.into_iter().find(|text| shown.contains(text)))
            .collect();
        assert_eq!(order, texts, "{shown:?}");
        assert!(requests.is_empty());
    });
}

/// What the user does while a follow-up works that a message has joined.
#[derive(Clone, Copy, PartialEq)]
enum GoalSteering {
    Nothing,
    Pause,
    Clear,
    Replace,
    Cancel,
}

/// The follow-up answers the message, counts once, and starts the next one
/// only when the goal is still active.
#[test_case(GoalSteering::Nothing, "Goal (active, 2/10, 2 lifetime)"; "nothing")]
#[test_case(GoalSteering::Pause, "Goal (paused, 2/10, 2 lifetime)"; "pause")]
#[test_case(GoalSteering::Clear, "No goal is set."; "clear")]
#[test_case(GoalSteering::Replace, "Goal (active, 2/10, 2 lifetime): Fix the build"; "new_objective")]
#[test_case(GoalSteering::Cancel, "Goal (paused, 2/10, 2 lifetime)"; "cancel")]
fn a_message_joins_a_goal_follow_up(steering: GoalSteering, status: &str) {
    let goes_on = matches!(steering, GoalSteering::Nothing | GoalSteering::Replace);
    let host = goal_host("");
    with_goal_after_its_first_turn(&host, |event_loop, actor, wake, actions, requests| {
        let request = || requests.recv_timeout(RUNTIME_SHUTDOWN_TIMEOUT).unwrap();
        admit(&wake);
        let working = request();
        assert_eq!(mentions(&working, GOAL_FOLLOW_UP), 1);
        let follow_up = actor.snapshot().active_turn.unwrap();

        event_loop.settle_calls();
        let sent = event_loop.submit_text(0, GOAL_MESSAGE.into());
        assert_eq!(sent.unwrap(), "queued");
        let waiting = actor.pending_submissions();
        assert_eq!(waiting.last().unwrap().text, GOAL_MESSAGE);
        assert_eq!(waiting.last().unwrap().turn_id, follow_up);
        match steering {
            GoalSteering::Nothing => {}
            GoalSteering::Pause => run_goal_command(event_loop, &host, "/goal pause"),
            GoalSteering::Clear => run_goal_command(event_loop, &host, "/goal clear"),
            GoalSteering::Replace => run_goal_command(event_loop, &host, "/goal Fix the build"),
            GoalSteering::Cancel => {
                let escape = Event::Key(crate::components::key(KeyCode::Esc));
                event_loop.handle_input(escape.clone());
                event_loop.handle_input(escape);
                assert!(actor.pending_submissions().is_empty());
            }
        }
        if steering != GoalSteering::Cancel {
            working.finish.send(()).unwrap();
            let steered = request();
            assert_eq!(actor.snapshot().active_turn, Some(follow_up));
            assert_eq!(mentions(&steered, GOAL_MESSAGE), 1);
            let tools = steered.tools.as_array().unwrap();
            assert_eq!(tools.iter().any(|tool| tool["name"] == "goal"), goes_on);
            steered.finish.send(()).unwrap();
        }
        settle_goal_turn(event_loop, &actor, follow_up);

        let mut next = goal_wakes(event_loop, actions);
        let deadline = Instant::now() + RUNTIME_SHUTDOWN_TIMEOUT;
        while next.len() < usize::from(goes_on) {
            assert!(Instant::now() < deadline, "the goal did not go on");
            next.extend(goal_wakes(event_loop, actions));
            std::thread::yield_now();
        }
        assert_eq!(next.len(), usize::from(goes_on));
        run_goal_command(event_loop, &host, "/goal");
        let shown: Vec<_> = actions
            .drain()
            .filter_map(|action| match action {
                UiAction::Notice { text, .. } => Some(text),
                UiAction::ToolWake { .. } => panic!("another wake"),
                _ => None,
            })
            .collect();
        assert!(shown.iter().any(|text| text.contains(status)), "{shown:?}");
        for wake in next {
            admit(&wake);
            let another = request();
            assert_eq!(mentions(&another, GOAL_FOLLOW_UP), 2);
            assert_ne!(actor.snapshot().active_turn, Some(follow_up));
            another.finish.send(()).unwrap();
        }
        assert!(requests.is_empty());
    });
}

#[test_case(false; "queued_actor_wake")]
#[test_case(true; "waiting_for_actor_wake")]
fn actor_queue_settlement_arrives_as_an_event(waiting: bool) {
    with_event_loop(|event_loop| {
        let (_input_tx, input_rx) = flume::unbounded();
        event_loop.input = InputReader::from_receiver(input_rx);
        event_loop.settle_calls();
        while let Some(wake) = event_loop.next_wake(Duration::ZERO) {
            event_loop.handle_wake(wake).unwrap();
        }
        let runtime = &mut event_loop.sessions[0];
        let (_, root) = runtime.handles.manager_and_root();
        let work = serde_json::json!({ "agent": root, "kind": { "type": "control", "operation": 0 },
            "presentation": runtime.app.run_id });
        let settled = serde_json::json!({
            "session_id": runtime.id(),
            "event": { "type": "queue_settled" },
            "work": work,
        });
        let settled = Passed::Event(Box::new(serde_json::from_value(settled).unwrap()));
        let events = runtime.handles.events.clone();
        runtime.notifications.pending_completion = Some(PendingCompletion::WaitingForQueueDrain(
            Notification::error_completion(),
        ));
        let wake = if waiting {
            smol::block_on(async {
                let sources = event_loop.wake_sources();
                let mut wake = Box::pin(event_loop.wait_for_wake(&sources));
                assert!(poll_once(&mut wake).await.is_none());
                events.pass_for_test(settled);
                bounded_session_op(async { Ok(wake.await.1) }, PUMP_TIMEOUT)
                    .await
                    .unwrap()
            })
        } else {
            events.pass_for_test(settled);
            event_loop.next_wake(Duration::ZERO).unwrap()
        };
        assert!(matches!(&wake, Wake::Line(0, _)));
        event_loop.handle_wake(wake).unwrap();
        while let Some(wake) = event_loop.next_wake(Duration::ZERO) {
            event_loop.handle_wake(wake).unwrap();
        }
        assert!(!event_loop.sessions[0].notifications.waiting_for_drain());
    });
}

/// Something waited for an answer, which hears all that came until then. The lines are out of the channel
/// then, and not gone.
#[test]
fn a_run_that_settled_before_its_agent_ended_is_no_failed_exit() {
    with_event_loop(|event_loop| {
        let (_input_tx, input_rx) = flume::unbounded();
        event_loop.input = InputReader::from_receiver(input_rx);
        while event_loop.go_on(0) {}
        let run_id = event_loop.sessions[0].app.run_id;
        let (_, root) = event_loop.sessions[0].handles.manager_and_root();
        let work = serde_json::json!({ "agent": root, "kind": { "type": "control", "operation": 0 }, "presentation": run_id });
        let settled = serde_json::json!({
            "session_id": event_loop.sessions[0].id(),
            "event": { "type": "queue_settled" },
            "work": work,
        });
        let runtime = &mut event_loop.sessions[0];
        runtime.app.exit_request = ExitRequest::Success;
        runtime.stream_closed = true;
        runtime.notifications.pending_completion = Some(PendingCompletion::WaitingForQueueDrain(
            Notification::error_completion(),
        ));
        let settled = Passed::Event(Box::new(serde_json::from_value(settled).unwrap()));
        runtime.handles.events.pass_for_test(settled);
        runtime.app.hear_saved();
        assert!(runtime.handles.events.is_quiet());
        assert!(!runtime.has_gone_on_with_all());
        let _ = event_loop.drain_channels().unwrap();
        event_loop.go_on(0);
        assert!(!event_loop.sessions[0].notifications.waiting_for_drain());
    });
}

const REWIND_TARGET: &str = "rewind target";

const REWIND_DRAFT: &str = "unfinished draft";

const REWIND_QUEUED: &str = "queued user turn";

const REWIND_IO_ERROR: &str = "injected fork I/O failure";

const REWIND_NOTE: &str = "This conversation was rewound.";

const FORK_TAG: &str = r#""t":"fork""#;

/// Fails every journal append carrying a fork record.
fn rewind_runtime(harness: &mut RuntimeHarness, fail_fork: bool) -> SessionRuntime {
    let mut session = harness.session();
    session.push_message(Message::user(REWIND_TARGET.into()));
    session.set_title(REWIND_TARGET.into());
    let ctx = harness.ctx();
    let mut runtime = ctx.spawn_runtime(session, None).unwrap();
    if fail_fork {
        let stored = AppSession::load(runtime.id(), &ctx.storage).unwrap();
        let store = GateStore::new(ctx.storage.store().unwrap(), |call| match call {
            GateCall::Append(records)
                if records
                    .iter()
                    .any(|record| record.payload.contains(FORK_TAG)) =>
            {
                Err(StoreError::Io(REWIND_IO_ERROR.into()))
            }
            _ => Ok(()),
        });
        let writer = SessionWriter::with_store(Arc::new(store), &stored);
        writer.bind_publication_guard(Some(lease_guard(&runtime)));
        ctx.host().with_runtime(runtime.id(), |live| {
            live.checkpoint = SessionPersistence::from_writer(Arc::new(writer.clone()));
        });
        runtime
            .handles
            .session
            .manager
            .journal()
            .replace_writer_for_test(writer);
    }
    runtime.app.restore_resumed_session();
    runtime
}

fn select_rewind(event_loop: &mut EventLoop<'_>) -> InternalEvent {
    let app = &mut event_loop.sessions[0].app;
    let actions = app.update(Msg::Key(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE)));
    assert!(matches!(actions.as_slice(), [Action::CommitRewind(_)]));
    assert!(!app.has_modal_overlay());
    event_loop.dispatch(0, actions);
    loop {
        let completion = next_internal(event_loop);
        if matches!(completion, InternalEvent::RewindCommitted { .. }) {
            return completion;
        }
    }
}

#[test_case(false; "wake_fails")]
#[test_case(true; "send_fails")]
fn message_an_agent_did_not_get_stays_in_its_chat(woken: bool) {
    const CHILD_NAME: &str = "sleeping child";
    const CHILD_TEXT: &str = "for the child";
    const ROOT_TEXT: &str = "for the root";

    with_event_loop(|event_loop| {
        let (manager, root) = event_loop.sessions[0].handles.manager_and_root();
        let root = manager.lookup(root).unwrap();
        let config = (*root.effective_config().unwrap().unwrap()).clone();
        let child = smol::block_on(manager.spawn_child_trusted_with_config(
            &root,
            config,
            AgentMetadata {
                transcript_key: Some(CHILD_NAME.into()),
                label: Some(CHILD_NAME.into()),
                ..Default::default()
            },
            Vec::new(),
            None,
            |_| Ok::<Box<dyn ActorBackend>, String>(Box::new(ForwardedCommandBackend)),
        ))
        .unwrap();
        event_loop.sync_orchestration();
        select_child_chat(event_loop, child.id(), CHILD_NAME);
        manager
            .detach_incarnation(&child.incarnation().unwrap())
            .unwrap();
        event_loop.settle_calls();
        event_loop.hear_unshown();
        event_loop.handle_input(Event::Paste(CHILD_TEXT.into()));
        let enter = KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE);
        event_loop.handle_input(Event::Key(enter));

        let child_chat = event_loop.sessions[0].app.active_chat;
        event_loop.sessions[0].app.active_chat = 0;
        event_loop.handle_input(Event::Paste(ROOT_TEXT.into()));
        let mut completion = loop {
            let completion = next_internal(event_loop);
            if matches!(completion, InternalEvent::AgentWoken { .. }) {
                break completion;
            }
        };
        if let InternalEvent::AgentWoken { result, .. } = &mut completion {
            assert!(result.is_err());
            if woken {
                *result = Ok(());
            }
        }
        event_loop.handle_internal(completion);

        let app = &mut event_loop.sessions[0].app;
        let notice = app.last_notice().unwrap();
        let named = format!("{NOT_SENT_PREFIX}{CHILD_NAME}: ");
        assert!(notice.starts_with(&named), "{notice}");
        assert_eq!(app.input_box.buffer.value(), ROOT_TEXT);
        app.active_chat = child_chat;
        event_loop.handle_input(Event::Paste("!".into()));
        let app = &event_loop.sessions[0].app;
        assert_eq!(app.input_box.buffer.value(), format!("{CHILD_TEXT}!"));
    });
}

#[test_case(false; "child_stays_focused")]
#[test_case(true; "root_focused_before_commit")]
fn rewind_picker_targets_viewed_child_after_navigation(navigate: bool) {
    const CHILD_NAME: &str = "rewind child";
    const CHILD_KEY: &str = "rewind-child";
    const CHILD_PROMPT: &str = "child rewind target";
    const CHILD_QUEUED: &str = "queued child turn";
    const EDITED_PROMPT: &str = "edited child draft";

    with_event_loop_runtime(
        |harness| rewind_runtime(harness, false),
        |event_loop| {
            let (manager, root_id) = event_loop.sessions[0].handles.manager_and_root();
            let root = manager.lookup(root_id).unwrap();
            let root_actor = root.actor().unwrap();
            let config = (*root_actor.effective_config().unwrap()).clone();
            let child = smol::block_on(manager.spawn_child_trusted_with_config(
                &root,
                config,
                AgentMetadata {
                    transcript_key: Some(CHILD_KEY.into()),
                    ..Default::default()
                },
                vec![Message::user(CHILD_PROMPT.into())],
                None,
                |_| Ok::<Box<dyn ActorBackend>, String>(Box::new(ForwardedCommandBackend)),
            ))
            .unwrap();
            let root_idle = root_actor.prepare_idle().unwrap();
            let ticket = root_actor
                .submit(
                    AgentInput::new(REWIND_QUEUED.into(), vec![]),
                    None,
                    String::new(),
                    SubmitWhen::Queue.into(),
                )
                .unwrap();
            let app = &mut event_loop.sessions[0].app;
            app.input_box.set_input(REWIND_DRAFT.into());
            app.persist_input();
            event_loop.settle_calls();
            event_loop.sync_orchestration();
            select_child_chat(event_loop, child.id(), CHILD_NAME);
            let escape = KeyEvent::new(KeyCode::Esc, KeyModifiers::NONE);
            event_loop.handle_input(Event::Key(escape));
            event_loop.handle_input(Event::Key(escape));
            let app = &mut event_loop.sessions[0].app;
            let [entry] = app.rewind_picker.items().unwrap() else {
                panic!("expected only the child prompt");
            };
            assert_eq!(entry.label, CHILD_PROMPT);
            assert_eq!(app.rewind_offer.as_ref().unwrap().agent(), child.id());
            let child_actor = child.actor().unwrap();
            let child_ticket = child_actor
                .submit(
                    AgentInput::new(CHILD_QUEUED.into(), vec![]),
                    None,
                    String::new(),
                    SubmitWhen::Queue.into(),
                )
                .unwrap();
            if navigate {
                app.active_chat = 0;
            }
            let completion = select_rewind(event_loop);
            assert!(
                matches!(&completion, InternalEvent::RewindCommitted { agent, result: Ok(_), .. } if *agent == child.id())
            );
            event_loop.handle_internal(completion);

            let rt = &mut event_loop.sessions[0];
            let app = &mut rt.app;
            assert_eq!(app.main_chat().last_message_text(), REWIND_TARGET);
            let saved = app.saved();
            let draft = |agent| saved.draft(agent).map(|draft| draft.text());
            assert_eq!(draft(None), Some(REWIND_DRAFT));
            assert_eq!(draft(Some(child.id())), Some(CHILD_PROMPT));
            assert!(ticket.peek_result().is_none());
            assert!(child_ticket.peek_result().is_some());
            assert!(child_actor.pending_queue().is_empty());
            let child_chat = app.agent_chat_index[&child.id()];
            assert!(
                app.chats[child_chat]
                    .last_message_text()
                    .contains(REWIND_NOTE)
            );
            for (chat, input) in [(0, REWIND_DRAFT), (child_chat, CHILD_PROMPT)] {
                app.active_chat = chat;
                app.sync_focused_queue();
                assert_eq!(app.input_box.buffer.value(), input);
            }
            app.input_box.set_input(EDITED_PROMPT.into());
            app.persist_input();
            catch_up(rt);
            smol::block_on(rt.checkpoint.drain()).unwrap();
            let reopened = AppSession::load(rt.id(), &event_loop.ctx.storage).unwrap();
            assert_eq!(reopened.meta.input_draft.as_deref(), Some(REWIND_DRAFT));
            assert_eq!(reopened.meta.child_drafts[&child.id()], EDITED_PROMPT);
            drop(root_idle);
        },
    );
}

#[test]
fn rewind_persistence_failure_preserves_chat_draft_and_queue() {
    with_event_loop_runtime(
        |harness| rewind_runtime(harness, true),
        |event_loop| {
            event_loop.dispatch(0, vec![Action::BeginRewind]);
            let rt = &mut event_loop.sessions[0];
            assert!(rt.app.has_modal_overlay());
            let root = rt.session.root().clone();
            let journal = root.manager().journal();
            let actor = root.actor().unwrap();
            let ticket = actor
                .submit(
                    AgentInput::new(REWIND_QUEUED.into(), vec![]),
                    None,
                    String::new(),
                    SubmitWhen::Queue.into(),
                )
                .unwrap();
            rt.app.input_box.set_input(REWIND_DRAFT.into());
            rt.app.persist_input();
            catch_up(rt);
            rt.app.hear_saved();
            rt.app.sync_focused_queue();
            rt.app.queue.set_focus();
            let events = journal.context_events();
            let saved = journal.snapshot().histories[&root.id()].clone();
            let history = rt.handles.history.load_full();
            assert_eq!(rt.app.main_chat().last_message_text(), REWIND_TARGET);
            assert_eq!(rt.app.queue.focus(), Some(0));
            let completion = select_rewind(event_loop);
            event_loop.handle_internal(completion);
            let rt = &mut event_loop.sessions[0];
            assert!(!rt.app.phase.is_rewinding());
            assert!(
                rt.app
                    .last_notice()
                    .is_some_and(|text| text.contains(REWIND_IO_ERROR))
            );
            assert_eq!(rt.app.main_chat().last_message_text(), REWIND_TARGET);
            assert_eq!(rt.app.input_box.buffer.value(), REWIND_DRAFT);
            assert_eq!(
                rt.app.saved().draft(None).map(|draft| draft.text()),
                Some(REWIND_DRAFT)
            );
            assert_eq!(rt.app.queue.focus(), Some(0));
            assert_eq!(rt.app.queue.text_messages(), [REWIND_QUEUED]);
            assert_eq!(actor.snapshot().queued, 1);
            assert!(ticket.peek_result().is_none());
            assert!(Arc::ptr_eq(&history, &rt.handles.history.load_full()));
            let snapshot = journal.snapshot();
            let current = &snapshot.histories[&root.id()];
            assert_eq!(current.epoch, saved.epoch);
            assert_eq!(current.ids, saved.ids);
            assert_eq!(current.messages, saved.messages);
            assert_eq!(current.conversation, saved.conversation);
            assert_eq!(journal.context_events(), events);
            assert!(!rt.app.has_modal_overlay());
            smol::block_on(rt.checkpoint.close()).unwrap();
            let reopened = AppSession::load(rt.id(), &event_loop.ctx.storage).unwrap();
            assert_eq!(reopened.history_snapshot().messages, history.messages);
            assert_eq!(reopened.history_snapshot().ids, history.ids);
            assert_eq!(reopened.meta.input_draft.as_deref(), Some(REWIND_DRAFT));
            assert!(
                !reopened
                    .context_events()
                    .iter()
                    .any(|event| event["t"] == "fork")
            );
        },
    );
}

#[test]
fn applied_rewind_matches_reopened_session() {
    with_event_loop_runtime(
        |harness| rewind_runtime(harness, false),
        |event_loop| {
            event_loop.dispatch(0, vec![Action::BeginRewind]);
            let rt = &mut event_loop.sessions[0];
            let root = rt.session.root().clone();
            let actor = root.actor().unwrap();
            let ticket = actor
                .submit(
                    AgentInput::new(REWIND_QUEUED.into(), vec![]),
                    None,
                    String::new(),
                    SubmitWhen::Queue.into(),
                )
                .unwrap();
            rt.app.input_box.set_input(REWIND_DRAFT.into());
            rt.app.persist_input();
            let completion = select_rewind(event_loop);
            assert!(matches!(
                &completion,
                InternalEvent::RewindCommitted {
                    result: Ok(RewindResult::Forked { .. }),
                    ..
                }
            ));
            assert_eq!(actor.snapshot().queued, 0);
            assert!(ticket.peek_result().is_some());
            event_loop.handle_internal(completion);
            let app = &mut event_loop.sessions[0].app;
            assert_eq!(app.input_box.buffer.value(), REWIND_TARGET);
            assert!(app.main_chat().last_message_text().contains(REWIND_NOTE));
            assert!(app.queue.is_empty());
            let rt = &event_loop.sessions[0];
            let reopened = AppSession::load(rt.id(), &event_loop.ctx.storage).unwrap();
            assert_eq!(reopened.meta.input_draft.as_deref(), Some(REWIND_TARGET));
            let reopened_view = reopened.latest_state().unwrap();
            assert!(
                !reopened_view.scopes[&Some(root.id())]
                    .admitted
                    .contains_key(&ticket.turn_id())
            );
            let history = rt.handles.history.load_full();
            assert_eq!(reopened.history_snapshot().messages, history.messages);
            assert_eq!(reopened.history_snapshot().ids, history.ids);
            let view = root.manager().journal().snapshot().fold().unwrap();
            assert!(
                view.scopes[&Some(root.id())]
                    .results
                    .iter()
                    .any(|(turn, _)| *turn == ticket.turn_id())
            );
        },
    );
}

fn rewind_to_the_first_prompt(event_loop: &mut EventLoop<'_>) {
    event_loop.sessions[0].activate_deferred();
    event_loop.dispatch(0, vec![Action::BeginRewind]);
    let completion = select_rewind(event_loop);
    event_loop.handle_internal(completion);
}

/// How the user leaves a session.
#[derive(Clone, Copy, PartialEq)]
enum Leaving {
    Quit,
    QuitFromAnotherTab,
    New,
    OpenAnother,
}

/// The log still holds what a rewind to the first prompt cut off. So however
/// the user leaves the session, it stays, under the title of that prompt.
#[test_case(Leaving::Quit; "quit")]
#[test_case(Leaving::QuitFromAnotherTab; "quit_from_another_tab")]
#[test_case(Leaving::New; "new")]
#[test_case(Leaving::OpenAnother; "open_another")]
fn session_rewound_to_its_first_prompt_stays_once_left(leaving: Leaving) {
    const OTHER: &str = "another conversation";
    let mut harness = RuntimeHarness::new();
    let storage = harness.ctx().storage.clone();
    let mut other = harness.session();
    other.push_message(Message::user(OTHER.into()));
    other.save(&storage).unwrap();
    let runtime = rewind_runtime(&mut harness, false);
    let id = runtime.id();
    let mut terminal = test_tty();
    let mut event_loop = event_loop_on(&mut harness, runtime, &mut terminal);
    let cwd = event_loop.ctx.workspace_cwd.clone();
    rewind_to_the_first_prompt(&mut event_loop);
    match leaving {
        Leaving::Quit => {}
        Leaving::QuitFromAnotherTab => {
            let idx = push_blank(&mut event_loop);
            event_loop.set_focused(idx);
        }
        Leaving::New => {
            event_loop.request_replacement(0, SessionReplacementKind::Reset);
            pump_until(&mut event_loop, |event_loop| {
                event_loop.sessions[0].id() != id
            });
        }
        Leaving::OpenAnother => {
            let app = &mut event_loop.sessions[0].app;
            app.input_box.set_input(String::new());
            app.persist_input();
            app.hear_saved();
            let (reply, result) = flume::bounded(1);
            let request = SessionRequest::Focus {
                id: other.id.to_string(),
            };
            event_loop.handle_session_request(event_loop.focused, request, reply);
            pump_until(&mut event_loop, |_| !result.is_empty());
            result.try_recv().unwrap().unwrap();
            assert_eq!(event_loop.sessions[0].id(), id);
            assert_eq!(event_loop.sessions[event_loop.focused].id(), other.id);
        }
    }

    let resumable = event_loop.shutdown().resumable();

    if leaving == Leaving::Quit {
        assert_eq!(resumable, Some((id, REWIND_TARGET.to_owned())));
        let latest = AppSession::latest_id(&cwd, &storage).unwrap();
        assert_eq!(latest, Some(id));
    }
    let listed = AppSession::list(&cwd, &storage).unwrap();
    let row = listed.iter().find(|row| row.id == id).unwrap();
    assert_eq!(row.title, REWIND_TARGET);
    let saved = AppSession::load(id, &storage).unwrap();
    let draft = (leaving != Leaving::OpenAnother).then_some(REWIND_TARGET);
    assert_eq!(saved.meta.input_draft.as_deref(), draft);
    assert!(session_lock::claim(&storage, &id).unwrap().is_some());
}

/// The edited prompt is sent, but its turn has not taken it yet.
#[test]
fn quit_keeps_a_prompt_that_waits_after_a_rewind_to_the_first_one() {
    const EDITED: &str = "edited rewind target";
    let mut harness = RuntimeHarness::new();
    let storage = harness.ctx().storage.clone();
    let runtime = rewind_runtime(&mut harness, false);
    let id = runtime.id();
    let mut terminal = test_tty();
    let mut event_loop = event_loop_on(&mut harness, runtime, &mut terminal);
    rewind_to_the_first_prompt(&mut event_loop);
    let (manager, root) = event_loop.sessions[0].handles.manager_and_root();
    let actor = manager.actor(root).unwrap();
    let _idle = actor.prepare_idle().unwrap();
    event_loop.submit_text(0, EDITED.into()).unwrap();
    assert_eq!(actor.snapshot().queued, 1);

    event_loop.shutdown();

    let state = AppSession::load(id, &storage)
        .unwrap()
        .latest_state()
        .unwrap();
    let waiting: Vec<_> = state.scopes[&Some(root)]
        .turn_inputs
        .values()
        .map(|input| input["message"].as_str().unwrap())
        .collect();
    assert_eq!(waiting, [EDITED]);
}

/// The user goes back from an implementation to its plan, rewinds that to its
/// first prompt and quits. The implementation still leads to the plan.
#[test]
fn quit_keeps_a_rewound_plan_its_implementation_links_to() {
    let mut harness = RuntimeHarness::new();
    let storage = harness.ctx().storage.clone();
    let mut plan = harness.session();
    plan.push_message(Message::user(REWIND_TARGET.into()));
    plan.save(&storage).unwrap();
    let mut implementation = harness.session();
    implementation.set_parent(Some(ParentLink {
        session: plan.id,
        message: None,
    }));
    let implementation_id = implementation.id;
    let runtime = harness.runtime(implementation);
    let mut terminal = test_tty();
    let mut event_loop = event_loop_on(&mut harness, runtime, &mut terminal);
    event_loop.back_to_planning(0, plan.id);
    pump_until(&mut event_loop, |event_loop| {
        event_loop.sessions[0].id() == plan.id
    });
    rewind_to_the_first_prompt(&mut event_loop);

    event_loop.shutdown();

    let implementation = AppSession::load(implementation_id, &storage).unwrap();
    let linked = implementation.parent().unwrap().session;
    assert_eq!(linked, plan.id);
    assert!(AppSession::load(linked, &storage).is_ok());
}

#[test_case(false; "submit_releases_held_input")]
#[test_case(true; "escape_brings_held_input_back")]
fn failed_turn_keeps_actor_queue_visible(cancel: bool) {
    const FIRST: &str = "failing request";
    const HELD: &str = "held request";
    const NEXT: &str = "new request";
    const FAILURE: &str = "fixture request failed";

    struct FailingProvider {
        entered: flume::Sender<()>,
        fail: flume::Receiver<()>,
    }

    impl Provider for FailingProvider {
        fn stream_message<'a>(
            &'a self,
            _model: &'a Model,
            _messages: &'a [Message],
            _system: &'a str,
            _tools: &'a serde_json::Value,
            _event_tx: &'a flume::Sender<makima_providers::ProviderEvent>,
            _opts: ModelSettings,
            _session_id: Option<&'a SessionRef>,
            _invocation: &'a Invocation,
            _delivery: RequestDelivery,
        ) -> BoxFuture<'a, Result<StreamResponse, AgentError>> {
            Box::pin(async move {
                self.entered.send(()).unwrap();
                self.fail.recv_async().await.unwrap();
                Err(AgentError::Config {
                    message: FAILURE.into(),
                })
            })
        }
    }

    let (entered, requests) = flume::unbounded();
    let (fail, gate) = flume::bounded(1);
    with_event_loop_runtime(
        |harness| {
            harness
                .ctx()
                .spawn_runtime_with_provider(
                    harness.session(),
                    Some(PreparedProvider {
                        model: crate::components::test_model(),
                        provider: Arc::new(FailingProvider {
                            entered,
                            fail: gate,
                        }),
                    }),
                )
                .unwrap()
        },
        |event_loop| {
            let submit = |event_loop: &mut EventLoop<'_>, text: &str| {
                event_loop.handle_input(Event::Paste(text.into()));
                event_loop.handle_input(Event::Key(crate::components::key(KeyCode::Enter)));
            };
            let (manager, root) = event_loop.sessions[0].handles.manager_and_root();
            let actor = manager.actor(root).unwrap();
            submit(event_loop, FIRST);
            requests.recv_timeout(SESSION_OP_TIMEOUT).unwrap();
            actor
                .submit(
                    AgentInput::new(HELD.into(), vec![]),
                    None,
                    String::new(),
                    TurnAdmissionOptions {
                        when: SubmitWhen::Queue,
                        provenance: TurnProvenance {
                            origin: TurnOrigin::User,
                            ..Default::default()
                        },
                        ..Default::default()
                    },
                )
                .unwrap();
            fail.send(()).unwrap();
            pump_until(event_loop, |event_loop| {
                actor.input_held()
                    && matches!(event_loop.sessions[0].app.status, Status::Error { .. })
                    && event_loop.sessions[0].app.last_notice() == Some(FAILURE)
            });
            let runtime = &event_loop.sessions[0];
            assert_eq!(runtime.app.queue.text_messages(), [HELD]);
            assert!(!runtime.quiescent());
            assert!(requests.is_empty());

            if cancel {
                for _ in 0..2 {
                    event_loop.handle_input(Event::Key(crate::components::key(KeyCode::Esc)));
                }
                let app = &event_loop.sessions[0].app;
                assert!(!actor.input_held());
                assert!(app.queue.is_empty());
                assert_eq!(app.input_box.buffer.value(), format!("{HELD}\n"));
                assert_eq!(app.status, Status::Idle);
                assert!(requests.is_empty());
            } else {
                let presentation = runtime.app.run_id;
                submit(event_loop, NEXT);
                let app = &event_loop.sessions[0].app;
                assert_eq!(app.run_id, presentation);
                assert_ne!(app.chats[0].last_message_text(), NEXT);
                requests.recv_timeout(SESSION_OP_TIMEOUT).unwrap();
                pump_until(event_loop, |event_loop| {
                    let chat = &event_loop.sessions[0].app.chats[0];
                    (0..chat.message_count()).any(|i| {
                        chat.message_at(i)
                            .is_some_and(|message| message.text == HELD)
                    })
                });
                assert!(!actor.input_held());
            }
        },
    );
}

#[test]
fn turn_submitted_at_startup_completes_on_prepared_provider() {
    with_event_loop(|event_loop| {
        let (requests_tx, requests_rx) = flume::unbounded();
        let (prepare, started, release) = gated_preparer(Arc::new(AnsweringProvider {
            requests: requests_tx,
            usage: TokenUsage::default(),
        }));
        set_preparer(&event_loop.ctx, prepare);
        let mut stored = AppSession::new(model_id(PREPARED_MODEL), &event_loop.ctx.workspace_cwd);
        stored.save(&event_loop.ctx.storage).unwrap();
        let opened = smol::block_on(event_loop.ctx.open(OpenParams {
            session: OpenSession::Stored { id: stored.id },
            reason: OpenReason::Startup,
            in_place_of: None,
            beside: None,
            previous: None,
        }));
        let Ok(runtime) = opened else {
            panic!("the session opens before its provider is ready");
        };
        let index = event_loop.push_runtime(*runtime);
        event_loop
            .submit_text(index, STARTUP_PROMPT.into())
            .unwrap();
        started.recv_timeout(RUNTIME_SHUTDOWN_TIMEOUT).unwrap();
        assert!(requests_rx.is_empty());

        let before = event_loop.sessions[index]
            .model_slot
            .load()
            .provider
            .identity();
        release.send(()).unwrap();
        assert_eq!(
            requests_rx.recv_timeout(RUNTIME_SHUTDOWN_TIMEOUT).unwrap(),
            model_id(PREPARED_MODEL)
        );
        let (manager, root) = event_loop.sessions[index].handles.manager_and_root();
        let actor = manager.actor(root).unwrap();
        pump_until(event_loop, |event_loop| {
            matches!(actor.snapshot().latest, Some(TurnOutcome::Completed { .. }))
                && event_loop.sessions[index]
                    .model_slot
                    .load()
                    .provider
                    .identity()
                    != before
        });
        shutdown_manager(&manager);
    });
}

#[test_case(false; "startup_model_ready")]
#[test_case(true; "startup_model_still_preparing")]
fn recovered_turn_waits_for_committed_startup_model_fallback(startup_pending: bool) {
    const RESTORE_FAILURE: &str = "saved model credentials unavailable";
    const PREPARED_WINDOW: u32 = 123_456;
    const SAVED_INPUT_PRICE: f64 = 2.0;
    const FALLBACK_INPUT_PRICE: f64 = 4.0;
    const USAGE: TokenUsage = TokenUsage {
        input: 1_000,
        output: 0,
        cache_creation: 0,
        cache_read: 0,
    };
    const FALLBACK_COST: f64 = 0.004;
    let (waiting_tx, waiting_rx) = flume::bounded(1);
    let waiter = Arc::new(PendingProvider::with_request_probe(waiting_tx));
    let runtime_waiter = Arc::clone(&waiter);
    let (requests_tx, requests_rx) = flume::unbounded();
    let fallback: Arc<dyn Provider> = Arc::new(AnsweringProvider {
        requests: requests_tx,
        usage: USAGE,
    });
    let startup = Arc::new(PendingProvider::default());
    let root = AgentId::generate();
    let turn = TurnId::generate();
    with_event_loop_runtime(
        |harness| {
            if startup_pending {
                harness.change_host(|ctx| {
                    let model = ctx.model_slot.load().model.clone();
                    ctx.model_slot = ProviderSlot::new(model, startup.clone()).0;
                });
            }
            let ctx = harness.ctx();
            let mut session = harness.session();
            session.model = model_id(PREPARED_MODEL);
            session.bind_root_id(root).unwrap();
            session.push_message(Message::user(STARTUP_PROMPT.into()));
            session.push_state(StoredStateRecord {
                seq: session.next_state_seq(),
                agent: Some(root),
                generation: 0,
                change: StateChange::Admitted {
                    turn,
                    origin: StoredTurnOrigin::User,
                },
            });
            session.save(&ctx.storage).unwrap();
            let mut saved_model = Model::from_id(model_id(PREPARED_MODEL));
            saved_model.pricing.input = SAVED_INPUT_PRICE;
            let opened = ctx
                .host()
                .open_waiting_for_test(
                    session,
                    PreparedProvider {
                        model: saved_model,
                        provider: runtime_waiter.clone(),
                    },
                    runtime_waiter,
                )
                .unwrap();
            let Ok(mut runtime) = smol::block_on(ctx.clone().attach(opened)) else {
                panic!("the session opens");
            };
            runtime.activate_deferred();
            *runtime
        },
        |event_loop| {
            waiting_rx.recv_timeout(PUMP_TIMEOUT).unwrap();
            let runtime = &event_loop.sessions[0];
            let session = runtime.id();
            let actor = runtime.handles.manager_and_root().0.actor(root).unwrap();
            let ticket = actor.turn_ticket(turn).unwrap();
            let config = actor.effective_config().unwrap();
            assert_eq!(config.model.id, model_id(PREPARED_MODEL));
            assert_eq!(config.model.pricing.input, SAVED_INPUT_PRICE);
            let mut startup_model = event_loop.ctx.model_slot.load().model.clone();
            startup_model.context_window = PREPARED_WINDOW;
            startup_model.pricing.input = FALLBACK_INPUT_PRICE;
            let startup_id = startup_model.id.clone();
            let prepared_startup = PreparedProvider {
                model: startup_model,
                provider: fallback,
            };
            if !startup_pending {
                event_loop.ctx.model_slot.install(
                    prepared_startup.model.clone(),
                    prepared_startup.provider.clone(),
                );
            }
            set_preparer(
                &event_loop.ctx,
                sync_preparer(|_| Err(Arc::from(RESTORE_FAILURE))),
            );
            let host = event_loop.ctx.host().clone();
            host.await_provider_for_test(session, waiter);
            // Only that is rendered, as the session's own events are read below.
            let warned = next_worker_notice(event_loop);
            event_loop.render_in(event_loop.focused, UiAction::WorkerNotice(warned));
            assert_eq!(
                event_loop.sessions[0].app.notices().last(),
                Some(&Notice::warn(restore_warning(
                    &model_id(PREPARED_MODEL),
                    &ConfigChangeError::ModelPreparation(RESTORE_FAILURE.into()).to_string(),
                    &prepared_startup.model,
                ))),
            );
            if startup_pending {
                assert_eq!(
                    actor.effective_config().unwrap().model.id,
                    model_id(PREPARED_MODEL)
                );
                assert!(requests_rx.is_empty());
                smol::block_on(startup.fill(Ok(prepared_startup)));
            }
            assert_eq!(requests_rx.recv_timeout(PUMP_TIMEOUT).unwrap(), startup_id);
            let outcome = smol::block_on(bounded_session_op(
                async { Ok(ticket.wait().await) },
                PUMP_TIMEOUT,
            ))
            .unwrap();
            assert!(matches!(outcome, TurnOutcome::Completed { .. }));
            assert_eq!(outcome.turn_id(), turn);
            assert_eq!(
                actor.effective_config().unwrap().model.context_window,
                PREPARED_WINDOW
            );
            let saved = AppSession::load(session, &event_loop.ctx.storage).unwrap();
            let state = saved.latest_state().unwrap();
            assert_eq!(
                state.scopes[&Some(root)].config.as_ref().unwrap().model,
                startup_id
            );
            assert_eq!(saved.usage_by_model().len(), 1);
            assert_eq!(
                saved.usage_by_model()[&startup_id],
                USAGE.billed(Some(FALLBACK_COST))
            );

            let mut switched = None;
            let mut completed = None;
            catch_up(&event_loop.sessions[0]);
            let app = &mut event_loop.sessions[0].app;
            loop {
                app.hear_lines();
                let Some(ForLoop::Event(envelope)) = app.take_for_loop() else {
                    break;
                };
                match envelope.event {
                    AgentEvent::ModelSwitched {
                        model,
                        context_window,
                    } => {
                        switched = Some((model, context_window));
                    }
                    AgentEvent::TurnComplete(event) => completed = Some(event),
                    _ => {}
                }
            }
            assert_eq!(switched, Some((startup_id.clone(), PREPARED_WINDOW)));
            let completed = completed.unwrap();
            assert_eq!(completed.model, startup_id);
            assert_eq!(completed.cost, Some(FALLBACK_COST));
        },
    );
}

/// A runtime on a provider that answers when told, behind the port the TUI
/// uses or behind the one of the fixtures.
fn with_gated_provider(
    wire: bool,
    test: impl FnOnce(&mut EventLoop<'_>, &flume::Receiver<GoalRequest>),
) {
    let (requests_tx, requests) = flume::unbounded();
    let mut loopback = None;
    with_event_loop_runtime(
        |harness| {
            if wire {
                loopback = Some(harness.connect_loopback());
            }
            let provider = PreparedProvider {
                model: crate::components::test_model(),
                provider: Arc::new(GoalProvider(requests_tx)),
            };
            harness
                .ctx()
                .spawn_runtime_with_provider(harness.session(), Some(provider))
                .unwrap()
        },
        |event_loop| test(event_loop, &requests),
    );
    drop(loopback);
}

fn is_told(request: &GoalRequest, text: &str) -> bool {
    serde_json::to_string(&request.messages)
        .unwrap()
        .contains(text)
}

const TOLD: &str = "the build failed";
const TYPED: &str = "look at the logs";

#[test_case(false; "direct")]
#[test_case(true; "loopback")]
fn a_notification_runs_the_root_once_it_is_free(wire: bool) {
    with_gated_provider(wire, |event_loop, requests| {
        let (manager, root) = event_loop.sessions[0].handles.manager_and_root();
        let actor = manager.actor(root).unwrap();
        let session = event_loop.sessions[0].id();
        let shown = event_loop.sessions[0].app.run_id;
        let guard = actor.prepare_idle().unwrap();
        SessionMailbox::notify(session, TOLD.into(), true).unwrap();
        let _ = event_loop.sessions[0].handles.events.sync().recv();
        assert!(actor.latest_ticket().is_none(), "something holds the root");
        drop(guard);
        pump_until(event_loop, |_| !requests.is_empty());
        let request = requests.recv().unwrap();
        assert!(is_told(&request, TOLD));
        pump_until(event_loop, |event_loop| {
            event_loop.sessions[0].app.status == Status::Streaming
        });
        let app = &event_loop.sessions[0].app;
        assert!(app.run_id > shown);
        assert_eq!(app.chats[0].message_count(), 0, "nobody typed it");
        request.finish.send(()).unwrap();
        pump_until(event_loop, |event_loop| event_loop.sessions[0].quiescent());
        assert!(requests.is_empty());
    });
}

#[test_case(false; "direct")]
#[test_case(true; "loopback")]
fn a_typed_prompt_goes_before_a_notification(wire: bool) {
    with_gated_provider(wire, |event_loop, requests| {
        let (manager, root) = event_loop.sessions[0].handles.manager_and_root();
        let actor = manager.actor(root).unwrap();
        let guard = actor.prepare_idle().unwrap();
        event_loop.handle_input(Event::Paste(TYPED.into()));
        event_loop.handle_input(Event::Key(crate::components::key(KeyCode::Enter)));
        let app = &event_loop.sessions[0].app;
        assert_eq!(app.status, Status::Streaming);
        assert_eq!(app.chats[0].last_message_text(), TYPED);
        SessionMailbox::notify(event_loop.sessions[0].id(), TOLD.into(), true).unwrap();
        let _ = event_loop.sessions[0].handles.events.sync().recv();
        let first = actor.latest_ticket().unwrap().turn_id();
        drop(guard);
        let request = requests.recv_timeout(PUMP_TIMEOUT).unwrap();
        assert!(is_told(&request, TYPED));
        assert_eq!(actor.snapshot().active_turn, Some(first));
        request.finish.send(()).unwrap();
        pump_until(event_loop, |event_loop| {
            event_loop.sessions[0].quiescent() || !requests.is_empty()
        });
    });
}

#[test]
fn a_prompt_after_escape_runs_over_the_loopback() {
    with_gated_provider(true, |event_loop, requests| {
        let submit = |event_loop: &mut EventLoop<'_>, text: &str| {
            event_loop.handle_input(Event::Paste(text.into()));
            event_loop.handle_input(Event::Key(crate::components::key(KeyCode::Enter)));
        };
        submit(event_loop, TOLD);
        let _cancelled = requests.recv_timeout(PUMP_TIMEOUT).unwrap();
        let first = event_loop.sessions[0].app.run_id;
        for _ in 0..2 {
            event_loop.handle_input(Event::Key(crate::components::key(KeyCode::Esc)));
        }
        assert_eq!(event_loop.sessions[0].app.status, Status::Idle);
        submit(event_loop, TYPED);
        let app = &event_loop.sessions[0].app;
        assert!(app.run_id > first);
        assert_eq!(app.chats[0].last_message_text(), TYPED);
        let request = requests.recv_timeout(PUMP_TIMEOUT).unwrap();
        assert!(is_told(&request, TYPED));
        request.finish.send(()).unwrap();
        pump_until(event_loop, |event_loop| event_loop.sessions[0].quiescent());
        assert_eq!(event_loop.sessions[0].app.status, Status::Idle);
    });
}
/// Runs the loop's wakes as [`EventLoop::run`] does, until {done} holds.
fn run_until(event_loop: &mut EventLoop<'_>, mut done: impl FnMut(&EventLoop<'_>) -> bool) {
    let deadline = Instant::now() + PUMP_TIMEOUT;
    while !done(event_loop) {
        assert!(Instant::now() < deadline, "event processing timed out");
        match event_loop.next_wake(Duration::ZERO) {
            // The harness has no terminal.
            Some(Wake::InputGone) | None => std::thread::yield_now(),
            Some(wake) => event_loop.handle_wake(wake).unwrap(),
        }
        let _ = event_loop.tick();
    }
}

fn exits(event_loop: &EventLoop<'_>) -> bool {
    let runtime = &event_loop.sessions[0];
    runtime.app.exit_request != ExitRequest::None && !runtime.notifications.waiting_for_drain()
}

/// The run that a plugin's message starts after the prompt belongs to it.
#[test_case(false; "direct")]
#[test_case(true; "loopback")]
fn exit_on_done_waits_for_the_run_that_the_worker_starts(wire: bool) {
    with_gated_provider(wire, |event_loop, requests| {
        event_loop.sessions[0].app.exit_on_done = true;
        event_loop.handle_input(Event::Paste(TYPED.into()));
        event_loop.handle_input(Event::Key(crate::components::key(KeyCode::Enter)));
        let first = requests.recv_timeout(PUMP_TIMEOUT).unwrap();
        SessionMailbox::notify(event_loop.sessions[0].id(), TOLD.into(), true).unwrap();
        first.finish.send(()).unwrap();
        run_until(event_loop, |event_loop| {
            assert!(!exits(event_loop), "the message was not read yet");
            !requests.is_empty()
        });
        let second = requests.recv().unwrap();
        assert!(is_told(&second, TOLD));
        second.finish.send(()).unwrap();
        run_until(event_loop, exits);
        assert_eq!(
            event_loop.sessions[0].app.exit_request,
            ExitRequest::Success
        );
    });
}

/// Asking shows on the tab whose agent waits, and only there.
#[test_case(false; "direct")]
#[test_case(true; "loopback")]
fn a_background_tab_keeps_its_question_until_it_is_focused(wire: bool) {
    with_gated_provider(wire, |event_loop, _| {
        let session = AppSession::new(
            event_loop.ctx.model_slot.load().model.id.clone(),
            &event_loop.ctx.workspace_cwd,
        );
        let tab = event_loop.ctx.spawn_active_runtime(session).unwrap();
        let (root, answers) = (
            tab.handles.session.root().id(),
            &tab.handles.session.answers,
        );
        let pending = answers.register(root);
        let questions = json!([{ "question": "Which?", "options": [{ "label": "a" }] }]);
        tab.handles
            .session
            .agent_sender()
            .send(Envelope {
                event: AgentEvent::Question {
                    call: "question-1".into(),
                    ask: pending.key(),
                    questions,
                },
                subagent: None,
                identity: None,
            })
            .unwrap();
        event_loop.sessions.push(tab);
        run_until(event_loop, |event_loop| {
            event_loop.sessions[1].app.question_active()
        });
        let status = |index: usize| SessionStatus::of(&event_loop.sessions[index].app);
        assert!(status(0) == SessionStatus::Idle);
        assert!(status(1) == SessionStatus::NeedsInput);

        let enter = || Event::Key(crate::components::key(KeyCode::Enter));
        event_loop.handle_input(enter());
        assert!(pending.is_empty(), "another tab has the keyboard");
        event_loop.set_focused(1);
        read_the_screen(event_loop);
        event_loop.handle_input(enter());
        run_until(event_loop, |_| !pending.is_empty());
        let answer: serde_json::Value = serde_json::from_str(&pending.try_recv().unwrap()).unwrap();
        assert_eq!(answer, json!({ "answers": [["a"]] }));
    });
}
