//! What commands change, from the typed line to the agent it was typed for.

use makima_domain::{ModelSelectionPatch, ModelSettingsPatch, ThinkingConfig};
use makima_providers::login::{
    AuthMethod, AuthSpec, AuthState, AuthStatus, InteractionRequest, InteractionService,
};
use makima_providers::provider::{BoxFuture, unconfigured};
use makima_providers::{
    AgentError, ModelInfo, ModelTiers, ProviderBackend, RegisteredProvider, ThinkingSupport,
};
use test_case::test_case;

use super::*;
use crate::components::picker::Picker;
use crate::model_id;
use crate::repaint::Cadence;

const MODEL: &str = "openai/gpt-9";

fn capable(event_loop: &mut EventLoop<'_>) {
    set_preparer(
        &event_loop.ctx,
        sync_preparer(|mut model| {
            model.thinking_support = Some(ThinkingSupport::Yes);
            model.fast_support = Some(FastSupport::Supported);
            Ok(PreparedProvider {
                model,
                provider: Arc::new(StubProvider),
            })
        }),
    );
    run_command(event_loop, 0, "/model openai/gpt-5 thinking=low fast=true").unwrap();
}

fn picked(
    model: &str,
    thinking: Option<ThinkingConfig>,
    fast: Option<bool>,
) -> ModelSelectionPatch {
    ModelSelectionPatch {
        model: if model.is_empty() {
            Default::default()
        } else {
            model_id(model).into()
        },
        settings: ModelSettingsPatch { thinking, fast },
    }
}

/// A model that nobody discovered is still accepted.
#[test_case(MODEL.into(), picked(MODEL, None, None); "model_only")]
#[test_case(
    format!("{MODEL}{{thinking=high,fast=true}}"),
    picked(MODEL, Some(ThinkingConfig::Effort(Effort::High)), Some(true));
    "brace_options"
)]
#[test_case(
    format!("{MODEL} thinking=high fast=true"),
    picked(MODEL, Some(ThinkingConfig::Effort(Effort::High)), Some(true));
    "trailing_options"
)]
#[test_case(
    "thinking=off fast=false".into(),
    picked("", Some(ThinkingConfig::Off), Some(false));
    "options_only"
)]
fn a_model_command_makes_one_change(arguments: String, expected: ModelSelectionPatch) {
    with_event_loop(|event_loop| {
        capable(event_loop);
        let (manager, root) = event_loop.sessions[0].handles.manager_and_root();
        let actor = manager.actor(root).unwrap();
        let before = actor.config_snapshot().unwrap();
        let ran = run_command(event_loop, 0, &format!("/model {arguments}"));
        assert_eq!(ran, Ok(CommandOutcome::Completed));
        let after = actor.config_snapshot().unwrap();
        assert_eq!(after.generation, before.generation + 1);
        let model = expected.model_id();
        assert_eq!(
            after.config.model.id,
            model.clone().unwrap_or(before.config.model.id.clone())
        );
        if let Some(thinking) = expected.settings.thinking {
            assert_eq!(after.config.thinking, thinking);
        }
        if let Some(fast) = expected.settings.fast {
            assert_eq!(after.config.fast, fast);
        }
        show_command_news(event_loop, 0);
        assert!(!event_loop.sessions[0].app.model_picker.is_open());
        if let Some(model) = model {
            let earlier = before.config.model.id.clone();
            let ranked = event_loop
                .ctx
                .catalog
                .rank(vec![earlier.clone(), model.clone()]);
            assert_eq!(ranked, [model, earlier]);
        }
    });
}

#[test]
fn a_yolo_command_flips_the_session_and_says_so() {
    with_event_loop(|event_loop| {
        for enabled in [true, false] {
            let ran = run_command(event_loop, 0, "/yolo");
            assert_eq!(ran, Ok(CommandOutcome::Completed));
            let event = next_command_event(event_loop, 0);
            assert_eq!(event, CommandEvent::News(CommandNews::Yolo { enabled }));
            event_loop.handle_command(0, event);
            assert_eq!(event_loop.sessions[0].app.is_yolo(), enabled);
            assert!(event_loop.sessions[0].app.last_notice().is_some());
        }
    });
}

/// The views go out after the update that ran the command, unless the loop
/// sends them first.
#[test_case(false; "direct")]
#[test_case(true; "loopback")]
fn a_command_sees_the_views_of_the_update_that_ran_it(wire: bool) {
    const BEFORE: &str = "before";
    const AFTER: &str = "after";
    const SOURCE: &str = r#"
        makima.api.register_command({
          name = "/title", description = "shows the title", tui_only = false,
          handler = function()
            makima.ui.set_status_hint({ { "title", makima.ui.session_view().title } })
          end,
        })
    "#;
    with_event_loop(|event_loop| {
        let host = PluginHost::with_command_registry(
            BUNDLE,
            Arc::new(ToolRegistry::new()),
            event_loop.ctx.command_runtime.registry.clone(),
            false,
            makima_lua::ui_sink::HostUi::Frontend,
        )
        .unwrap();
        host.load_source("titled", SOURCE).unwrap();
        let loopback = wire.then(|| makima_lua::Loopback::spawn(&host).unwrap());
        let port = loopback
            .as_ref()
            .map_or_else(|| host.event_handle().into(), makima_lua::Loopback::port);
        event_loop.ctx.lua_event_handle = port.clone();
        connect(event_loop, 0, &port, |_| {});
        event_loop.sessions[0].app.set_title(BEFORE.into());
        event_loop.mark_views_dirty();
        event_loop.publish_views();

        event_loop.sessions[0].app.set_title(AFTER.into());
        let ran = run_command(event_loop, 0, "/title");
        assert_eq!(ran, Ok(CommandOutcome::Completed));
        assert_eq!(host.hint_reader().load_full().entries[0].1[0].1, AFTER);
    });
}

fn on_port(event_loop: &mut EventLoop<'_>, wire: bool, test: impl FnOnce(&mut EventLoop<'_>)) {
    let host = PluginHost::with_command_registry(
        BUNDLE,
        Arc::new(ToolRegistry::new()),
        event_loop.ctx.command_runtime.registry.clone(),
        false,
        makima_lua::ui_sink::HostUi::Frontend,
    )
    .unwrap();
    let loopback = wire.then(|| makima_lua::Loopback::spawn(&host).unwrap());
    let port = loopback
        .as_ref()
        .map_or_else(|| host.event_handle().into(), makima_lua::Loopback::port);
    connect(event_loop, 0, &port, |_| {});
    test(event_loop);
}

#[test_case(false; "direct")]
#[test_case(true; "loopback")]
fn a_command_goes_on_once_its_client_answered(wire: bool) {
    with_event_loop(|event_loop| {
        on_port(event_loop, wire, |event_loop| {
            start_command(event_loop, 0, "/help");
            let asked = next_command_event(event_loop, 0);
            assert!(matches!(asked, CommandEvent::Frontend(..)), "{asked:?}");
            event_loop.handle_command(0, asked);
            assert_eq!(
                command_outcome(event_loop, 0),
                Ok(CommandOutcome::Completed)
            );

            // The client refuses, and the command says so.
            let events = event_loop.sessions[0].handles.events.clone();
            let app = &mut event_loop.sessions[0].app;
            app.run_command(None, "/help".into(), Vec::new());
            let CommandEvent::Frontend(request, _) = next_command_event(event_loop, 0) else {
                panic!("the client was not asked");
            };
            events.answer_frontend(request, Err(CommandError::StaleTarget));
            assert_eq!(
                command_outcome(event_loop, 0),
                Err(CommandError::StaleTarget.to_string())
            );
        });
    });
}

#[test_case(false; "direct")]
#[test_case(true; "loopback")]
fn a_prompt_of_a_command_is_admitted_before_its_run_is_told(wire: bool) {
    with_event_loop(|event_loop| {
        on_port(event_loop, wire, |event_loop| {
            let turn = makima_commands::AgentTurn {
                content: OBSERVATION.into(),
                prompt: None,
            };
            let probe = probe(event_loop, ProbeFor::Turn(turn));
            probe.release();
            start_command(event_loop, 0, PROBE_COMMAND);
            let mut before = Vec::new();
            let app = &mut event_loop.sessions[0].app;
            let ran = loop {
                app.hear_lines();
                if let Some(ran) = app.next_ran() {
                    break ran;
                }
                if let Some(ForLoop::Event(envelope)) = app.take_for_loop() {
                    before.extend(envelope.presentation());
                }
            };
            let Ok(CommandOutcome::Prompted { admission }) = ran else {
                panic!("the command sent no prompt: {ran:?}");
            };
            assert!(admission.starting);
            assert!(!before.contains(&admission.presentation), "{before:?}");
            assert_eq!(app.status, Status::Streaming);
            assert_eq!(app.run_id, admission.presentation);
        });
    });
}

#[test_case(false; "direct")]
#[test_case(true; "loopback")]
fn a_typed_argument_completes_through_the_worker(wire: bool) {
    const FOLDER: &str = "completed-folder";
    with_event_loop(|event_loop| {
        on_port(event_loop, wire, |event_loop| {
            let app = &mut event_loop.sessions[0].app;
            std::fs::create_dir(app.focused_cwd().join(FOLDER)).unwrap();
            app.update(Msg::Paste("/cd completed".into()));
            while app.command_palette.cadence() == Cadence::PENDING {
                let _ = app.tick();
                std::thread::yield_now();
            }
            app.update(Msg::Key(crate::components::key(KeyCode::Tab)));
            assert_eq!(app.input_box.buffer.value(), format!("/cd {FOLDER}/"));
        });
    });
}

/// Asks for a key, then repeats it in its error.
struct AskingBackend;

impl ProviderBackend for AskingBackend {
    fn prepare(
        &self,
        model: Model,
        _: ModelInfo,
    ) -> BoxFuture<'static, Result<PreparedProvider, AgentError>> {
        Box::pin(async move {
            Ok(PreparedProvider {
                model,
                provider: unconfigured(),
            })
        })
    }

    fn discover(&self, _: bool) -> Option<BoxFuture<'static, Result<Vec<ModelInfo>, AgentError>>> {
        None
    }

    fn login(
        &self,
        _: String,
        _: serde_json::Value,
        ui: Arc<dyn InteractionService>,
    ) -> BoxFuture<'static, Result<Option<String>, AgentError>> {
        Box::pin(async move {
            ui.interact(InteractionRequest::Instructions(LOGIN_NOTE.into()))
                .await?;
            let key = InteractionRequest::Input {
                prompt: LOGIN_PROMPT.into(),
                secret: false,
                default: None,
            };
            let message = ui.interact(key).await?;
            Err(AgentError::Config { message })
        })
    }

    fn auth_status(
        &self,
        _: Option<serde_json::Value>,
    ) -> BoxFuture<'static, Result<AuthStatus, AgentError>> {
        Box::pin(async {
            Ok(AuthStatus {
                state: AuthState::Configured,
                detail: None,
            })
        })
    }

    fn logout(&self) -> Option<BoxFuture<'static, Result<(), AgentError>>> {
        None
    }
}

const LOGIN_NOTE: &str = "get a key first";
const LOGIN_PROMPT: &str = "Your key";
const LOGIN_KEY: &str = "rejected-key";

#[test_case(false; "direct")]
#[test_case(true; "loopback")]
fn a_login_runs_in_the_worker_and_asks_its_client(wire: bool) {
    let provider = RegisteredProvider {
        id: "asking".into(),
        display_name: "Asking".into(),
        models: Vec::new(),
        backend: Arc::new(AskingBackend),
        auth: AuthSpec {
            methods: vec![AuthMethod {
                id: "key".into(),
                label: "Key".into(),
            }],
            ..AuthSpec::default()
        },
        docs: None,
    };
    let providers = Arc::new(ProviderRegistry::new(vec![provider], ModelTiers::default()));
    with_event_loop_providers(providers, |event_loop| {
        on_port(event_loop, wire, |event_loop| {
            let app = &mut event_loop.sessions[0].app;
            let shows = |app: &mut App, text: &str| {
                let deadline = Instant::now() + Duration::from_secs(30);
                loop {
                    app.hear_lines();
                    let _ = app.poll_login_picker();
                    let backend = ratatui::backend::TestBackend::new(80, 24);
                    let mut terminal = ratatui::Terminal::new(backend).unwrap();
                    terminal
                        .draw(|frame| {
                            app.login_picker.view(frame, frame.area());
                        })
                        .unwrap();
                    let shown = crate::components::buffer_text(terminal.backend().buffer());
                    if shown.contains(text) {
                        return shown;
                    }
                    assert!(Instant::now() < deadline, "{text} is not in {shown}");
                    std::thread::yield_now();
                }
            };
            app.login_picker.open();
            shows(app, "Asking");
            app.update(Msg::Key(crate::components::key(KeyCode::Enter)));
            assert!(shows(app, LOGIN_PROMPT).contains(LOGIN_NOTE));
            app.update(Msg::Paste(LOGIN_KEY.into()));
            app.update(Msg::Key(crate::components::key(KeyCode::Enter)));
            shows(app, &format!("Error: {LOGIN_KEY}"));
        });
    });
}

/// A plugin that switches the main agent's model as the user's choice
/// records it, as `/model` does.
#[test_case(true ; "saved_as_default")]
#[test_case(false ; "not_the_users_choice")]
fn a_plugin_switch_is_recent_when_it_is_the_users_choice(save_default: bool) {
    const SWITCHED: &str = "plugin switch finished";
    /// Only guards against hangs.
    const ACTION_TIMEOUT: Duration = Duration::from_secs(30);
    with_event_loop(|event_loop| {
        capable(event_loop);
        let earlier = event_loop.sessions[0].config().unwrap().model.id.clone();
        let registry = event_loop.ctx.command_runtime.registry.clone();
        let host = PluginHost::with_command_registry(
            BUNDLE,
            Arc::clone(ToolRegistry::global()),
            registry.clone(),
            false,
            makima_lua::ui_sink::HostUi::Frontend,
        )
        .unwrap();
        open_on(event_loop, 0, &host.event_handle().into());
        host.load_source(
            "plugin_switch",
            &format!(
                r#"
                makima.api.register_command({{
                    name = "/plugin-switch", tui_only = false,
                    handler = function(_, ctx)
                        local root = assert(ctx:agent())
                        assert(root:set_model(ctx, "{MODEL}", {{ save_default = {save_default} }}))
                        makima.notify("{SWITCHED}")
                    end,
                }})
                "#
            ),
        )
        .unwrap();
        let actions = host.ui_action_rx();
        event_loop.sync_orchestration();
        let target = event_loop.sessions[0].commands.target_for_test().clone();

        smol::block_on(registry.dispatch_input(&target, "/plugin-switch".into()));

        assert!(matches!(
            actions.recv_timeout(ACTION_TIMEOUT).unwrap(),
            UiAction::Notice { text, .. } if text == SWITCHED
        ));
        let switched = model_id(MODEL);
        let ranked = event_loop
            .ctx
            .catalog
            .rank(vec![earlier.clone(), switched.clone()]);
        let expected = if save_default {
            [switched, earlier]
        } else {
            [earlier, switched]
        };
        assert_eq!(ranked, expected);
    });
}
