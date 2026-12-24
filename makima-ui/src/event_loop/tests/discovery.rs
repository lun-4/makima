use super::{with_event_loop_providers, with_event_loop_runtime_providers};
use crate::components::{Action, key, model_picker::ModelPickerAction};
use crate::event_loop::commands::target_models;
use crate::event_loop::{EventLoop, InternalEvent, ProviderSlot};
use crate::model_id;
use crossterm::event::KeyCode;
use makima_agent::session::options::MODEL_OPTION_ID;
use makima_commands::{CompletionResult, HostContextResponse, HostResponse};
use makima_domain::ModelPolicy;
use makima_lua::orchestration::ModelCatalog;
use makima_providers::login::{AuthSpec, AuthState, AuthStatus, InteractionService};
use makima_providers::provider::{self, BoxFuture};
use makima_providers::test_util::{FakeAuth, unchecked_registry};
use makima_providers::{
    AgentError, Model, ModelInfo, ModelTier, ModelTiers, PreparedProvider, ProviderBackend,
    ProviderRegistry, RegisteredProvider,
};
use makima_providers::{
    ModelCapabilities, ModelSelection, ModelSelectionPatch, ModelSettings, ThinkingSupport,
};
use ratatui::{Terminal, backend::TestBackend};
use serde_json::Value;
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use test_case::test_case;

/// Only guards against hangs; generous so a loaded runner cannot trip it.
const TIMEOUT: Duration = Duration::from_secs(30);
const PROVIDER: &str = "gateway";
const DISPLAY_NAME: &str = "Gateway";
const RECENT: &str = "gateway/discovery-recent";
const CATALOG: &str = "gateway/discovery-catalog";
const FAILURE_STATUS: u16 = 503;
const FAILURE_MESSAGE: &str = "listing unavailable";

/// Discovery that waits for the test to release it, then fails.
struct SlowFailingBackend {
    auth: FakeAuth,
    entered: flume::Sender<()>,
    release: flume::Receiver<()>,
}

impl ProviderBackend for SlowFailingBackend {
    fn prepare(
        &self,
        model: Model,
        _info: ModelInfo,
    ) -> BoxFuture<'static, Result<PreparedProvider, AgentError>> {
        Box::pin(async move {
            Ok(PreparedProvider {
                model,
                provider: provider::unconfigured(),
            })
        })
    }

    fn discover(
        &self,
        _refresh: bool,
    ) -> Option<BoxFuture<'static, Result<Vec<ModelInfo>, AgentError>>> {
        let (entered, release) = (self.entered.clone(), self.release.clone());
        Some(Box::pin(async move {
            entered.send_async(()).await.unwrap();
            let _ = release.recv_async().await;
            Err(AgentError::Api {
                status: FAILURE_STATUS,
                message: FAILURE_MESSAGE.into(),
                retry_after: None,
                overflow: false,
                retry: None,
            })
        }))
    }

    fn login(
        &self,
        _method: String,
        _config: Value,
        _ui: Arc<dyn InteractionService>,
    ) -> BoxFuture<'static, Result<Option<String>, AgentError>> {
        Box::pin(async { Ok(None) })
    }

    fn auth_status(
        &self,
        _config: Option<Value>,
    ) -> BoxFuture<'static, Result<AuthStatus, AgentError>> {
        self.auth.check()
    }

    fn logout(&self) -> Option<BoxFuture<'static, Result<(), AgentError>>> {
        None
    }
}

fn current_selection(model: &str) -> ModelSelection {
    ModelSelection::new(model_id(model), ModelSettings::default())
}

fn open_with_draft(event_loop: &mut EventLoop<'_>, current: &str, draft: ModelSelectionPatch) {
    event_loop.sessions[0].app.model_picker.open(
        current_selection(current),
        ModelCapabilities {
            thinking: ThinkingSupport::Yes,
            thinking_levels: None,
            fast: true,
        },
        &draft,
    );
}

fn open(event_loop: &mut EventLoop<'_>, model: &str) {
    open_with_draft(event_loop, model, ModelSelectionPatch::default());
}

fn picker_text(event_loop: &mut EventLoop<'_>) -> String {
    let mut terminal = Terminal::new(TestBackend::new(100, 30)).unwrap();
    terminal
        .draw(|frame| {
            event_loop.sessions[0]
                .app
                .model_picker
                .view(frame, frame.area());
        })
        .unwrap();
    terminal
        .backend()
        .buffer()
        .content()
        .iter()
        .map(|cell| cell.symbol())
        .collect()
}

fn assert_picker_usable(event_loop: &mut EventLoop<'_>) {
    open(event_loop, RECENT);
    let text = picker_text(event_loop);
    assert!(text.contains("Recent"), "{text}");
    assert!(text.contains(DISPLAY_NAME), "{text}");
    assert!(text.contains("discovery-recent"), "{text}");
    assert!(text.contains("discovery-catalog"), "{text}");
    open(event_loop, RECENT);
    assert!(matches!(
        event_loop.sessions[0]
            .app
            .model_picker
            .handle_key(key(KeyCode::Enter)),
        ModelPickerAction::Select(selection) if selection == ModelSelectionPatch::default()
    ));

    open_with_draft(
        event_loop,
        RECENT,
        ModelSelectionPatch::from(model_id(CATALOG)),
    );
    assert!(matches!(
        event_loop.sessions[0]
            .app
            .model_picker
            .handle_key(key(KeyCode::Enter)),
        ModelPickerAction::Select(selection) if selection.model_id() == Some(model_id(CATALOG))
    ));
}

#[test]
fn refresh_keeps_catalog_and_recents_through_slow_provider_failure() {
    let (entered_tx, entered_rx) = flume::bounded(1);
    let (release_tx, release_rx) = flume::bounded(1);
    let auth = FakeAuth::new(AuthState::Configured);
    let models = [model_id(RECENT), model_id(CATALOG)];
    let providers = Arc::new(ProviderRegistry::new(
        vec![RegisteredProvider {
            id: PROVIDER.into(),
            display_name: DISPLAY_NAME.into(),
            models: models
                .iter()
                .map(|model| ModelInfo::id_only(model.id.to_string()))
                .collect(),
            backend: Arc::new(SlowFailingBackend {
                auth: auth.clone(),
                entered: entered_tx,
                release: release_rx,
            }),
            auth: AuthSpec::default(),
            docs: None,
        }],
        ModelTiers::default(),
    ));
    smol::block_on(providers.check_auth(|| {}));

    with_event_loop_providers(Arc::clone(&providers), |event_loop| {
        let policy = Arc::new(ModelPolicy::new(&[RECENT.into(), CATALOG.into()], &[]).unwrap());
        event_loop.ctx.model_policy = Arc::clone(&policy);
        event_loop.sessions[0]
            .handles
            .orchestration_template
            .model_policy = Arc::clone(&policy);
        event_loop.sync_orchestration();
        event_loop.sessions[0]
            .app
            .model_picker
            .set_recents(vec![model_id(RECENT)]);
        assert_picker_usable(event_loop);
        open(event_loop, RECENT);

        event_loop.handle_action(0, Action::RefreshModels);
        entered_rx.recv_timeout(TIMEOUT).unwrap();
        assert_eq!(event_loop.ctx.catalog.listed(), models);
        event_loop.sync_model_discovery();
        let text = picker_text(event_loop);
        assert!(text.contains("Recent"), "{text}");
        assert!(text.contains("discovery-recent"), "{text}");
        assert!(text.contains("discovery-catalog"), "{text}");
        assert!(matches!(
            event_loop.sessions[0]
                .app
                .model_picker
                .handle_key(key(KeyCode::Enter)),
            ModelPickerAction::Select(selection) if selection == ModelSelectionPatch::default()
        ));
        assert_picker_usable(event_loop);
        open(event_loop, RECENT);

        event_loop.sessions[0]
            .handles
            .orchestration_template
            .model_policy = Arc::new(ModelPolicy::new(&[], &[RECENT.into()]).unwrap());
        event_loop.sync_orchestration();
        let text = picker_text(event_loop);
        assert!(text.contains("discovery-recent"), "{text}");
        assert!(!text.contains("Recent"), "{text}");
        assert!(text.contains("discovery-catalog"), "{text}");
        assert!(matches!(
            event_loop.sessions[0]
                .app
                .model_picker
                .handle_key(key(KeyCode::Enter)),
            ModelPickerAction::Select(selection) if selection == ModelSelectionPatch::default()
        ));
        event_loop.sessions[0]
            .handles
            .orchestration_template
            .model_policy = policy;
        event_loop.sync_orchestration();
        assert_picker_usable(event_loop);

        release_tx.send(()).unwrap();
        let deadline = Instant::now() + TIMEOUT;
        loop {
            let warning = event_loop
                .warn_rx
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                .unwrap();
            if warning.starts_with(&format!("{DISPLAY_NAME}:")) {
                assert!(warning.contains(FAILURE_MESSAGE), "{warning}");
                break;
            }
        }
        event_loop.sync_model_discovery();
        assert_eq!(event_loop.ctx.catalog.listed(), models);
        assert_picker_usable(event_loop);

        auth.set(AuthState::Missing);
        smol::block_on(providers.check_auth(|| {}));
        event_loop.sync_model_discovery();
        open(event_loop, RECENT);
        let text = picker_text(event_loop);
        assert!(text.contains("discovery-recent"), "{text}");
        assert!(!text.contains("discovery-catalog"), "{text}");
        assert!(!text.contains("Recent"), "{text}");
        assert!(matches!(
            event_loop.sessions[0]
                .app
                .model_picker
                .handle_key(key(KeyCode::Enter)),
            ModelPickerAction::Select(selection) if selection == ModelSelectionPatch::default()
        ));
    });
}

const LOGGED_OUT: &str = "vault";
const LOGGED_OUT_MODEL: &str = "vault/discovery-hidden";

/// {PROVIDER} with {CATALOG}, logged in, and {LOGGED_OUT} with its model.
fn two_providers(logged_out: &FakeAuth) -> Arc<ProviderRegistry> {
    let models = |spec: &str| vec![ModelInfo::id_only(model_id(spec).id.to_string())];
    let registry = unchecked_registry(
        vec![
            (
                PROVIDER,
                FakeAuth::new(AuthState::Configured),
                models(CATALOG),
            ),
            (LOGGED_OUT, logged_out.clone(), models(LOGGED_OUT_MODEL)),
        ],
        ModelTiers::default(),
    );
    smol::block_on(registry.check_auth(|| {}));
    Arc::new(registry)
}

/// Handles events until one says the listed models may have changed.
fn wait_for_landing(event_loop: &mut EventLoop<'_>) {
    loop {
        let event = event_loop.internal_rx.recv_timeout(TIMEOUT).unwrap();
        let landed = matches!(event, InternalEvent::ModelsDiscovered);
        event_loop.handle_internal(event);
        if landed {
            return;
        }
    }
}

#[test]
fn logged_out_provider_is_hidden_from_every_tui_list() {
    let auth = FakeAuth::new(AuthState::Missing);
    let providers = two_providers(&auth);
    with_event_loop_providers(Arc::clone(&providers), |event_loop| {
        let runtime = Arc::clone(&event_loop.ctx.command_runtime);
        let app = &mut event_loop.sessions[0].app;
        app.command_runtime = Arc::clone(&runtime);
        app.command_target = runtime.bind_target();

        let listed = |event_loop: &mut EventLoop<'_>| {
            event_loop.sync_orchestration();
            event_loop.sync_model_discovery();
            let app = &event_loop.sessions[0].app;
            let target = &app.command_target;
            let pinned = runtime.target_admission(target).unwrap();
            let Ok(HostResponse::Context(HostContextResponse::Models {
                listed: fragments, ..
            })) = target_models(&pinned)
            else {
                panic!("models request failed");
            };
            let command = runtime.registry.resolve_for(target, "/model").unwrap();
            let completion = runtime
                .registry
                .open_completion(command, target.id())
                .unwrap();
            let CompletionResult::Items(items) =
                smol::block_on(completion.complete("".into(), "".into(), 0, "insert".into()))
            else {
                panic!("expected model completions");
            };
            let mentions = app.completion_ctx().models;
            open(event_loop, CATALOG);
            let picker = picker_text(event_loop).contains("discovery-hidden");
            [
                fragments.contains(&model_id(LOGGED_OUT_MODEL)),
                items
                    .iter()
                    .any(|item| &*item.item().insertion == LOGGED_OUT_MODEL),
                mentions.contains(&model_id(LOGGED_OUT_MODEL)),
                picker,
            ]
        };
        assert_eq!(listed(event_loop), [false; 4]);

        auth.set(AuthState::Saved);
        smol::block_on(providers.check_auth(|| {}));
        assert_eq!(listed(event_loop), [true; 4]);
    });
}

#[test_case(LOGGED_OUT, false, false, true; "current_model")]
#[test_case(PROVIDER, true, false, true; "listed_until_now")]
#[test_case(PROVIDER, false, true, true; "holds_a_tier")]
#[test_case(PROVIDER, false, false, false; "nobody_misses_it")]
fn a_failed_check_is_shown_to_those_who_miss_the_provider(
    current: &str,
    listed: bool,
    holds_tier: bool,
    shown: bool,
) {
    let auth = FakeAuth::new(AuthState::Missing);
    if listed {
        auth.set(AuthState::Configured);
    }
    let providers = two_providers(&auth);
    if holds_tier {
        let model = model_id(LOGGED_OUT_MODEL);
        providers.tiers().assign(model, ModelTier::Weak);
    }
    auth.fail(FAILURE_MESSAGE);
    let catalog = ModelCatalog::new(providers, Arc::default());
    let (landed, warnings) = flume::unbounded();
    let _discovery = catalog.discover(current.to_owned(), move |warnings| {
        let _ = landed.send(warnings);
    });
    let warnings: Vec<_> = warnings.iter().flatten().collect();
    let expected = shown.then(|| format!("{LOGGED_OUT}: {FAILURE_MESSAGE}"));
    assert_eq!(warnings, Vec::from_iter(expected));
}

#[test]
fn hidden_provider_keeps_the_current_model() {
    let auth = FakeAuth::new(AuthState::Configured);
    let providers = two_providers(&auth);
    with_event_loop_runtime_providers(
        &providers,
        |harness| {
            let startup = providers.model(&model_id(LOGGED_OUT_MODEL)).unwrap();
            harness.ctx.as_mut().unwrap().model_slot =
                ProviderSlot::new(startup, provider::unconfigured()).0;
            harness
                .ctx()
                .spawn_runtime_with_provider(harness.session(), None)
                .unwrap()
        },
        |event_loop| {
            event_loop.sync_orchestration();
            auth.set(AuthState::Missing);
            smol::block_on(providers.check_auth(|| {}));
            smol::block_on(event_loop.ctx.catalog.apply(LOGGED_OUT));

            let options = event_loop.sessions[0].coordinator.read().options();
            let model = options
                .options
                .iter()
                .find(|option| &*option.definition.id == MODEL_OPTION_ID)
                .unwrap();
            assert_eq!(&*model.current_value, LOGGED_OUT_MODEL);
            let values: Vec<_> = model.definition.values.iter().map(|v| &*v.value).collect();
            assert_eq!(values, [LOGGED_OUT_MODEL, CATALOG]);

            event_loop.sync_model_discovery();
            open(event_loop, LOGGED_OUT_MODEL);
            let text = picker_text(event_loop);
            assert!(text.contains("discovery-hidden"), "{text}");
            assert!(matches!(
                event_loop.sessions[0].app.model_picker.handle_key(key(KeyCode::Enter)),
                ModelPickerAction::Select(selection) if selection == ModelSelectionPatch::default()
            ));
        },
    );
}

#[test]
fn busy_session_does_not_hold_back_the_picker() {
    let auth = FakeAuth::new(AuthState::Configured);
    with_event_loop_providers(two_providers(&auth), |event_loop| {
        event_loop.sync_orchestration();
        open(event_loop, CATALOG);
        assert!(picker_text(event_loop).contains("discovery-hidden"));
        let lease = event_loop.sessions[0]
            .coordinator
            .reserve_transaction(Default::default())
            .unwrap();

        // The first landing's options now wait for the lease, and the second
        // must reach the picker all the same.
        auth.set(AuthState::Missing);
        auth.hold();
        event_loop.handle_action(0, Action::RefreshModels);
        wait_for_landing(event_loop);
        assert!(picker_text(event_loop).contains("discovery-hidden"));
        auth.release();
        while picker_text(event_loop).contains("discovery-hidden") {
            wait_for_landing(event_loop);
        }
        drop(lease);
    });
}
