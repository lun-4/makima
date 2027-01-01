use super::{
    RuntimeHarness, limit_models, next_worker_notice, pump_until, run_command, run_event_loop,
    with_event_loop_providers, with_event_loop_runtime_providers,
};
use crate::components::picker::Picker;
use crate::components::{Action, key, model_picker::ModelPickerAction};
use crate::event_loop::EventLoop;
use crate::model_id;
use crossterm::event::{Event, KeyCode};
use makima_agent::session::options::MODEL_OPTION_ID;
use makima_config::PermissionsConfig;
use makima_domain::ModelPolicy;
use makima_lua::UiAction;
use makima_lua::orchestration::ModelCatalog;
use makima_lua::provider_usage::ProviderSlot;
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
use std::sync::Arc;
use std::time::{Duration, Instant};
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

/// Has the app take in what its worker says of the models by now.
fn show_models(event_loop: &mut EventLoop<'_>) {
    event_loop.settle_calls();
    event_loop.hear_unshown();
    let app = &mut event_loop.sessions[0].app;
    let _ = app.poll_models();
}

/// Has the worker look at the logins again, and the app take in what it says
/// of the models of {provider} then.
fn recheck(event_loop: &mut EventLoop<'_>, provider: &str) {
    smol::block_on(event_loop.ctx.providers.check_auth(|| {}));
    smol::block_on(event_loop.ctx.catalog.apply(provider));
    show_models(event_loop);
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

    let policy = Arc::new(ModelPolicy::new(&[RECENT.into(), CATALOG.into()], &[]).unwrap());
    let mut harness = RuntimeHarness::with(PermissionsConfig::default(), Arc::clone(&providers));
    harness.change_host(|ctx| ctx.model_policy = Arc::clone(&policy));
    let runtime = |harness: &mut RuntimeHarness| harness.runtime(harness.session());
    run_event_loop(harness, runtime, |event_loop| {
        limit_models(event_loop, 0, Arc::clone(&policy));
        event_loop.sync_orchestration();
        show_models(event_loop);
        event_loop.sessions[0]
            .app
            .model_picker
            .set_recents(vec![model_id(RECENT)]);
        assert_picker_usable(event_loop);
        open(event_loop, RECENT);

        event_loop.handle_action(0, Action::RefreshModels);
        entered_rx.recv_timeout(TIMEOUT).unwrap();
        assert_eq!(event_loop.ctx.catalog.listed(), models);
        show_models(event_loop);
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

        limit_models(
            event_loop,
            0,
            Arc::new(ModelPolicy::new(&[], &[RECENT.into()]).unwrap()),
        );
        event_loop.sync_orchestration();
        show_models(event_loop);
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
        limit_models(event_loop, 0, policy);
        event_loop.sync_orchestration();
        show_models(event_loop);
        assert_picker_usable(event_loop);

        release_tx.send(()).unwrap();
        let failed = next_worker_notice(event_loop);
        event_loop.render_in(0, UiAction::WorkerNotice(failed));
        assert!(event_loop.sessions[0].app.notices().iter().any(|notice| {
            notice.text.starts_with(&format!("{DISPLAY_NAME}:"))
                && notice.text.contains(FAILURE_MESSAGE)
        }));
        show_models(event_loop);
        assert_eq!(event_loop.ctx.catalog.listed(), models);
        assert_picker_usable(event_loop);

        auth.set(AuthState::Missing);
        recheck(event_loop, PROVIDER);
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

/// {PROVIDER} with {CATALOG}, and {LOGGED_OUT} with its model.
fn two_providers(first: &FakeAuth, second: &FakeAuth) -> Arc<ProviderRegistry> {
    let models = |spec: &str| vec![ModelInfo::id_only(model_id(spec).id.to_string())];
    let registry = unchecked_registry(
        vec![
            (PROVIDER, first.clone(), models(CATALOG)),
            (LOGGED_OUT, second.clone(), models(LOGGED_OUT_MODEL)),
        ],
        ModelTiers::default(),
    );
    smol::block_on(registry.check_auth(|| {}));
    Arc::new(registry)
}

fn logged_in() -> FakeAuth {
    FakeAuth::new(AuthState::Configured)
}

/// The rows of the popup under `/model `.
fn popup_models(event_loop: &mut EventLoop<'_>) -> Vec<String> {
    for character in "/model ".chars() {
        event_loop.handle_input(Event::Key(key(KeyCode::Char(character))));
    }
    pump_until(event_loop, |event_loop| {
        let palette = &event_loop.sessions[0].app.command_palette;
        palette.has_argument_selectable()
    });
    let rows = event_loop.sessions[0]
        .app
        .command_palette
        .argument_match_items();
    rows.iter().map(|row| row.insertion.to_string()).collect()
}

#[test_case(AuthState::Saved, AuthState::Missing, false ; "logged_out")]
#[test_case(AuthState::Missing, AuthState::Saved, true ; "logged_in")]
fn every_tui_list_has_a_provider_only_while_it_is_logged_in(
    before: AuthState,
    now: AuthState,
    listed: bool,
) {
    let auth = FakeAuth::new(before);
    with_event_loop_providers(two_providers(&logged_in(), &auth), |event_loop| {
        let hidden = model_id(LOGGED_OUT_MODEL);
        event_loop.sync_orchestration();
        show_models(event_loop);
        open(event_loop, CATALOG);
        assert_eq!(
            picker_text(event_loop).contains(&*hidden.id),
            before.is_usable()
        );

        auth.set(now);
        recheck(event_loop, LOGGED_OUT);

        assert_eq!(picker_text(event_loop).contains(&*hidden.id), listed);
        let app = &mut event_loop.sessions[0].app;
        assert_eq!(app.completion_ctx().models.contains(&hidden), listed);
        app.close_all_overlays();
        let popup = popup_models(event_loop);
        assert!(popup.contains(&CATALOG.to_owned()), "{popup:?}");
        assert_eq!(popup.contains(&LOGGED_OUT_MODEL.to_owned()), listed);
        let command = format!("/model {}", hidden.id);
        assert_eq!(run_command(event_loop, 0, &command).is_ok(), listed);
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
    let providers = two_providers(&logged_in(), &auth);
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
    let auth = logged_in();
    let providers = two_providers(&logged_in(), &auth);
    with_event_loop_runtime_providers(
        &providers,
        |harness| {
            let startup = providers.model(&model_id(LOGGED_OUT_MODEL)).unwrap();
            harness.change_host(|ctx| {
                ctx.model_slot = ProviderSlot::new(startup, provider::unconfigured()).0;
            });
            harness.runtime(harness.session())
        },
        |event_loop| {
            event_loop.sync_orchestration();
            auth.set(AuthState::Missing);
            recheck(event_loop, LOGGED_OUT);

            let options = event_loop.sessions[0].coordinator.read().options();
            let model = options
                .options
                .iter()
                .find(|option| &*option.definition.id == MODEL_OPTION_ID)
                .unwrap();
            assert_eq!(&*model.current_value, LOGGED_OUT_MODEL);
            let values: Vec<_> = model.definition.values.iter().map(|v| &*v.value).collect();
            assert_eq!(values, [LOGGED_OUT_MODEL, CATALOG]);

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

/// Goes on with the loop until the picker has {model} no more.
fn pump_while_listed(event_loop: &mut EventLoop<'_>, model: &str) {
    let deadline = Instant::now() + TIMEOUT;
    while picker_text(event_loop).contains(model) {
        assert!(Instant::now() < deadline, "{model} is still listed");
        pump_until(event_loop, |_| true);
        show_models(event_loop);
    }
}

#[test]
fn busy_session_does_not_hold_back_the_picker() {
    let (first, second) = (logged_in(), logged_in());
    with_event_loop_providers(two_providers(&first, &second), |event_loop| {
        event_loop.sync_orchestration();
        show_models(event_loop);
        open(event_loop, RECENT);
        let text = picker_text(event_loop);
        assert!(text.contains("discovery-catalog"), "{text}");
        assert!(text.contains("discovery-hidden"), "{text}");
        let lease = event_loop.sessions[0]
            .coordinator
            .reserve_transaction(Default::default())
            .unwrap();

        // The first landing's options now wait for the lease, and the second
        // must reach the picker all the same.
        first.set(AuthState::Missing);
        second.set(AuthState::Missing);
        second.hold();
        event_loop.handle_action(0, Action::RefreshModels);
        pump_while_listed(event_loop, "discovery-catalog");
        assert!(picker_text(event_loop).contains("discovery-hidden"));
        second.release();
        pump_while_listed(event_loop, "discovery-hidden");
        drop(lease);
    });
}
