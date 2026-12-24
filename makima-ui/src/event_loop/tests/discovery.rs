use super::{RuntimeHarness, limit_models, pump_until, run_event_loop};
use crate::components::picker::Picker;
use crate::components::{Action, key, model_picker::ModelPickerAction};
use crate::event_loop::EventLoop;
use crate::model_id;
use crossterm::event::KeyCode;
use makima_config::PermissionsConfig;
use makima_domain::ModelPolicy;
use makima_lua::orchestration::ModelCatalog;
use makima_providers::login::{AuthSpec, AuthStatus, InteractionService};
use makima_providers::provider::{self, BoxFuture};
use makima_providers::{
    AgentError, Model, ModelInfo, ModelTiers, PreparedProvider, ProviderBackend, ProviderRegistry,
    RegisteredProvider,
};
use makima_providers::{
    ModelCapabilities, ModelSelection, ModelSelectionPatch, ModelSettings, ThinkingSupport,
};
use ratatui::{Terminal, backend::TestBackend};
use serde_json::Value;
use std::sync::Arc;
use std::time::Duration;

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
        _config: Value,
    ) -> Option<BoxFuture<'static, Result<AuthStatus, AgentError>>> {
        None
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
    let app = &mut event_loop.sessions[0].app;
    let _ = app.poll_models();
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
    let providers = Arc::new(ProviderRegistry::new(
        vec![RegisteredProvider {
            id: PROVIDER.into(),
            display_name: DISPLAY_NAME.into(),
            models: Vec::new(),
            backend: Arc::new(SlowFailingBackend {
                entered: entered_tx,
                release: release_rx,
            }),
            auth: AuthSpec::default(),
            docs: None,
        }],
        ModelTiers::default(),
    ));

    let policy = Arc::new(ModelPolicy::new(&[RECENT.into(), CATALOG.into()], &[]).unwrap());
    let catalog = ModelCatalog::offline(Arc::clone(&providers), &ModelPolicy::default());
    let mut harness = RuntimeHarness::with(PermissionsConfig::default(), providers, catalog);
    harness.change_host(|ctx| ctx.model_policy = Arc::clone(&policy));
    let runtime = |harness: &mut RuntimeHarness| harness.runtime(harness.session());
    run_event_loop(harness, runtime, |event_loop| {
        limit_models(event_loop, 0, Arc::clone(&policy));
        let catalog = Arc::new(vec![model_id(RECENT), model_id(CATALOG)]);
        event_loop
            .ctx
            .catalog
            .models()
            .store(Some(Arc::clone(&catalog)));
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
        assert!(Arc::ptr_eq(
            &event_loop.ctx.catalog.models().load_full().unwrap(),
            &catalog
        ));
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
        pump_until(event_loop, |event_loop| {
            event_loop.sessions[0].app.notices().iter().any(|notice| {
                notice.text.starts_with(&format!("{DISPLAY_NAME}:"))
                    && notice.text.contains(FAILURE_MESSAGE)
            })
        });
        show_models(event_loop);
        assert!(Arc::ptr_eq(
            &event_loop.ctx.catalog.models().load_full().unwrap(),
            &catalog
        ));
        assert_picker_usable(event_loop);

        event_loop
            .ctx
            .catalog
            .models()
            .store(Some(Arc::new(Vec::new())));
        show_models(event_loop);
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
