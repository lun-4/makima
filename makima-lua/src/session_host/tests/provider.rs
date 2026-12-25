//! Which model and provider a session runs on.

use std::sync::{Arc, Mutex};

use makima_agent::config_change::ConfigChangeError;
use makima_agent::session::coordinator::ModelPreparer;
use makima_agent::session::options::MODEL_OPTION_ID;
use makima_agent::session::writer::StoredSession;
use makima_domain::{LockExt, ModelPolicy, ModelSelectionPatch};
use makima_protocol::session::{OpenParams, OpenReason, OpenSession};
use makima_providers::provider::Provider;
use makima_providers::{Model, ModelId, ModelInfo, PreparedProvider, ProviderRegistry};
use makima_storage::checkpoint::CheckpointPublication;
use makima_storage::defaults::{DefaultsStore, SavedDefaults};
use makima_storage::model::read_model;
use makima_storage::session_lock;
use makima_storage::sessions::read_prefs;
use test_case::test_case;

use super::super::pending::PendingProvider;
use super::super::runtime::{ProviderSource, publish_claimed};
use super::{
    Fixture, OTHER_PROVIDER, PROVIDER, STARTUP_MODEL, prepared, push_root_config, release,
    root_config,
};
use crate::orchestration::ModelCatalog;
use crate::test_support::{HANG_GUARD, block_on_bounded, offline_registry, poll_until};

const STORED_MODEL: &str = "stored";
const STALE_MODEL: &str = "stale";
const OTHER_KEYS: usize = 7;
const DISCOVERED_WINDOW: u32 = 524_000;

fn stored_model() -> ModelId {
    ModelId::new(OTHER_PROVIDER, STORED_MODEL)
}

fn stale_model() -> ModelId {
    ModelId::new(OTHER_PROVIDER, STALE_MODEL)
}

fn supplied(provider: PreparedProvider) -> ProviderSource {
    Some(provider).into()
}

/// Opens {session} as a client does that finds it stored.
fn open_stored(fixture: &Fixture, session: &StoredSession, reason: OpenReason) {
    let opened = fixture.host.open(OpenParams {
        session: OpenSession::Stored { id: session.id },
        reason,
        in_place_of: None,
        beside: None,
        previous: None,
    });
    block_on_bounded(opened).unwrap();
}

/// Saves a session that ran on {model}.
fn save_on(fixture: &Fixture, model: ModelId) -> StoredSession {
    let mut session = fixture.rooted(fixture.blank());
    let mut config = root_config(&session);
    config.model = model;
    push_root_config(&mut session, config);
    fixture.append(&session);
    session
}

fn root_model(fixture: &Fixture, session: &StoredSession) -> ModelId {
    fixture.live(session.id, |runtime| {
        let config = runtime.session.root().effective_config().unwrap();
        config.unwrap().model.id.clone()
    })
}

/// `-m` is for the session that the client starts with. One opened later goes
/// on with its own model.
#[test_case(OpenReason::Startup, true)]
#[test_case(OpenReason::Reload, true)]
#[test_case(OpenReason::Tab, false)]
#[test_case(OpenReason::Planning, false)]
fn named_model_goes_before_the_stored_one_only_at_startup(reason: OpenReason, named: bool) {
    let fixture = Fixture::with(|ctx| ctx.explicit_model = true);
    let session = save_on(&fixture, stored_model());

    open_stored(&fixture, &session, reason);

    let startup = ModelId::new(PROVIDER, STARTUP_MODEL);
    let expected = if named { startup } else { stored_model() };
    assert_eq!(root_model(&fixture, &session), expected);
}

#[test_case(true; "matching_provider")]
#[test_case(false; "stale_provider")]
fn supplied_provider_is_used_only_for_the_model_that_was_saved(matching: bool) {
    let fixture = Fixture::new();
    let mut session = fixture.blank();
    session.save(&fixture.storage).unwrap();
    let model = if matching {
        session.model.clone()
    } else {
        stale_model()
    };

    let opened = fixture
        .prepare_seed(session, supplied(prepared(model, OTHER_KEYS)), |_| {})
        .unwrap();

    assert_eq!(opened.provider.is_some(), matching);
    let tracked = Arc::clone(&opened.model_slot.load().provider) as Arc<dyn Provider>;
    let root = opened.prepared.session().root().clone();
    let config = root.effective_config().unwrap().unwrap();
    assert!(Arc::ptr_eq(&config.provider, &tracked));
    let keys = if matching { OTHER_KEYS } else { 1 };
    assert_eq!(config.provider.key_count(), keys);
}

/// The provider is prepared for the model the store has by the time the lease
/// is held, once.
#[test]
fn provider_prepared_for_an_outdated_model_is_discarded() {
    let (requested, requests) = flume::unbounded();
    let looked_at = Arc::new(Mutex::new(None));
    let look = Arc::clone(&looked_at);
    let fixture = Fixture::with(|ctx| {
        let storage = ctx.storage.clone();
        ctx.prepare_provider = Arc::new(move |model| {
            let id = look.lock_unpoisoned().unwrap();
            assert!(session_lock::claim(&storage, &id).unwrap().is_none());
            requested.send(model.clone()).unwrap();
            Box::pin(async move { Ok(prepared(model, OTHER_KEYS)) })
        });
    });
    let session = save_on(&fixture, stored_model());
    *looked_at.lock_unpoisoned() = Some(session.id);

    let opened = fixture
        .prepare_seed(
            session.clone(),
            supplied(prepared(stale_model(), 1)),
            |_| {},
        )
        .unwrap();

    assert_eq!(requests.drain().collect::<Vec<_>>(), [stored_model()]);
    assert_eq!(opened.provider.as_ref().unwrap().model.id, stored_model());
    let runtime = publish_claimed(&fixture, opened).unwrap();
    let config = runtime.session.root().effective_config().unwrap().unwrap();
    assert_eq!(config.model.id, stored_model());
    let saved = fixture.load(session.id);
    assert_eq!(root_config(&saved).model, stored_model());
    release(runtime);
}

#[test]
fn resumed_session_uses_its_stored_model_and_provider() {
    let fixture = Fixture::new();
    let mut session = fixture.blank();
    session.model = stored_model();
    let opened = fixture
        .prepare_seed(
            session,
            supplied(prepared(stored_model(), OTHER_KEYS)),
            |_| {},
        )
        .unwrap();
    let runtime = publish_claimed(&fixture, opened).unwrap();
    runtime.session.activate();

    let slot = runtime.model_slot.load();
    assert_eq!(slot.model.id, stored_model());
    assert_eq!(slot.provider.key_count(), OTHER_KEYS);
    drop(slot);
    let view = runtime.coordinator.read();
    assert_eq!(view.model(), Some(stored_model()));
    let options = view.options();
    let shown = options
        .options
        .iter()
        .find(|option| option.definition.id.as_ref() == MODEL_OPTION_ID)
        .unwrap();
    assert_eq!(*shown.current_value, stored_model().to_string());
    let selection = ModelSelectionPatch::from(stored_model());
    block_on_bounded(runtime.coordinator.set_model(selection)).unwrap();
    assert_eq!(runtime.model_slot.load().model.id, stored_model());
    release(runtime);
}

/// The next blank session can start on the provider of the last one opened.
#[test]
fn opening_a_session_installs_its_provider_for_new_ones() {
    let fixture = Fixture::new();
    let before = fixture.model_slot.load().provider.identity();
    let provider = prepared(stored_model(), OTHER_KEYS);

    let session = fixture.blank();
    fixture
        .host
        .open_seed_for_test(session, Some(provider))
        .unwrap();

    let installed = fixture.model_slot.load();
    assert_eq!(installed.model.id, stored_model());
    assert_ne!(installed.provider.identity(), before);
}

/// Reports each model it starts on and waits for a release.
fn gated() -> (ModelPreparer, flume::Receiver<ModelId>, flume::Sender<()>) {
    let (started, starts) = flume::unbounded();
    let (release, released) = flume::unbounded::<()>();
    let prepare: ModelPreparer = Arc::new(move |model| {
        let (started, released) = (started.clone(), released.clone());
        Box::pin(async move {
            started.send(model.clone()).unwrap();
            released
                .recv_async()
                .await
                .map_err(|error| ConfigChangeError::ModelPreparation(error.to_string().into()))?;
            Ok(prepared(model, OTHER_KEYS))
        })
    });
    (prepare, starts, release)
}

#[test]
fn preparing_a_startup_provider_saves_no_defaults() {
    let (prepare, starts, release) = gated();
    let fixture = Fixture::with(|ctx| ctx.prepare_provider = prepare);
    let session = save_on(&fixture, stored_model());

    open_stored(&fixture, &session, OpenReason::Startup);

    assert_eq!(starts.recv_timeout(HANG_GUARD).unwrap(), stored_model());
    let provider = || {
        fixture.live(session.id, |runtime| {
            let config = runtime.session.root().effective_config().unwrap();
            Arc::clone(&config.unwrap().provider)
        })
    };
    assert!(PendingProvider::from_provider(provider().as_ref()).is_some());
    release.send(()).unwrap();
    poll_until("the prepared provider takes over", || {
        PendingProvider::from_provider(provider().as_ref())
            .is_none()
            .then_some(())
    });
    assert_eq!(provider().key_count(), OTHER_KEYS);
    let store = DefaultsStore::shared(&fixture.storage);
    assert_eq!(store.current(), SavedDefaults::default());
    store.persist().unwrap();
    assert_eq!(read_model(&fixture.storage), None);
    assert_eq!(read_prefs(&fixture.storage).default_thinking, None);
}

#[test_case(false; "own_model")]
#[test_case(true; "startup_model")]
fn late_provider_does_not_move_a_session_to_another_model(startup: bool) {
    let fixture = Fixture::new();
    let id = fixture.open(fixture.blank());
    let actor = fixture.live(id, |runtime| runtime.session.root().actor().unwrap());
    let current = actor.effective_config().unwrap();
    let seeded = (
        id,
        PreparedProvider {
            model: current.model.clone(),
            provider: Arc::clone(&current.provider),
        },
    );
    let (host, late) = (&fixture.host, Ok(prepared(stale_model(), OTHER_KEYS)));

    if startup {
        *host.0.startup.lock_unpoisoned() = Some(vec![seeded]);
        host.complete_startup_model(&stale_model(), late);
    } else {
        host.complete_own_model(seeded, &stale_model(), late, Arc::default());
    }

    let settled = block_on_bounded(
        actor
            .reserve_prepared_operation(None)
            .unwrap()
            .wait_predecessor(),
    )
    .unwrap();
    assert_eq!(settled.model.id, current.model.id);
    assert!(Arc::ptr_eq(&settled.provider, &current.provider));
}

type Models = Arc<Mutex<Vec<ModelInfo>>>;

/// A host whose provider finds in {models} what it offers.
fn discovering() -> (Fixture, Models) {
    let models = Models::default();
    let providers = offline_registry(PROVIDER, Arc::clone(&models));
    let startup = PreparedProvider {
        model: discovered_model(&providers, STARTUP_MODEL),
        ..prepared(ModelId::new(PROVIDER, STARTUP_MODEL), 1)
    };
    let catalog = ModelCatalog::new(Arc::clone(&providers), Arc::default());
    (Fixture::on(startup, providers, catalog, |_| {}), models)
}

fn discovered_model(providers: &ProviderRegistry, id: &str) -> Model {
    providers.model(&ModelId::new(PROVIDER, id)).unwrap()
}

/// Discovery reports {model} with the discovered window.
fn discover_window(fixture: &Fixture, models: &Models, model: &str) {
    *models.lock_unpoisoned() = vec![ModelInfo {
        context_window: Some(DISCOVERED_WINDOW),
        ..ModelInfo::id_only(model.into())
    }];
    block_on_bounded(fixture.providers.fetch_all(false, |_| {}));
}

#[test_case(STARTUP_MODEL, STARTUP_MODEL, true ; "startup_model")]
#[test_case(STORED_MODEL, STORED_MODEL, true ; "resumed_model")]
#[test_case(STARTUP_MODEL, STALE_MODEL, false ; "unrelated_model_is_unchanged")]
fn discovery_refreshes_the_context_window(model: &str, discovered: &str, refreshed: bool) {
    let (fixture, models) = discovering();
    let resumed = (model != STARTUP_MODEL).then(|| PreparedProvider {
        model: discovered_model(&fixture.providers, model),
        ..prepared(ModelId::new(PROVIDER, model), 1)
    });
    let opened = fixture.host.open_seed_for_test(fixture.blank(), resumed);
    let id = opened.unwrap().session_id;
    let look = || {
        fixture.live(id, |runtime| {
            let config = runtime.session.root().effective_config().unwrap().unwrap();
            let slot = runtime.model_slot.load();
            (
                config.model.clone(),
                slot.model.clone(),
                slot.provider.identity(),
            )
        })
    };
    let (before, _, identity) = look();
    assert_eq!(before.id, ModelId::new(PROVIDER, model));
    assert_ne!(before.context_window, DISCOVERED_WINDOW);
    discover_window(&fixture, &models, discovered);

    block_on_bounded(fixture.catalog.apply(PROVIDER));
    fixture.host.refresh_startup_model();

    let is_new = |model: &Model| model.context_window == DISCOVERED_WINDOW;
    if refreshed {
        poll_until("the startup model is refreshed", || {
            is_new(&fixture.model_slot.load().model).then_some(())
        });
    }
    let (config, slot, provider) = look();
    assert_eq!(is_new(&config), refreshed);
    assert_eq!(is_new(&slot), refreshed);
    assert_eq!(provider, identity);
    assert_eq!(is_new(&fixture.model_slot.load().model), refreshed);
}

#[test_case(true ; "idle_guard")]
#[test_case(false ; "session_lease")]
fn discovery_refreshes_a_busy_session_once_it_is_released(idle_guard: bool) {
    let (fixture, models) = discovering();
    let id = fixture.open(fixture.blank());
    discover_window(&fixture, &models, STARTUP_MODEL);
    let (actor, coordinator) = fixture.live(id, |runtime| {
        let actor = runtime.session.root().actor().unwrap();
        (actor, runtime.coordinator.clone())
    });
    let guard = idle_guard.then(|| actor.prepare_idle().unwrap());
    let transaction = (!idle_guard).then(|| {
        coordinator
            .reserve_transaction(CheckpointPublication::default())
            .unwrap()
    });
    let mut refresh = Box::pin(fixture.catalog.apply(PROVIDER));

    let early = smol::block_on(futures_lite::future::poll_once(&mut refresh));
    assert!(early.is_none());
    drop((guard, transaction));
    block_on_bounded(refresh);

    let window = actor.effective_config().unwrap().model.context_window;
    assert_eq!(window, DISCOVERED_WINDOW);
}

/// A turn on another model costs money, and nobody asked for it.
#[test_case("nobody", "", "nobody" ; "of_an_unknown_provider")]
#[test_case(OTHER_PROVIDER, "openai/", "rejected by policy" ; "that_the_policy_excludes")]
#[test_case(OTHER_PROVIDER, "", "logged out" ; "that_cannot_be_prepared")]
fn a_new_session_starts_on_the_model_it_was_asked_for_or_not_at_all(
    provider: &str,
    excluded: &str,
    reason: &str,
) {
    let fixture = Fixture::with(|ctx| {
        ctx.prepare_provider = Arc::new(|_| Box::pin(async { Err("logged out".into()) }));
        if !excluded.is_empty() {
            ctx.model_policy = Arc::new(ModelPolicy::new(&[], &[format!("{excluded}*")]).unwrap());
        }
    });
    let wanted = ModelId::new(provider, STORED_MODEL);
    let opened = fixture.host.open(OpenParams {
        session: OpenSession::New {
            model: Some(wanted.clone()),
            id: None,
        },
        reason: OpenReason::Tab,
        in_place_of: None,
        beside: None,
        previous: None,
    });
    let refused = block_on_bounded(opened).unwrap_err().message;
    assert!(
        refused.contains(&wanted.to_string()) && refused.contains(reason),
        "{refused}"
    );
}
