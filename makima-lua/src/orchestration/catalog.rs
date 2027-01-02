use std::future::Future;
use std::iter;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use event_listener::Event;
use flume::Receiver;
use futures_lite::future::{or, zip};
use makima_agent::AgentId;
use makima_agent::actor::{ConfigChange, ConfigPatch, EffectiveAgentConfig};
use makima_agent::session::coordinator::{SessionCoordinatorHandle, publication_claim};
use makima_agent::session::defaults::DefaultsChoice;
use makima_domain::{LockExt, ModelPolicy};
use makima_providers::provider::ModelBatch;
use makima_providers::{Model, ModelId, ModelSelectionPatch, ModelTier, ProviderRegistry};
use makima_storage::StateDir;
use makima_storage::model::{MAX_RECENTS, push_recent, stored_recents};
use makima_storage::ordered_saves::OrderedSaves;
use smol::{Task, Timer};
use tracing::warn;

use super::{AgentOrchestration, TrustedTarget, reserve_config_change};
use crate::model_capabilities::ModelCapabilityCache;

/// How long a one-shot run waits for its own provider's models before its
/// first turn. Past it the run starts on the fallback metadata and the
/// refresh lands whenever discovery does.
pub const ACTIVE_DISCOVERY_BOUND: Duration = Duration::from_secs(3);
/// How long a headless session waits for auth checks before it opens. A
/// check that takes longer reaches the open session as an option update.
pub const AUTH_CHECK_BOUND: Duration = Duration::from_millis(500);

/// As a model that has several is labelled.
const TIERS: [ModelTier; 4] = [
    ModelTier::Strong,
    ModelTier::Medium,
    ModelTier::Weak,
    ModelTier::Compaction,
];

/// Keeps every attached orchestration's agents and sessions current with
/// what the provider registry knows. It holds no list of its own:
/// [`Self::listed`] reads the registry. It alone keeps the models the user
/// switched to lately, and [`Self::ranked`] puts them first, so every
/// surface lists the models alike.
#[derive(Clone, Default)]
pub struct ModelCatalog {
    publisher: Publisher,
    /// The auth check round [`Self::check_auth`] last started. It holds the
    /// publisher only, so it stops with the last catalog.
    checks: Arc<Mutex<Option<Task<()>>>>,
}

#[derive(Clone, Default)]
struct Publisher {
    providers: Arc<ProviderRegistry>,
    policy: Arc<ModelPolicy>,
    attached: Arc<Mutex<Vec<Weak<AgentOrchestration>>>>,
    capabilities: Arc<ModelCapabilityCache>,
    news: Arc<CatalogNews>,
    recents: Arc<Recents>,
}

/// The models the user switched a session to, newest first.
struct Recents {
    /// One lock, so that a refresh never loses a model recorded meanwhile.
    shown: Mutex<Shown>,
    /// Without it they last as long as the process.
    saved: Option<SavedRecents>,
    /// Disconnects once the stored ones were read the first time.
    loaded: Receiver<()>,
}

#[derive(Default)]
struct Shown {
    /// Newest first.
    models: Vec<ModelId>,
    /// Recorded here and not in the store yet, oldest first: queued, or
    /// refused by the store. They stay on top of what the store holds, and
    /// every save writes them all.
    unsaved: Vec<ModelId>,
}

struct SavedRecents {
    state: StateDir,
    /// Keeps the store off the caller's thread, which may be an executor.
    work: OrderedSaves,
}

impl Default for Recents {
    fn default() -> Self {
        Self {
            shown: Mutex::default(),
            saved: None,
            loaded: flume::bounded(0).1,
        }
    }
}

#[derive(Default)]
struct CatalogNews {
    generation: AtomicU64,
    changed: Event,
}

/// Tells one state of the catalog from another.
#[derive(Clone)]
pub(crate) struct CatalogMark(u64);

/// A model as a frontend lists it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListedModel {
    pub id: ModelId,
    pub provider_name: Arc<str>,
    /// `None` when the provider does not describe the model.
    pub tier: Option<ModelTier>,
    pub free: bool,
    pub vision: bool,
    /// One of those that come first, as the user switched to them lately.
    pub recent: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ModelListing {
    pub models: Vec<ListedModel>,
    /// The only models of agents that may not use all of them.
    pub limits: Vec<(AgentId, Vec<ModelId>)>,
    /// The models the user chose for tiers, strongest tier first. They need
    /// not be listed.
    pub assigned: Vec<(ModelTier, ModelId)>,
}

/// One thing the registry learned: that a provider answered, so its models'
/// metadata may differ, or only an auth check.
#[derive(Default)]
struct Landing {
    answered: Option<Arc<str>>,
    warnings: Vec<String>,
}

impl From<ModelBatch> for Landing {
    fn from(batch: ModelBatch) -> Self {
        Self {
            answered: batch.answered.then_some(batch.provider),
            warnings: batch.warnings,
        }
    }
}

/// A running discovery; dropping it stops discovery.
pub struct Discovery {
    _task: Task<()>,
    active: Receiver<()>,
}

impl Discovery {
    /// A discovery that fetches nothing.
    pub fn idle() -> Self {
        Self {
            _task: smol::spawn(async {}),
            active: flume::bounded(0).1,
        }
    }

    /// Waits until every provider has answered.
    pub async fn finished(self) {
        self._task.await;
    }

    /// Waits until the active provider's models are applied or every
    /// provider has answered, but no longer than {bound}.
    pub async fn wait_active(&self, bound: Duration) {
        or(
            async {
                let _ = self.active.recv_async().await;
            },
            expired(bound),
        )
        .await;
    }
}

async fn expired(bound: Duration) {
    Timer::after(bound).await;
}

impl ModelCatalog {
    pub fn new(providers: Arc<ProviderRegistry>, policy: Arc<ModelPolicy>) -> Self {
        Self {
            publisher: Publisher {
                capabilities: Arc::new(ModelCapabilityCache::provider_adjusted(Arc::clone(
                    &providers,
                ))),
                providers,
                policy,
                attached: Arc::default(),
                news: Arc::default(),
                recents: Arc::default(),
            },
            checks: Arc::default(),
        }
    }

    /// Remembers in {state} the models the user switches to, and first
    /// reads those of earlier runs off the caller's thread.
    pub fn remembering(mut self, state: StateDir) -> Self {
        let (loading, loaded) = flume::bounded(0);
        self.publisher.recents = Arc::new(Recents {
            shown: Mutex::default(),
            saved: Some(SavedRecents {
                state,
                work: OrderedSaves::default(),
            }),
            loaded,
        });
        let refreshed = self.publisher.refresh_recents();
        smol::spawn(async move {
            refreshed.await;
            drop(loading);
        })
        .detach();
        self
    }

    /// Waits until the stored recent models were read, but no longer than
    /// {bound}.
    pub async fn recents_loaded(&self, bound: Duration) {
        let loaded = self.publisher.recents.loaded.clone();
        or(
            async {
                let _ = loaded.recv_async().await;
            },
            expired(bound),
        )
        .await;
    }

    /// Reads the recent models again, as another process may have recorded
    /// some. Those recorded here and not stored yet stay on top.
    pub async fn refresh_recents(&self) {
        self.publisher.refresh_recents().await;
    }

    /// The models a user can pick now, in the registry's order; see
    /// `ProviderRegistry::listed_models`. Names and tiers resolve in it.
    pub fn listed(&self) -> Vec<ModelId> {
        self.publisher.listed()
    }

    /// [`Self::listed`], the recent models first, the latest on top.
    pub fn ranked(&self) -> Vec<ModelId> {
        self.publisher.ranked()
    }

    /// {models} with the recent ones first, the latest on top; the others
    /// keep their order.
    pub fn rank(&self, models: Vec<ModelId>) -> Vec<ModelId> {
        self.publisher.recents.rank(models).0
    }

    /// The model the user switched a session to last, listed or not.
    pub fn latest_recent(&self) -> Option<ModelId> {
        let shown = self.publisher.recents.shown.lock_unpoisoned();
        shown.models.first().cloned()
    }

    /// The user switched a session to {model}. It goes on top of the recent
    /// models, every attached session lists them so, and they are saved off
    /// the caller's thread.
    pub fn record(&self, model: &ModelId) {
        let recents = &self.publisher.recents;
        if recents.push(model) {
            self.publisher.recents_changed();
        }
        if let Some(saved) = &recents.saved {
            let recents = Arc::clone(recents);
            saved.work.queue(move || recents.save_unsaved());
        }
    }

    #[cfg(test)]
    pub(crate) fn with_capabilities_for_test(
        mut self,
        capabilities: Arc<ModelCapabilityCache>,
    ) -> Self {
        self.publisher.capabilities = capabilities;
        self
    }

    pub fn capabilities(&self) -> Arc<ModelCapabilityCache> {
        Arc::clone(&self.publisher.capabilities)
    }

    /// For when a provider's login changed what its models can do.
    pub fn forget_capabilities(&self) {
        self.publisher.forget_capabilities();
    }

    pub(crate) fn assign_tier(&self, model: ModelId, tier: ModelTier, assigned: bool) {
        let tiers = self.publisher.providers.tiers();
        if assigned {
            tiers.assign(model, tier);
        } else {
            tiers.unassign(&model, tier);
        }
        self.publisher.tell();
    }

    pub(crate) fn mark(&self) -> CatalogMark {
        CatalogMark(self.publisher.news.generation.load(Ordering::Acquire))
    }

    pub(crate) fn is_at(&self, mark: &CatalogMark) -> bool {
        self.mark().0 == mark.0
    }

    /// Resolves once the catalog is not at {mark} any more.
    pub(crate) async fn changed_since(&self, mark: &CatalogMark) {
        loop {
            let changed = self.publisher.news.changed.listen();
            if !self.is_at(mark) {
                return;
            }
            changed.await;
        }
    }

    /// What {policies} leave to agents that may not use every model.
    pub(crate) fn limits(
        &self,
        policies: Vec<(AgentId, Arc<ModelPolicy>)>,
    ) -> Vec<(AgentId, Vec<ModelId>)> {
        let models = self.listed();
        policies
            .into_iter()
            .filter_map(|(agent, policy)| {
                let allowed: Vec<_> = models
                    .iter()
                    .filter(|model| policy.allows(model))
                    .cloned()
                    .collect();
                (allowed.len() < models.len()).then_some((agent, allowed))
            })
            .collect()
    }

    /// What is known of the models. {limits} come from [`Self::limits`].
    pub(crate) fn describe(&self, limits: Vec<(AgentId, Vec<ModelId>)>) -> ModelListing {
        let providers = &self.publisher.providers;
        let (ranked, recent) = self.publisher.recents.rank(self.listed());
        let models = ranked
            .into_iter()
            .enumerate()
            .filter_map(|(at, id)| {
                let provider_name = providers.display_name(&id.provider)?;
                let model = providers.model(&id).ok();
                let model = model.as_ref();
                Some(ListedModel {
                    provider_name,
                    tier: model.map(|model| model.tier),
                    free: model.is_some_and(|model| model.free),
                    vision: model.is_some_and(Model::supports_vision),
                    recent: at < recent,
                    id,
                })
            })
            .collect();
        let tiers = providers.tiers();
        let assigned = TIERS
            .into_iter()
            .filter_map(|tier| Some((tier, tiers.tier_override(tier)?)))
            .collect();
        ModelListing {
            models,
            limits,
            assigned,
        }
    }

    /// See `ProviderRegistry::models_of`.
    pub fn models_of(&self, provider: &str) -> Vec<ModelId> {
        let publisher = &self.publisher;
        publisher.providers.models_of(provider, &publisher.policy)
    }

    pub fn attach(&self, orchestration: &Arc<AgentOrchestration>) {
        let mut attached = self.publisher.attached.lock_unpoisoned();
        attached.retain(|weak| weak.strong_count() > 0);
        attached.push(Arc::downgrade(orchestration));
    }

    /// Checks every provider's auth again and waits for the answers, but no
    /// longer than {bound}. Later ones still reach the attached sessions.
    pub async fn check_auth(&self, bound: Duration) {
        let (landed, landings) = flume::unbounded();
        let checks = self.publisher.providers.check_auth(move || {
            let _ = landed.send(Landing::default());
        });
        let pending = self.pending_checks(bound);
        let publisher = self.publisher.clone();
        let round = smol::spawn(async move {
            let run = publisher.run(landings, |_| {}, |_| {});
            let refreshed = zip(publisher.refresh_tiers(), publisher.refresh_recents());
            zip(refreshed, zip(checks, run)).await;
        });
        let replaced = self.checks.lock_unpoisoned().replace(round);
        drop(replaced);
        if let Some(pending) = pending {
            pending.await;
        }
    }

    /// Waits for the auth checks running now, but no longer than {bound};
    /// `None` when there are none.
    pub fn pending_checks(
        &self,
        bound: Duration,
    ) -> Option<impl Future<Output = ()> + Send + use<>> {
        let pending = self.publisher.providers.pending_checks()?;
        Some(or(pending, expired(bound)))
    }

    /// Checks and discovers every provider. {applied} gets the warnings of
    /// what landed as soon as [`Self::listed`] reflects it. A failed check is
    /// one of them only where the user misses the provider: its models were
    /// listed until now, it is {active}, or it holds a tier. The attached
    /// agents and sessions follow, one burst at a time, and stop with the
    /// discovery. {active} names the provider [`Discovery::wait_active`]
    /// waits for.
    pub fn discover(
        &self,
        active: String,
        applied: impl FnMut(Vec<String>) + Send + 'static,
    ) -> Discovery {
        let publisher = self.publisher.clone();
        let (ready, active_rx) = flume::bounded::<()>(0);
        let task = smol::spawn(async move {
            let (landed, landings) = flume::unbounded();
            let providers = Arc::clone(&publisher.providers);
            let tiers = providers.tiers().clone();
            let current = active.clone();
            let fetch = providers.fetch_all(false, move |mut batch| {
                let missed = batch.failed_check.take().filter(|failed| {
                    failed.was_usable
                        || *batch.provider == *current
                        || tiers.uses_provider(&batch.provider)
                });
                batch.warnings.extend(missed.map(|failed| failed.reason));
                let _ = landed.send(Landing::from(batch));
            });
            let mut ready = Some(ready);
            let published = |answered: &[Arc<str>]| {
                ready.take_if(|_| answered.iter().any(|provider| **provider == *active));
            };
            let run = publisher.run(landings, applied, published);
            let refreshed = zip(publisher.refresh_tiers(), publisher.refresh_recents());
            zip(refreshed, zip(fetch, run)).await;
        });
        Discovery {
            _task: task,
            active: active_rx,
        }
    }

    /// Refreshes every attached agent on {provider} whose model prepares
    /// differently now, then republishes each attached session's models.
    pub async fn apply(&self, provider: &str) {
        self.publisher.forget_capabilities();
        self.publisher.publish(&[Arc::from(provider)]).await;
    }
}

impl Recents {
    /// Puts {model} on top, and among those to save when they are saved;
    /// false when it was on top already.
    fn push(&self, model: &ModelId) -> bool {
        let mut shown = self.shown.lock_unpoisoned();
        if self.saved.is_some() {
            shown.unsaved.retain(|kept| kept != model);
            shown.unsaved.push(model.clone());
        }
        let models = &mut shown.models;
        if models.first() == Some(model) {
            return false;
        }
        models.retain(|recent| recent != model);
        models.insert(0, model.clone());
        models.truncate(MAX_RECENTS);
        true
    }

    /// Blocking: writes the unsaved models, oldest first, and stops at the
    /// first the store refuses, so that they land in their order.
    fn save_unsaved(&self) {
        let Some(saved) = &self.saved else {
            return;
        };
        let pending = self.shown.lock_unpoisoned().unsaved.clone();
        for model in pending {
            if let Err(error) = push_recent(&saved.state, &model) {
                warn!(%error, %model, "recent model not saved");
                return;
            }
            // One recorded again meanwhile moved to the end, to be written
            // once more.
            let mut shown = self.shown.lock_unpoisoned();
            if shown.unsaved.first() == Some(&model) {
                shown.unsaved.remove(0);
            }
        }
    }

    /// Shows {stored} below the unsaved ones, newest first; false when
    /// nothing changed.
    fn adopt(&self, stored: Vec<ModelId>) -> bool {
        let mut shown = self.shown.lock_unpoisoned();
        let mut adopted: Vec<ModelId> = Vec::new();
        for model in shown.unsaved.iter().rev().cloned().chain(stored) {
            if !adopted.contains(&model) {
                adopted.push(model);
            }
        }
        adopted.truncate(MAX_RECENTS);
        let changed = shown.models != adopted;
        shown.models = adopted;
        changed
    }

    /// {models} with the recent ones first, and how many those are.
    fn rank(&self, mut models: Vec<ModelId>) -> (Vec<ModelId>, usize) {
        let mut ranked = Vec::with_capacity(models.len());
        for recent in self.shown.lock_unpoisoned().models.iter() {
            if let Some(at) = models.iter().position(|model| model == recent) {
                ranked.push(models.remove(at));
            }
        }
        let recent = ranked.len();
        ranked.append(&mut models);
        (ranked, recent)
    }
}

impl Publisher {
    fn listed(&self) -> Vec<ModelId> {
        self.providers.listed_models(&self.policy)
    }

    fn ranked(&self) -> Vec<ModelId> {
        self.recents.rank(self.listed()).0
    }

    /// Reads the stored recent models behind those saved before, and tells
    /// when that changes what is shown. A store that cannot be read keeps
    /// what is shown.
    fn refresh_recents(&self) -> impl Future<Output = ()> + Send + use<> {
        let (reply, read) = flume::bounded(1);
        if let Some(saved) = &self.recents.saved {
            let publisher = self.clone();
            let state = saved.state.clone();
            saved.work.queue(move || {
                let changed = match stored_recents(&state) {
                    Ok(stored) => publisher.recents.adopt(stored),
                    Err(error) => {
                        warn!(%error, "recent models unreadable");
                        false
                    }
                };
                if changed {
                    publisher.recents_changed();
                }
                let _ = reply.send(());
            });
        }
        async move {
            let _ = read.recv_async().await;
        }
    }

    fn forget_capabilities(&self) {
        self.capabilities.clear();
        self.tell();
    }

    /// Another process may have assigned some.
    async fn refresh_tiers(&self) {
        if self.providers.tiers().refresh().await {
            self.tell();
        }
    }

    fn tell(&self) {
        self.news.generation.fetch_add(1, Ordering::Release);
        self.news.changed.notify(usize::MAX);
    }

    /// The order of the listed models changed, so the sessions hear of it.
    fn recents_changed(&self) {
        self.tell();
        let publisher = self.clone();
        smol::spawn(async move {
            for orchestration in publisher.orchestrations() {
                for root in orchestration.roots() {
                    publisher.publish_ranked(&root).await;
                }
            }
        })
        .detach();
    }

    fn orchestrations(&self) -> Vec<Arc<AgentOrchestration>> {
        self.attached
            .lock_unpoisoned()
            .iter()
            .filter_map(Weak::upgrade)
            .collect()
    }

    /// Gives the session of {root} the listed models, the recent ones first,
    /// which commits nothing when they are the same.
    async fn publish_ranked(&self, root: &TrustedTarget) {
        let Some(coordinator) = root
            .template
            .session_id
            .as_ref()
            .and_then(|session| SessionCoordinatorHandle::resolve(session.id()).ok())
        else {
            return;
        };
        if let Err(error) = coordinator.update_model_values(|| self.ranked()).await {
            warn!(session = %coordinator.session_id(), %error, "failed to publish the listed models");
        }
    }

    /// Follows {landings} until they end. Everything that landed together is
    /// one burst. {applied} gets a burst's warnings at once, never waiting
    /// for a session that is busy with another change; {published} gets the
    /// providers that answered once the agents and sessions have them.
    async fn run(
        &self,
        landings: Receiver<Landing>,
        mut applied: impl FnMut(Vec<String>),
        mut published: impl FnMut(&[Arc<str>]),
    ) {
        let (queue, bursts) = flume::unbounded();
        let apply = async move {
            while let Ok(first) = landings.recv_async().await {
                let mut warnings = Vec::new();
                let mut answered = Vec::new();
                for landing in iter::once(first).chain(landings.drain()) {
                    warnings.extend(landing.warnings);
                    answered.extend(landing.answered);
                }
                self.forget_capabilities();
                applied(warnings);
                let _ = queue.send(answered);
            }
        };
        let publish = async {
            while let Ok(first) = bursts.recv_async().await {
                let answered: Vec<_> = iter::once(first).chain(bursts.drain()).flatten().collect();
                self.publish(&answered).await;
                published(&answered);
            }
        };
        zip(apply, publish).await;
    }

    /// Commits a metadata refresh for every attached agent on one of
    /// {answered} whose model prepares differently now, then republishes the
    /// listed models to each attached session, which commits nothing when
    /// they are the same. A refresh is decided before its change is reserved,
    /// so an agent that is already right is never held; one that a change in
    /// flight overtook is refreshed from the config it commits over rather
    /// than lost.
    async fn publish(&self, answered: &[Arc<str>]) {
        let orchestrations = self.orchestrations();
        let providers = &self.providers;
        let affected = |model: &Model| answered.contains(&model.id.provider);
        for orchestration in orchestrations {
            for root in orchestration.roots() {
                for target in root.target.manager().list() {
                    let Some(committed) = target
                        .effective_config()
                        .ok()
                        .flatten()
                        .filter(|config| affected(&config.model))
                    else {
                        continue;
                    };
                    let Some(change) = ConfigChange::rediscovered(&committed, providers).await
                    else {
                        continue;
                    };
                    let refresh = async |_, predecessor: Arc<EffectiveAgentConfig>| {
                        let change = if same_target(&committed, &predecessor) {
                            Some(change)
                        } else if affected(&predecessor.model) {
                            ConfigChange::rediscovered(&predecessor, providers).await
                        } else {
                            None
                        };
                        let unchanged = || ConfigChange::Patch(ConfigPatch::default());
                        Ok((publication_claim(), change.unwrap_or_else(unchanged)))
                    };
                    let refreshed = async {
                        let ticket = reserve_config_change(&*orchestration, &target)?;
                        ticket.unasked()?.commit(refresh).await
                    };
                    if let Err(error) = refreshed.await {
                        warn!(agent = %target.id(), %error, "failed to refresh discovered model");
                    }
                }
                self.publish_ranked(&root).await;
            }
        }
    }
}

/// What the user chose on a session's main agent, which committed {config}:
/// {choice} saves it where the session saves defaults, and {catalog} records
/// the model when {selection} switched to one. {model_picked} saves the
/// model also when the selection names none.
pub(crate) fn save_choice(
    catalog: Option<&ModelCatalog>,
    choice: Option<DefaultsChoice>,
    config: &EffectiveAgentConfig,
    selection: &ModelSelectionPatch,
    model_picked: bool,
) {
    let switched = selection.model_id().is_some();
    if let Some(choice) = choice {
        choice.save(
            config,
            model_picked || switched,
            selection.settings.thinking.is_some(),
        );
    }
    if let Some(catalog) = catalog.filter(|_| switched) {
        catalog.record(&config.model.id);
    }
}

fn same_target(left: &EffectiveAgentConfig, right: &EffectiveAgentConfig) -> bool {
    Arc::ptr_eq(&left.provider, &right.provider) && left.model.id == right.model.id
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use makima_agent::test_util::{ForbidStoreCalls, GateStore, HANG_GUARD, poll_until};
    use makima_providers::test_util::offline_models;
    use makima_storage::store::fault::FaultStore;
    use makima_storage::store::{StoreError, install};
    use tempfile::TempDir;
    use test_case::test_case;

    use super::*;

    const FIRST: &str = "openai/gpt-5";
    const SECOND: &str = "zai/glm-5";
    const THIRD: &str = "zai/glm-5-air";
    const RAPID_RECORDINGS: usize = 20;
    const NEVER_SAVED: &str = "the last recent model never landed";
    const NEVER_LOADED: &str = "the recent models of the earlier run never loaded";

    fn model(spec: &str) -> ModelId {
        spec.parse().unwrap()
    }

    fn catalog() -> ModelCatalog {
        ModelCatalog::new(
            Arc::new(offline_models(&[FIRST, SECOND, THIRD])),
            Arc::default(),
        )
    }

    fn state(tmp: &TempDir) -> StateDir {
        StateDir::from_path(tmp.path().to_path_buf())
    }

    fn listed_as(catalog: &ModelCatalog) -> Vec<(ModelId, bool)> {
        let listing = catalog.describe(Vec::new());
        let models = listing.models.into_iter();
        models.map(|listed| (listed.id, listed.recent)).collect()
    }

    #[test_case(&[], &[FIRST, SECOND, THIRD] ; "none_recent")]
    #[test_case(&[THIRD], &[THIRD, FIRST, SECOND] ; "one_recent")]
    #[test_case(&[SECOND, THIRD, SECOND], &[SECOND, THIRD, FIRST] ; "latest_on_top")]
    #[test_case(&["openai/gone", THIRD], &[THIRD, FIRST, SECOND] ; "unlisted_left_out")]
    fn recent_models_come_first_and_the_rest_keep_their_order(
        recorded: &[&str],
        expected: &[&str],
    ) {
        let catalog = catalog();
        for spec in recorded {
            catalog.record(&model(spec));
        }

        let expected: Vec<ModelId> = expected.iter().map(|spec| model(spec)).collect();
        assert_eq!(catalog.ranked(), expected);
        let recent = |id: &ModelId| recorded.iter().any(|spec| model(spec) == *id);
        let marked: Vec<_> = expected.iter().map(|id| (id.clone(), recent(id))).collect();
        assert_eq!(listed_as(&catalog), marked);
        assert_eq!(catalog.listed(), [FIRST, SECOND, THIRD].map(model));
    }

    #[test]
    fn a_recording_is_news_to_the_sessions() {
        let catalog = catalog();
        let mark = catalog.mark();

        catalog.record(&model(SECOND));

        assert!(!catalog.is_at(&mark));
    }

    /// Those loaded from the store go behind the ones recorded meanwhile.
    #[test]
    fn stored_models_go_behind_those_recorded_while_they_loaded() {
        let tmp = TempDir::new().unwrap();
        let recents = Recents {
            saved: Some(SavedRecents {
                state: state(&tmp),
                work: OrderedSaves::default(),
            }),
            ..Recents::default()
        };
        recents.push(&model(SECOND));

        recents.adopt([THIRD, SECOND, FIRST].map(model).into());

        assert_eq!(
            recents.shown.lock_unpoisoned().models,
            [SECOND, THIRD, FIRST].map(model)
        );
    }

    #[test]
    fn recorded_models_are_there_for_the_next_run() {
        let tmp = TempDir::new().unwrap();
        let first_run = catalog().remembering(state(&tmp));
        first_run.record(&model(THIRD));
        first_run.record(&model(SECOND));
        poll_until_saved(&tmp, SECOND);

        let next_run = catalog().remembering(state(&tmp));

        let ranked = smol::block_on(poll_until(HANG_GUARD, || {
            let ranked = next_run.ranked();
            (ranked.first() == Some(&model(SECOND))).then_some(ranked)
        }))
        .expect(NEVER_LOADED);
        assert_eq!(ranked, [SECOND, THIRD, FIRST].map(model));
    }

    /// The catalog is recorded to from executors and the UI thread.
    #[test]
    fn the_store_is_never_called_on_the_callers_thread() {
        let tmp = TempDir::new().unwrap();
        let dir = state(&tmp);
        install(
            &dir,
            Arc::new(GateStore::new(dir.store().unwrap(), |_| Ok(()))),
        );
        let caller = ForbidStoreCalls::on_this_thread();

        let catalog = catalog().remembering(dir);
        catalog.record(&model(THIRD));

        assert_eq!(catalog.ranked().first(), Some(&model(THIRD)));
        drop(caller);
        poll_until_saved(&tmp, THIRD);
    }

    #[test]
    fn a_model_recorded_while_the_store_is_away_still_ranks_first() {
        let tmp = TempDir::new().unwrap();
        let dir = state(&tmp);
        let fault = Arc::new(FaultStore::new(dir.store().unwrap()));
        install(&dir, fault.clone());
        let catalog = catalog().remembering(dir);
        fault.fail_writes(Some(StoreError::Disconnected));

        catalog.record(&model(SECOND));

        assert_eq!(catalog.ranked().first(), Some(&model(SECOND)));
    }

    #[test]
    fn rapid_recordings_are_saved_in_order() {
        let tmp = TempDir::new().unwrap();
        let catalog = catalog().remembering(state(&tmp));
        let specs: Vec<String> = (0..RAPID_RECORDINGS)
            .map(|index| format!("openai/recent-{index}"))
            .collect();
        for spec in &specs {
            catalog.record(&model(spec));
        }

        let last = specs.last().unwrap();
        let stored = poll_until_saved(&tmp, last);
        let newest_first: Vec<ModelId> = specs.iter().rev().map(|spec| model(spec)).collect();
        assert_eq!(stored, newest_first);
    }

    /// A session opened at once after the start already ranks what the
    /// store held.
    #[test]
    fn the_stored_models_rank_first_once_they_loaded() {
        let tmp = TempDir::new().unwrap();
        push_recent(&state(&tmp), &model(THIRD)).unwrap();

        let catalog = catalog().remembering(state(&tmp));
        smol::block_on(catalog.recents_loaded(HANG_GUARD));

        assert_eq!(catalog.ranked().first(), Some(&model(THIRD)));
    }

    /// Another process recorded {THIRD}; a model recorded here that the
    /// store refused stays on top.
    #[test_case(false, &[THIRD, FIRST, SECOND] ; "other_process")]
    #[test_case(true, &[SECOND, THIRD, FIRST] ; "unsaved_here_stays_on_top")]
    fn a_refresh_brings_what_other_processes_recorded(unsaved_here: bool, expected: &[&str]) {
        let tmp = TempDir::new().unwrap();
        let dir = state(&tmp);
        let fault = Arc::new(FaultStore::new(dir.store().unwrap()));
        install(&dir, fault.clone());
        let running = catalog().remembering(dir.clone());
        smol::block_on(running.recents_loaded(HANG_GUARD));
        if unsaved_here {
            fault.fail_writes(Some(StoreError::Disconnected));
            running.record(&model(SECOND));
            smol::block_on(running.refresh_recents());
            fault.fail_writes(None);
        }
        push_recent(&dir, &model(THIRD)).unwrap();

        smol::block_on(running.refresh_recents());

        let expected: Vec<ModelId> = expected.iter().map(|spec| model(spec)).collect();
        assert_eq!(running.ranked(), expected);
    }

    /// A model the store refused is written with the next switch, below it,
    /// and stays below it.
    #[test]
    fn a_refused_model_is_saved_below_the_next_switch() {
        let tmp = TempDir::new().unwrap();
        let dir = state(&tmp);
        let fault = Arc::new(FaultStore::new(dir.store().unwrap()));
        install(&dir, fault.clone());
        let running = catalog().remembering(dir.clone());
        smol::block_on(running.recents_loaded(HANG_GUARD));
        fault.fail_writes(Some(StoreError::Disconnected));
        running.record(&model(SECOND));
        smol::block_on(running.refresh_recents());
        fault.fail_writes(None);

        running.record(&model(THIRD));
        smol::block_on(running.refresh_recents());

        assert_eq!(running.ranked(), [THIRD, SECOND, FIRST].map(model));
        assert_eq!(stored_recents(&dir).unwrap(), [THIRD, SECOND].map(model));
    }

    /// What the store holds once {spec} is its newest.
    fn poll_until_saved(tmp: &TempDir, spec: &str) -> Vec<ModelId> {
        let dir = state(tmp);
        smol::block_on(poll_until(HANG_GUARD, || {
            let stored = stored_recents(&dir).unwrap();
            (stored.first() == Some(&model(spec))).then_some(stored)
        }))
        .expect(NEVER_SAVED)
    }
}
