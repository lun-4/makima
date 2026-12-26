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
use makima_domain::{LockExt, ModelPolicy};
use makima_providers::provider::ModelBatch;
use makima_providers::{Model, ModelId, ModelTier, ProviderRegistry};
use smol::{Task, Timer};
use tracing::warn;

use super::{AgentOrchestration, reserve_config_change};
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
/// [`Self::listed`] reads the registry.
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
            },
            checks: Arc::default(),
        }
    }

    /// The models a user can pick now; see `ProviderRegistry::listed_models`.
    pub fn listed(&self) -> Vec<ModelId> {
        self.publisher.listed()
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
        let models = self
            .listed()
            .into_iter()
            .filter_map(|id| {
                let provider_name = providers.display_name(&id.provider)?;
                let model = providers.model(&id).ok();
                let model = model.as_ref();
                Some(ListedModel {
                    provider_name,
                    tier: model.map(|model| model.tier),
                    free: model.is_some_and(|model| model.free),
                    vision: model.is_some_and(Model::supports_vision),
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
            zip(publisher.refresh_tiers(), zip(checks, run)).await;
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
            zip(publisher.refresh_tiers(), zip(fetch, run)).await;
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

impl Publisher {
    fn listed(&self) -> Vec<ModelId> {
        self.providers.listed_models(&self.policy)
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
        let orchestrations: Vec<_> = self
            .attached
            .lock_unpoisoned()
            .iter()
            .filter_map(Weak::upgrade)
            .collect();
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
                let Some(coordinator) = root
                    .template
                    .session_id
                    .and_then(|session| SessionCoordinatorHandle::resolve(session.id()).ok())
                else {
                    continue;
                };
                if let Err(error) = coordinator.update_model_values(|| self.listed()).await {
                    warn!(session = %coordinator.session_id(), %error, "failed to publish the listed models");
                }
            }
        }
    }
}

fn same_target(left: &EffectiveAgentConfig, right: &EffectiveAgentConfig) -> bool {
    Arc::ptr_eq(&left.provider, &right.provider) && left.model.id == right.model.id
}
