use makima_domain::LockExt;
use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use arc_swap::ArcSwapOption;
use event_listener::Event;
use makima_agent::AgentId;
use makima_agent::actor::{ConfigChange, ConfigPatch, EffectiveAgentConfig};
use makima_agent::session::coordinator::{SessionCoordinatorHandle, publication_claim};
use makima_domain::ModelPolicy;
use makima_providers::provider::ModelBatch;
use makima_providers::{Model, ModelId, ModelTier, ProviderRegistry};
use tracing::warn;

use super::{AgentOrchestration, reserve_config_change};
use crate::model_capabilities::ModelCapabilityCache;

/// How long a one-shot run waits for its own provider's models before its
/// first turn. Past it the run starts on the fallback metadata and the
/// refresh lands whenever discovery does.
pub const ACTIVE_DISCOVERY_BOUND: Duration = Duration::from_secs(3);

/// As a model that has several is labelled.
const TIERS: [ModelTier; 4] = [
    ModelTier::Strong,
    ModelTier::Medium,
    ModelTier::Weak,
    ModelTier::Compaction,
];

/// The process's one model catalog. Discovery merges every provider's models
/// into it, refreshes the agents of each attached orchestration and
/// republishes their sessions' model values.
#[derive(Clone, Default)]
pub struct ModelCatalog {
    models: Arc<ArcSwapOption<Vec<ModelId>>>,
    attached: Arc<Mutex<Vec<Weak<AgentOrchestration>>>>,
    providers: Arc<ProviderRegistry>,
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
pub(crate) struct CatalogMark {
    generation: u64,
    models: Option<Arc<Vec<ModelId>>>,
}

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

/// A running discovery; dropping it stops discovery.
pub struct Discovery {
    _task: smol::Task<()>,
    active: flume::Receiver<()>,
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
        futures_lite::future::or(
            async {
                let _ = self.active.recv_async().await;
            },
            async {
                smol::Timer::after(bound).await;
            },
        )
        .await;
    }
}

impl ModelCatalog {
    /// Lists nothing yet.
    #[cfg(debug_assertions)]
    pub fn empty(providers: Arc<ProviderRegistry>) -> Self {
        Self {
            providers,
            ..Self::default()
        }
    }

    /// Seeded with the models known without a network round trip.
    pub fn offline(providers: Arc<ProviderRegistry>, policy: &ModelPolicy) -> Self {
        let catalog = Self {
            capabilities: Arc::new(ModelCapabilityCache::provider_adjusted(Arc::clone(
                &providers,
            ))),
            providers,
            ..Self::default()
        };
        catalog
            .models
            .store(Some(Arc::new(catalog.providers.offline_ids(policy))));
        catalog
    }

    pub fn capabilities(&self) -> Arc<ModelCapabilityCache> {
        Arc::clone(&self.capabilities)
    }

    /// For when a provider's login changed what its models can do.
    pub fn forget_capabilities(&self) {
        self.capabilities.clear();
        self.tell();
    }

    pub(crate) fn assign_tier(&self, model: ModelId, tier: ModelTier, assigned: bool) {
        let tiers = self.providers.tiers();
        if assigned {
            tiers.assign(model, tier);
        } else {
            tiers.unassign(&model, tier);
        }
        self.tell();
    }

    fn tell(&self) {
        self.news.generation.fetch_add(1, Ordering::Release);
        self.news.changed.notify(usize::MAX);
    }

    pub(crate) fn mark(&self) -> CatalogMark {
        CatalogMark {
            generation: self.news.generation.load(Ordering::Acquire),
            models: self.models.load_full(),
        }
    }

    pub(crate) fn is_at(&self, mark: &CatalogMark) -> bool {
        let now = self.mark();
        now.generation == mark.generation
            && match (&now.models, &mark.models) {
                (Some(now), Some(then)) => Arc::ptr_eq(now, then),
                (None, None) => true,
                _ => false,
            }
    }

    /// Resolves once the catalog is not at {mark} any more.
    pub(crate) async fn changed_since(&self, mark: &CatalogMark) {
        loop {
            let changed = self.news.changed.listen();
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
        let models = self.snapshot();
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
        let models = self
            .snapshot()
            .into_iter()
            .filter_map(|id| {
                let provider_name = self.providers.display_name(&id.provider)?;
                let model = self.providers.model(&id).ok();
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
        let tiers = self.providers.tiers();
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

    pub fn models(&self) -> Arc<ArcSwapOption<Vec<ModelId>>> {
        Arc::clone(&self.models)
    }

    pub fn snapshot(&self) -> Vec<ModelId> {
        self.models
            .load()
            .iter()
            .flat_map(|models| models.iter().cloned())
            .collect()
    }

    pub fn attach(&self, orchestration: &Arc<AgentOrchestration>) {
        let mut attached = self.attached.lock_unpoisoned();
        attached.retain(|weak| weak.strong_count() > 0);
        attached.push(Arc::downgrade(orchestration));
    }

    /// Discovers every provider's models; see [`Self::discover_from`].
    pub fn discover(
        &self,
        policy: Arc<ModelPolicy>,
        active: String,
        applied: impl FnMut(Vec<String>) + Send + 'static,
    ) -> Discovery {
        let providers = Arc::clone(&self.providers);
        self.discover_from(
            async move |on_ready| providers.fetch_all(&policy, false, on_ready).await,
            active,
            applied,
        )
    }

    /// Applies each batch {fetch} lists; {applied} gets each batch's
    /// warnings once the batch is in the catalog. Refreshes run one batch at
    /// a time and stop with the discovery. {active} names the provider
    /// [`Discovery::wait_active`] waits for.
    pub fn discover_from<F>(
        &self,
        fetch: impl FnOnce(Box<dyn FnMut(ModelBatch) + Send>) -> F + Send + 'static,
        active: String,
        mut applied: impl FnMut(Vec<String>) + Send + 'static,
    ) -> Discovery
    where
        F: Future<Output = ()> + Send,
    {
        let catalog = self.clone();
        let (ready, active_rx) = flume::bounded::<()>(0);
        let task = smol::spawn(async move {
            let (landed, refreshes) = flume::unbounded();
            let fetch = fetch(Box::new(move |batch| {
                let active = batch.provider.as_deref() == Some(active.as_str());
                let _ = landed.send((catalog.apply(batch.models, batch.provider), active));
                applied(batch.warnings);
            }));
            let mut ready = Some(ready);
            let refresh = async {
                while let Ok((refresh, active)) = refreshes.recv_async().await {
                    refresh.await;
                    ready.take_if(|_| active);
                }
            };
            futures_lite::future::zip(fetch, refresh).await;
        });
        Discovery {
            _task: task,
            active: active_rx,
        }
    }

    /// Merges {models}, listed by {provider} when one, in; the returned
    /// future commits a metadata refresh for every attached agent on a listed
    /// model or on {provider} whose model prepares differently now and, when
    /// the catalog grew, republishes each attached session's model values.
    /// A refresh is decided before its change is reserved, so an agent that
    /// is already right is never held; one that a change in flight overtook
    /// is refreshed from the config it commits over rather than lost.
    pub fn apply(
        &self,
        models: Vec<ModelId>,
        provider: Option<Arc<str>>,
    ) -> impl Future<Output = ()> + Send + use<> {
        let mut grown = false;
        self.models.rcu(|current| {
            let known = current.as_deref().map_or(&[][..], Vec::as_slice);
            let fresh = models.iter().filter(|model| !known.contains(model));
            let mut merged = known.to_vec();
            merged.extend(fresh.cloned());
            grown = merged.len() > known.len();
            if current.is_some() && !grown {
                return current.clone();
            }
            Some(Arc::new(merged))
        });
        self.forget_capabilities();
        let known = grown.then(|| self.snapshot());
        let orchestrations = self
            .attached
            .lock_unpoisoned()
            .iter()
            .filter_map(Weak::upgrade)
            .collect::<Vec<_>>();
        let providers = Arc::clone(&self.providers);
        let listed = move |model: &Model| {
            provider.as_deref() == Some(&*model.id.provider) || models.contains(&model.id)
        };
        async move {
            for orchestration in orchestrations {
                for root in orchestration.roots() {
                    for target in root.target.manager().list() {
                        let Some(committed) = target
                            .effective_config()
                            .ok()
                            .flatten()
                            .filter(|config| listed(&config.model))
                        else {
                            continue;
                        };
                        let Some(change) = ConfigChange::rediscovered(&committed, &providers).await
                        else {
                            continue;
                        };
                        let refresh = async |_, predecessor: Arc<EffectiveAgentConfig>| {
                            let change = if same_target(&committed, &predecessor) {
                                Some(change)
                            } else if listed(&predecessor.model) {
                                ConfigChange::rediscovered(&predecessor, &providers).await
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
                    let Some((coordinator, known)) = root
                        .template
                        .session_id
                        .and_then(|session| SessionCoordinatorHandle::resolve(session.id()).ok())
                        .zip(known.clone())
                    else {
                        continue;
                    };
                    if let Err(error) = coordinator.update_model_values(known).await {
                        warn!(session = %coordinator.session_id(), %error, "failed to publish discovered models");
                    }
                }
            }
        }
    }
}

fn same_target(left: &EffectiveAgentConfig, right: &EffectiveAgentConfig) -> bool {
    Arc::ptr_eq(&left.provider, &right.provider) && left.model.id == right.model.id
}
