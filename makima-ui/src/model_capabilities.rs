use makima_domain::LockExt;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use makima_providers::{ModelCapabilities, ModelId, ProviderRegistry};
use tracing::debug;

type Resolve = Box<dyn Fn(&ModelId) -> ModelCapabilities + Send + Sync>;
type Notify = Box<dyn Fn() + Send + Sync>;

/// Capabilities of models other than an agent's current one, keyed by model.
///
/// Building a provider to adjust a model can read auth files, run an auth
/// script or fetch a catalog, so misses resolve on a blocking thread and
/// `notify` fires once the answer is stored.
pub(crate) struct ModelCapabilityCache {
    resolve: Resolve,
    notify: Notify,
    state: Mutex<CacheState>,
}

#[derive(Default)]
struct CacheState {
    epoch: u64,
    resolved: HashMap<ModelId, ModelCapabilities>,
    pending: HashSet<ModelId>,
}

impl ModelCapabilityCache {
    pub(crate) fn new(
        resolve: impl Fn(&ModelId) -> ModelCapabilities + Send + Sync + 'static,
        notify: impl Fn() + Send + Sync + 'static,
    ) -> Arc<Self> {
        Arc::new(Self {
            resolve: Box::new(resolve),
            notify: Box::new(notify),
            state: Mutex::default(),
        })
    }

    pub(crate) fn provider_adjusted(
        providers: Arc<ProviderRegistry>,
        notify: impl Fn() + Send + Sync + 'static,
    ) -> Arc<Self> {
        Self::new(move |model| provider_adjusted(model, &providers), notify)
    }

    /// Returns the cached capabilities of `model`, or starts resolving them.
    pub(crate) fn get(self: &Arc<Self>, model: &ModelId) -> Option<ModelCapabilities> {
        let mut state = self.state.lock_unpoisoned();
        if let Some(capabilities) = state.resolved.get(model) {
            return Some(capabilities.clone());
        }
        if state.pending.insert(model.clone()) {
            let epoch = state.epoch;
            let cache = Arc::clone(self);
            let model = model.clone();
            smol::unblock(move || {
                let capabilities = (cache.resolve)(&model);
                cache.store(model, epoch, capabilities);
            })
            .detach();
        }
        None
    }

    /// Returns the capabilities of `model`, waiting for them if needed.
    pub(crate) async fn resolve(self: &Arc<Self>, model: &ModelId) -> ModelCapabilities {
        let epoch = {
            let state = self.state.lock_unpoisoned();
            if let Some(capabilities) = state.resolved.get(model) {
                return capabilities.clone();
            }
            state.epoch
        };
        let cache = Arc::clone(self);
        let model = model.clone();
        smol::unblock(move || {
            let capabilities = (cache.resolve)(&model);
            cache.store(model, epoch, capabilities.clone());
            capabilities
        })
        .await
    }

    /// Forgets everything, for when discovery or provider auth changes what
    /// a model resolves to. Resolutions already running are discarded.
    pub(crate) fn clear(&self) {
        let mut state = self.state.lock_unpoisoned();
        state.epoch = state.epoch.wrapping_add(1);
        state.resolved.clear();
        state.pending.clear();
    }

    fn store(&self, model: ModelId, epoch: u64, capabilities: ModelCapabilities) {
        {
            let mut state = self.state.lock_unpoisoned();
            if state.epoch != epoch {
                return;
            }
            state.pending.remove(&model);
            state.resolved.insert(model, capabilities);
        }
        (self.notify)();
    }
}

/// Falls back to the static capabilities when the provider cannot be built,
/// so a broken provider shows what the model table knows instead of loading
/// forever. Applying the selection still validates against the real provider.
fn provider_adjusted(id: &ModelId, providers: &ProviderRegistry) -> ModelCapabilities {
    let Ok(model) = providers.model(id) else {
        return ModelCapabilities::NONE;
    };
    match smol::block_on(providers.prepare(model.clone())) {
        Ok(prepared) => ModelCapabilities::from(&prepared.model),
        Err(error) => {
            debug!(model = %id, %error, "model capabilities fall back to static metadata");
            ModelCapabilities::from(&model)
        }
    }
}

#[cfg(test)]
pub(crate) mod test_support {
    use makima_domain::{Effort, LockExt, ThinkingConfig, ThinkingLevels};
    use std::sync::Arc;

    use makima_providers::{ModelCapabilities, ThinkingSupport};

    use super::ModelCapabilityCache;
    use crate::model_id;

    pub(crate) const THINKING_ONLY: ModelCapabilities = ModelCapabilities {
        thinking: ThinkingSupport::Yes,
        ..ModelCapabilities::NONE
    };
    pub(crate) const ALL_OPTIONS: ModelCapabilities = ModelCapabilities {
        fast: true,
        ..THINKING_ONLY
    };

    /// Thinks at high or not at all.
    pub(crate) fn high_only() -> ModelCapabilities {
        ModelCapabilities {
            thinking_levels: Some(ThinkingLevels {
                high: ThinkingConfig::Effort(Effort::High),
                ..ThinkingLevels::default()
            }),
            ..THINKING_ONLY
        }
    }

    /// A cache holding `resolved`, with `pending` resolving forever, so
    /// tests never wait on a blocking thread.
    pub(crate) fn seeded(
        resolved: &[(&str, ModelCapabilities)],
        pending: &[&str],
    ) -> Arc<ModelCapabilityCache> {
        let cache = ModelCapabilityCache::new(|_| ModelCapabilities::NONE, || {});
        let mut state = cache.state.lock_unpoisoned();
        for (spec, capabilities) in resolved {
            state.resolved.insert(model_id(spec), capabilities.clone());
        }
        state
            .pending
            .extend(pending.iter().map(|spec| model_id(spec)));
        drop(state);
        cache
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use makima_providers::{ModelCapabilities, ModelId, ThinkingSupport};

    use super::ModelCapabilityCache;
    use super::test_support::{ALL_OPTIONS, THINKING_ONLY};

    const PROVIDER: &str = "test";
    const MODEL: &str = "model";
    /// Only guards against hangs; generous so a loaded runner cannot trip it.
    const RESOLVE_TIMEOUT: Duration = Duration::from_secs(30);

    struct Gate {
        cache: Arc<ModelCapabilityCache>,
        started: flume::Receiver<flume::Sender<ModelCapabilities>>,
        notified: flume::Receiver<()>,
    }

    impl Gate {
        /// The answer channel of the next resolution once it starts. Each
        /// resolution has its own, so a stale one can never take the answer
        /// meant for a fresh one.
        fn next_resolution(&self) -> flume::Sender<ModelCapabilities> {
            self.started.recv_timeout(RESOLVE_TIMEOUT).unwrap()
        }
    }

    /// Each resolution announces itself with its answer channel, then waits.
    fn gate() -> Gate {
        let (started_tx, started) = flume::unbounded();
        let (notified_tx, notified) = flume::unbounded();
        let cache = ModelCapabilityCache::new(
            move |_| {
                let (answer, answer_rx) = flume::bounded(1);
                started_tx.send(answer).unwrap();
                answer_rx.recv().unwrap()
            },
            move || notified_tx.send(()).unwrap(),
        );
        Gate {
            cache,
            started,
            notified,
        }
    }

    #[test]
    fn miss_resolves_once_then_hits() {
        let gate = gate();
        let model = ModelId::new(PROVIDER, MODEL);
        assert_eq!(gate.cache.get(&model), None);
        assert_eq!(gate.cache.get(&model), None);
        gate.next_resolution().send(THINKING_ONLY).unwrap();
        gate.notified.recv_timeout(RESOLVE_TIMEOUT).unwrap();
        assert_eq!(gate.cache.get(&model), Some(THINKING_ONLY));
        assert!(gate.started.try_recv().is_err());
    }

    #[test]
    fn clear_discards_resolution_in_flight() {
        let gate = gate();
        let model = ModelId::new(PROVIDER, MODEL);
        assert_eq!(gate.cache.get(&model), None);
        let stale = gate.next_resolution();
        gate.cache.clear();
        stale.send(ModelCapabilities::NONE).unwrap();
        assert_eq!(gate.cache.get(&model), None);
        let fresh = ModelCapabilities {
            thinking: ThinkingSupport::Required,
            ..ALL_OPTIONS
        };
        gate.next_resolution().send(fresh.clone()).unwrap();
        gate.notified.recv_timeout(RESOLVE_TIMEOUT).unwrap();
        assert_eq!(gate.cache.get(&model), Some(fresh));
    }
}
