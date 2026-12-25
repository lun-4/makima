use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use makima_domain::LockExt;
use makima_providers::{ModelCapabilities, ModelId, ProviderRegistry};
use tracing::debug;

type Resolve = Box<dyn Fn(&ModelId) -> ModelCapabilities + Send + Sync>;

/// Capabilities of models other than an agent's current one, keyed by model.
///
/// Building a provider to adjust a model can read auth files, run an auth
/// script or fetch a catalog, so misses resolve on a blocking thread.
pub struct ModelCapabilityCache {
    resolve: Resolve,
    state: Mutex<CacheState>,
}

#[derive(Default)]
struct CacheState {
    epoch: u64,
    resolved: HashMap<ModelId, ModelCapabilities>,
}

/// Knows of no capabilities.
impl Default for ModelCapabilityCache {
    fn default() -> Self {
        Self::new(|_| ModelCapabilities::NONE)
    }
}

impl ModelCapabilityCache {
    pub fn new(resolve: impl Fn(&ModelId) -> ModelCapabilities + Send + Sync + 'static) -> Self {
        Self {
            resolve: Box::new(resolve),
            state: Mutex::default(),
        }
    }

    pub fn provider_adjusted(providers: Arc<ProviderRegistry>) -> Self {
        Self::new(move |model| provider_adjusted(model, &providers))
    }

    /// Returns the capabilities of `model`, waiting for them if needed.
    pub async fn resolve(self: &Arc<Self>, model: &ModelId) -> ModelCapabilities {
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
            let mut state = cache.state.lock_unpoisoned();
            if state.epoch == epoch {
                state.resolved.insert(model, capabilities.clone());
            }
            capabilities
        })
        .await
    }

    /// Forgets everything, for when discovery or provider auth changes what
    /// a model resolves to. Resolutions already running are not kept.
    pub fn clear(&self) {
        let mut state = self.state.lock_unpoisoned();
        state.epoch = state.epoch.wrapping_add(1);
        state.resolved.clear();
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

#[cfg(debug_assertions)]
pub mod test_support {
    use std::sync::Arc;

    use makima_domain::{Effort, LockExt, ThinkingConfig, ThinkingLevels};
    use makima_providers::{ModelCapabilities, ModelId, ThinkingSupport};

    use super::ModelCapabilityCache;

    pub const THINKING_ONLY: ModelCapabilities = ModelCapabilities {
        thinking: ThinkingSupport::Yes,
        ..ModelCapabilities::NONE
    };
    pub const ALL_OPTIONS: ModelCapabilities = ModelCapabilities {
        fast: true,
        ..THINKING_ONLY
    };

    /// Thinks at high or not at all.
    pub fn high_only() -> ModelCapabilities {
        ModelCapabilities {
            thinking_levels: Some(ThinkingLevels {
                high: ThinkingConfig::Effort(Effort::High),
                ..ThinkingLevels::default()
            }),
            ..THINKING_ONLY
        }
    }

    pub fn seeded(resolved: &[(&str, ModelCapabilities)]) -> Arc<ModelCapabilityCache> {
        let cache = ModelCapabilityCache::default();
        cache.state.lock_unpoisoned().resolved = resolved
            .iter()
            .map(|(spec, capabilities)| (ModelId::parse(spec).unwrap(), capabilities.clone()))
            .collect();
        Arc::new(cache)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use makima_providers::{ModelCapabilities, ModelId, ThinkingSupport};

    use super::ModelCapabilityCache;
    use super::test_support::{ALL_OPTIONS, THINKING_ONLY};
    use crate::test_support::HANG_GUARD;

    struct Gate {
        cache: Arc<ModelCapabilityCache>,
        started: flume::Receiver<flume::Sender<ModelCapabilities>>,
    }

    impl Gate {
        /// The answer channel of the next resolution once it starts. Each
        /// resolution has its own, so a stale one can never take the answer
        /// meant for a fresh one.
        fn next_resolution(&self) -> flume::Sender<ModelCapabilities> {
            self.started.recv_timeout(HANG_GUARD).unwrap()
        }

        fn resolve(&self) -> smol::Task<ModelCapabilities> {
            let cache = Arc::clone(&self.cache);
            smol::spawn(async move { cache.resolve(&ModelId::new("test", "model")).await })
        }
    }

    /// Each resolution announces itself with its answer channel, then waits.
    fn gate() -> Gate {
        let (started_tx, started) = flume::unbounded();
        let cache = ModelCapabilityCache::new(move |_| {
            let (answer, answer_rx) = flume::bounded(1);
            started_tx.send(answer).unwrap();
            answer_rx.recv().unwrap()
        });
        Gate {
            cache: Arc::new(cache),
            started,
        }
    }

    #[test]
    fn miss_resolves_once_then_hits() {
        let gate = gate();
        let resolving = gate.resolve();
        gate.next_resolution().send(THINKING_ONLY).unwrap();
        assert_eq!(smol::block_on(resolving), THINKING_ONLY);
        assert_eq!(smol::block_on(gate.resolve()), THINKING_ONLY);
        assert!(gate.started.try_recv().is_err());
    }

    #[test]
    fn clear_discards_resolution_in_flight() {
        let gate = gate();
        let resolving = gate.resolve();
        let stale = gate.next_resolution();
        gate.cache.clear();
        stale.send(ModelCapabilities::NONE).unwrap();
        smol::block_on(resolving);
        let fresh = ModelCapabilities {
            thinking: ThinkingSupport::Required,
            ..ALL_OPTIONS
        };
        let resolving = gate.resolve();
        gate.next_resolution().send(fresh.clone()).unwrap();
        assert_eq!(smol::block_on(resolving), fresh);
        assert_eq!(smol::block_on(gate.resolve()), fresh);
    }
}
