use makima_providers::PreparedProvider;
use std::future::Future;
use std::sync::Arc;

use color_eyre::Result;

use makima_agent::actor::ConfigChange;
use makima_agent::config_change::{ConfigChangeError, prepare_model};
use makima_agent::session::coordinator::ModelPreparer;
use makima_domain::ModelPolicy;
use makima_domain::id::MakimaId;
use makima_lua::orchestration::{Discovery, ModelCatalog};
use makima_lua::provider_usage::ProviderIdentity;
use makima_providers::provider::Provider;
use makima_providers::{Model, ModelId, ModelTier};

use crate::agent::pending::PendingProvider;
use crate::app::Notice;
use crate::command_runtime::CLOSED_TARGET_ERR;

use super::{
    ConfigTarget, DefaultsSave, EventLoop, InternalEvent, SESSION_OP_TIMEOUT, SessionOpKind,
    prepare_config_change, reserve_config_change,
};

const STARTUP_FALLBACK_NOT_ADOPTED: &str =
    "startup model fallback did not replace the pending provider";

/// A model startup seeded with a [`PendingProvider`] instead of waiting for
/// its prepare. `targets` are the runtimes seeded on it, with the model and
/// provider each started on, so a model switched since is left alone.
pub(super) struct StartupPrepare {
    pub(super) model: ModelId,
    pub(super) pending: Arc<PendingProvider>,
    pub(super) root: bool,
    pub(super) targets: Vec<(MakimaId, PreparedProvider)>,
}

impl StartupPrepare {
    pub(super) fn spawn(
        self,
        prepare: ModelPreparer,
        internal_tx: flume::Sender<InternalEvent>,
    ) -> smol::Task<()> {
        smol::spawn(async move {
            let result = prepare(self.model.clone())
                .await
                .map_err(|error| error.to_string());
            let fallback_waiter = match &result {
                Ok(prepared) => {
                    self.pending.fill(Ok(prepared.clone())).await;
                    None
                }
                Err(error) if self.root => {
                    self.pending.fill(Err(Arc::from(error.as_str()))).await;
                    None
                }
                Err(_) => Some(self.pending),
            };
            let _ = internal_tx.send(InternalEvent::StartupPrepared {
                model: self.model,
                root: self.root,
                targets: self.targets,
                result,
                fallback_waiter,
            });
        })
    }
}

pub(super) fn restore_warning(model: &ModelId, error: &str, fallback: &Model) -> String {
    format!(
        "failed to restore model {model}: {error}; using {}",
        fallback.id
    )
}

/// Runs {catalog}'s discovery; each applied batch's warnings flash and the
/// loop re-projects the catalog.
pub(super) fn discover_models(
    catalog: &ModelCatalog,
    policy: Arc<ModelPolicy>,
    active: String,
    warn_tx: flume::Sender<String>,
    internal_tx: flume::Sender<InternalEvent>,
) -> Discovery {
    catalog.discover(policy, active, move |warnings| {
        for warning in warnings {
            let _ = warn_tx.try_send(warning);
        }
        let _ = internal_tx.send(InternalEvent::ModelsDiscovered);
    })
}

impl EventLoop<'_> {
    /// Re-prepares the root's current model, for instance after logging in to its provider.
    pub(super) fn reprepare_root_model(&self, idx: usize, model: ModelId) {
        let policy = Arc::clone(&self.ctx.model_policy);
        let prepare = self.sessions[idx]
            .model_slot
            .track_preparation(Arc::clone(&self.ctx.prepare_provider));
        self.refresh_root_model(idx, None, None, async move {
            prepare_model(&model, &policy, &prepare).await
        });
    }

    /// The startup prepare for {targets} finished. A failed restore falls
    /// back to the startup model, as a failed resolution does.
    pub(super) fn complete_startup_prepare(
        &mut self,
        model: ModelId,
        root: bool,
        targets: Vec<(MakimaId, PreparedProvider)>,
        result: Result<PreparedProvider, String>,
        fallback_waiter: Option<Arc<PendingProvider>>,
    ) {
        let replacement = match result {
            Ok(prepared) => {
                if root {
                    self.ctx
                        .model_slot
                        .install(prepared.model.clone(), Arc::clone(&prepared.provider));
                }
                prepared
            }
            Err(error) if root => {
                return self.focused_app().notify(Notice::error(format!(
                    "failed to prepare model {model}: {error}"
                )));
            }
            Err(error) => {
                let startup = self.ctx.model_slot.load();
                let fallback = PreparedProvider {
                    model: startup.model.clone(),
                    provider: Arc::clone(&startup.provider) as Arc<dyn Provider>,
                };
                drop(startup);
                let warning = restore_warning(&model, &error, &fallback.model);
                self.focused_app().notify(Notice::warn(warning));
                fallback
            }
        };
        let mut fallback_waiter = fallback_waiter;
        for (session, expected) in targets {
            if expected.model.id != model {
                continue;
            }
            if let Some(idx) = self.position(session) {
                let replacement = replacement.clone();
                let slot = Arc::clone(&self.sessions[idx].model_slot);
                self.refresh_root_model(idx, Some(expected), fallback_waiter.take(), async move {
                    let replacement =
                        match PendingProvider::from_provider(replacement.provider.as_ref()) {
                            Some(startup) => startup
                                .prepared()
                                .await
                                .map_err(|error| {
                                    ConfigChangeError::ModelPreparation(error.user_message().into())
                                })?
                                .clone(),
                            None => replacement,
                        };
                    Ok(slot.track_model(replacement))
                });
            }
        }
        if let Some(waiter) = fallback_waiter {
            smol::spawn(async move {
                waiter.fill(Err(CLOSED_TARGET_ERR.into())).await;
            })
            .detach();
        }
    }

    /// Commits {replacement} as the root's model while the root still runs
    /// on {expected}, its current model when `None`.
    pub(super) fn refresh_root_model(
        &self,
        idx: usize,
        expected: Option<PreparedProvider>,
        fallback_waiter: Option<Arc<PendingProvider>>,
        replacement: impl Future<Output = Result<PreparedProvider, ConfigChangeError>> + Send + 'static,
    ) {
        let (manager, root) = self.sessions[idx].handles.manager_and_root();
        let reserved = manager
            .actor(root)
            .map_err(ConfigChangeError::from)
            .and_then(|actor| {
                let expected = match expected {
                    Some(expected) => expected,
                    None => {
                        let current = actor
                            .effective_config()
                            .ok_or("missing actor configuration")?;
                        PreparedProvider {
                            provider: Arc::clone(&current.provider),
                            model: current.model.clone(),
                        }
                    }
                };
                let target = manager.lookup(root)?;
                let ticket = reserve_config_change(
                    ConfigTarget::Live(&target),
                    &self.sessions[idx].coordinator,
                    None,
                )?;
                Ok((ticket, expected))
            });
        let session = self.sessions[idx].id();
        let identity = self.sessions[idx].handles.identity();
        let internal_tx = self.internal_tx.clone();
        smol::spawn(async move {
            let result = match reserved {
                Ok((ticket, expected)) => {
                    prepare_config_change(
                        ticket,
                        async move {
                            Ok(ConfigChange::Refresh {
                                expected,
                                replacement: replacement.await?,
                            })
                        },
                        async { smol::Timer::after(SESSION_OP_TIMEOUT).await },
                    )
                    .await
                }
                Err(error) => Err(error),
            }
            .map_err(|error| error.to_string());
            let result = if let Some(waiter) = fallback_waiter {
                // The config-only commit can publish while a turn is waiting for this provider.
                let prepared = result.and_then(|commit| {
                    if PendingProvider::from_provider(commit.config.provider.as_ref()).is_some() {
                        return Err(STARTUP_FALLBACK_NOT_ADOPTED.into());
                    }
                    Ok(PreparedProvider {
                        model: commit.config.model.clone(),
                        provider: Arc::clone(&commit.config.provider),
                    })
                });
                waiter
                    .fill(prepared.clone().map_err(|error| {
                        Arc::from(format!("could not commit startup model fallback: {error}"))
                    }))
                    .await;
                prepared.map(|_| ())
            } else {
                result.map(|_| ())
            };
            let _ = internal_tx.send(InternalEvent::SessionOp {
                session,
                runtime: identity,
                kind: SessionOpKind::ProviderRefreshed,
                result,
            });
        })
        .detach();
    }

    pub(super) fn refresh_models(&mut self) {
        self.model_discovery = discover_models(
            &self.ctx.catalog,
            Arc::clone(&self.ctx.model_policy),
            self.focused_model_slot()
                .load()
                .model
                .id
                .provider
                .to_string(),
            self.warn_tx.clone(),
            self.internal_tx.clone(),
        );
    }

    /// The UI slot only seeds new tabs, so it is written directly once its
    /// model re-prepares; the catalog's discovery refreshes live agents.
    pub(super) fn refresh_discovered_models(&mut self) {
        let current = self.ctx.model_slot.load();
        let model = current.model.clone();
        let provider = current.provider.identity();
        drop(current);
        let providers = Arc::clone(&self.ctx.providers);
        let internal_tx = self.internal_tx.clone();
        smol::spawn(async move {
            let Some(refined) = makima_agent::actor::rediscovered_model(&providers, &model).await
            else {
                return;
            };
            let _ = internal_tx.send(InternalEvent::ModelRediscovered {
                id: model.id,
                provider,
                model: refined,
            });
        })
        .detach();
        self.sync_orchestration();
        self.sync_model_discovery();
    }

    pub(super) fn apply_rediscovered_model(
        &mut self,
        id: &ModelId,
        provider: ProviderIdentity,
        model: Model,
    ) {
        let current = self.ctx.model_slot.load();
        if current.model.id != *id || current.provider.identity() != provider {
            return;
        }
        let tracked = Arc::clone(&current.provider) as Arc<dyn Provider>;
        drop(current);
        self.ctx.model_slot.project(model, tracked);
    }

    pub(super) fn refresh_provider(&mut self, idx: usize, slug: String) {
        let model = self.sessions[idx].model_slot.load().model.clone();
        if *model.id.provider == *slug {
            self.reprepare_root_model(idx, model.id);
            return;
        }
        let Some(model) = [ModelTier::Strong, ModelTier::Medium, ModelTier::Weak]
            .into_iter()
            .find_map(|tier| {
                self.ctx
                    .providers
                    .model_for_tier(&slug, tier, &self.ctx.model_policy)
                    .ok()
            })
            .map(|model| model.id)
        else {
            return;
        };
        self.dispatch_model_selection(
            idx,
            self.selected_pinned_target(idx),
            model.into(),
            None,
            DefaultsSave::Nothing,
        );
    }
}
