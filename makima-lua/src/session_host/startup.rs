//! Providers that a session does not wait for: it starts on a stand-in, which
//! is replaced once the provider is prepared.

use std::sync::Arc;

use makima_agent::actor::ConfigChange;
use makima_agent::config_change::{ConfigChangeError, ConfigChangeTicket};
use makima_domain::LockExt;
use makima_domain::id::MakimaId;
use makima_protocol::ui::NoticeLevel;
use makima_providers::provider::Provider;
use makima_providers::{Model, ModelId, PreparedProvider};
use tracing::warn;

use super::pending::PendingProvider;
use super::{HostCtx, NOT_LIVE_ERR, Refusal, SESSION_OP_TIMEOUT, SessionHost};
use crate::orchestration::ModelListing;
use crate::session_control::{prepare_config_change, reserve_config_change};

const STARTUP_FALLBACK_NOT_ADOPTED: &str =
    "startup model fallback did not replace the pending provider";
const CLOSED_TARGET_ERR: &str = "the session closed before its model was ready";

/// A session, with the model and provider it started on, so a model switched
/// since is left alone.
pub(super) type Seeded = (MakimaId, PreparedProvider);

fn startup_provider(ctx: &HostCtx) -> PreparedProvider {
    let startup = ctx.model_slot.load();
    PreparedProvider {
        model: startup.model.clone(),
        provider: Arc::clone(&startup.provider) as Arc<dyn Provider>,
    }
}

pub fn restore_warning(model: &ModelId, error: &str, fallback: &Model) -> String {
    format!(
        "failed to restore model {model}: {error}; using {}",
        fallback.id
    )
}

/// {prepared} itself, or what it stands in for.
async fn settled(prepared: PreparedProvider) -> Result<PreparedProvider, ConfigChangeError> {
    match PendingProvider::from_provider(prepared.provider.as_ref()) {
        Some(pending) => pending
            .prepared()
            .await
            .cloned()
            .map_err(|error| ConfigChangeError::ModelPreparation(error.user_message().into())),
        None => Ok(prepared),
    }
}

impl SessionHost {
    fn spawn_prepare(&self, work: impl Future<Output = ()> + Send + 'static) {
        let mut tasks = self.0.tasks.lock_unpoisoned();
        tasks.startup_prepares.retain(|task| !task.is_finished());
        tasks.startup_prepares.push(smol::spawn(work));
    }

    /// Prepares the provider of the startup model, which {pending} stands in
    /// for.
    pub(super) fn prepare_startup_model(&self, pending: Arc<PendingProvider>) {
        let Ok(ctx) = self.ctx() else {
            return;
        };
        *self.0.startup.lock_unpoisoned() = Some(Vec::new());
        let model = ctx.model_slot.load().model.id.clone();
        let (host, preparing) = (self.downgrade(), (ctx.prepare_provider)(model.clone()));
        self.spawn_prepare(async move {
            let result = preparing.await.map_err(|error| error.to_string());
            pending
                .fill(result.clone().map_err(|error| Arc::from(error.as_str())))
                .await;
            if let Some(host) = host.upgrade() {
                host.complete_startup_model(&model, result);
            }
        });
    }

    pub(super) fn complete_startup_model(
        &self,
        model: &ModelId,
        result: Result<PreparedProvider, String>,
    ) {
        let Ok(ctx) = self.ctx() else {
            return;
        };
        if let Ok(prepared) = &result {
            ctx.model_slot
                .install(prepared.model.clone(), Arc::clone(&prepared.provider));
        }
        let waiting = self.0.startup.lock_unpoisoned().take();
        match result {
            Ok(prepared) => {
                for seeded in waiting.into_iter().flatten() {
                    self.refresh_seeded(seeded, model, prepared.clone(), None);
                }
            }
            Err(error) => self.tell(
                None,
                NoticeLevel::Error,
                format!("failed to prepare model {model}: {error}"),
            ),
        }
    }

    /// Has {session}, which opened before its provider was there, take that
    /// once it is. {own} stands in for any model but the startup one.
    pub(super) fn await_provider(&self, session: MakimaId, own: Arc<PendingProvider>) {
        let Ok(ctx) = self.ctx() else {
            return;
        };
        let config = self
            .0
            .runtimes
            .lock_unpoisoned()
            .get(&session)
            .and_then(|runtime| runtime.session.root().effective_config().ok().flatten());
        let Some(config) = config else {
            return;
        };
        let seeded = (
            session,
            PreparedProvider {
                model: config.model.clone(),
                provider: Arc::clone(&config.provider),
            },
        );
        let model = config.model.id.clone();
        if PendingProvider::from_provider(config.provider.as_ref()).is_none() {
            return;
        }
        if model == ctx.model_slot.load().model.id {
            let mut startup = self.0.startup.lock_unpoisoned();
            match startup.as_mut() {
                Some(waiting) => waiting.push(seeded),
                None => {
                    drop(startup);
                    self.refresh_seeded(seeded, &model, startup_provider(ctx), None);
                }
            }
            return;
        }
        let (host, preparing) = (self.downgrade(), (ctx.prepare_provider)(model.clone()));
        self.spawn_prepare(async move {
            let result = preparing.await.map_err(|error| error.to_string());
            if let Ok(prepared) = &result {
                own.fill(Ok(prepared.clone())).await;
            }
            if let Some(host) = host.upgrade() {
                host.complete_own_model(seeded, &model, result, own);
            }
        });
    }

    /// A failed restore falls back to the startup model, as a failed
    /// resolution does. {own} is settled then once that is committed.
    pub(super) fn complete_own_model(
        &self,
        seeded: Seeded,
        model: &ModelId,
        result: Result<PreparedProvider, String>,
        own: Arc<PendingProvider>,
    ) {
        let Ok(ctx) = self.ctx() else {
            return;
        };
        match result {
            Ok(prepared) => self.refresh_seeded(seeded, model, prepared, None),
            Err(error) => {
                let fallback = startup_provider(ctx);
                let warning = restore_warning(model, &error, &fallback.model);
                self.tell(None, NoticeLevel::Warn, warning);
                self.refresh_seeded(seeded, model, fallback, Some(own));
            }
        }
    }

    fn refresh_seeded(
        &self,
        (session, expected): Seeded,
        model: &ModelId,
        replacement: PreparedProvider,
        waiter: Option<Arc<PendingProvider>>,
    ) {
        if expected.model.id == *model {
            self.refresh_root_model(session, expected, replacement, waiter);
        }
    }

    /// Commits {replacement} as the root's model while the root still runs
    /// on {expected}. {waiter} gets what came of it.
    pub(super) fn refresh_root_model(
        &self,
        session: MakimaId,
        expected: PreparedProvider,
        replacement: PreparedProvider,
        waiter: Option<Arc<PendingProvider>>,
    ) {
        let reserved = self
            .0
            .runtimes
            .lock_unpoisoned()
            .get(&session)
            .map(|runtime| {
                let target = runtime.session.root();
                target
                    .validate_live()
                    .map_err(ConfigChangeError::from)
                    .and_then(|()| reserve_config_change(target, None, &runtime.coordinator, None))
                    .and_then(ConfigChangeTicket::unasked)
                    .map(|ticket| (ticket, Arc::clone(&runtime.model_slot)))
            });
        let host = self.downgrade();
        smol::spawn(async move {
            let result = match reserved {
                Some(Ok((ticket, slot))) => {
                    let change = async move {
                        Ok(ConfigChange::Refresh {
                            expected,
                            replacement: slot.track_model(settled(replacement).await?),
                        })
                    };
                    let expiry = async { smol::Timer::after(SESSION_OP_TIMEOUT).await };
                    prepare_config_change(ticket, change, expiry)
                        .await
                        .map_err(|error| error.to_string())
                }
                Some(Err(error)) => Err(error.to_string()),
                None => {
                    if let Some(waiter) = waiter {
                        waiter.fill(Err(CLOSED_TARGET_ERR.into())).await;
                    }
                    return;
                }
            };
            let result = match waiter {
                Some(waiter) => {
                    // The config-only commit can publish while a turn is waiting for this provider.
                    let prepared = result.and_then(|commit| {
                        if PendingProvider::from_provider(commit.config.provider.as_ref()).is_some()
                        {
                            return Err(STARTUP_FALLBACK_NOT_ADOPTED.into());
                        }
                        Ok(PreparedProvider {
                            model: commit.config.model.clone(),
                            provider: Arc::clone(&commit.config.provider),
                        })
                    });
                    let filled = prepared.clone().map_err(|error| {
                        Arc::from(format!("could not commit startup model fallback: {error}"))
                    });
                    waiter.fill(filled).await;
                    prepared.map(|_| ())
                }
                None => result.map(|_| ()),
            };
            if let Err(error) = result
                && let Some(host) = host.upgrade()
            {
                host.tell(Some(session), NoticeLevel::Error, error);
            }
        })
        .detach();
    }

    /// Looks for the models of every provider, {active}'s first. Each batch's
    /// warnings are told.
    pub(super) fn discover_models(&self, active: String) {
        let Ok(ctx) = self.ctx() else {
            return;
        };
        let host = self.downgrade();
        let policy = Arc::clone(&ctx.model_policy);
        let discovery = ctx.catalog.discover(policy, active, move |warnings| {
            if let Some(host) = host.upgrade() {
                for warning in warnings {
                    host.tell(None, NoticeLevel::Warn, warning);
                }
                host.refresh_startup_model();
            }
        });
        self.0.tasks.lock_unpoisoned().model_discovery = discovery;
    }

    /// Every model there is, once each provider said which it has.
    pub(crate) fn list_models(
        &self,
    ) -> impl Future<Output = Result<ModelListing, Refusal>> + Send + 'static + use<> {
        let listing = self.ctx().map(|ctx| {
            let policy = Arc::clone(&ctx.model_policy);
            let told = |warnings: Vec<String>| {
                for warning in warnings {
                    warn!(warning, "a provider did not list its models");
                }
            };
            let discovery = ctx.catalog.discover(policy, String::new(), told);
            (ctx.catalog.clone(), discovery)
        });
        async move {
            let (catalog, discovery) = listing?;
            discovery.finished().await;
            Ok(catalog.describe(Vec::new()))
        }
    }

    pub(crate) fn refresh_models(&self, session: &str) -> Result<(), String> {
        let id: MakimaId = session.parse().map_err(|_| NOT_LIVE_ERR)?;
        let active = self
            .0
            .runtimes
            .lock_unpoisoned()
            .get(&id)
            .map(|runtime| runtime.model_slot.load().model.id.provider.to_string())
            .ok_or(NOT_LIVE_ERR)?;
        self.discover_models(active);
        Ok(())
    }

    /// The startup slot only seeds new sessions, so it is written directly once
    /// its model prepares differently; the catalog refreshes live agents.
    pub(super) fn refresh_startup_model(&self) {
        let Ok(ctx) = self.ctx() else {
            return;
        };
        let current = ctx.model_slot.load();
        let (model, provider) = (current.model.clone(), current.provider.identity());
        drop(current);
        let (providers, slot) = (Arc::clone(&ctx.providers), Arc::clone(&ctx.model_slot));
        smol::spawn(async move {
            let Some(refined) = makima_agent::actor::rediscovered_model(&providers, &model).await
            else {
                return;
            };
            let current = slot.load();
            if current.model.id == model.id && current.provider.identity() == provider {
                let tracked = Arc::clone(&current.provider) as Arc<dyn Provider>;
                drop(current);
                slot.project(refined, tracked);
            }
        })
        .detach();
    }
}
