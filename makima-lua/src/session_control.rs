//! Changes what the agents of one session run with.

use std::future::Future;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use futures_lite::future::or;
use makima_agent::actor::{ConfigChange, ConfigCommit};
use makima_agent::config_change::{
    ConfigChangeError, ConfigChangeTicket, prepare_model, prepare_selection,
};
use makima_agent::manager::AgentIncarnation;
use makima_agent::session::coordinator::{
    ModelPreparer, SessionCoordinatorHandle, canonical_directory, publication_claim,
};
use makima_agent::session::options::{DISABLED_VALUE, ENABLED_VALUE, YOLO_OPTION_ID};
use makima_agent::{AgentRef, CancelToken, Envelope, McpHandle, ModeRegistry};
use makima_domain::ModelPolicy;
use makima_protocol::config::{ConfigureChange, Configured, SaveDefaults};
use makima_providers::provider::BoxFuture;
use makima_providers::{ModelSelectionPatch, ModelTier, PreparedProvider, ProviderRegistry};
use makima_storage::StateDir;
use makima_storage::checkpoint::CheckpointPublication;

use crate::orchestration::{AgentOrchestration, DURABLE_CONFIG_UNAVAILABLE, OrchestrationServices};
use crate::plan_approval::LinkedSessions;

pub const CONFIG_EXPIRED_ERR: &str = "configuration preparation expired";
const NO_CONFIG: &str = "missing actor configuration";
const PREPARE_TIMEOUT: Duration = Duration::from_secs(30);

/// What it takes to change a session's configuration besides its agents.
#[derive(Clone)]
pub struct SessionControl {
    pub coordinator: SessionCoordinatorHandle,
    pub orchestration: Arc<AgentOrchestration>,
    pub prepare_model: ModelPreparer,
    pub providers: Arc<ProviderRegistry>,
    pub model_policy: Arc<ModelPolicy>,
    pub modes: Arc<ModeRegistry>,
    pub storage: StateDir,
    pub mcp: Option<McpHandle>,
    /// Cancelled once the session closes or loses its lease.
    pub lifetime: CancelToken,
    /// Where the root's turns report. Weak, so that a stream which may start
    /// one does not keep itself open.
    pub events: flume::WeakSender<Envelope>,
    /// The implementations of plans that nobody opened yet.
    pub linked: LinkedSessions,
    pub checkpoint_deadline: CheckpointDeadline,
}

/// Ends the wait for an approved plan to be saved.
pub type CheckpointDeadline = Arc<dyn Fn() -> BoxFuture<'static, ()> + Send + Sync>;

pub fn checkpoint_deadline() -> CheckpointDeadline {
    Arc::new(|| Box::pin(expiry()))
}

type Changing = BoxFuture<'static, Result<Configured, ConfigChangeError>>;

impl SessionControl {
    /// Takes the change's place among the others of {target} at once. The
    /// future commits it.
    pub(crate) fn configure(
        &self,
        target: AgentRef,
        incarnation: Option<AgentIncarnation>,
        change: ConfigureChange,
    ) -> Result<Changing, ConfigChangeError> {
        match change {
            ConfigureChange::Yolo { enabled } => Ok(self.set_yolo(enabled)),
            ConfigureChange::ReloadContext => self.reload_context(&target, incarnation),
            ConfigureChange::Model { selection, save } => {
                self.select_model(target, incarnation, selection, save)
            }
            ConfigureChange::RefreshModel => self.refresh_model(&target, incarnation),
            ConfigureChange::UseProvider { provider } => {
                self.use_provider(target, incarnation, &provider)
            }
            ConfigureChange::Mode { id } => {
                let ticket = self.reserve(&target, incarnation)?;
                let (modes, storage) = (Arc::clone(&self.modes), self.storage.clone());
                Ok(Box::pin(async move {
                    let claim = async |_, _: &_| Ok(publication_claim());
                    ticket
                        .commit_mode(&target, &modes, &id, &storage, None, claim)
                        .await?;
                    Ok(Configured::default())
                }))
            }
            ConfigureChange::ToggleFast => {
                self.toggle(&target, incarnation, ConfigChange::ToggleFast)
            }
            ConfigureChange::ToggleWorkflow => {
                self.toggle(&target, incarnation, ConfigChange::ToggleWorkflow)
            }
            ConfigureChange::Cwd { path } => {
                let ticket = self.reserve(&target, incarnation)?;
                Ok(Box::pin(change_directory(ticket, path.into())))
            }
        }
    }

    fn reserve(
        &self,
        target: &AgentRef,
        incarnation: Option<AgentIncarnation>,
    ) -> Result<ConfigChangeTicket<'static>, ConfigChangeError> {
        reserve_config_change(
            target,
            incarnation,
            &self.coordinator,
            Some(Arc::clone(&self.orchestration)),
        )
    }

    fn toggle(
        &self,
        target: &AgentRef,
        incarnation: Option<AgentIncarnation>,
        change: ConfigChange,
    ) -> Result<Changing, ConfigChangeError> {
        let ticket = self.reserve(target, incarnation)?;
        Ok(Box::pin(async move {
            ticket.commit_change(change).await?;
            Ok(Configured::default())
        }))
    }

    fn set_yolo(&self, enabled: Option<bool>) -> Changing {
        let coordinator = self.coordinator.clone();
        Box::pin(async move {
            let enabled = match enabled {
                Some(enabled) => {
                    let value = if enabled {
                        ENABLED_VALUE
                    } else {
                        DISABLED_VALUE
                    };
                    coordinator.set_option(YOLO_OPTION_ID, value).await?;
                    enabled
                }
                None => coordinator.toggle_boolean_option(YOLO_OPTION_ID).await?.0,
            };
            Ok(Configured {
                enabled: Some(enabled),
                cwd: None,
            })
        })
    }

    fn reload_context(
        &self,
        target: &AgentRef,
        incarnation: Option<AgentIncarnation>,
    ) -> Result<Changing, ConfigChangeError> {
        target.validate_live()?;
        let incarnation = match incarnation {
            Some(incarnation) => incarnation,
            None => target.incarnation()?,
        };
        let manager = target.manager();
        let actor = manager.actor_for_incarnation(&incarnation)?;
        let publication = CheckpointPublication::default();
        let registration = self.lifetime.register_publication(&publication);
        let ticket = self.coordinator.reserve_context_reload_for_actor(
            actor,
            move || {
                manager.actor_for_incarnation(&incarnation)?;
                Ok(())
            },
            publication,
            publication_claim(),
        )?;
        Ok(Box::pin(async move {
            let _registration = registration;
            ticket.commit().await?;
            Ok(Configured::default())
        }))
    }

    fn select_model(
        &self,
        target: AgentRef,
        incarnation: Option<AgentIncarnation>,
        selection: ModelSelectionPatch,
        save: SaveDefaults,
    ) -> Result<Changing, ConfigChangeError> {
        let ticket = self.reserve(&target, incarnation)?;
        let policy = OrchestrationServices::template(&*self.orchestration, &target)
            .map_or_else(|_| Arc::clone(&self.model_policy), |own| own.model_policy);
        let on_root = target.snapshot()?.parent_id.is_none();
        let defaults = (on_root && save != SaveDefaults::Nothing).then(|| self.coordinator.clone());
        let switches = selection.model_id().is_some();
        let model_picked = save == SaveDefaults::WithModel || switches;
        let catalog =
            (defaults.is_some() && switches).then(|| self.orchestration.catalog().clone());
        let prepare = Arc::clone(&self.prepare_model);
        Ok(Box::pin(async move {
            let mut choice = None;
            let change = async {
                choice = defaults
                    .as_ref()
                    .and_then(SessionCoordinatorHandle::order_default_choice);
                Ok(ConfigChange::Patch(
                    prepare_selection(&selection, &policy, &prepare).await?,
                ))
            };
            let commit = prepare_config_change(ticket, change, expiry()).await?;
            if let Some(choice) = choice {
                choice.save(
                    &commit.config,
                    model_picked,
                    selection.settings.thinking.is_some(),
                );
            }
            if let Some(catalog) = catalog {
                catalog.record(&commit.config.model.id);
            }
            Ok(Configured::default())
        }))
    }

    fn use_provider(
        &self,
        target: AgentRef,
        incarnation: Option<AgentIncarnation>,
        provider: &str,
    ) -> Result<Changing, ConfigChangeError> {
        let root = target.manager().root()?;
        let current = root.effective_config()?.ok_or(NO_CONFIG)?;
        if *current.model.id.provider == *provider {
            return self.refresh_model(&root, None);
        }
        let model = [ModelTier::Strong, ModelTier::Medium, ModelTier::Weak]
            .into_iter()
            .find_map(|tier| {
                self.providers
                    .model_for_tier(provider, tier, &self.model_policy)
                    .ok()
            });
        match model {
            Some(model) => {
                self.select_model(target, incarnation, model.id.into(), SaveDefaults::Nothing)
            }
            None => Ok(Box::pin(async { Ok(Configured::default()) })),
        }
    }

    fn refresh_model(
        &self,
        target: &AgentRef,
        incarnation: Option<AgentIncarnation>,
    ) -> Result<Changing, ConfigChangeError> {
        let current = target.effective_config()?.ok_or(NO_CONFIG)?;
        let expected = PreparedProvider {
            provider: Arc::clone(&current.provider),
            model: current.model.clone(),
        };
        let ticket = self.reserve(target, incarnation)?.unasked()?;
        let policy = Arc::clone(&self.model_policy);
        let prepare = Arc::clone(&self.prepare_model);
        Ok(Box::pin(async move {
            let change = async {
                let replacement = prepare_model(&expected.model.id, &policy, &prepare).await?;
                Ok(ConfigChange::Refresh {
                    expected,
                    replacement,
                })
            };
            prepare_config_change(ticket, change, expiry()).await?;
            Ok(Configured::default())
        }))
    }
}

async fn change_directory(
    ticket: ConfigChangeTicket<'static>,
    path: PathBuf,
) -> Result<Configured, ConfigChangeError> {
    let commit = ticket
        .commit(async |_, predecessor| {
            let path = canonical_directory(predecessor.context.cwd(), path).await?;
            Ok((publication_claim(), ConfigChange::WorkingDirectory(path)))
        })
        .await?;
    Ok(Configured {
        enabled: None,
        cwd: Some(commit.config.context.cwd().to_string_lossy().into_owned()),
    })
}

async fn expiry() {
    smol::Timer::after(PREPARE_TIMEOUT).await;
}

/// Reserves {target}'s next slot in its config FIFO, as long as {incarnation}
/// runs. Root changes go through {coordinator}, a child's through {services}.
pub fn reserve_config_change(
    target: &AgentRef,
    incarnation: Option<AgentIncarnation>,
    coordinator: &SessionCoordinatorHandle,
    services: Option<Arc<AgentOrchestration>>,
) -> Result<ConfigChangeTicket<'static>, ConfigChangeError> {
    let manager = target.manager();
    let actor = match &incarnation {
        Some(incarnation) => {
            target.validate_live()?;
            Some(manager.actor_for_incarnation(incarnation)?)
        }
        None => None,
    };
    let root = target.snapshot()?.parent_id.is_none();
    let (agent, coordinator) = (target.clone(), coordinator.clone());
    let reserve = move |publication| {
        if let Some(incarnation) = &incarnation {
            manager.actor_for_incarnation(incarnation)?;
        }
        if root {
            return Ok(coordinator
                .reserve_transaction(publication)?
                .into_config_mutation());
        }
        services
            .as_deref()
            .ok_or(DURABLE_CONFIG_UNAVAILABLE)?
            .reserve_config_mutation(&agent, publication)
    };
    let publication = CheckpointPublication::default();
    match actor {
        Some(actor) => ConfigChangeTicket::reserve_for_actor(actor, publication, reserve),
        None => ConfigChangeTicket::reserve(target, publication, reserve),
    }
}

/// Commits the change `prepare` yields once the predecessor settles, unless
/// `expiry`, first polled then, fires before the publication is claimed.
pub async fn prepare_config_change<T>(
    mut ticket: ConfigChangeTicket<'_>,
    prepare: impl Future<Output = Result<ConfigChange, ConfigChangeError>>,
    expiry: impl Future<Output = T>,
) -> Result<ConfigCommit, ConfigChangeError> {
    ticket.wait_predecessor().await?;
    let publication = ticket.publication();
    let operation = ticket.commit(async |_, _| Ok((publication_claim(), prepare.await?)));
    futures_lite::pin!(operation);
    match or(async { Some(operation.as_mut().await) }, async {
        expiry.await;
        None
    })
    .await
    {
        Some(result) => result,
        None if publication.cancel() => Err(CONFIG_EXPIRED_ERR.into()),
        None => operation.await,
    }
}
