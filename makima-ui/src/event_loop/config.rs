use makima_domain::LockExt;
use std::future::Future;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use color_eyre::Result;

use makima_agent::actor::{ConfigChange, ConfigCommit, PreparedTransaction};
use makima_agent::command::CONTEXT_RELOADED;
use makima_agent::config_change::{ConfigChangeError, ConfigChangeTicket, prepare_selection};
use makima_agent::manager::AgentResidency;
use makima_agent::session::coordinator::{
    ModelPreparer, SessionCoordinatorHandle, canonical_directory, publication_claim,
};
use makima_agent::session::options::{
    DISABLED_VALUE, ENABLED_VALUE, FAST_OPTION_ID, WORKFLOW_OPTION_ID,
};
use makima_agent::{AgentRef, GraphLifecycle};
use makima_domain::ModelPolicy;
use makima_domain::id::MakimaId;
use makima_lua::orchestration::{
    AgentOrchestration, ConfigMutationReserver, DURABLE_CONFIG_UNAVAILABLE, OrchestrationServices,
    PinnedCommandTarget,
};
use makima_providers::{ModelId, ModelSelectionPatch};
use makima_storage::StateDir;
use makima_storage::checkpoint::CheckpointPublication;

use crate::app::Notice;
use crate::command_runtime::CLOSED_TARGET_ERR;

use super::{
    CommandReply, EventLoop, InternalEvent, LOCK_LOST_REPLACEMENT_ERR, NOT_LIVE_ERR,
    SESSION_OP_TIMEOUT, SessionRuntime, approval, completed,
};

pub(super) const CONFIG_EXPIRED_ERR: &str = "configuration preparation expired";
const UNSUPPORTED_AGENT_OPTION_PREFIX: &str = "unsupported agent option";

/// Commits mode `id` on `target` and reports it as one session op.
pub(super) fn dispatch_mode_commit(
    runtime: &SessionRuntime,
    target: Result<AgentRef, String>,
    storage: &StateDir,
    modes: Arc<makima_agent::ModeRegistry>,
    services: Option<Arc<AgentOrchestration>>,
    internal_tx: flume::Sender<InternalEvent>,
    id: String,
) {
    let session = runtime.id();
    let identity = runtime.handles.identity();
    let reservation = target.map_err(ConfigChangeError::from).and_then(|target| {
        reserve_config_change(ConfigTarget::Live(&target), &runtime.coordinator, services)
            .map(|reservation| (target, reservation))
    });
    let storage = storage.clone();
    smol::spawn(async move {
        let result = match reservation {
            Ok((target, reservation)) => reservation
                .commit_mode(&target, &modes, &id, &storage, None, async |_, _| {
                    Ok(publication_claim())
                })
                .await
                .map(|_| ()),
            Err(error) => Err(error),
        }
        .map_err(|error| error.to_string());
        let _ = internal_tx.send(InternalEvent::SessionOp {
            session,
            runtime: identity,
            kind: SessionOpKind::ModeChanged,
            result,
        });
    })
    .detach();
}

/// The event loop must never await a coordinator operation on its own thread:
/// the operation can wait on the actor's queue and on a durable save, and if
/// the actor is itself waiting on the UI (a permission prompt, a question) the
/// wait is circular. So the operation is dispatched, the loop keeps rendering,
/// and the follow-up work named here runs when the result comes back.
pub(super) enum SessionOpKind {
    /// `/model` from a keybinding or command: apply the adopted model.
    ModelChanged {
        model: ModelId,
    },
    /// OAuth refresh rebuilt the focused model's provider without changing its model.
    ProviderRefreshed,
    /// `/yolo`, `/fast`, `/workflow`: apply the toggle the coordinator took.
    OptionToggled {
        id: &'static str,
        committed: Arc<std::sync::Mutex<Option<bool>>>,
    },
    /// A committed mode change; the projection follows the new mode.
    ModeChanged,
    ContextReloaded,
    /// `/cd`: apply the canonical path the coordinator resolved, which is not
    /// necessarily the one that was typed.
    DirectoryChanged {
        adopted: Arc<std::sync::Mutex<Option<PathBuf>>>,
    },
}

pub(super) fn runtime_config_mutations(
    runtime: &SessionRuntime,
    orchestration: Arc<AgentOrchestration>,
) -> ConfigMutationReserver {
    let coordinator = runtime.coordinator.clone();
    let checkpoint = runtime.checkpoint.clone();
    let orchestration = Arc::downgrade(&orchestration);
    let (manager, root_id) = runtime.handles.manager_and_root();
    let guard = match &runtime.session_lock {
        Some(lock) => lock.publication_guard(),
        _ => None,
    };
    Arc::new(move |target, publication| {
        if !manager.lookup(root_id)?.same_manager(target) {
            return Err(NOT_LIVE_ERR.into());
        }
        if target.id() == root_id {
            target.validate_live()?;
            return Ok(coordinator
                .reserve_transaction(publication)?
                .into_config_mutation());
        }
        let incarnation = target.incarnation()?;
        let manager = manager.clone();
        let validate = move || -> Result<(), ConfigChangeError> {
            manager.validate_activation(&incarnation)?;
            let node = manager.node(incarnation.agent_id)?;
            if !matches!(
                (node.graph_lifecycle, node.residency),
                (GraphLifecycle::Dormant, AgentResidency::Activating)
                    | (GraphLifecycle::Live, AgentResidency::Resident)
            ) {
                return Err(NOT_LIVE_ERR.into());
            }
            Ok(())
        };
        validate()?;
        orchestration
            .upgrade()
            .ok_or(NOT_LIVE_ERR)?
            .validate_target(target)?;
        guard.as_ref().ok_or(LOCK_LOST_REPLACEMENT_ERR)?;
        let checkpoint = checkpoint.clone();
        let registration = coordinator.register_publication(&publication)?;
        Ok(Box::new(move |_, claim| {
            validate()?;
            Ok(PreparedTransaction {
                publication,
                options: None,
                state_edits: Vec::new(),
                history_changed: false,
                publish: Box::new(move |snapshot, publication| {
                    Box::pin(async move {
                        let _registration = registration;
                        checkpoint
                            .publish_transaction(snapshot, publication, claim)
                            .await
                            .map_err(|error| error.to_string())
                    })
                }),
                finalize: Box::new(|_| {}),
            })
        }))
    })
}

/// The agent a config change lands on: the one a command pinned at admission,
/// or the live one a UI action picked.
#[derive(Clone, Copy)]
pub(super) enum ConfigTarget<'a> {
    Pinned(&'a PinnedCommandTarget),
    Live(&'a AgentRef),
}

impl ConfigTarget<'_> {
    pub(super) fn agent(&self) -> &AgentRef {
        match self {
            Self::Pinned(pinned) => &pinned.target,
            Self::Live(target) => target,
        }
    }
}

pub(super) fn reserve_config_change(
    target: ConfigTarget<'_>,
    coordinator: &SessionCoordinatorHandle,
    services: Option<Arc<AgentOrchestration>>,
) -> Result<ConfigChangeTicket<'static>, ConfigChangeError> {
    let actor = match target {
        ConfigTarget::Pinned(pinned) => Some(pinned.actor()?),
        ConfigTarget::Live(_) => None,
    };
    let root = target.agent().snapshot()?.parent_id.is_none();
    let coordinator = coordinator.clone();
    let reserve_mutation = move |agent: &AgentRef, publication| {
        if root {
            return Ok(coordinator
                .reserve_transaction(publication)?
                .into_config_mutation());
        }
        services
            .as_deref()
            .ok_or(DURABLE_CONFIG_UNAVAILABLE)?
            .reserve_config_mutation(agent, publication)
    };
    let publication = CheckpointPublication::default();
    match (target, actor) {
        (ConfigTarget::Pinned(pinned), Some(actor)) => {
            let pinned = pinned.clone();
            ConfigChangeTicket::reserve_for_actor(actor, publication, move |publication| {
                pinned.validate()?;
                reserve_mutation(&pinned.target, publication)
            })
        }
        (target, _) => {
            let agent = target.agent().clone();
            ConfigChangeTicket::reserve(target.agent(), publication, move |publication| {
                reserve_mutation(&agent, publication)
            })
        }
    }
}

/// What a model selection on the root saves as the defaults for new sessions.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum DefaultsSave {
    /// Nothing: the user did not make this change.
    Nothing,
    /// The fields the selection names.
    Named,
    /// Those and the model, which the user picked even when the selection
    /// names none because it is the current one.
    WithModel,
}

/// Commits {selection}, and saves what it chose as the defaults for new
/// sessions when {defaults} names the root's session; {model_picked} saves
/// the committed model even when {selection} names none.
pub(super) async fn commit_model_selection(
    ticket: ConfigChangeTicket<'_>,
    selection: &ModelSelectionPatch,
    policy: &ModelPolicy,
    prepare: &ModelPreparer,
    defaults: Option<&SessionCoordinatorHandle>,
    model_picked: bool,
) -> Result<ConfigCommit, ConfigChangeError> {
    let mut choice = None;
    let change = async {
        choice = defaults.and_then(SessionCoordinatorHandle::order_default_choice);
        Ok(ConfigChange::Patch(
            prepare_selection(selection, policy, prepare).await?,
        ))
    };
    let commit = prepare_config_change(ticket, change, async {
        smol::Timer::after(SESSION_OP_TIMEOUT).await
    })
    .await?;
    if let Some(choice) = choice {
        choice.save(
            &commit.config,
            model_picked || selection.model_id().is_some(),
            selection.settings.thinking.is_some(),
        );
    }
    Ok(commit)
}

/// Commits the change `prepare` yields once the predecessor settles, unless
/// `expiry`, first polled then, fires before the publication is claimed.
pub(super) async fn prepare_config_change<T>(
    mut ticket: ConfigChangeTicket<'_>,
    prepare: impl Future<Output = Result<ConfigChange, ConfigChangeError>>,
    expiry: impl Future<Output = T>,
) -> Result<ConfigCommit, ConfigChangeError> {
    ticket.wait_predecessor().await?;
    let publication = ticket.publication();
    let operation = ticket.commit(async |_, _| Ok((publication_claim(), prepare.await?)));
    futures_lite::pin!(operation);
    match futures_lite::future::or(async { Some(operation.as_mut().await) }, async {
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

pub(super) fn dispatch_option_change(
    runtime: &SessionRuntime,
    id: &'static str,
    enabled: Option<bool>,
    internal_tx: &flume::Sender<InternalEvent>,
) {
    let session = runtime.id();
    let identity = runtime.handles.identity();
    let coordinator = runtime.coordinator.clone();
    let committed: Arc<std::sync::Mutex<Option<bool>>> = Arc::default();
    let slot = Arc::clone(&committed);
    let internal_tx = internal_tx.clone();
    smol::spawn(async move {
        let result = match enabled {
            Some(enabled) => coordinator
                .set_option(
                    id,
                    if enabled {
                        ENABLED_VALUE
                    } else {
                        DISABLED_VALUE
                    },
                )
                .await
                .map(|_| enabled),
            None => coordinator
                .toggle_boolean_option(id)
                .await
                .map(|(enabled, _)| enabled),
        }
        .map(|enabled| {
            *slot.lock_unpoisoned() = Some(enabled);
        })
        .map_err(|error| error.to_string());
        let _ = internal_tx.send(InternalEvent::SessionOp {
            session,
            runtime: identity,
            kind: SessionOpKind::OptionToggled { id, committed },
            result,
        });
    })
    .detach();
}

impl EventLoop<'_> {
    pub(super) fn handle_session_op(
        &mut self,
        session: MakimaId,
        kind: SessionOpKind,
        result: Result<(), String>,
    ) {
        let Some(idx) = self.position(session) else {
            return;
        };
        match kind {
            SessionOpKind::ModelChanged { model } => match result {
                Ok(()) => self.sessions[idx].app.record_recent_model(&model),
                Err(error) => self.sessions[idx].app.notify(Notice::error(error)),
            },
            SessionOpKind::ProviderRefreshed => {
                if let Err(error) = result {
                    self.sessions[idx].app.notify(Notice::error(error));
                }
            }
            SessionOpKind::OptionToggled { id, committed } => match result {
                Ok(()) => {
                    if let Some(enabled) = committed.lock_unpoisoned().take() {
                        self.sessions[idx].app.apply_toggled_option(id, enabled);
                    }
                }
                Err(error) => self.sessions[idx].app.notify(Notice::error(error)),
            },
            SessionOpKind::ModeChanged => match result {
                Ok(()) => self.sessions[idx].settle_plan_approval(),
                Err(error) => self.sessions[idx].app.notify(Notice::error(error)),
            },
            SessionOpKind::ContextReloaded => match result {
                Ok(()) => self.sessions[idx]
                    .app
                    .notify(Notice::info(CONTEXT_RELOADED)),
                Err(error) => self.sessions[idx].app.notify(Notice::error(error)),
            },
            SessionOpKind::DirectoryChanged { adopted } => match result {
                Ok(()) => {
                    let adopted = adopted.lock_unpoisoned().take();
                    if let Some(path) = adopted {
                        self.sessions[idx].app.apply_directory_change(path);
                    }
                }
                Err(error) => self.sessions[idx]
                    .app
                    .notify(Notice::error(format!("cd: {error}"))),
            },
        }
        let (manager, root) = self.sessions[idx].handles.manager_and_root();
        if let Some(commit) = manager
            .actor(root)
            .ok()
            .and_then(|actor| actor.config_snapshot())
        {
            self.sessions[idx].project_config(&commit);
        }
    }

    /// The actor behind {target}, once it is checked to live in session {idx}.
    pub(super) fn target_actor(
        &self,
        idx: usize,
        target: ConfigTarget<'_>,
    ) -> Result<makima_agent::AgentActorHandle, String> {
        let (manager, root) = self.sessions[idx].handles.manager_and_root();
        let agent = target.agent();
        if !manager.reference(root).same_manager(agent) {
            return Err(NOT_LIVE_ERR.into());
        }
        agent.validate_live().map_err(|error| error.to_string())?;
        match target {
            ConfigTarget::Pinned(pinned) => pinned.actor(),
            ConfigTarget::Live(agent) => agent
                .manager()
                .actor(agent.id())
                .map_err(|error| error.to_string()),
        }
    }

    pub(super) fn dispatch_context_reload(
        &self,
        idx: usize,
        pinned: &PinnedCommandTarget,
        reply: CommandReply,
    ) -> Result<(), String> {
        let actor = self.target_actor(idx, ConfigTarget::Pinned(pinned))?;
        let runtime = &self.sessions[idx];
        let admission = pinned.clone();
        let publication = CheckpointPublication::default();
        let registration = runtime.lifetime_cancel.register_publication(&publication);
        let ticket = runtime
            .coordinator
            .reserve_context_reload_for_actor(
                actor,
                move || admission.validate().map_err(ConfigChangeError::from),
                publication,
                publication_claim(),
            )
            .map_err(|error| error.to_string())?;
        let session = runtime.id();
        let identity = runtime.handles.identity();
        let internal = self.internal_tx.clone();
        smol::spawn(async move {
            let _registration = registration;
            let result = ticket.commit().await.map_err(|error| error.to_string());
            let _ = reply.send(completed(result.clone()));
            let _ = internal.send(InternalEvent::SessionOp {
                session,
                runtime: identity,
                kind: SessionOpKind::ContextReloaded,
                result,
            });
        })
        .detach();
        Ok(())
    }

    pub(super) fn dispatch_toggle(
        &self,
        idx: usize,
        pinned: &PinnedCommandTarget,
        id: &'static str,
        reply: CommandReply,
    ) -> Result<(), String> {
        self.target_actor(idx, ConfigTarget::Pinned(pinned))?;
        let change = match id {
            FAST_OPTION_ID => ConfigChange::ToggleFast,
            WORKFLOW_OPTION_ID => ConfigChange::ToggleWorkflow,
            _ => return Err(format!("{UNSUPPORTED_AGENT_OPTION_PREFIX}: {id}")),
        };
        let ticket = reserve_config_change(
            ConfigTarget::Pinned(pinned),
            &self.sessions[idx].coordinator,
            Some(Arc::clone(&self.orchestration)),
        )
        .map_err(|error| error.to_string())?;
        let session = self.sessions[idx].id();
        let runtime = self.sessions[idx].handles.identity();
        let internal_tx = self.internal_tx.clone();
        smol::spawn(async move {
            let result = ticket
                .commit_change(change)
                .await
                .map(|_| ())
                .map_err(|error| error.to_string());
            let _ = reply.send(completed(result.clone()));
            let _ = internal_tx.send(InternalEvent::SessionOp {
                session,
                runtime,
                kind: SessionOpKind::ProviderRefreshed,
                result,
            });
        })
        .detach();
        Ok(())
    }

    pub(super) fn dispatch_directory(
        &self,
        idx: usize,
        pinned: &PinnedCommandTarget,
        path: PathBuf,
    ) -> Result<(), String> {
        self.target_actor(idx, ConfigTarget::Pinned(pinned))?;
        let ticket = reserve_config_change(
            ConfigTarget::Pinned(pinned),
            &self.sessions[idx].coordinator,
            Some(Arc::clone(&self.orchestration)),
        )
        .map_err(|error| error.to_string())?;
        let root = self.sessions[idx].handles.manager_and_root().1;
        let is_root = pinned.target.id() == root;
        let session = self.sessions[idx].id();
        let runtime = self.sessions[idx].handles.identity();
        let internal_tx = self.internal_tx.clone();
        smol::spawn(async move {
            let adopted = Arc::new(Mutex::new(None));
            let result = ticket
                .commit(async |_, predecessor| {
                    let path = canonical_directory(predecessor.context.cwd(), path).await?;
                    Ok((publication_claim(), ConfigChange::WorkingDirectory(path)))
                })
                .await
                .map(|commit| {
                    if is_root {
                        *adopted.lock_unpoisoned() =
                            Some(commit.config.context.cwd().to_path_buf());
                    }
                })
                .map_err(|error| error.to_string());
            let _ = internal_tx.send(InternalEvent::SessionOp {
                session,
                runtime,
                kind: SessionOpKind::DirectoryChanged { adopted },
                result,
            });
        })
        .detach();
        Ok(())
    }

    pub(super) fn reserve_history_transaction(
        &self,
        idx: usize,
        target: &AgentRef,
        publication: CheckpointPublication,
    ) -> Result<approval::HistoryTransaction, String> {
        let root = self.sessions[idx].handles.manager_and_root().1;
        if target.id() == root {
            let reservation = self.sessions[idx]
                .coordinator
                .reserve_transaction(publication)
                .map_err(|error| error.to_string())?;
            return Ok(Box::new(move |config, history_changed| {
                reservation
                    .prepare(config, publication_claim(), history_changed)
                    .map_err(|error| error.to_string())
            }));
        }
        let checkpoint = self.sessions[idx].checkpoint.clone();
        let registration = self.sessions[idx]
            .coordinator
            .register_publication(&publication)
            .map_err(|error| error.to_string())?;
        Ok(Box::new(move |_, history_changed| {
            Ok(PreparedTransaction {
                publication,
                options: None,
                state_edits: Vec::new(),
                history_changed,
                publish: Box::new(move |snapshot, publication| {
                    Box::pin(async move {
                        let _registration = registration;
                        checkpoint
                            .publish_transaction(snapshot, publication, publication_claim())
                            .await
                            .map_err(|error| error.to_string())
                    })
                }),
                finalize: Box::new(|_| {}),
            })
        }))
    }

    /// Commits {selection} on {target}; on the root, what {saves} names is
    /// also saved as the defaults for new sessions.
    pub(super) fn dispatch_model_selection(
        &mut self,
        idx: usize,
        target: Option<PinnedCommandTarget>,
        selection: ModelSelectionPatch,
        reply: Option<CommandReply>,
        saves: DefaultsSave,
    ) {
        let (_, root) = self.sessions[idx].handles.manager_and_root();
        let on_root = target
            .as_ref()
            .is_some_and(|target| target.target.id() == root);
        let root_model = selection.model_id().filter(|_| on_root);
        let defaults = (on_root && saves != DefaultsSave::Nothing)
            .then(|| self.sessions[idx].coordinator.clone());
        let model_picked = saves == DefaultsSave::WithModel;
        let target_policy = target
            .as_ref()
            .map(|target| Arc::clone(&target.template.model_policy));
        let reservation = target
            .ok_or_else(|| CLOSED_TARGET_ERR.into())
            .and_then(|target| {
                self.target_actor(idx, ConfigTarget::Pinned(&target))?;
                let ticket = reserve_config_change(
                    ConfigTarget::Pinned(&target),
                    &self.sessions[idx].coordinator,
                    Some(Arc::clone(&self.orchestration)),
                )?;
                Ok(ticket)
            });
        let policy = target_policy.unwrap_or_else(|| Arc::clone(&self.ctx.model_policy));
        let prepare = self.sessions[idx]
            .model_slot
            .track_preparation(Arc::clone(&self.ctx.prepare_provider));
        let internal_tx = self.internal_tx.clone();
        let session = self.sessions[idx].id();
        let runtime = self.sessions[idx].handles.identity();
        smol::spawn(async move {
            let result = match reservation {
                Ok(ticket) => commit_model_selection(
                    ticket,
                    &selection,
                    &policy,
                    &prepare,
                    defaults.as_ref(),
                    model_picked,
                )
                .await
                .map(|_| ()),
                Err(error) => Err(error),
            }
            .map_err(|error| error.to_string());
            if result.is_ok()
                && let Some(model) = root_model
            {
                let _ = internal_tx.send(InternalEvent::SessionOp {
                    session,
                    runtime: runtime.clone(),
                    kind: SessionOpKind::ModelChanged { model },
                    result: Ok(()),
                });
            }
            if let Some(reply) = reply {
                let _ = reply.send(completed(result));
            } else {
                let _ = internal_tx.send(InternalEvent::SessionOp {
                    session,
                    runtime,
                    kind: SessionOpKind::ProviderRefreshed,
                    result,
                });
            }
        })
        .detach();
    }
}
