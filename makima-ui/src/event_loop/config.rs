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
use makima_commands::{CommandError, HostResponse};
use makima_config::ModelPolicy;
use makima_lua::orchestration::{
    AgentOrchestration, ConfigMutationReserver, DURABLE_CONFIG_UNAVAILABLE, OrchestrationServices,
    PinnedCommandTarget,
};
use makima_storage::StateDir;
use makima_storage::checkpoint::CheckpointPublication;
use makima_storage::id::MakimaId;

use crate::command_runtime::CLOSED_TARGET_ERR;

use super::{
    CONFIG_EXPIRED_ERR, EventLoop, InternalEvent, LOCK_LOST_REPLACEMENT_ERR, NOT_LIVE_ERR,
    SESSION_OP_TIMEOUT, SessionRuntime, UNSUPPORTED_AGENT_OPTION_PREFIX, approval,
    complete_option_toggle,
};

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
        reserve_config_change(&target, &runtime.coordinator, services)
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
        spec: String,
    },
    /// OAuth refresh rebuilt the focused model's provider without changing its spec.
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

pub(super) fn reserve_pinned_config_change(
    pinned: &PinnedCommandTarget,
    coordinator: &SessionCoordinatorHandle,
    services: Option<Arc<AgentOrchestration>>,
) -> Result<ConfigChangeTicket<'static>, ConfigChangeError> {
    let actor = pinned.actor()?;
    let root = pinned.target.snapshot()?.parent_id.is_none();
    let coordinator = coordinator.clone();
    let pinned = pinned.clone();
    ConfigChangeTicket::reserve_for_actor(
        actor,
        CheckpointPublication::default(),
        move |publication| {
            pinned.validate()?;
            if root {
                return Ok(coordinator
                    .reserve_transaction(publication)?
                    .into_config_mutation());
            }
            services
                .as_deref()
                .ok_or(DURABLE_CONFIG_UNAVAILABLE)?
                .reserve_config_mutation(&pinned.target, publication)
        },
    )
}

pub(super) fn reserve_config_change(
    target: &AgentRef,
    coordinator: &SessionCoordinatorHandle,
    services: Option<Arc<AgentOrchestration>>,
) -> Result<ConfigChangeTicket<'static>, ConfigChangeError> {
    let root = target.snapshot()?.parent_id.is_none();
    let coordinator = coordinator.clone();
    let child = target.clone();
    ConfigChangeTicket::reserve(
        target,
        CheckpointPublication::default(),
        move |publication| {
            if root {
                return Ok(coordinator
                    .reserve_transaction(publication)?
                    .into_config_mutation());
            }
            services
                .as_deref()
                .ok_or(DURABLE_CONFIG_UNAVAILABLE)?
                .reserve_config_mutation(&child, publication)
        },
    )
}

pub(super) async fn commit_model_selection(
    ticket: ConfigChangeTicket<'_>,
    selection: &makima_commands::ModelSelection,
    policy: &ModelPolicy,
    prepare: &ModelPreparer,
) -> Result<ConfigCommit, ConfigChangeError> {
    let change = async {
        Ok(ConfigChange::Patch(
            prepare_selection(selection, policy, prepare).await?,
        ))
    };
    prepare_config_change(ticket, change, async {
        smol::Timer::after(SESSION_OP_TIMEOUT).await
    })
    .await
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

pub(super) fn dispatch_option_toggle(
    runtime: &SessionRuntime,
    id: &'static str,
    internal_tx: &flume::Sender<InternalEvent>,
) {
    dispatch_option_change(runtime, id, None, internal_tx);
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
        // The tab may have been closed or reordered while the operation ran.
        let Some(idx) = self.position(session) else {
            return;
        };
        match kind {
            SessionOpKind::ModelChanged { spec } => match result {
                Ok(()) => self.apply_model_change(idx, &spec),
                Err(error) => self.sessions[idx].app.flash(error),
            },
            SessionOpKind::ProviderRefreshed => {
                if let Err(error) = result {
                    self.sessions[idx].app.flash(error);
                }
            }
            SessionOpKind::OptionToggled { id, committed } => match result {
                Ok(()) => {
                    if let Some(enabled) = committed.lock_unpoisoned().take() {
                        complete_option_toggle(&mut self.sessions[idx].app, id, enabled);
                    }
                }
                Err(error) => self.sessions[idx].app.flash(error),
            },
            SessionOpKind::ModeChanged => match result {
                Ok(()) => self.sessions[idx].settle_plan_approval(),
                Err(error) => self.sessions[idx].app.flash(error),
            },
            SessionOpKind::ContextReloaded => match result {
                Ok(()) => self.sessions[idx].app.flash(CONTEXT_RELOADED.into()),
                Err(error) => self.sessions[idx].app.flash(error),
            },
            SessionOpKind::DirectoryChanged { adopted } => match result {
                Ok(()) => {
                    let adopted = adopted.lock_unpoisoned().take();
                    if let Some(path) = adopted {
                        self.sessions[idx].app.apply_directory_change(path);
                    }
                }
                Err(error) => self.sessions[idx].app.flash(format!("cd: {error}")),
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

    /// The app-side half of a model change, run once the coordinator has
    /// adopted the model into the session's slot.
    pub(super) fn apply_model_change(&mut self, idx: usize, spec: &str) {
        self.sessions[idx].app.record_recent_model(spec);
    }

    pub(super) fn pinned_actor(
        &self,
        idx: usize,
        pinned: &PinnedCommandTarget,
    ) -> Result<makima_agent::AgentActorHandle, String> {
        let (manager, root) = self.sessions[idx].handles.manager_and_root();
        if !manager.reference(root).same_manager(&pinned.target) {
            return Err(NOT_LIVE_ERR.into());
        }
        pinned
            .target
            .validate_live()
            .map_err(|error| error.to_string())?;
        pinned.actor()
    }

    pub(super) fn dispatch_context_reload(
        &self,
        idx: usize,
        pinned: &PinnedCommandTarget,
        reply: flume::Sender<Result<HostResponse, CommandError>>,
    ) -> Result<(), String> {
        let actor = self.pinned_actor(idx, pinned)?;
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
            let _ = reply.send(
                result
                    .clone()
                    .map(|()| HostResponse::Completed)
                    .map_err(|error| CommandError::Producer(Arc::from(error))),
            );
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

    pub(super) fn dispatch_pinned_toggle(
        &mut self,
        idx: usize,
        pinned: &PinnedCommandTarget,
        id: &'static str,
        reply: Option<flume::Sender<Result<HostResponse, CommandError>>>,
    ) -> Result<(), String> {
        self.pinned_actor(idx, pinned)?;
        self.dispatch_target_toggle_on(idx, &pinned.target, Some(pinned), id, reply)
    }

    #[cfg(test)]
    pub(super) fn dispatch_target_toggle(
        &mut self,
        idx: usize,
        target: &AgentRef,
        id: &'static str,
        reply: Option<flume::Sender<Result<HostResponse, CommandError>>>,
    ) -> Result<(), String> {
        self.dispatch_target_toggle_on(idx, target, None, id, reply)
    }

    pub(super) fn dispatch_target_toggle_on(
        &mut self,
        idx: usize,
        target: &AgentRef,
        pinned: Option<&PinnedCommandTarget>,
        id: &'static str,
        reply: Option<flume::Sender<Result<HostResponse, CommandError>>>,
    ) -> Result<(), String> {
        self.target_actor(idx, target)?;
        let change = match id {
            FAST_OPTION_ID => ConfigChange::ToggleFast,
            WORKFLOW_OPTION_ID => ConfigChange::ToggleWorkflow,
            _ => return Err(format!("{UNSUPPORTED_AGENT_OPTION_PREFIX}: {id}")),
        };
        let ticket = match pinned {
            Some(pinned) => reserve_pinned_config_change(
                pinned,
                &self.sessions[idx].coordinator,
                Some(Arc::clone(&self.orchestration)),
            ),
            None => reserve_config_change(
                target,
                &self.sessions[idx].coordinator,
                Some(Arc::clone(&self.orchestration)),
            ),
        }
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
            if let Some(reply) = reply {
                let _ = reply.send(
                    result
                        .clone()
                        .map(|()| HostResponse::Completed)
                        .map_err(|error| CommandError::Producer(Arc::from(error))),
                );
            }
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

    pub(super) fn dispatch_pinned_directory(
        &self,
        idx: usize,
        pinned: &PinnedCommandTarget,
        path: PathBuf,
    ) -> Result<(), String> {
        self.pinned_actor(idx, pinned)?;
        self.dispatch_target_directory_on(idx, &pinned.target, Some(pinned), path)
    }

    pub(super) fn dispatch_target_directory(
        &self,
        idx: usize,
        target: &AgentRef,
        path: PathBuf,
    ) -> Result<(), String> {
        self.dispatch_target_directory_on(idx, target, None, path)
    }

    pub(super) fn dispatch_target_directory_on(
        &self,
        idx: usize,
        target: &AgentRef,
        pinned: Option<&PinnedCommandTarget>,
        path: PathBuf,
    ) -> Result<(), String> {
        self.target_actor(idx, target)?;
        let ticket = match pinned {
            Some(pinned) => reserve_pinned_config_change(
                pinned,
                &self.sessions[idx].coordinator,
                Some(Arc::clone(&self.orchestration)),
            ),
            None => reserve_config_change(
                target,
                &self.sessions[idx].coordinator,
                Some(Arc::clone(&self.orchestration)),
            ),
        }
        .map_err(|error| error.to_string())?;
        let root = self.sessions[idx].handles.manager_and_root().1;
        let is_root = target.id() == root;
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

    pub(super) fn target_actor(
        &self,
        idx: usize,
        target: &AgentRef,
    ) -> Result<makima_agent::AgentActorHandle, String> {
        let (manager, root) = self.sessions[idx].handles.manager_and_root();
        let root = manager.lookup(root).map_err(|error| error.to_string())?;
        if !root.same_manager(target) {
            return Err(NOT_LIVE_ERR.to_owned());
        }
        target.validate_live().map_err(|error| error.to_string())?;
        target
            .manager()
            .actor(target.id())
            .map_err(|error| error.to_string())
    }

    pub(super) fn dispatch_model_selection(
        &mut self,
        idx: usize,
        target: Option<PinnedCommandTarget>,
        selection: makima_commands::ModelSelection,
        reply: Option<flume::Sender<Result<HostResponse, CommandError>>>,
    ) {
        let (_, root) = self.sessions[idx].handles.manager_and_root();
        let root_spec = target
            .as_ref()
            .filter(|target| target.target.id() == root)
            .and_then(|_| selection.spec.clone());
        let target_policy = target
            .as_ref()
            .map(|target| Arc::clone(&target.template.model_policy));
        let reservation = target
            .ok_or_else(|| CLOSED_TARGET_ERR.into())
            .and_then(|target| {
                self.pinned_actor(idx, &target)?;
                let ticket = reserve_pinned_config_change(
                    &target,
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
                Ok(ticket) => commit_model_selection(ticket, &selection, &policy, &prepare)
                    .await
                    .map(|_| ()),
                Err(error) => Err(error),
            }
            .map_err(|error| error.to_string());
            if result.is_ok()
                && let Some(spec) = root_spec
            {
                let _ = internal_tx.send(InternalEvent::SessionOp {
                    session,
                    runtime: Arc::clone(&runtime),
                    kind: SessionOpKind::ModelChanged {
                        spec: spec.to_string(),
                    },
                    result: Ok(()),
                });
            }
            if let Some(reply) = reply {
                let _ = reply.send(
                    result
                        .map(|()| HostResponse::Completed)
                        .map_err(|error| CommandError::Producer(Arc::from(error))),
                );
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
