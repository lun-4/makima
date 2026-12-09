use std::sync::Arc;

use color_eyre::Result;
use color_eyre::eyre::eyre;

use makima_agent::session::options::{FAST_OPTION_ID, WORKFLOW_OPTION_ID};
use makima_agent::session::set_title;
use makima_commands::{
    BuiltinOperation, CommandError, CommandOutcome, HostContextRequest, HostContextResponse,
    HostRequest, HostResponse,
};
use makima_lua::orchestration::PinnedCommandTarget;
use makima_lua::session_snapshot::{SessionSnapshot, session_usage};
use makima_lua::{SessionRequest, UiReply};
use makima_storage::id::MakimaId;
use serde_json::json;

use crate::AppSession;
use crate::app::App;
use crate::command_runtime::CommandEvent;
use crate::components::Action;

use super::config::ConfigTarget;
use super::{
    AGENT_SHUTDOWN_TIMEOUT, EventLoop, LOCK_LOST_MSG, LOCK_LOST_REPLACEMENT_ERR, LockSettlement,
    NOT_LIVE_ERR, NewTab, RenewingDeletionLease, SessionStatus, bounded_session_op, claim_lock,
    parse_session_id, settle_lock_state,
};
#[cfg(test)]
use crate::app::SubmitOutcome;

pub(super) fn live_session_row(app: &App, focused: bool) -> serde_json::Value {
    let projection = app.session_projection();
    json!({
        "id": projection.id,
        "title": projection.title(),
        "status": SessionStatus::of(app).as_str(),
        "updated_at": projection.updated_at,
        "message_count": projection.root_history().map_or(0, |history| history.messages.len()),
        "focused": focused,
    })
}

pub(super) type CommandReply = flume::Sender<Result<HostResponse, CommandError>>;

/// What a command reply carries once a dispatched operation settles.
pub(super) fn completed(result: Result<(), String>) -> Result<HostResponse, CommandError> {
    result
        .map(|()| HostResponse::Completed)
        .map_err(|error| CommandError::Producer(Arc::from(error)))
}

/// A dispatched operation answers later; only a failure to dispatch answers now.
fn deferred(dispatched: Result<(), CommandError>) -> Option<Result<HostResponse, CommandError>> {
    dispatched.err().map(Err)
}

pub(super) fn command_target_index(
    targets: impl IntoIterator<Item = makima_commands::InvocationTargetId>,
    target: makima_commands::InvocationTargetId,
) -> Option<usize> {
    targets
        .into_iter()
        .position(|candidate| candidate == target)
}

impl EventLoop<'_> {
    pub(super) fn handle_command(&mut self, event: CommandEvent) {
        let target = match &event {
            CommandEvent::Host { target, .. } | CommandEvent::Outcome { target, .. } => *target,
        };
        let index = command_target_index(
            self.sessions
                .iter()
                .map(|runtime| runtime.app.command_target.id()),
            target,
        )
        .filter(|&index| !self.sessions[index].app.restore_in_progress);
        match event {
            CommandEvent::Host {
                request,
                admission,
                reply,
                ..
            } => {
                let response = match index {
                    Some(index) => self.host_request(index, request, admission, &reply),
                    None => Some(Err(CommandError::StaleTarget)),
                };
                if let Some(response) = response {
                    let _ = reply.send(response);
                }
            }
            CommandEvent::Outcome {
                outcome, admission, ..
            } => {
                let Some(index) = index else {
                    return;
                };
                match outcome {
                    CommandOutcome::AgentTurn(turn) => {
                        let actions = self.sessions[index]
                            .app
                            .submit_command_turn(turn, admission.as_deref());
                        self.dispatch(index, actions);
                    }
                    CommandOutcome::IsolatedTurn(turn) => {
                        let actions = self.sessions[index]
                            .app
                            .submit_isolated_turn(turn, admission.as_deref());
                        self.dispatch(index, actions);
                    }
                    CommandOutcome::FrontendFeedback(feedback) => {
                        self.sessions[index].app.present_frontend_feedback(feedback);
                    }
                    CommandOutcome::Failed(error) => {
                        self.sessions[index].app.flash(error.to_string());
                    }
                    CommandOutcome::ManualCompaction(_) | CommandOutcome::Completed => {}
                }
            }
        }
    }

    /// The answer to {request}, or `None` when an operation dispatched off the
    /// loop answers {reply} once it settles.
    fn host_request(
        &mut self,
        index: usize,
        request: HostRequest,
        admission: Option<Box<PinnedCommandTarget>>,
        reply: &CommandReply,
    ) -> Option<Result<HostResponse, CommandError>> {
        if let Some(pinned) = &admission
            && (pinned.validate().is_err() || pinned.target.validate_live().is_err())
        {
            return Some(Err(CommandError::StaleTarget));
        }
        let pinned = admission.as_deref().ok_or(CommandError::StaleTarget);
        let producer = |error: String| CommandError::Producer(Arc::from(error));
        let stale = |_| CommandError::StaleTarget;
        let pinned_config = |pinned| {
            self.target_actor(index, ConfigTarget::Pinned(pinned))
                .map_err(stale)?
                .effective_config()
                .ok_or(CommandError::StaleTarget)
        };
        match request {
            HostRequest::Builtin(BuiltinOperation::ToggleFast) => {
                deferred(pinned.and_then(|pinned| {
                    self.dispatch_toggle(index, pinned, FAST_OPTION_ID, reply.clone())
                        .map_err(producer)
                }))
            }
            HostRequest::Builtin(BuiltinOperation::ToggleWorkflow) => {
                deferred(pinned.and_then(|pinned| {
                    self.dispatch_toggle(index, pinned, WORKFLOW_OPTION_ID, reply.clone())
                        .map_err(producer)
                }))
            }
            HostRequest::Builtin(BuiltinOperation::ReloadContext) => {
                deferred(pinned.and_then(|pinned| {
                    self.dispatch_context_reload(index, pinned, reply.clone())
                        .map_err(producer)
                }))
            }
            HostRequest::Builtin(BuiltinOperation::Compact(instructions)) => Some(
                pinned
                    .and_then(|pinned| {
                        self.target_actor(index, ConfigTarget::Pinned(pinned))
                            .map_err(producer)
                    })
                    .and_then(|actor| {
                        let run_id = actor.reserve_presentation(actor.presentation_id());
                        actor
                            .push_compact(run_id, instructions)
                            .map(drop)
                            .map_err(|error| producer(error.to_string()))
                    })
                    .map(|()| HostResponse::Completed),
            ),
            HostRequest::Builtin(BuiltinOperation::SelectModel(selection)) => {
                self.select_model(index, admission, selection, reply)
            }
            HostRequest::Builtin(BuiltinOperation::SetModel { spec }) => self.select_model(
                index,
                admission,
                makima_commands::ModelSelection {
                    spec: Some(spec),
                    ..Default::default()
                },
                reply,
            ),
            HostRequest::Builtin(BuiltinOperation::ChangeDirectory { path }) => Some(
                pinned
                    .and_then(|pinned| {
                        self.dispatch_directory(index, pinned, path)
                            .map_err(producer)
                    })
                    .map(|()| HostResponse::Completed),
            ),
            HostRequest::Context(HostContextRequest::WorkingDirectory) => {
                Some(pinned.and_then(pinned_config).map(|config| {
                    HostResponse::Context(HostContextResponse::WorkingDirectory(
                        config.context.cwd().to_path_buf(),
                    ))
                }))
            }
            HostRequest::Context(HostContextRequest::FastModeSupported) => {
                Some(pinned.and_then(pinned_config).map(|config| {
                    HostResponse::Context(HostContextResponse::FastModeSupported(
                        config.model.supports_fast() || config.model.fast_pending(),
                    ))
                }))
            }
            HostRequest::Context(HostContextRequest::ModelSpecs) => {
                Some(pinned.and_then(|pinned| self.target_model_specs(pinned)))
            }
            HostRequest::Builtin(BuiltinOperation::OpenModelPicker) => {
                let result = admission
                    .ok_or(CommandError::StaleTarget)
                    .and_then(|pinned| {
                        self.target_actor(index, ConfigTarget::Pinned(&pinned))
                            .map_err(stale)?;
                        self.sessions[index].app.open_pinned_model_picker(*pinned)
                    });
                if result.is_ok() {
                    self.handle_action(index, Action::RefreshModels);
                    self.sync_model_discovery();
                }
                Some(result.map(|()| HostResponse::Completed))
            }
            request => Some(self.sessions[index].app.execute_host_request(request).map(
                |(response, actions)| {
                    self.dispatch(index, actions);
                    response
                },
            )),
        }
    }

    fn select_model(
        &mut self,
        index: usize,
        admission: Option<Box<PinnedCommandTarget>>,
        selection: makima_commands::ModelSelection,
        reply: &CommandReply,
    ) -> Option<Result<HostResponse, CommandError>> {
        let Some(pinned) = admission else {
            return Some(Err(CommandError::StaleTarget));
        };
        self.dispatch_model_selection(index, Some(*pinned), selection, Some(reply.clone()));
        None
    }

    /// `List` and `ListAll` reply from a background task (the scan can be
    /// slow); every other request is answered synchronously by the event
    /// loop, which owns the live runtimes.
    pub(super) fn handle_session_request(
        &mut self,
        req: SessionRequest,
        reply_tx: flume::Sender<UiReply>,
    ) {
        match req {
            SessionRequest::List => {
                let storage = self.ctx.storage.clone();
                let cwd = self.ctx.workspace_cwd.clone();
                smol::unblock(move || {
                    let reply = AppSession::list(&cwd, &storage)
                        .map_err(|e| e.to_string())
                        .and_then(|list| serde_json::to_value(list).map_err(|e| e.to_string()));
                    let _ = reply_tx.send(reply);
                })
                .detach();
            }
            SessionRequest::ListAll => {
                let storage = self.ctx.storage.clone();
                smol::unblock(move || {
                    let reply = AppSession::list_all(&storage)
                        .map_err(|e| e.to_string())
                        .and_then(|list| serde_json::to_value(list).map_err(|e| e.to_string()));
                    let _ = reply_tx.send(reply);
                })
                .detach();
            }
            SessionRequest::Delete { id } => {
                let id = match parse_session_id(&id) {
                    Ok(id) => id,
                    Err(e) => {
                        let _ = reply_tx.send(Err(e));
                        return;
                    }
                };
                if self
                    .position(id)
                    .is_some_and(|i| i == self.focused && self.sessions.len() == 1)
                {
                    return self.open_new_tab(NewTab::ReplacingDeleted {
                        id: id.to_string(),
                        reply: reply_tx,
                    });
                }
                let mut runtime = if let Some(i) = self.position(id) {
                    let session_lock = self.sessions[i].session_lock.take();
                    let mut runtime = self.remove_runtime(i);
                    runtime.session_lock = session_lock;
                    Some(runtime)
                } else {
                    None
                };
                let store = runtime
                    .as_ref()
                    .and_then(|rt| rt.handles.offload.as_ref())
                    .cloned();
                if let Some(store) = &store {
                    store.request_close();
                }
                let sessions_dir = self.ctx.sessions_dir.clone();
                smol::spawn(async move {
                    let session_lock = runtime.as_mut().and_then(|rt| rt.session_lock.take());
                    let lock_dir = sessions_dir.clone();
                    let lease = smol::unblock(move || {
                        match settle_lock_state(session_lock, AGENT_SHUTDOWN_TIMEOUT) {
                            LockSettlement::Held(lease) => Ok(lease),
                            LockSettlement::None => claim_lock(&lock_dir, &id),
                            LockSettlement::Lost | LockSettlement::TimedOut => {
                                Err(eyre!(LOCK_LOST_MSG))
                            }
                        }
                    })
                    .await;
                    let lease = match lease {
                        Ok(lease) => RenewingDeletionLease::new(lease),
                        Err(error) => {
                            if let Some(rt) = runtime {
                                let (manager, root) = rt.handles.manager_and_root();
                                if let Ok(actor) = manager.actor(root) {
                                    actor.cancel_existing();
                                }
                                let _ = bounded_session_op(
                                    async {
                                        manager.wait_settled().await;
                                        Ok(())
                                    },
                                    AGENT_SHUTDOWN_TIMEOUT,
                                )
                                .await;
                                let shutdown = rt.handles.shutdown();
                                let _ = rt.coordinator.close().await;
                                shutdown.await;
                            }
                            let _ = reply_tx.send(Err(error.to_string()));
                            return;
                        }
                    };
                    if let Some(rt) = runtime {
                        let shutdown = rt.handles.shutdown();
                        let _ = rt.coordinator.close().await;
                        shutdown.await;
                    }
                    let (lease, guard) = smol::unblock(move || {
                        let guard = lease.publication_guard();
                        (lease, guard)
                    })
                    .await;
                    smol::unblock(move || {
                        if let Some(store) = &store {
                            store.close_and_drain();
                        }
                    })
                    .await;
                    let reply = smol::unblock(move || {
                        makima_agent::session::writer::forget(&sessions_dir, id)
                            .map_err(|error| error.to_string())?;
                        guard
                            .publish(|| makima_agent::session::writer::delete(&sessions_dir, id))
                            .map_err(|error| error.to_string())?
                            .ok_or_else(|| LOCK_LOST_REPLACEMENT_ERR.to_owned())?
                            .map(|_| json!(true))
                            .map_err(|error| error.to_string())
                    })
                    .await;
                    smol::unblock(move || drop(lease)).await;
                    let _ = reply_tx.send(reply);
                })
                .detach();
            }
            SessionRequest::Live => {
                let list: Vec<_> = self
                    .sessions
                    .iter()
                    .enumerate()
                    .map(|(i, rt)| live_session_row(&rt.app, i == self.focused))
                    .collect();
                let _ = reply_tx.send(Ok(json!(list)));
            }
            SessionRequest::Read { id } => {
                let reply = match self.resolve_session_index(id) {
                    Ok(idx) => Ok(self.session_snapshot_json(idx)),
                    Err(e) => Err(e),
                };
                let _ = reply_tx.send(reply);
            }
            SessionRequest::New { prompt, focus } => {
                self.open_new_tab(NewTab::Requested {
                    prompt,
                    focus,
                    reply: reply_tx,
                });
            }
            SessionRequest::Focus { id } => match parse_session_id(&id) {
                Ok(id) => self.focus_session(id, reply_tx),
                Err(error) => {
                    let _ = reply_tx.send(Err(error));
                }
            },
            SessionRequest::SetTitle { id, title } => {
                let reply = (|| {
                    let id = parse_session_id(&id)?;
                    if let Some(i) = self.position(id) {
                        let runtime = &mut self.sessions[i];
                        if runtime.lock_lost {
                            return Err(LOCK_LOST_REPLACEMENT_ERR.into());
                        }
                        runtime.app.set_title(title);
                    } else {
                        smol::block_on(set_title(&self.ctx.sessions_dir, id, title))
                            .map_err(|error| error.to_string())?;
                    }
                    Ok(json!(true))
                })();
                let _ = reply_tx.send(reply);
            }
        }
    }

    #[cfg(test)]
    pub(super) fn submit_text(&mut self, idx: usize, text: String) -> UiReply {
        self.sync_orchestration();
        match self.sessions[idx].submit_text(text)? {
            SubmitOutcome::Started(actions) => {
                self.dispatch(idx, actions);
                Ok(json!("started"))
            }
            SubmitOutcome::Queued => Ok(json!("queued")),
            SubmitOutcome::Rejected(error) => Err(error),
        }
    }

    pub(super) fn position(&self, id: MakimaId) -> Option<usize> {
        self.sessions.iter().position(|rt| rt.id() == id)
    }

    /// A plugin holding the id of a tab that has since closed gets `session
    /// not live` back, so it knows to stop.
    pub(super) fn resolve_session_index(&self, id: MakimaId) -> Result<usize, String> {
        self.position(id).ok_or_else(|| NOT_LIVE_ERR.into())
    }

    /// The totals live on the session, so a plugin that reloads mid run keeps
    /// the accounting it would lose by summing `TurnEnd` payloads itself.
    pub(super) fn session_snapshot_json(&self, idx: usize) -> serde_json::Value {
        let runtime = &self.sessions[idx];
        let app = &runtime.app;
        let projection = app.session_projection();
        let usage = projection.usage();
        let snapshot = SessionSnapshot {
            id: runtime.id().to_string(),
            title: Some(projection.title().to_owned()),
            status: SessionStatus::of(app).as_str(),
            updated_at: projection.updated_at,
            usage: session_usage(&usage.tokens, usage.cost, &usage.by_model),
        };
        serde_json::to_value(snapshot).unwrap_or_default()
    }

    /// The model catalog filtered by {target}'s model policy, so `/model`
    /// fragments resolve only to models the pinned agent may use.
    pub(super) fn target_model_specs(
        &self,
        target: &PinnedCommandTarget,
    ) -> Result<HostResponse, CommandError> {
        target.validate().map_err(|_| CommandError::StaleTarget)?;
        let specs = self
            .ctx
            .catalog
            .specs()
            .load_full()
            .ok_or(CommandError::StaleTarget)?;
        Ok(HostResponse::Context(
            makima_commands::HostContextResponse::Values(
                specs
                    .iter()
                    .filter(|spec| target.template.model_policy.allows(spec))
                    .map(|spec| Arc::from(spec.as_str()))
                    .collect(),
            ),
        ))
    }
}
