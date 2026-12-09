use std::sync::Arc;

use color_eyre::Result;
use color_eyre::eyre::eyre;

use makima_agent::session::options::{FAST_OPTION_ID, WORKFLOW_OPTION_ID};
use makima_agent::session::set_title;
use makima_commands::{BuiltinOperation, CommandError, HostResponse};
use makima_lua::orchestration::PinnedCommandTarget;
use makima_lua::session_snapshot::{SessionSnapshot, session_usage};
use makima_lua::{SessionRequest, UiReply};
use makima_storage::id::MakimaId;
use serde_json::json;

use crate::AppSession;
use crate::app::App;
use crate::command_runtime::CommandEvent;
use crate::components::Action;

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

pub(super) fn command_target_index(
    targets: impl IntoIterator<Item = makima_commands::InvocationTargetId>,
    target: makima_commands::InvocationTargetId,
) -> Option<usize> {
    targets
        .into_iter()
        .position(|candidate| candidate == target)
}

impl EventLoop<'_> {
    /// The one save trigger. A checkpoint writes only on a real change, so
    /// every tool result reaches disk within a frame while an idle session
    /// writes nothing.
    pub(super) fn handle_command(&mut self, event: CommandEvent) {
        let target = match &event {
            CommandEvent::Host { target, .. } | CommandEvent::Outcome { target, .. } => *target,
        };
        let Some(index) = command_target_index(
            self.sessions
                .iter()
                .map(|runtime| runtime.app.command_target.id()),
            target,
        ) else {
            if let CommandEvent::Host { reply, .. } = event {
                let _ = reply.send(Err(CommandError::StaleTarget));
            }
            return;
        };
        if self.sessions[index].app.restore_in_progress {
            if let CommandEvent::Host { reply, .. } = event {
                let _ = reply.send(Err(CommandError::StaleTarget));
            }
            return;
        }
        match event {
            CommandEvent::Host {
                request,
                admission,
                reply,
                ..
            } => {
                if let Some(pinned) = &admission
                    && (pinned.validate().is_err() || pinned.target.validate_live().is_err())
                {
                    let _ = reply.send(Err(CommandError::StaleTarget));
                    return;
                }
                if let makima_commands::HostRequest::Builtin(operation) = &request {
                    if matches!(
                        operation,
                        BuiltinOperation::ToggleFast | BuiltinOperation::ToggleWorkflow
                    ) {
                        let id = if matches!(operation, BuiltinOperation::ToggleFast) {
                            FAST_OPTION_ID
                        } else {
                            WORKFLOW_OPTION_ID
                        };
                        let result = admission
                            .as_ref()
                            .ok_or(CommandError::StaleTarget)
                            .and_then(|pinned| {
                                self.dispatch_pinned_toggle(index, pinned, id, Some(reply.clone()))
                                    .map_err(|error| CommandError::Producer(Arc::from(error)))
                            });
                        if let Err(error) = result {
                            let _ = reply.send(Err(error));
                        }
                        return;
                    }
                    if matches!(operation, BuiltinOperation::ReloadContext) {
                        let result = admission
                            .as_ref()
                            .ok_or(CommandError::StaleTarget)
                            .and_then(|pinned| {
                                self.dispatch_context_reload(index, pinned, reply.clone())
                                    .map_err(|error| CommandError::Producer(Arc::from(error)))
                            });
                        if let Err(error) = result {
                            let _ = reply.send(Err(error));
                        }
                        return;
                    }
                    if let BuiltinOperation::Compact(instructions) = operation {
                        let result = admission
                            .as_ref()
                            .ok_or(CommandError::StaleTarget)
                            .and_then(|pinned| {
                                self.pinned_actor(index, pinned)
                                    .map_err(|error| CommandError::Producer(Arc::from(error)))
                            })
                            .and_then(|actor| {
                                let run_id = actor.reserve_presentation(actor.presentation_id());
                                actor
                                    .push_compact(run_id, instructions.clone())
                                    .map(drop)
                                    .map_err(|error| {
                                        CommandError::Producer(Arc::from(error.to_string()))
                                    })
                            });
                        let _ = reply.send(result.map(|()| HostResponse::Completed));
                        return;
                    }
                    let selection = match operation {
                        BuiltinOperation::SelectModel(selection) => Some(selection.clone()),
                        BuiltinOperation::SetModel { spec } => {
                            Some(makima_commands::ModelSelection {
                                spec: Some(Arc::clone(spec)),
                                ..Default::default()
                            })
                        }
                        _ => None,
                    };
                    if let Some(selection) = selection {
                        let Some(pinned) = admission else {
                            let _ = reply.send(Err(CommandError::StaleTarget));
                            return;
                        };
                        self.dispatch_model_selection(index, Some(*pinned), selection, Some(reply));
                        return;
                    }
                }
                if let makima_commands::HostRequest::Builtin(BuiltinOperation::ChangeDirectory {
                    path,
                }) = &request
                {
                    let result = admission
                        .as_ref()
                        .ok_or(CommandError::StaleTarget)
                        .and_then(|pinned| {
                            self.dispatch_pinned_directory(index, pinned, path.clone())
                                .map_err(|error| CommandError::Producer(Arc::from(error)))
                        });
                    let _ = reply.send(result.map(|()| HostResponse::Completed));
                    return;
                }
                if matches!(
                    request,
                    makima_commands::HostRequest::Context(
                        makima_commands::HostContextRequest::WorkingDirectory
                    )
                ) {
                    let result = admission
                        .as_ref()
                        .ok_or(CommandError::StaleTarget)
                        .and_then(|pinned| {
                            self.pinned_actor(index, pinned)
                                .map_err(|_| CommandError::StaleTarget)
                        })
                        .and_then(|actor| actor.effective_config().ok_or(CommandError::StaleTarget))
                        .map(|config| {
                            HostResponse::Context(
                                makima_commands::HostContextResponse::WorkingDirectory(
                                    config.context.cwd().to_path_buf(),
                                ),
                            )
                        });
                    let _ = reply.send(result);
                    return;
                }
                if matches!(
                    request,
                    makima_commands::HostRequest::Context(
                        makima_commands::HostContextRequest::FastModeSupported
                    )
                ) {
                    let result = admission
                        .as_ref()
                        .ok_or(CommandError::StaleTarget)
                        .and_then(|pinned| {
                            self.pinned_actor(index, pinned)
                                .map_err(|_| CommandError::StaleTarget)
                        })
                        .and_then(|actor| actor.effective_config().ok_or(CommandError::StaleTarget))
                        .map(|config| {
                            HostResponse::Context(
                                makima_commands::HostContextResponse::FastModeSupported(
                                    config.model.supports_fast() || config.model.fast_pending(),
                                ),
                            )
                        });
                    let _ = reply.send(result);
                    return;
                }
                if matches!(
                    request,
                    makima_commands::HostRequest::Context(
                        makima_commands::HostContextRequest::ModelSpecs
                    )
                ) {
                    let result = admission
                        .as_ref()
                        .ok_or(CommandError::StaleTarget)
                        .and_then(|pinned| self.target_model_specs(pinned));
                    let _ = reply.send(result);
                    return;
                }
                if matches!(
                    request,
                    makima_commands::HostRequest::Builtin(BuiltinOperation::OpenModelPicker)
                ) {
                    let result = admission
                        .ok_or(CommandError::StaleTarget)
                        .and_then(|pinned| {
                            self.pinned_actor(index, &pinned)
                                .map_err(|_| CommandError::StaleTarget)?;
                            self.sessions[index].app.open_pinned_model_picker(*pinned)
                        });
                    if result.is_ok() {
                        self.handle_action(index, Action::RefreshModels);
                        self.sync_model_discovery();
                    }
                    let _ = reply.send(result.map(|()| HostResponse::Completed));
                    return;
                }
                let result = self.sessions[index].app.execute_host_request(request);
                match result {
                    Ok((response, actions)) => {
                        self.dispatch(index, actions);
                        let _ = reply.send(Ok(response));
                    }
                    Err(error) => {
                        let _ = reply.send(Err(error));
                    }
                }
            }
            CommandEvent::Outcome {
                outcome, admission, ..
            } => match outcome {
                makima_commands::CommandOutcome::AgentTurn(turn) => {
                    let actions = self.sessions[index]
                        .app
                        .submit_command_turn(turn, admission.as_deref());
                    self.dispatch(index, actions);
                }
                makima_commands::CommandOutcome::IsolatedTurn(turn) => {
                    let actions = self.sessions[index]
                        .app
                        .submit_isolated_turn(turn, admission.as_deref());
                    self.dispatch(index, actions);
                }
                makima_commands::CommandOutcome::FrontendFeedback(feedback) => {
                    self.sessions[index].app.present_frontend_feedback(feedback);
                }
                makima_commands::CommandOutcome::Failed(error) => {
                    self.sessions[index].app.flash(error.to_string());
                }
                makima_commands::CommandOutcome::ManualCompaction(_)
                | makima_commands::CommandOutcome::Completed => {}
            },
        }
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
