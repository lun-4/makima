use std::sync::Arc;

use color_eyre::Result;

use makima_agent::session::options::{FAST_OPTION_ID, WORKFLOW_OPTION_ID};
use makima_agent::session::{OpenSessionError, set_title};
use makima_commands::{
    BuiltinOperation, CommandError, CommandOutcome, HostContextRequest, HostContextResponse,
    HostRequest, HostResponse,
};
use makima_domain::id::{MakimaId, MakimaIdParseError};
use makima_lua::orchestration::PinnedCommandTarget;
use makima_lua::session_snapshot::{SessionSnapshot, messages_json, session_usage};
use makima_lua::{SessionRequest, UiReply};
use makima_providers::ModelSelectionPatch;
use makima_storage::store::StoreError;
use makima_storage::{StateDir, StorageError};
use serde_json::json;

use crate::AppSession;
use crate::app::{App, Notice};
use crate::command_runtime::CommandEvent;
use crate::components::Action;

use super::config::{ConfigTarget, DefaultsSave};
use super::runtime::{disconnected_flash, session_store_disconnected};
use super::{
    EventLoop, InternalEvent, LOCK_LOST_REPLACEMENT_ERR, NOT_LIVE_ERR, NewTab, SessionStatus,
    delete_session,
};

pub(super) const SET_TITLE_ACTION: &str = "rename the session";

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
                        self.sessions[index]
                            .app
                            .notify(Notice::error(error.to_string()));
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
            HostRequest::Builtin(BuiltinOperation::SetModel { model }) => {
                self.select_model(index, admission, model.into(), reply)
            }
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
            HostRequest::Context(HostContextRequest::Models) => {
                Some(pinned.and_then(|pinned| self.target_models(pinned)))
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
        selection: ModelSelectionPatch,
        reply: &CommandReply,
    ) -> Option<Result<HostResponse, CommandError>> {
        let Some(pinned) = admission else {
            return Some(Err(CommandError::StaleTarget));
        };
        self.dispatch_model_selection(
            index,
            Some(*pinned),
            selection,
            Some(reply.clone()),
            DefaultsSave::Named,
        );
        None
    }

    pub(super) fn handle_session_request(
        &mut self,
        req: SessionRequest,
        reply_tx: flume::Sender<UiReply>,
    ) {
        if let Some(reply) = self.session_request(req, &reply_tx) {
            let _ = reply_tx.send(reply);
        }
    }

    /// The answer to {req}, or `None` when work dispatched off the loop
    /// answers {reply_tx} once it is done. Listing scans storage, so it runs
    /// in the background too.
    fn session_request(
        &mut self,
        req: SessionRequest,
        reply_tx: &flume::Sender<UiReply>,
    ) -> Option<UiReply> {
        match req {
            SessionRequest::List => {
                let cwd = self.ctx.workspace_cwd.clone();
                self.list_sessions(reply_tx, move |storage| AppSession::list(&cwd, storage));
                None
            }
            SessionRequest::ListAll => {
                self.list_sessions(reply_tx, AppSession::list_all);
                None
            }
            SessionRequest::Delete { id } => {
                let id = match parse_session_id(&id) {
                    Ok(id) => id,
                    Err(error) => return Some(Err(error)),
                };
                if self
                    .position(id)
                    .is_some_and(|i| i == self.focused && self.sessions.len() == 1)
                {
                    self.open_new_tab(NewTab::ReplacingDeleted {
                        id: id.to_string(),
                        reply: reply_tx.clone(),
                    });
                    return None;
                }
                let runtime = self.position(id).map(|i| self.remove_runtime(i));
                if let Some(store) = runtime.as_ref().and_then(|rt| rt.handles.offload.as_ref()) {
                    store.request_close();
                }
                let storage = self.ctx.storage.clone();
                let reply_tx = reply_tx.clone();
                self.retire_in_background(None, async move {
                    let _ = reply_tx.send(delete_session(runtime, storage, id).await);
                });
                None
            }
            SessionRequest::Live => {
                let list: Vec<_> = self
                    .sessions
                    .iter()
                    .enumerate()
                    .map(|(i, rt)| live_session_row(&rt.app, i == self.focused))
                    .collect();
                Some(Ok(json!(list)))
            }
            // A plugin holding the id of a tab that has since closed gets
            // `session not live` back, so it knows to stop.
            SessionRequest::Read { id } => Some(
                self.position(id)
                    .map(|idx| self.session_snapshot_json(idx))
                    .ok_or_else(|| NOT_LIVE_ERR.into()),
            ),
            SessionRequest::Messages { id, last } => Some(
                self.position(id)
                    .map(|idx| {
                        messages_json(&self.sessions[idx].handles.history.load().messages, last)
                    })
                    .ok_or_else(|| NOT_LIVE_ERR.into()),
            ),
            SessionRequest::New { prompt, focus } => {
                self.open_new_tab(NewTab::Requested {
                    prompt,
                    focus,
                    reply: reply_tx.clone(),
                });
                None
            }
            SessionRequest::Focus { id } => match parse_session_id(&id) {
                Ok(id) => {
                    self.request_focus(id, reply_tx.clone());
                    None
                }
                Err(error) => Some(Err(error)),
            },
            SessionRequest::SetTitle { id, title } => {
                let id = match parse_session_id(&id) {
                    Ok(id) => id,
                    Err(error) => return Some(Err(error)),
                };
                let Some(i) = self.position(id) else {
                    self.set_stored_title(id, title, reply_tx);
                    return None;
                };
                let runtime = &mut self.sessions[i];
                if runtime.lock_lost {
                    return Some(Err(LOCK_LOST_REPLACEMENT_ERR.into()));
                }
                runtime.app.set_title(title);
                Some(Ok(json!(true)))
            }
        }
    }

    /// Retitles a session no tab holds, on the blocking pool since it claims
    /// the session and writes to the store.
    fn set_stored_title(&self, id: MakimaId, title: String, reply_tx: &flume::Sender<UiReply>) {
        let storage = self.ctx.storage.clone();
        let reply_tx = reply_tx.clone();
        let internal_tx = self.internal_tx.clone();
        smol::unblock(move || {
            let reply = match smol::block_on(set_title(&storage, id, title)) {
                Ok(()) => Ok(json!(true)),
                Err(error) if open_store_disconnected(&error) => {
                    let message = disconnected_flash(SET_TITLE_ACTION);
                    let _ = internal_tx.send(InternalEvent::StorageFlash(message.clone()));
                    Err(message)
                }
                Err(error) => Err(error.to_string()),
            };
            let _ = reply_tx.send(reply);
        })
        .detach();
    }

    fn list_sessions<T: serde::Serialize, E: ToString>(
        &self,
        reply_tx: &flume::Sender<UiReply>,
        list: impl FnOnce(&StateDir) -> Result<T, E> + Send + 'static,
    ) {
        let storage = self.ctx.storage.clone();
        let reply_tx = reply_tx.clone();
        smol::unblock(move || {
            let reply = list(&storage)
                .map_err(|e| e.to_string())
                .and_then(|list| serde_json::to_value(list).map_err(|e| e.to_string()));
            let _ = reply_tx.send(reply);
        })
        .detach();
    }

    pub(super) fn position(&self, id: MakimaId) -> Option<usize> {
        self.sessions.iter().position(|rt| rt.id() == id)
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
    pub(super) fn target_models(
        &self,
        target: &PinnedCommandTarget,
    ) -> Result<HostResponse, CommandError> {
        target.validate().map_err(|_| CommandError::StaleTarget)?;
        let models = self
            .ctx
            .catalog
            .models()
            .load_full()
            .ok_or(CommandError::StaleTarget)?;
        Ok(HostResponse::Context(
            makima_commands::HostContextResponse::Models {
                listed: models
                    .iter()
                    .filter(|model| target.template.model_policy.allows(model))
                    .cloned()
                    .collect(),
                unlisted: self
                    .ctx
                    .providers
                    .unlisted_ids(&target.template.model_policy)
                    .into(),
            },
        ))
    }
}

fn parse_session_id(id: &str) -> Result<MakimaId, String> {
    id.parse().map_err(|e: MakimaIdParseError| e.to_string())
}

fn open_store_disconnected(error: &OpenSessionError) -> bool {
    match error {
        OpenSessionError::Store(StoreError::Disconnected)
        | OpenSessionError::Storage(StorageError::Store(StoreError::Disconnected)) => true,
        OpenSessionError::Load(error) => session_store_disconnected(error),
        _ => false,
    }
}
