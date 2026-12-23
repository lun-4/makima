use makima_commands::CommandError;
use makima_domain::id::{MakimaId, MakimaIdParseError};
use makima_lua::session_snapshot::{SessionSnapshot, messages_json, session_usage};
use makima_lua::{CommandEvent, Handover, SessionRequest, UiReply};
use makima_providers::ImageSource;
use serde_json::json;

use crate::app::App;
use crate::components::Status;

use super::{EventLoop, InternalEvent, LOCK_LOST_ERR, NOT_LIVE_ERR, NewTab, SessionStatus};

const DAEMONS_SESSION: &str = "the ukai daemon runs this session, so it is not deleted";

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

impl EventLoop<'_> {
    /// Runs {text} on the selected agent. Plugins read the views of the update
    /// that ran the command, so those go to the worker first.
    pub(super) fn run_command(&mut self, idx: usize, text: String, images: Vec<ImageSource>) {
        self.sessions[idx].view_dirty = true;
        self.publish_views();
        let target = self.sessions[idx].app.selected_activation();
        let app = &self.sessions[idx].app;
        let shown = (app.status != Status::Streaming).then_some(app.run_id);
        let events = &self.sessions[idx].handles.events;
        events.run_command(target, text, images, shown);
    }

    pub(super) fn handle_command(&mut self, idx: usize, event: CommandEvent) {
        let runtime = &mut self.sessions[idx];
        match event {
            CommandEvent::Ran(outcome) => runtime.app.show_command_outcome(outcome),
            CommandEvent::News(news) => {
                runtime.app.hear_command_news(news);
                runtime.follow_config();
            }
            CommandEvent::Frontend(request, asked) => {
                let events = runtime.handles.events.clone();
                let answer = if runtime.app.restore_in_progress {
                    Err(CommandError::StaleTarget)
                } else {
                    runtime.app.execute_frontend_request(asked)
                };
                let answer = answer.map(|(answer, actions)| {
                    self.dispatch(idx, actions);
                    answer
                });
                events.answer_frontend(request, answer);
            }
        }
    }

    /// Answers {req} of a plugin in the worker of the tab at {idx}.
    pub(super) fn handle_session_request(
        &mut self,
        idx: usize,
        req: SessionRequest,
        reply_tx: flume::Sender<UiReply>,
    ) {
        let Some(req) = self.ask_daemon(req, &reply_tx) else {
            return;
        };
        if let Some(reply) = self.session_request(idx, req, &reply_tx) {
            let _ = reply_tx.send(reply);
        }
    }

    /// The answer to {req}, or `None` when work dispatched off the loop
    /// answers {reply_tx} once it is done. Listing scans storage, so it runs
    /// in the background too.
    fn session_request(
        &mut self,
        idx: usize,
        req: SessionRequest,
        reply_tx: &flume::Sender<UiReply>,
    ) -> Option<UiReply> {
        match req {
            SessionRequest::List => {
                self.list_sessions(idx, false, reply_tx.clone());
                None
            }
            SessionRequest::ListAll => {
                self.list_sessions(idx, true, reply_tx.clone());
                None
            }
            SessionRequest::Delete { id } => {
                let id = match parse_session_id(&id) {
                    Ok(id) => id,
                    Err(error) => return Some(Err(error)),
                };
                let open = self.position(id).map(|open| &self.sessions[open]);
                if open.is_some_and(|open| open.app.handover == Handover::Done && !open.worker_lost)
                {
                    return Some(Err(DAEMONS_SESSION.into()));
                }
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
                let open = self.position(id);
                // The worker that has it open holds its lease.
                let by = open.filter(|open| !self.sessions[*open].worker_lost);
                let by = &self.sessions[by.unwrap_or(idx)];
                let (port, worker) = (by.app.lua_event_handle.clone(), by.ctx.worker.clone());
                if let Some(open) = open {
                    drop(self.remove_runtime(open));
                }
                let deleted = port.delete_session(id);
                let reply_tx = reply_tx.clone();
                smol::spawn(async move {
                    let deleted = deleted.await.map(|()| json!(true));
                    let _ = reply_tx.send(deleted.map_err(|refusal| refusal.message));
                    drop(worker);
                })
                .detach();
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
                        let projection = self.sessions[idx].app.session_projection();
                        let messages = projection
                            .root_history()
                            .map_or(&[][..], |history| history.messages.as_slice());
                        messages_json(messages, last)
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
                    self.set_stored_title(idx, id, title, reply_tx);
                    return None;
                };
                let runtime = &mut self.sessions[i];
                if runtime.lock_lost {
                    return Some(Err(LOCK_LOST_ERR.into()));
                }
                runtime.app.set_title(title);
                Some(Ok(json!(true)))
            }
            SessionRequest::Notify(notify) => Some(
                self.position(notify.id)
                    .map(|i| {
                        let port = &self.sessions[i].app.lua_event_handle;
                        port.notify_session(notify);
                        json!(true)
                    })
                    .ok_or_else(|| NOT_LIVE_ERR.into()),
            ),
        }
    }

    /// Has the worker of the tab at {idx} retitle a session no tab holds.
    fn set_stored_title(
        &self,
        idx: usize,
        id: MakimaId,
        title: String,
        reply_tx: &flume::Sender<UiReply>,
    ) {
        let port = &self.sessions[idx].app.lua_event_handle;
        let titled = port.retitle_session(id, title);
        let reply_tx = reply_tx.clone();
        let internal_tx = self.internal_tx.clone();
        smol::spawn(async move {
            let reply = titled.await.map(|()| json!(true)).map_err(|refusal| {
                if refusal.disconnected {
                    let message = refusal.message.clone();
                    let _ = internal_tx.send(InternalEvent::StorageFlash(message));
                }
                refusal.message
            });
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
}

fn parse_session_id(id: &str) -> Result<MakimaId, String> {
    id.parse().map_err(|e: MakimaIdParseError| e.to_string())
}
