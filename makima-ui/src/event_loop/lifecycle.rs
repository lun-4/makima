use std::sync::Arc;

use makima_config::UiConfig;
use makima_domain::id::MakimaId;
use makima_lua::session_host::Refusal;
use makima_lua::{
    CloseReason, Closed, OpenParams, OpenReason, OpenSession, SessionRequest, SessionRow, UiReply,
};
use makima_providers::ModelId;
use serde_json::json;
use tracing::warn;

use crate::app::{LOCK_LOST_ERR, Notice, Phase};
use crate::components::SessionReplacementKind;
use crate::components::input::Submission;
use crate::ukai::DaemonThread;

use super::runtime::install_runtime;
use super::spawn::TabCtx;
use super::ui_actions::name_window;
use super::{EventLoop, InternalEvent, Place, RuntimeTarget, SessionRuntime, assign_session_focus};

pub(super) const RUNTIME_GONE_ERR: &str = "session closed while its model was preparing";

pub(super) enum Opening {
    NewTab(NewTab),
    /// {session} is known unless it is a new one.
    Placed {
        session: Option<MakimaId>,
        target: RuntimeTarget,
    },
}

enum OpenIn {
    /// That of the tab whose place the session takes.
    Tab(Box<TabCtx>),
    /// One of its own, for a tab of its own. It starts a blank session on this
    /// model when the user saved none.
    NewWorker(ModelId),
}

/// Why a blank tab is being opened.
pub(super) enum NewTab {
    /// A `makima.session.new` call, answered once the tab is open.
    Requested {
        prompt: Option<String>,
        focus: bool,
        reply: flume::Sender<UiReply>,
    },
    /// The replacement for the last tab, whose deletion carries on after it.
    ReplacingDeleted {
        id: String,
        reply: flume::Sender<UiReply>,
    },
}

impl NewTab {
    fn reply(&self) -> &flume::Sender<UiReply> {
        match self {
            Self::Requested { reply, .. } | Self::ReplacingDeleted { reply, .. } => reply,
        }
    }
}

impl SessionReplacementKind {
    /// What the worker opens for it in place of {current}.
    fn open(&self, runtime: &SessionRuntime) -> OpenParams {
        let current = runtime.id();
        let (session, reason) = match self {
            Self::Reset => (
                OpenSession::New {
                    model: None,
                    id: None,
                },
                OpenReason::Reset,
            ),
            Self::Linked { id, .. } => (OpenSession::Linked { id: *id }, OpenReason::Tab),
            Self::Planning { id } => (OpenSession::Stored { id: *id }, OpenReason::Planning),
            // A blank session was never stored.
            Self::Restarted if !runtime.app.has_content() => (
                OpenSession::New {
                    model: None,
                    id: None,
                },
                OpenReason::Startup,
            ),
            Self::Restarted => (OpenSession::Stored { id: current }, OpenReason::Restart),
        };
        OpenParams {
            session,
            reason,
            in_place_of: (*self != Self::Restarted).then_some(current),
            beside: None,
            previous: None,
        }
    }

    /// What becomes of the session that is replaced.
    fn closes_as(&self) -> CloseReason {
        match self {
            Self::Reset => CloseReason::Reset,
            Self::Linked { .. } => CloseReason::Replaced,
            Self::Planning { .. } => CloseReason::Parked,
            Self::Restarted => CloseReason::Unused,
        }
    }
}

/// Opens a tab on a session that the daemon runs, drawn like the other tabs.
async fn show_thread(
    thread: DaemonThread,
    id: MakimaId,
    ui_config: UiConfig,
) -> Result<Box<SessionRuntime>, Refusal> {
    let mut worker = thread.worker;
    worker.setup.ui_config = ui_config;
    let (ctx, _) = TabCtx::new(worker);
    ctx.open(OpenParams {
        session: OpenSession::Stored { id },
        reason: OpenReason::Tab,
        in_place_of: None,
        beside: None,
        previous: None,
    })
    .await
}

impl EventLoop<'_> {
    /// The single place that removes a runtime: keeps `focused` on the same
    /// session when an earlier one goes, and moves it to the next session, or
    /// the previous one, when the focused session goes. A caller deleting the
    /// last runtime pushes its replacement first, so `sessions` stays
    /// non-empty. The session itself is the worker's to close.
    pub(super) fn remove_runtime(&mut self, idx: usize) -> SessionRuntime {
        let rt = self.sessions.remove(idx);
        if idx < self.focused {
            self.focused -= 1;
        } else if idx == self.focused {
            self.focused = idx.min(self.sessions.len().saturating_sub(1));
        }
        rt
    }

    /// Lets go of {runtime}'s session, which goes on to be saved and released
    /// off the loop.
    pub(super) fn close(&mut self, mut runtime: SessionRuntime, reason: CloseReason) {
        for told in runtime.app.leave_input(true) {
            self.focused_app().notify(Notice::warn(told));
        }
        if runtime.ctx.worker.state().is_lost {
            return;
        }
        // The worker ends once it has answered.
        let (id, worker) = (runtime.id(), runtime.ctx.worker.clone());
        let closed = runtime.app.lua_event_handle.close_session(id, reason);
        smol::spawn(async move {
            match closed.await {
                Ok(Closed { kept: true }) => worker.release(),
                Ok(Closed { kept: false }) => {}
                Err(error) => {
                    warn!(%id, ?reason, error = error.message, "a session did not close cleanly");
                }
            }
            drop(worker);
        })
        .detach();
    }

    fn discard_rejected_runtime(
        &self,
        runtime: SessionRuntime,
        error: String,
        reply: flume::Sender<UiReply>,
    ) {
        let port = &runtime.app.lua_event_handle;
        let closed = port.close_session(runtime.id(), CloseReason::Unused);
        let worker = runtime.ctx.worker.clone();
        smol::spawn(async move {
            let error = match closed.await {
                Ok(_) => error,
                Err(cleanup) => format!("{error}; new-session cleanup failed: {}", cleanup.message),
            };
            let _ = reply.send(Err(error));
            drop(worker);
        })
        .detach();
    }

    /// Opens a blank tab on the saved default model, or else the focused tab's.
    pub(super) fn open_new_tab(&mut self, tab: NewTab) {
        let params = OpenParams {
            session: OpenSession::New {
                model: None,
                id: None,
            },
            reason: OpenReason::Tab,
            in_place_of: None,
            beside: Some(self.sessions[self.focused].id()),
            previous: None,
        };
        let worker = OpenIn::NewWorker(self.focused_model());
        self.open_off_loop(worker, params, Opening::NewTab(tab));
    }

    fn finish_new_tab(&mut self, mut runtime: SessionRuntime, tab: NewTab) {
        let (prompt, focus, reply) = match tab {
            NewTab::Requested {
                prompt,
                focus,
                reply,
            } => (prompt, focus, reply),
            NewTab::ReplacingDeleted { id, reply } => {
                if self.sessions.len() > 1 {
                    self.close(runtime, CloseReason::Unused);
                } else {
                    self.push_runtime(runtime);
                }
                let request = SessionRequest::Delete { id };
                return self.handle_session_request(self.focused, request, reply);
            }
        };
        if let Some(prompt) = prompt
            && let Err(error) = runtime.submit_text(prompt)
        {
            self.discard_rejected_runtime(runtime, error, reply);
            return;
        }
        let idx = self.push_runtime(runtime);
        let id = self.sessions[idx].id();
        if focus {
            self.set_focused(idx);
        }
        let _ = reply.send(Ok(json!(id)));
    }

    pub(super) fn push_runtime(&mut self, mut rt: SessionRuntime) -> usize {
        rt.activate_deferred();
        self.sessions.push(rt);
        self.sessions.len() - 1
    }

    /// Opens a session and hands its runtime to [`Self::complete_open`]; the
    /// loop keeps rendering meanwhile. A stored session that the daemon has is
    /// shown there, and {worker} opens any other one.
    fn open_off_loop(&self, worker: OpenIn, params: OpenParams, opening: Opening) {
        let internal_tx = self.internal_tx.clone();
        let start = Arc::clone(&self.start_worker);
        let stored = match params.session {
            OpenSession::Stored { id } => self.daemon.clone().zip(Some(id)),
            OpenSession::New { .. } | OpenSession::Linked { .. } => None,
        };
        let ui_config = self.sessions[self.focused].ctx.ui_config.clone();
        let opened = async move {
            if let Some((daemon, id)) = stored
                && let Some(thread) = smol::unblock(move || daemon.attach(id)).await?
            {
                return show_thread(thread, id, ui_config).await;
            }
            match worker {
                OpenIn::Tab(ctx) => ctx.open(params).await,
                OpenIn::NewWorker(model) => {
                    let (ctx, greeting) = smol::unblock(move || start(Some(model))).await?;
                    let mut runtime = ctx.open(params).await?;
                    runtime.greeting = Some(greeting);
                    Ok(runtime)
                }
            }
        };
        smol::spawn(async move {
            let result = opened.await;
            let _ = internal_tx.send(InternalEvent::RuntimeOpened { opening, result });
        })
        .detach();
    }

    fn focused_model(&self) -> ModelId {
        let app = &self.sessions[self.focused].app;
        app.root_config().model.id.clone()
    }

    /// Opens a session at {target}, unless a tab has it by now or it is being
    /// opened already.
    pub(super) fn open_at(&mut self, target: RuntimeTarget, mut params: OpenParams) {
        let session = match &params.session {
            OpenSession::New { .. } => None,
            OpenSession::Stored { id } | OpenSession::Linked { id } => Some(*id),
        };
        let restarts = matches!(
            target.place,
            Place::Of(_, SessionReplacementKind::Restarted)
        );
        if let Some(id) = session {
            // The tab that restarts shows its session already.
            if let Some(open) = self.position(id).filter(|_| !restarts) {
                self.set_focused(open);
                return self.report_placement(target, Ok(()));
            }
            if let Some(waiters) = self.opening_sessions.get_mut(&id) {
                return waiters.push(target);
            }
            self.opening_sessions.insert(id, Vec::new());
        }
        let in_place = match target.place {
            Place::Blank(runtime) | Place::Of(runtime, _) if !restarts => {
                self.runtime_position(runtime)
            }
            _ => None,
        };
        // A daemon runs its worker for one session alone. Another one starts
        // from nothing that is only there.
        let in_place = in_place.filter(|idx| !self.sessions[*idx].ctx.worker.state().is_daemons());
        if in_place.is_none() && !restarts && params.in_place_of.take().is_some() {
            params.reason = OpenReason::Tab;
        }
        let worker = match in_place {
            Some(idx) => OpenIn::Tab(Box::new(self.sessions[idx].ctx.clone())),
            None => OpenIn::NewWorker(self.focused_model()),
        };
        self.open_off_loop(worker, params, Opening::Placed { session, target });
    }

    pub(super) fn complete_open(
        &mut self,
        opening: Opening,
        mut result: Result<Box<SessionRuntime>, Refusal>,
    ) {
        if let Ok(runtime) = &mut result
            && let Some(greeting) = runtime.greeting.take()
        {
            self.shown_notices.greet(runtime, greeting);
        }
        match opening {
            Opening::NewTab(tab) => match result {
                Ok(runtime) => self.finish_new_tab(*runtime, tab),
                Err(refusal) => {
                    let _ = tab.reply().send(Err(refusal.message));
                }
            },
            Opening::Placed { session, target } => {
                let result = result.and_then(|runtime| self.place_opened(&target.place, *runtime));
                let waiters = session.and_then(|id| self.opening_sessions.remove(&id));
                for waiter in waiters.unwrap_or_default() {
                    self.report_placement(waiter, result.clone());
                }
                self.report_placement(target, result);
            }
        }
    }

    /// Puts an opened runtime at {place}. One that has nowhere to go any more
    /// is closed again.
    fn place_opened(&mut self, place: &Place, runtime: SessionRuntime) -> Result<(), Refusal> {
        let blank = match place {
            Place::NewTab => None,
            Place::Blank(blank) => self
                .runtime_position(*blank)
                .filter(|idx| self.blank_and_idle(*idx)),
            Place::Of(replaced, kind) => return self.replace_by(*replaced, kind, runtime),
        };
        // Another tab may show the session by now.
        let Some(idx) = blank.filter(|_| self.position(runtime.id()).is_none()) else {
            self.place_as_tab(runtime);
            return Ok(());
        };
        self.install(idx, runtime, None)?;
        self.set_focused(idx);
        Ok(())
    }

    fn replace_by(
        &mut self,
        replaced: u64,
        kind: &SessionReplacementKind,
        runtime: SessionRuntime,
    ) -> Result<(), Refusal> {
        let Some(idx) = self.runtime_position(replaced) else {
            self.close(runtime, CloseReason::Unused);
            return Err(RUNTIME_GONE_ERR.into());
        };
        if self.sessions[idx].app.phase == Phase::Ended {
            self.close(runtime, CloseReason::Unused);
            return Err(LOCK_LOST_ERR.into());
        }
        if let Some(open) = self.position(runtime.id()).filter(|open| *open != idx) {
            self.set_focused(open);
            return Ok(());
        }
        self.install(idx, runtime, Some(kind))
    }

    fn install(
        &mut self,
        idx: usize,
        runtime: SessionRuntime,
        kind: Option<&SessionReplacementKind>,
    ) -> Result<(), Refusal> {
        let old = install_runtime(&mut self.sessions[idx], runtime);
        Ok(self.finish_replacement(idx, old, kind)?)
    }

    /// Focuses {runtime} in a tab of its own, or the tab that already shows
    /// its session.
    fn place_as_tab(&mut self, runtime: SessionRuntime) {
        let idx = match self.position(runtime.id()) {
            Some(idx) => idx,
            None => self.push_runtime(runtime),
        };
        self.set_focused(idx);
    }

    /// Everything after the runtime at {idx} replaced {old}: what was typed
    /// goes along, the old session closes off the loop, a linked session
    /// submits its implementation prompt, and a reset tells plugins.
    pub(super) fn finish_replacement(
        &mut self,
        idx: usize,
        mut old: SessionRuntime,
        kind: Option<&SessionReplacementKind>,
    ) -> Result<(), String> {
        let runtime = &mut self.sessions[idx];
        runtime.activate_deferred();
        if let Some(SessionReplacementKind::Linked { .. }) = kind {
            runtime.app.input_box.replace(Submission::empty());
        }
        runtime.app.take_over_input(&mut old.app);
        runtime.app.persist_input();
        let ended = old.id();
        // The worker itself retires a session that goes on in its own place.
        if ended != self.sessions[idx].id() {
            let reason = kind.map_or(CloseReason::Replaced, SessionReplacementKind::closes_as);
            self.close(old, reason);
        }
        match kind {
            Some(SessionReplacementKind::Linked { draft, .. }) => {
                let runtime = &mut self.sessions[idx];
                runtime.submit_text(draft.clone())?;
                let model = runtime.app.root_config().model.id.clone();
                runtime.app.record_recent_model(&model);
            }
            Some(SessionReplacementKind::Reset) => self.sessions[idx]
                .app
                .lua_event_handle
                .fire_autocmd("SessionReset", json!({ "session_id": ended })),
            Some(SessionReplacementKind::Planning { .. } | SessionReplacementKind::Restarted)
            | None => {}
        }
        Ok(())
    }

    /// Whether the session at {idx} holds nothing worth keeping, so a stored
    /// session may take its tab: idle, nothing queued, no messages or draft.
    /// The input box is read too, as a draft typed since the last frame has
    /// not reached the session yet.
    pub(super) fn blank_and_idle(&self, idx: usize) -> bool {
        let session = &self.sessions[idx];
        session.quiescent()
            && !session.app.has_content()
            && session.app.state.projection.posts.is_empty()
            && session.app.input_box.buffer.value().is_empty()
            && !session.app.has_images()
            && !session.app.is_sending()
    }

    /// The tab that waited for the session, if it is still there, takes input
    /// again.
    fn report_placement(&mut self, target: RuntimeTarget, result: Result<(), Refusal>) {
        let RuntimeTarget { place, reply } = target;
        let waited = match place {
            Place::Of(runtime, _) => self.runtime_position(runtime),
            Place::NewTab | Place::Blank(_) => None,
        };
        if let Some(idx) = waited {
            self.sessions[idx].app.phase.end_replacement();
        }
        if let Err(refusal) = &result
            && (reply.is_none() || refusal.disconnected)
        {
            let told = waited.filter(|_| reply.is_none()).unwrap_or(self.focused);
            let notice = Notice::error(refusal.message.clone());
            self.sessions[told].app.notify(notice);
        }
        if let Some(reply) = reply {
            let result = result.map(|()| json!(true));
            let _ = reply.send(result.map_err(|refusal| refusal.message));
        }
    }

    pub(super) fn runtime_position(&self, generation: u64) -> Option<usize> {
        self.sessions
            .iter()
            .position(|session| session.generation == generation)
    }

    /// Returns to the session that planned the one at {idx}, in its tab when
    /// it has one.
    pub(super) fn back_to_planning(&mut self, idx: usize, id: MakimaId) {
        self.sessions[idx].app.persist_input();
        if let Some(parent) = self.position(id) {
            self.set_focused(parent);
            let old = self.remove_runtime(idx);
            return self.close(old, CloseReason::Parked);
        }
        self.request_replacement(idx, SessionReplacementKind::Planning { id });
    }

    /// The tab holds typed prompts from here on, until the replacement lands
    /// or fails; a second replacement meanwhile is refused.
    pub(super) fn request_replacement(&mut self, idx: usize, kind: SessionReplacementKind) {
        if self.refuses_replacement(idx, &kind) {
            return;
        }
        let runtime = &mut self.sessions[idx];
        if let Some(reason) = runtime.app.phase.refusal() {
            return runtime.app.notify(Notice::warn(reason));
        }
        runtime.app.phase.replace();
        let params = kind.open(runtime);
        let target = RuntimeTarget {
            place: Place::Of(runtime.generation, kind),
            reply: None,
        };
        self.open_at(target, params);
    }

    pub(super) fn set_focused(&mut self, next: usize) {
        if next != self.focused
            && let Some(title) = &self.sessions[next].window_title
        {
            name_window(title);
        }
        assign_session_focus(
            &mut self.sessions[self.focused].app,
            &mut self.focused,
            next,
        );
    }

    /// Focuses a session that a tab has, or opens a stored one: in place when
    /// the focused session is a blank idle one (nothing worth keeping),
    /// otherwise in a tab of its own so the session you came from stays live.
    /// The worker rejects one from another directory, or one held open by a
    /// live process elsewhere.
    pub(super) fn request_focus(&mut self, id: MakimaId, reply: flume::Sender<UiReply>) {
        let focused = &self.sessions[self.focused];
        let taken = (self.position(id).is_none() && self.blank_and_idle(self.focused))
            .then(|| focused.id());
        let target = RuntimeTarget {
            place: match taken {
                Some(_) => Place::Blank(focused.generation),
                None => Place::NewTab,
            },
            reply: Some(reply),
        };
        let params = OpenParams {
            session: OpenSession::Stored { id },
            reason: OpenReason::Tab,
            in_place_of: taken,
            beside: None,
            previous: None,
        };
        self.open_at(target, params);
    }

    /// Answers {reply} with the stored sessions, of every directory for {all},
    /// as the worker of the tab at {idx} finds them. One that the daemon runs
    /// can be opened, so it does not count as open elsewhere.
    pub(super) fn list_sessions(&self, idx: usize, all: bool, reply: flume::Sender<UiReply>) {
        let listed = self.sessions[idx].app.lua_event_handle.list_sessions(all);
        let daemon = self.daemon.clone();
        smol::spawn(async move {
            let mut rows: Result<Vec<SessionRow>, _> = listed.await;
            if let (Some(daemon), Ok(rows)) = (daemon, &mut rows)
                && rows.iter().any(|row| row.open_elsewhere)
            {
                let running = smol::unblock(move || daemon.running()).await;
                for row in rows {
                    row.open_elsewhere &= !running.contains(&row.id.to_string());
                }
            }
            let _ = reply.send(
                rows.map(|rows| json!(rows))
                    .map_err(|refusal| refusal.message),
            );
        })
        .detach();
    }
}
