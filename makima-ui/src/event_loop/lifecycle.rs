use makima_domain::id::MakimaId;
use makima_lua::session_host::Refusal;
use makima_lua::{
    CloseReason, OpenParams, OpenReason, OpenSession, SessionRequest, SessionRow, UiReply,
};
use serde_json::json;
use tracing::warn;

use crate::app::{Notice, REPLACEMENT_IN_PROGRESS};
use crate::components::SessionReplacementKind;

use super::runtime::install_runtime;
use super::{
    EventLoop, InternalEvent, LOCK_LOST_ERR, RuntimeTarget, SessionRuntime, assign_session_focus,
};

pub(super) const RUNTIME_GONE_ERR: &str = "session closed while its model was preparing";
pub(super) const DRAFT_CARRIED: &str = "Kept your unsent prompt in the new session";

/// What a session is being opened for.
pub(super) enum Opening {
    NewTab(NewTab),
    /// At {target}: in place of its runtime when {replace}, else in a tab of
    /// its own. {session} is known unless it is a new one.
    Placed {
        session: Option<MakimaId>,
        target: RuntimeTarget,
        replace: bool,
    },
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
    fn open(&self, current: MakimaId) -> OpenParams {
        let (session, reason) = match self {
            Self::Reset => (OpenSession::New { model: None }, OpenReason::Reset),
            Self::Linked { id, .. } => (OpenSession::Linked { id: *id }, OpenReason::Tab),
            Self::Planning { id } => (OpenSession::Stored { id: *id }, OpenReason::Planning),
        };
        OpenParams {
            session,
            reason,
            in_place_of: Some(current),
            beside: None,
        }
    }

    /// What becomes of the session that is replaced.
    fn closes_as(&self) -> CloseReason {
        match self {
            Self::Reset => CloseReason::Reset,
            Self::Linked { .. } => CloseReason::Replaced,
            Self::Planning { .. } => CloseReason::Parked,
        }
    }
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
    fn close(&self, mut runtime: SessionRuntime, reason: CloseReason) {
        // One still to be restored shows an empty box, not the saved draft.
        if !runtime.lock_lost && !runtime.restore_pending {
            runtime.app.persist_input();
        }
        let id = runtime.id();
        let closed = self.ctx.lua_event_handle.close_session(id, reason);
        smol::spawn(async move {
            if let Err(error) = closed.await {
                warn!(%id, ?reason, error = error.message, "a session did not close cleanly");
            }
        })
        .detach();
    }

    fn discard_rejected_runtime(
        &self,
        runtime: SessionRuntime,
        error: String,
        reply: flume::Sender<UiReply>,
    ) {
        let port = &self.ctx.lua_event_handle;
        let closed = port.close_session(runtime.id(), CloseReason::Unused);
        smol::spawn(async move {
            let error = match closed.await {
                Ok(()) => error,
                Err(cleanup) => format!("{error}; new-session cleanup failed: {}", cleanup.message),
            };
            let _ = reply.send(Err(error));
        })
        .detach();
    }

    /// Opens a blank tab on the saved default model, or else the focused tab's.
    pub(super) fn open_new_tab(&mut self, tab: NewTab) {
        let params = OpenParams {
            session: OpenSession::New { model: None },
            reason: OpenReason::Tab,
            in_place_of: None,
            beside: Some(self.sessions[self.focused].id()),
        };
        self.open_off_loop(params, Opening::NewTab(tab));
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
                return self.handle_session_request(SessionRequest::Delete { id }, reply);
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
        rt.app.storage_status = self.storage.0;
        rt.app.storage_refusal.clone_from(&self.storage.1);
        rt.activate_deferred();
        self.sessions.push(rt);
        self.sessions.len() - 1
    }

    /// Asks the worker for a session and hands its runtime to
    /// [`Self::complete_open`]; the loop keeps rendering meanwhile.
    fn open_off_loop(&mut self, params: OpenParams, opening: Opening) {
        let opened = self.ctx.open(params);
        let internal_tx = self.internal_tx.clone();
        smol::spawn(async move {
            let result = opened.await;
            let _ = internal_tx.send(InternalEvent::RuntimeOpened { opening, result });
        })
        .detach();
    }

    /// Opens a session at {target}, unless a tab has it by now or it is being
    /// opened already.
    pub(super) fn open_at(&mut self, target: RuntimeTarget, params: OpenParams) {
        let session = match &params.session {
            OpenSession::New { .. } => None,
            OpenSession::Stored { id } | OpenSession::Linked { id } => Some(*id),
        };
        if let Some(id) = session {
            if let Some(open) = self.position(id) {
                self.set_focused(open);
                return self.report_placement(target, Ok(()));
            }
            if let Some(waiters) = self.opening_sessions.get_mut(&id) {
                return waiters.push(target);
            }
            self.opening_sessions.insert(id, Vec::new());
        }
        let opening = Opening::Placed {
            session,
            replace: matches!(target, RuntimeTarget::Replace { .. }),
            target,
        };
        self.open_off_loop(params, opening);
    }

    pub(super) fn complete_open(
        &mut self,
        opening: Opening,
        result: Result<Box<SessionRuntime>, Refusal>,
    ) {
        match opening {
            Opening::NewTab(tab) => match result {
                Ok(runtime) => self.finish_new_tab(*runtime, tab),
                Err(refusal) => {
                    let _ = tab.reply().send(Err(refusal.message));
                }
            },
            Opening::Placed {
                session,
                target,
                replace,
            } => {
                let result =
                    result.and_then(|runtime| self.place_opened(&target, *runtime, replace));
                let waiters = session.and_then(|id| self.opening_sessions.remove(&id));
                for waiter in waiters.unwrap_or_default() {
                    self.report_placement(waiter, result.clone());
                }
                self.report_placement(target, result);
            }
        }
    }

    /// Puts an opened runtime at {target}. When the tab it was meant for is no
    /// longer blank, or gone while only a blank tab was to be taken, it opens
    /// as a tab of its own; when that tab is gone or its session stopped
    /// otherwise, it is closed again.
    fn place_opened(
        &mut self,
        target: &RuntimeTarget,
        runtime: SessionRuntime,
        replace: bool,
    ) -> Result<(), Refusal> {
        let replaced = match target {
            RuntimeTarget::Replace {
                runtime: old, kind, ..
            } if replace => match self.runtime_position(*old) {
                Some(idx) => Some((idx, kind.as_ref())),
                None if kind.is_some() => {
                    self.close(runtime, CloseReason::Unused);
                    return Err(RUNTIME_GONE_ERR.into());
                }
                None => None,
            },
            _ => None,
        };
        let Some((idx, kind)) = replaced else {
            self.place_as_tab(runtime);
            return Ok(());
        };
        if self.sessions[idx].lock_lost {
            self.close(runtime, CloseReason::Unused);
            return Err(LOCK_LOST_ERR.into());
        }
        if kind.is_none() && !self.blank_and_idle(idx) {
            self.place_as_tab(runtime);
            return Ok(());
        }
        if let Some(open) = self.position(runtime.id()).filter(|open| *open != idx) {
            self.set_focused(open);
            return Ok(());
        }
        let draft = self.sessions[idx].app.input_box.buffer.value().to_owned();
        let old = install_runtime(&mut self.sessions[idx], runtime);
        self.finish_replacement(idx, old, kind)?;
        let app = &mut self.sessions[idx].app;
        if !draft.is_empty() && app.input_box.buffer.value().is_empty() {
            app.input_box.set_input(draft);
            app.notify(Notice::info(DRAFT_CARRIED));
        }
        if kind.is_none() {
            self.set_focused(idx);
        }
        Ok(())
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

    /// Lets the tab {target} names take input again once its replacement
    /// failed or the session went elsewhere; a tab it replaced is gone
    /// already.
    fn end_replacement_hold(&mut self, target: &RuntimeTarget) {
        if let RuntimeTarget::Replace {
            runtime,
            kind: Some(_),
            ..
        } = target
            && let Some(idx) = self.runtime_position(*runtime)
        {
            self.sessions[idx].app.replacement_pending = false;
        }
    }

    /// Everything after the runtime at {idx} replaced {old}: the old session
    /// closes off the loop, a linked session submits its implementation
    /// prompt, and a reset tells plugins.
    pub(super) fn finish_replacement(
        &mut self,
        idx: usize,
        old: SessionRuntime,
        kind: Option<&SessionReplacementKind>,
    ) -> Result<(), String> {
        self.sessions[idx].activate_deferred();
        let ended = old.id();
        // The worker itself retires a session that goes on in its own place.
        if ended != self.sessions[idx].id() {
            let reason = kind.map_or(CloseReason::Replaced, SessionReplacementKind::closes_as);
            self.close(old, reason);
        }
        match kind {
            Some(SessionReplacementKind::Linked { draft, .. }) => {
                let runtime = &mut self.sessions[idx];
                runtime.app.input_box.set_input(String::new());
                runtime.app.persist_input();
                runtime.submit_text(draft.clone())?;
                let model = runtime.app.root_config().model.id.clone();
                runtime.app.record_recent_model(&model);
            }
            Some(SessionReplacementKind::Reset) => self
                .ctx
                .lua_event_handle
                .fire_autocmd("SessionReset", json!({ "session_id": ended })),
            Some(SessionReplacementKind::Planning { .. }) | None => {}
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
            && !session.app.replacement_pending
            && !session.app.has_content()
            && session.app.state.projection.posts.is_empty()
            && session.app.input_box.buffer.value().is_empty()
    }

    fn report_placement(&mut self, target: RuntimeTarget, result: Result<(), Refusal>) {
        self.end_replacement_hold(&target);
        match target {
            RuntimeTarget::Open { reply }
            | RuntimeTarget::Replace {
                reply: Some(reply), ..
            } => {
                if let Err(refusal) = &result
                    && refusal.disconnected
                {
                    let notice = Notice::error(refusal.message.clone());
                    self.focused_app().notify(notice);
                }
                let _ = reply.send(
                    result
                        .map(|()| json!(true))
                        .map_err(|refusal| refusal.message),
                );
            }
            RuntimeTarget::Replace {
                runtime,
                reply: None,
                ..
            } => {
                if let Err(refusal) = result {
                    let idx = self.runtime_position(runtime).unwrap_or(self.focused);
                    let notice = Notice::error(refusal.message);
                    self.sessions[idx].app.notify(notice);
                }
            }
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
        let runtime = &mut self.sessions[idx];
        if runtime.app.replacement_pending {
            return runtime.app.notify(Notice::warn(REPLACEMENT_IN_PROGRESS));
        }
        if runtime.lock_lost {
            return runtime.app.notify(Notice::error(LOCK_LOST_ERR));
        }
        runtime.app.replacement_pending = true;
        let params = kind.open(runtime.id());
        let target = RuntimeTarget::Replace {
            runtime: runtime.generation,
            kind: Some(kind),
            reply: None,
        };
        self.open_at(target, params);
    }

    pub(super) fn set_focused(&mut self, next: usize) {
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
        let target = if taken.is_some() {
            RuntimeTarget::Replace {
                runtime: focused.generation,
                kind: None,
                reply: Some(reply),
            }
        } else {
            RuntimeTarget::Open { reply }
        };
        let params = OpenParams {
            session: OpenSession::Stored { id },
            reason: OpenReason::Tab,
            in_place_of: taken,
            beside: None,
        };
        self.open_at(target, params);
    }

    /// Answers {reply} with the stored sessions, of every directory for {all}.
    pub(super) fn list_sessions(&self, all: bool, reply: flume::Sender<UiReply>) {
        let listed = self.ctx.lua_event_handle.list_sessions(all);
        smol::spawn(async move {
            let rows: Result<Vec<SessionRow>, _> = listed.await;
            let _ = reply.send(
                rows.map(|rows| json!(rows))
                    .map_err(|refusal| refusal.message),
            );
        })
        .detach();
    }
}
