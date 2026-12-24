use makima_domain::LockExt;
use std::future::Future;
use std::iter;
use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};

use color_eyre::{Report, Result};

use makima_agent::actor::ActorIdentity;
use makima_agent::config_change::ConfigChangeError;
use makima_agent::end_conversation_detached;
use makima_agent::session::recovery::OpenModel;
use makima_agent::session::{PrepareOptions, ResetSeed};
use makima_domain::StoredThinking;
use makima_domain::id::MakimaId;
use makima_lua::{SessionRequest, UiReply};
use makima_providers::provider::Provider;
use makima_providers::{ConversationEnd, ModelId, PreparedProvider};
use makima_storage::StateDir;
use makima_storage::defaults::{DefaultsStore, SavedDefaults};
use makima_storage::session_lock::{self};
use makima_storage::sessions::SessionError;
use makima_storage::store::{StoreError, StoreStatus};
use serde_json::json;
use tracing::warn;

use crate::AppSession;
use crate::agent::ProviderSlot;
use crate::app::{Notice, REPLACEMENT_IN_PROGRESS, SubmitOutcome};
use crate::components::{SessionReplacementKind, SessionReplacementRequest};

use super::runtime::install_runtime;
use super::runtime::{StoreFailure, disconnected_flash, session_store_disconnected};
use super::{
    AGENT_SHUTDOWN_TIMEOUT, EventLoop, InternalEvent, LOCK_LOST_REPLACEMENT_ERR, RuntimeTarget,
    SessionRuntime, SpawnCtx, assign_session_focus, bounded_session_op, close_coordinator,
    discard_session, drain_session_tool_lifecycles, ensure_replacement_lock_available,
    release_when_saved, replace_session_runtime,
};

pub(super) const RUNTIME_GONE_ERR: &str = "session closed while its model was preparing";
pub(super) const OPEN_PANICKED: &str = "opening the session failed unexpectedly";
pub(super) const DRAFT_CARRIED: &str = "Kept your unsent prompt in the new session";
const FOCUS_CHECK_FAILED: &str = "could not check whether the session is open elsewhere";
pub(super) const LOAD_PLANNING_ACTION: &str = "load the planning session";
pub(super) const LOAD_FOCUS_ACTION: &str = "load the session";
pub(super) const NEW_SESSION_ACTION: &str = "start a new session";
const NEW_TAB_ACTION: &str = "open a new tab";
const OPEN_SESSION_ACTION: &str = "open the session";

/// What a runtime opened off the loop is for.
pub(super) enum Opening {
    NewTab {
        tab: NewTab,
        warning: Option<String>,
    },
    /// Session {session} at {target}: in place of its runtime when
    /// {replace}, else a tab of its own.
    Placed {
        session: MakimaId,
        target: RuntimeTarget,
        implementation: Option<String>,
        replace: bool,
    },
}

/// Why a blank tab is being opened, settled once its provider is prepared.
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
    pub(super) fn reply(&self) -> &flume::Sender<UiReply> {
        match self {
            Self::Requested { reply, .. } | Self::ReplacingDeleted { reply, .. } => reply,
        }
    }
}

pub(super) fn new_session_from_slot(
    slot: &ProviderSlot,
    cwd: &str,
) -> (AppSession, PreparedProvider) {
    let current = slot.load();
    (
        AppSession::new(current.model.id.clone(), cwd),
        PreparedProvider {
            model: current.model.clone(),
            provider: Arc::clone(&current.provider) as Arc<dyn Provider>,
        },
    )
}

impl EventLoop<'_> {
    /// The single place that removes a runtime: keeps `focused` on the same
    /// session when an earlier one goes, and moves it to the next session, or
    /// the previous one, when the focused session goes. A caller deleting the
    /// last runtime pushes its replacement first, so `sessions` stays
    /// non-empty. The lock stays with the runtime, for its teardown to release.
    pub(super) fn remove_runtime(&mut self, idx: usize) -> SessionRuntime {
        let mut rt = self.sessions.remove(idx);
        rt.save_drafts();
        drain_session_tool_lifecycles(std::iter::once(&rt.handles));
        rt.handles.manager_and_root().0.retire_plugin_session();
        rt.cancel_background_work();
        if idx < self.focused {
            self.focused -= 1;
        } else if idx == self.focused {
            self.focused = idx.min(self.sessions.len().saturating_sub(1));
        }
        rt
    }

    /// Stops {runtime}, opened for a new tab whose prompt was rejected, then
    /// answers with {error}.
    pub(super) fn discard_rejected_runtime(
        &mut self,
        runtime: SessionRuntime,
        error: String,
        reply: flume::Sender<UiReply>,
    ) {
        self.retire_in_background(Some(runtime.checkpoint.clone()), async move {
            runtime.park().await;
            let _ = reply.send(Err(error));
        });
    }

    /// A blank tab starts on the saved default model, reusing the provider of
    /// a tab already on it (the focused one first); without a usable saved
    /// default it takes the focused tab's model. No provider means none is
    /// prepared for that model yet. {saved} was read off the loop.
    pub(super) fn blank_seed(
        &self,
        saved: Option<ModelId>,
    ) -> (AppSession, Option<PreparedProvider>) {
        let cwd = &self.ctx.workspace_cwd;
        let from_slot = |slot: &ProviderSlot| {
            let (session, provider) = new_session_from_slot(slot, cwd);
            (session, Some(provider))
        };
        match self.ctx.usable_model(saved).map(|model| model.id) {
            None => from_slot(self.focused_model_slot()),
            Some(model) => iter::once(self.focused_model_slot())
                .chain(self.sessions.iter().map(|rt| &rt.model_slot))
                .chain(iter::once(&self.ctx.model_slot))
                .find(|slot| slot.load().model.id == model)
                .map_or_else(
                    || (AppSession::new(model.clone(), cwd), None),
                    |slot| from_slot(slot),
                ),
        }
    }

    /// Prepares the provider of a blank tab's model off the loop, which keeps
    /// rendering and taking input meanwhile, then opens the tab.
    pub(super) fn prepare_new_tab(&self, session: AppSession, tab: NewTab) {
        let model = session.model.clone();
        let prepare = Arc::clone(&self.ctx.prepare_provider);
        let internal_tx = self.internal_tx.clone();
        smol::spawn(async move {
            let result = prepare(model).await;
            let _ = internal_tx.send(InternalEvent::NewTabPrepared {
                session: Box::new(session),
                tab,
                result,
            });
        })
        .detach();
    }

    /// Reads the saved default model off the loop, then goes on in
    /// [`Self::open_new_tab_on`].
    pub(super) fn open_new_tab(&mut self, tab: NewTab) {
        let storage = self.ctx.storage.clone();
        let internal_tx = self.internal_tx.clone();
        smol::unblock(move || {
            let saved = DefaultsStore::shared(&storage).current().model;
            let _ = internal_tx.send(InternalEvent::NewTabDefaultsRead { tab, saved });
        })
        .detach();
    }

    /// Opens a blank tab now when its provider is at hand, else once it is
    /// prepared off the loop.
    pub(super) fn open_new_tab_on(&mut self, tab: NewTab, saved: Option<ModelId>) {
        let (session, provider) = self.blank_seed(saved);
        if provider.is_none() && session.model != self.ctx.model_slot.load().model.id {
            return self.prepare_new_tab(session, tab);
        }
        self.open_off_loop(
            &self.ctx.clone(),
            Opening::NewTab { tab, warning: None },
            move |ctx| ctx.spawn_runtime(session, provider),
        );
    }

    /// A saved model whose provider cannot be prepared opens the tab on the
    /// startup model with a warning, without preparing again on the loop.
    pub(super) fn complete_new_tab(
        &mut self,
        session: AppSession,
        tab: NewTab,
        result: Result<PreparedProvider, ConfigChangeError>,
    ) {
        let tab = match tab {
            NewTab::ReplacingDeleted { id, reply } if self.sessions.len() > 1 => {
                return self.handle_session_request(SessionRequest::Delete { id }, reply);
            }
            tab => tab,
        };
        let (session, provider, warning) = match result {
            Ok(provider) => (session, Some(provider), None),
            Err(error) => {
                let startup = self.ctx.model_slot.load().model.id.clone();
                let warning = format!(
                    "failed to prepare {}: {error}; using {startup}",
                    session.model
                );
                (
                    AppSession::new(startup, &self.ctx.workspace_cwd),
                    None,
                    Some(warning),
                )
            }
        };
        self.open_off_loop(
            &self.ctx.clone(),
            Opening::NewTab { tab, warning },
            move |ctx| ctx.spawn_runtime(session, provider),
        );
    }

    pub(super) fn finish_new_tab(&mut self, mut runtime: SessionRuntime, tab: NewTab) {
        let (prompt, focus, reply) = match tab {
            NewTab::Requested {
                prompt,
                focus,
                reply,
            } => (prompt, focus, reply),
            NewTab::ReplacingDeleted { id, reply } => {
                self.push_runtime(runtime);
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
        if self.pending_status_invalidation.is_some() {
            rt.app
                .suppress_provider_items
                .store(true, Ordering::Release);
        }
        self.sessions.push(rt);
        let idx = self.sessions.len() - 1;
        self.sync_orchestration();
        self.sessions[idx].activate_deferred();
        idx
    }

    /// Brings {session} up at {target}, first preparing its model off the
    /// event loop when it needs one: preparing can read credentials or call
    /// into a plugin, and the loop must keep rendering meanwhile.
    pub(super) fn bring_up(&mut self, target: RuntimeTarget, session: AppSession) {
        let startup = self.ctx.model_slot.load().model.clone();
        let resets = matches!(
            target,
            RuntimeTarget::Replace {
                kind: Some(SessionReplacementKind::Reset { .. }),
                ..
            }
        );
        let open_model = OpenModel {
            explicit: self.ctx.initial_model_override && !resets,
            ..self.ctx.open_model(&startup)
        };
        let (selected, _) = match open_model.select(&session) {
            Ok(selection) => selection,
            Err(error) => return self.report_placement(target, Err(error.to_string())),
        };
        if selected.id == startup.id {
            return self.place_runtime(target, session, None);
        }
        let model = selected.id;
        let prepare = Arc::clone(&self.ctx.prepare_provider);
        let internal_tx = self.internal_tx.clone();
        smol::spawn(async move {
            let result = prepare(model.clone()).await.map_err(|error| (model, error));
            let _ = internal_tx.send(InternalEvent::RuntimePrepared {
                target,
                session: Box::new(session),
                result,
            });
        })
        .detach();
    }

    pub(super) fn complete_bring_up(
        &mut self,
        target: RuntimeTarget,
        session: AppSession,
        result: Result<PreparedProvider, (ModelId, ConfigChangeError)>,
    ) {
        match result {
            Ok(provider) => self.place_runtime(target, session, Some(provider)),
            Err((model, error)) => {
                // The checkpoint may have changed since prefetch. Reuse the error
                // only if shared preparation selects the same model under its lease.
                let mut ctx = self.ctx.clone();
                let prepare = Arc::clone(&ctx.prepare_provider);
                let failure = Mutex::new(Some(error));
                ctx.prepare_provider = Arc::new(move |selected| {
                    if selected == model
                        && let Some(error) = failure.lock_unpoisoned().take()
                    {
                        return Box::pin(async move { Err(error) });
                    }
                    prepare(selected)
                });
                self.place_runtime_with(&ctx, target, session, None)
            }
        }
    }

    pub(super) fn place_runtime(
        &mut self,
        target: RuntimeTarget,
        session: AppSession,
        provider: Option<PreparedProvider>,
    ) {
        self.place_runtime_with(&self.ctx.clone(), target, session, provider)
    }

    /// Places {session} at {target}. Claiming, loading and publishing it
    /// touch the store, so they run off the loop and the runtime lands in
    /// [`Self::complete_open`]; only a same-session replacement, which hands
    /// over the lease the current runtime holds, stays on the loop.
    pub(super) fn place_runtime_with(
        &mut self,
        ctx: &SpawnCtx,
        target: RuntimeTarget,
        session: AppSession,
        provider: Option<PreparedProvider>,
    ) {
        let RuntimeTarget::Replace {
            runtime,
            kind,
            saved_thinking,
            ..
        } = &target
        else {
            return self.open_runtime(ctx, target, session, provider);
        };
        let Some(idx) = self.runtime_position(runtime) else {
            return self.report_placement(target, Err(RUNTIME_GONE_ERR.into()));
        };
        if let Some(open) = self.position(session.id).filter(|open| *open != idx) {
            self.set_focused(open);
            return self.report_placement(target, Ok(()));
        }
        // Taking a blank tab was decided before the model was prepared; the
        // user may have typed or started work there since, so look again.
        if kind.is_none() && !self.blank_and_idle(idx) {
            return self.open_runtime(ctx, target, session, provider);
        }
        if self.sessions[idx].lock_lost {
            return self.report_placement(target, Err(LOCK_LOST_REPLACEMENT_ERR.into()));
        }
        if self.attach_to_opening(session.id, &target) {
            return;
        }
        let implementation = matches!(kind, Some(SessionReplacementKind::Linked))
            .then(|| session.meta.input_draft.clone())
            .flatten();
        if session.id == self.sessions[idx].id() {
            let result = ctx
                .prepare_replacement_runtime(session, provider, &self.sessions[idx])
                .and_then(|prepared| {
                    replace_session_runtime(&mut self.sessions[idx], prepared, &self.ctx.model_slot)
                })
                .and_then(|old| {
                    let kind = *kind;
                    self.finish_replacement(idx, old, kind.as_ref(), implementation)
                });
            return self.report_placement(target, result);
        }
        let current = &self.sessions[idx];
        let mut options = PrepareOptions {
            permission_base: Some(Arc::clone(&current.app.permissions)),
            expected_cwd: Some(self.ctx.workspace_cwd.clone()),
            ..Default::default()
        };
        if matches!(kind, Some(SessionReplacementKind::Reset { .. })) {
            let reset = match ResetSeed::from_root(
                current.handles.session.root(),
                &current.app.permissions,
            ) {
                Ok(reset) => reset.with_session(session.clone()),
                Err(error) => return self.report_placement(target, Err(error.to_string())),
            };
            options.reset = Some(ctx.on_saved_defaults(
                reset,
                &session.model,
                provider.as_ref(),
                *saved_thinking,
            ));
        }
        self.opening_sessions.insert(session.id, Vec::new());
        self.open_off_loop(
            ctx,
            Opening::Placed {
                session: session.id,
                target,
                implementation,
                replace: true,
            },
            move |ctx| {
                ctx.prepare_runtime_with_options(session, provider, options, None)
                    .and_then(|prepared| prepared.activate(&ctx.model_slot, None))
            },
        );
    }

    pub(super) fn open_runtime(
        &mut self,
        ctx: &SpawnCtx,
        target: RuntimeTarget,
        session: AppSession,
        provider: Option<PreparedProvider>,
    ) {
        if let Some(idx) = self.position(session.id) {
            self.set_focused(idx);
            return self.report_placement(target, Ok(()));
        }
        if self.attach_to_opening(session.id, &target) {
            return;
        }
        self.opening_sessions.insert(session.id, Vec::new());
        self.open_off_loop(
            ctx,
            Opening::Placed {
                session: session.id,
                target,
                implementation: None,
                replace: false,
            },
            move |ctx| {
                ctx.prepare_runtime_with_provider(session, provider)
                    .and_then(|prepared| prepared.activate(&ctx.model_slot, None))
            },
        );
    }

    /// Runs {open} on the blocking pool and hands its runtime to
    /// [`Self::complete_open`]; the loop keeps rendering meanwhile.
    pub(super) fn open_off_loop(
        &mut self,
        ctx: &SpawnCtx,
        opening: Opening,
        open: impl FnOnce(&SpawnCtx) -> Result<SessionRuntime> + Send + 'static,
    ) {
        let ctx = ctx.clone();
        let internal_tx = self.internal_tx.clone();
        self.openings.retain(|task| !task.is_finished());
        self.openings.push(smol::unblock(move || {
            // A panic still answers, or the session would stay opening and
            // its tab held for good.
            let result = match panic::catch_unwind(AssertUnwindSafe(|| open(&ctx))) {
                Ok(opened) => opened
                    .map(Box::new)
                    .map_err(|error| open_failure(&ctx.storage, &opening, &error)),
                Err(_) => Err(OPEN_PANICKED.into()),
            };
            let _ = internal_tx.send(InternalEvent::RuntimeOpened { opening, result });
        }));
    }

    pub(super) fn complete_open(
        &mut self,
        opening: Opening,
        result: Result<Box<SessionRuntime>, String>,
    ) {
        match opening {
            Opening::NewTab { tab, warning } => match result {
                Ok(runtime) => self.place_new_tab(*runtime, tab, warning),
                Err(error) => {
                    let _ = tab.reply().send(Err(error));
                }
            },
            Opening::Placed {
                session,
                target,
                implementation,
                replace,
            } => {
                let result = result.and_then(|runtime| {
                    self.place_opened(&target, *runtime, implementation, replace)
                });
                for waiter in self.opening_sessions.remove(&session).unwrap_or_default() {
                    self.report_placement(waiter, result.clone());
                }
                self.report_placement(target, result);
            }
        }
    }

    fn place_new_tab(&mut self, mut runtime: SessionRuntime, tab: NewTab, warning: Option<String>) {
        let tab = match tab {
            NewTab::ReplacingDeleted { id, reply } if self.sessions.len() > 1 => {
                self.retire_opened(runtime);
                return self.handle_session_request(SessionRequest::Delete { id }, reply);
            }
            tab => tab,
        };
        if let Some(warning) = warning {
            runtime.app.notify(Notice::warn(warning));
        }
        self.finish_new_tab(runtime, tab);
    }

    /// Installs a runtime opened off the loop at {target}. When the tab it
    /// was meant for is no longer blank, or gone while only a blank tab was
    /// to be taken, it opens as a tab of its own; when that tab is gone or
    /// lost its lease otherwise, it is parked again.
    fn place_opened(
        &mut self,
        target: &RuntimeTarget,
        runtime: SessionRuntime,
        implementation: Option<String>,
        replace: bool,
    ) -> Result<(), String> {
        let replaced = match target {
            RuntimeTarget::Replace {
                runtime: old, kind, ..
            } if replace => match self.runtime_position(old) {
                Some(idx) => Some((idx, *kind)),
                None if kind.is_some() => {
                    self.retire_opened(runtime);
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
            self.retire_opened(runtime);
            return Err(LOCK_LOST_REPLACEMENT_ERR.into());
        }
        if kind.is_none() && !self.blank_and_idle(idx) {
            self.place_as_tab(runtime);
            return Ok(());
        }
        if let Some(open) = self.position(runtime.id()).filter(|open| *open != idx) {
            self.retire_opened(runtime);
            self.set_focused(open);
            return Ok(());
        }
        let draft = self.sessions[idx].app.input_box.buffer.value().to_owned();
        let old = install_runtime(&mut self.sessions[idx], runtime);
        self.finish_replacement(idx, old, kind.as_ref(), implementation)?;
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
            Some(idx) => {
                self.retire_opened(runtime);
                idx
            }
            None => self.push_runtime(runtime),
        };
        self.set_focused(idx);
    }

    /// Reports {target} with the open of {session} already in flight, which
    /// focuses it once it lands, instead of opening the session twice.
    fn attach_to_opening(&mut self, session: MakimaId, target: &RuntimeTarget) -> bool {
        let Some(waiters) = self.opening_sessions.get_mut(&session) else {
            return false;
        };
        waiters.push(target.clone());
        true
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
            && let Some(idx) = self.runtime_position(runtime)
        {
            self.sessions[idx].app.replacement_pending = false;
        }
    }

    /// Parks a runtime opened off the loop that has nowhere to go. An existing
    /// session, or an approved plan's implementation, stays in the session
    /// list; an empty one was never saved, so none is left behind.
    pub(super) fn retire_opened(&mut self, runtime: SessionRuntime) {
        self.retire_in_background(Some(runtime.checkpoint.clone()), runtime.park());
    }

    /// Everything after the runtime at {idx} replaced {old}: the old one
    /// retires off the loop, a linked session submits its implementation
    /// prompt, and a reset tells plugins.
    fn finish_replacement(
        &mut self,
        idx: usize,
        mut old: SessionRuntime,
        kind: Option<&SessionReplacementKind>,
        implementation: Option<String>,
    ) -> Result<(), String> {
        self.sync_orchestration();
        self.sessions[idx].activate_deferred();
        let reset_journal = matches!(kind, Some(SessionReplacementKind::Reset { .. }))
            .then(|| old.handles.manager_and_root().0.journal());
        let writer = old.checkpoint.clone();
        if matches!(kind, Some(SessionReplacementKind::Planning)) {
            old.save_drafts();
            self.retire_in_background(Some(writer), old.park());
        } else {
            let retirement = self.retire_runtime(idx, old, ());
            self.retire_in_background(Some(writer), retirement);
        }
        if let Some(message) = implementation {
            let runtime = &mut self.sessions[idx];
            runtime.app.input_box.set_input(String::new());
            runtime.app.persist_input();
            match runtime.submit_text(message)? {
                SubmitOutcome::Started(actions) => self.dispatch(idx, actions),
                SubmitOutcome::Queued => {}
                SubmitOutcome::Rejected(error) => return Err(error),
            }
            let model = self.sessions[idx].app.root_config().model.id.clone();
            self.sessions[idx].app.record_recent_model(&model);
        }
        if let Some(journal) = reset_journal {
            journal.invalidate_state_access();
        }
        match kind {
            Some(SessionReplacementKind::Reset { ended_id }) => {
                self.fire_session_reset(idx, *ended_id)
            }
            Some(SessionReplacementKind::Linked | SessionReplacementKind::Planning) => {}
            #[cfg(test)]
            Some(SessionReplacementKind::Load) => {}
            None => {}
        }
        Ok(())
    }

    /// Whether the session at {idx} holds nothing worth keeping, so a stored
    /// session may take its tab: idle, nothing queued, no messages or draft.
    /// The input box is read too, as a draft typed since the last frame has
    /// not reached the session yet.
    pub(super) fn blank_and_idle(&self, idx: usize) -> bool {
        let session = &self.sessions[idx];
        let (manager, root) = session.handles.manager_and_root();
        let actor_idle = manager.actor(root).is_ok_and(|actor| {
            let snapshot = actor.snapshot();
            snapshot.status == makima_agent::actor::ActorStatus::Idle && snapshot.queued == 0
        });
        session.quiescent()
            && actor_idle
            && !session.app.replacement_pending
            && session.app.is_blank()
            && manager.journal().snapshot().posts.is_empty()
            && session.app.input_box.buffer.value().is_empty()
    }

    pub(super) fn report_placement(&mut self, target: RuntimeTarget, result: Result<(), String>) {
        self.end_replacement_hold(&target);
        match target {
            RuntimeTarget::Open { reply }
            | RuntimeTarget::Replace {
                reply: Some(reply), ..
            } => {
                let _ = reply.send(result.map(|()| json!(true)));
            }
            RuntimeTarget::Replace {
                runtime,
                reply: None,
                ..
            } => {
                if let Err(error) = result {
                    let idx = self.runtime_position(&runtime).unwrap_or(self.focused);
                    self.sessions[idx].app.notify(Notice::error(error));
                }
            }
        }
    }

    pub(super) fn runtime_position(&self, runtime: &ActorIdentity) -> Option<usize> {
        self.sessions
            .iter()
            .position(|session| session.handles.identity() == *runtime)
    }

    #[cfg(test)]
    pub(super) fn replace_prepared_runtime(
        &mut self,
        idx: usize,
        prepared: super::PreparedSessionRuntime,
    ) -> Result<(), String> {
        let old = replace_session_runtime(&mut self.sessions[idx], prepared, &self.ctx.model_slot)?;
        self.finish_replacement(idx, old, None, None)
    }

    /// Retains the outgoing lease until agent shutdown and the final writer drain.
    pub(super) fn retire_runtime(
        &self,
        idx: usize,
        mut old: SessionRuntime,
        held: impl Send + 'static,
    ) -> impl Future<Output = ()> + Send + 'static {
        old.cancel_background_work();
        let SessionRuntime {
            mut app,
            handles,
            coordinator,
            checkpoint,
            session_lock,
            lock_lost,
            ..
        } = old;
        drain_session_tool_lifecycles(std::iter::once(&handles));
        let manager = handles.manager_and_root().0;
        manager.retire_plugin_session();
        let journal = manager.journal();
        let offload = handles.offload.clone();
        let storage = self.ctx.storage.clone();
        let retired_id = app.state.projection.id;
        let successor = &self.sessions[idx].app.state.projection;
        let replaced_session = retired_id != successor.id;
        // An approved plan's implementation links back to its planning session.
        let linked = successor
            .parent()
            .is_some_and(|parent| parent.session == retired_id);
        if replaced_session && !lock_lost {
            app.persist_input();
        }
        let ended_conversation = replaced_session
            .then(|| handles.history.load().conversation.clone())
            .flatten()
            .filter(|conversation| conversation.sent.is_some())
            .map(|conversation| {
                (
                    Arc::clone(&app.root_config().settings.provider),
                    conversation.id,
                )
            });
        drop(app);
        let shutdown = handles.suspend();
        async move {
            shutdown.await;
            if !lock_lost
                && session_lock.is_some()
                && let Err(error) = bounded_session_op(
                    async { checkpoint.drain().await.map_err(|error| error.to_string()) },
                    AGENT_SHUTDOWN_TIMEOUT,
                )
                .await
            {
                warn!(%error, "old session writer drain failed");
            }
            if replaced_session && !linked && !lock_lost && journal.emptied() {
                let discarded = discard_session(storage, retired_id, session_lock, offload);
                if let Err(error) = discarded.await {
                    warn!(id = %retired_id, %error, "emptied session could not be deleted");
                }
            } else if let Err(error) = release_when_saved(&checkpoint, session_lock).await {
                warn!(%error, "old session lock release failed");
            }
            drop(held);
            if replaced_session {
                if let Some((provider, conversation_id)) = ended_conversation {
                    end_conversation_detached(&provider, conversation_id, ConversationEnd::Closed);
                }
                close_coordinator(&coordinator).await;
            }
        }
    }

    pub(super) fn fire_session_reset(&self, idx: usize, ended_id: MakimaId) {
        self.sessions[idx]
            .app
            .lua_event_handle
            .fire_autocmd("SessionReset", json!({ "session_id": ended_id }));
    }

    /// Returns to a live planning session at once; a stored one loads off
    /// the loop and lands in [`Self::complete_back_to_planning`].
    pub(super) fn back_to_planning(&mut self, idx: usize, id: MakimaId) {
        self.sessions[idx].app.persist_input();
        if self.focus_live_planning(idx, id) {
            return;
        }
        let runtime = self.sessions[idx].handles.identity();
        let storage = self.ctx.storage.clone();
        let internal_tx = self.internal_tx.clone();
        smol::unblock(move || {
            let result = AppSession::load(id, &storage).map(Box::new);
            let _ = internal_tx.send(InternalEvent::PlanningLoaded {
                runtime,
                id,
                result,
            });
        })
        .detach();
    }

    pub(super) fn complete_back_to_planning(
        &mut self,
        runtime: &ActorIdentity,
        id: MakimaId,
        result: Result<Box<AppSession>, SessionError>,
    ) {
        let Some(idx) = self.runtime_position(runtime) else {
            return;
        };
        if self.focus_live_planning(idx, id) {
            return;
        }
        match result {
            Ok(session) => self.request_replacement(
                idx,
                SessionReplacementRequest {
                    session: *session,
                    kind: SessionReplacementKind::Planning,
                    provider: None,
                },
            ),
            Err(error) if session_store_disconnected(&error) => self.sessions[idx]
                .app
                .notify(Notice::error(disconnected_flash(LOAD_PLANNING_ACTION))),
            Err(error) => self.sessions[idx]
                .app
                .notify(Notice::error(error.to_string())),
        }
    }

    fn focus_live_planning(&mut self, idx: usize, id: MakimaId) -> bool {
        let Some(parent) = self.position(id) else {
            return false;
        };
        self.set_focused(parent);
        let old = self.remove_runtime(idx);
        self.retire_in_background(Some(old.checkpoint.clone()), old.park());
        true
    }

    /// A reset first reads the saved defaults off the loop and goes on in
    /// [`Self::complete_reset_defaults`].
    /// The tab holds typed prompts from here on, until the replacement lands
    /// or fails; a second replacement meanwhile is refused.
    pub(super) fn request_replacement(&mut self, idx: usize, request: SessionReplacementRequest) {
        let app = &mut self.sessions[idx].app;
        if app.replacement_pending {
            return app.notify(Notice::warn(REPLACEMENT_IN_PROGRESS));
        }
        app.replacement_pending = true;
        if matches!(request.kind, SessionReplacementKind::Reset { .. }) {
            let runtime = self.sessions[idx].handles.identity();
            let storage = self.ctx.storage.clone();
            let internal_tx = self.internal_tx.clone();
            smol::unblock(move || {
                let defaults = DefaultsStore::shared(&storage).current();
                let _ = internal_tx.send(InternalEvent::ResetDefaultsRead {
                    runtime,
                    request: Box::new(request),
                    defaults,
                });
            })
            .detach();
            return;
        }
        self.replace_with(idx, request, None);
    }

    pub(super) fn complete_reset_defaults(
        &mut self,
        runtime: &ActorIdentity,
        mut request: SessionReplacementRequest,
        defaults: SavedDefaults,
    ) {
        let Some(idx) = self.runtime_position(runtime) else {
            return;
        };
        if let Some(saved) = self.ctx.usable_model(defaults.model) {
            request.session.model = saved.id;
        }
        self.replace_with(idx, request, defaults.thinking);
    }

    fn replace_with(
        &mut self,
        idx: usize,
        request: SessionReplacementRequest,
        saved_thinking: Option<StoredThinking>,
    ) {
        let SessionReplacementRequest {
            session,
            kind,
            provider,
        } = request;
        if let Err(error) = ensure_replacement_lock_available(&self.sessions[idx], session.id) {
            self.sessions[idx].app.replacement_pending = false;
            self.sessions[idx].app.notify(Notice::error(error));
            return;
        }
        let target = RuntimeTarget::Replace {
            runtime: self.sessions[idx].handles.identity(),
            kind: Some(kind),
            reply: None,
            saved_thinking,
        };
        if let Some(provider) = provider {
            self.place_runtime(target, session, Some(provider));
        } else {
            self.bring_up(target, session);
        }
    }

    pub(super) fn set_focused(&mut self, next: usize) {
        self.sessions[self.focused].save_drafts();
        assign_session_focus(
            &mut self.sessions[self.focused].app,
            &mut self.focused,
            next,
        );
    }

    /// Focus a live session, or load a stored one off the loop and bring it
    /// up in [`Self::complete_focus`].
    pub(super) fn request_focus(&mut self, id: MakimaId, reply: flume::Sender<UiReply>) {
        if let Some(i) = self.position(id) {
            self.set_focused(i);
            let _ = reply.send(Ok(json!(true)));
            return;
        }
        let storage = self.ctx.storage.clone();
        let internal_tx = self.internal_tx.clone();
        smol::unblock(move || {
            let result = load_for_focus(&storage, id);
            let _ = internal_tx.send(InternalEvent::FocusLoaded { id, reply, result });
        })
        .detach();
    }

    /// Brings a loaded session up in place when the focused session is a
    /// blank idle one (nothing worth keeping), otherwise as a new runtime so
    /// the session you came from stays live. A stored session from another
    /// directory, or one held open by a live process elsewhere, is rejected.
    pub(super) fn complete_focus(
        &mut self,
        id: MakimaId,
        reply: flume::Sender<UiReply>,
        result: Result<(Box<AppSession>, bool), StoreFailure>,
    ) {
        if let Some(i) = self.position(id) {
            self.set_focused(i);
            let _ = reply.send(Ok(json!(true)));
            return;
        }
        let (session, open_elsewhere) = match result {
            Ok(loaded) => loaded,
            Err(failure) => {
                if failure.disconnected {
                    self.focused_app()
                        .notify(Notice::error(failure.message.clone()));
                }
                let _ = reply.send(Err(failure.message));
                return;
            }
        };
        if let Some(block) =
            session_lock::resume_block(&session.cwd, &self.ctx.workspace_cwd, open_elsewhere)
        {
            let _ = reply.send(Err(block.to_string()));
            return;
        }
        let target = if self.blank_and_idle(self.focused) {
            let current = &self.sessions[self.focused];
            if current.lock_lost {
                let _ = reply.send(Err(LOCK_LOST_REPLACEMENT_ERR.into()));
                return;
            }
            let runtime = current.handles.identity();
            self.sessions[self.focused].app.persist_input();
            RuntimeTarget::Replace {
                runtime,
                kind: None,
                reply: Some(reply),
                saved_thinking: None,
            }
        } else {
            RuntimeTarget::Open { reply }
        };
        self.bring_up(target, *session);
    }
}

/// What an open that failed tells the user: while the store is out of reach,
/// which step the outage stopped rather than the bare store error, which
/// reads like the bar's own storage notice. Blocking.
fn open_failure(storage: &StateDir, opening: &Opening, error: &Report) -> String {
    let disconnected = storage
        .store()
        .is_ok_and(|store| matches!(store.status(), StoreStatus::Disconnected { .. }));
    if !disconnected {
        return error.to_string();
    }
    let action = match opening {
        Opening::NewTab { .. } => NEW_TAB_ACTION,
        Opening::Placed {
            target:
                RuntimeTarget::Replace {
                    kind: Some(SessionReplacementKind::Reset { .. }),
                    ..
                },
            ..
        } => NEW_SESSION_ACTION,
        Opening::Placed { .. } => OPEN_SESSION_ACTION,
    };
    disconnected_flash(action)
}

/// Blocking: the stored session and whether a live process elsewhere holds it.
fn load_for_focus(
    storage: &StateDir,
    id: MakimaId,
) -> Result<(Box<AppSession>, bool), StoreFailure> {
    let session = AppSession::load(id, storage).map_err(|error| {
        StoreFailure::new(
            session_store_disconnected(&error),
            LOAD_FOCUS_ACTION,
            || format!("Failed to load session: {error}"),
        )
    })?;
    let open_elsewhere = session_lock::open_elsewhere(storage, &id).map_err(|error| {
        StoreFailure::new(
            matches!(error, StoreError::Disconnected),
            LOAD_FOCUS_ACTION,
            || format!("{FOCUS_CHECK_FAILED}: {error}"),
        )
    })?;
    Ok((Box::new(session), open_elsewhere))
}
