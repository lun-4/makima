use makima_domain::LockExt;
use std::future::Future;
use std::iter;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};

use color_eyre::Result;

use makima_agent::config_change::ConfigChangeError;
use makima_agent::end_conversation_detached;
use makima_agent::session::recovery::OpenModel;
use makima_agent::session::{PrepareOptions, ResetSeed};
use makima_lua::{SessionRequest, UiReply};
use makima_providers::provider::Provider;
use makima_providers::{ConversationEnd, PreparedProvider};
use makima_storage::id::MakimaId;
use makima_storage::session_lock::{self};
use serde_json::json;
use tracing::warn;

use crate::AppSession;
use crate::agent::ProviderSlot;
use crate::app::SubmitOutcome;
use crate::components::{SessionReplacementKind, SessionReplacementRequest};

use super::{
    AGENT_SHUTDOWN_TIMEOUT, EventLoop, InternalEvent, LOCK_LOST_REPLACEMENT_ERR,
    LOCK_UNAVAILABLE_REPLACEMENT_ERR, LockSettlement, PreparedSessionRuntime, RUNTIME_GONE_ERR,
    RenewingDeletionLease, RuntimeTarget, SessionRuntime, SpawnCtx, assign_session_focus,
    bounded_session_op, drain_session_tool_lifecycles, ensure_replacement_lock_available,
    release_lock_state, replace_session_runtime, settle_lock_state,
};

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
        AppSession::new(&current.model.spec(), cwd),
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
    /// non-empty.
    pub(super) fn remove_runtime(&mut self, idx: usize) -> SessionRuntime {
        let mut rt = self.sessions.remove(idx);
        drain_session_tool_lifecycles(std::iter::once(&rt.handles));
        rt.handles.manager_and_root().0.retire_plugin_session();
        rt.cancel_background_work();
        if let Err(error) = release_lock_state(rt.session_lock.take()) {
            warn!(id = %rt.id(), %error, "session lock release failed");
        }
        if idx < self.focused {
            self.focused -= 1;
        } else if idx == self.focused {
            self.focused = idx.min(self.sessions.len().saturating_sub(1));
        }
        rt
    }

    pub(super) fn discard_rejected_runtime(
        &self,
        runtime: SessionRuntime,
        error: String,
        reply: flume::Sender<UiReply>,
    ) {
        let sessions_dir = self.ctx.sessions_dir.clone();
        smol::spawn(async move {
            let id = runtime.id();
            let SessionRuntime {
                app,
                handles,
                coordinator,
                session_lock,
                ..
            } = runtime;
            coordinator.retire();
            drop(app);
            handles.shutdown().await;
            let _ = coordinator.close().await;
            let cleanup = match settle_lock_state(session_lock, AGENT_SHUTDOWN_TIMEOUT) {
                LockSettlement::Held(lease) => {
                    let lease = RenewingDeletionLease::new(lease);
                    let guard = lease.publication_guard();
                    let result = smol::unblock(move || {
                        makima_agent::session::writer::forget(&sessions_dir, id)
                            .map_err(|error| error.to_string())?;
                        guard
                            .publish(|| makima_agent::session::writer::delete(&sessions_dir, id))
                            .map_err(|error| error.to_string())?
                            .ok_or_else(|| LOCK_LOST_REPLACEMENT_ERR.to_owned())?
                            .map_err(|error| error.to_string())
                    })
                    .await;
                    drop(lease);
                    result
                }
                _ => Err(LOCK_UNAVAILABLE_REPLACEMENT_ERR.into()),
            };
            let error = match cleanup {
                Ok(()) => error,
                Err(cleanup) => format!("{error}; new-session cleanup failed: {cleanup}"),
            };
            let _ = reply.send(Err(error));
        })
        .detach();
    }

    /// A blank tab starts on the saved default model, reusing the provider of
    /// a tab already on it (the focused one first); without a usable saved
    /// default it takes the focused tab's model. No provider means none is
    /// prepared for that model yet.
    pub(super) fn blank_seed(&self) -> (AppSession, Option<PreparedProvider>) {
        let cwd = &self.ctx.workspace_cwd;
        let from_slot = |slot: &ProviderSlot| {
            let (session, provider) = new_session_from_slot(slot, cwd);
            (session, Some(provider))
        };
        match self.ctx.saved_model().map(|model| model.spec()) {
            None => from_slot(self.focused_model_slot()),
            Some(spec) => iter::once(self.focused_model_slot())
                .chain(self.sessions.iter().map(|rt| &rt.model_slot))
                .chain(iter::once(&self.ctx.model_slot))
                .find(|slot| slot.load().model.spec() == spec)
                .map_or_else(
                    || (AppSession::new(&spec, cwd), None),
                    |slot| from_slot(slot),
                ),
        }
    }

    /// Prepares the provider of a blank tab's model off the loop, which keeps
    /// rendering and taking input meanwhile, then opens the tab.
    pub(super) fn prepare_new_tab(&self, session: AppSession, tab: NewTab) {
        let spec = Arc::<str>::from(session.model.as_str());
        let prepare = Arc::clone(&self.ctx.prepare_provider);
        let internal_tx = self.internal_tx.clone();
        smol::spawn(async move {
            let result = prepare(spec).await;
            let _ = internal_tx.send(InternalEvent::NewTabPrepared {
                session: Box::new(session),
                tab,
                result,
            });
        })
        .detach();
    }

    /// Opens a blank tab now when its provider is at hand, else once it is
    /// prepared off the loop.
    pub(super) fn open_new_tab(&mut self, tab: NewTab) {
        let (session, provider) = self.blank_seed();
        if provider.is_none() && session.model != self.ctx.model_slot.load().model.spec() {
            return self.prepare_new_tab(session, tab);
        }
        match self.ctx.spawn_runtime_with_provider(session, provider) {
            Ok(runtime) => self.finish_new_tab(runtime, tab),
            Err(error) => {
                let _ = tab.reply().send(Err(error.to_string()));
            }
        }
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
                let startup = self.ctx.model_slot.load().model.spec();
                let warning = format!(
                    "failed to prepare {}: {error}; using {startup}",
                    session.model
                );
                (
                    AppSession::new(&startup, &self.ctx.workspace_cwd),
                    None,
                    Some(warning),
                )
            }
        };
        match self.ctx.spawn_runtime_with_provider(session, provider) {
            Ok(mut runtime) => {
                if let Some(warning) = warning {
                    runtime.app.flash(warning);
                }
                self.finish_new_tab(runtime, tab);
            }
            Err(error) => {
                let _ = tab.reply().send(Err(error.to_string()));
            }
        }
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

    pub(super) fn push_runtime(&mut self, rt: SessionRuntime) -> usize {
        if self.pending_status_invalidation.is_some() {
            rt.app
                .suppress_status_content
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
        if selected.spec() == startup.spec() {
            let result = self.place_runtime(&target, session, None);
            return self.report_placement(target, result);
        }
        let spec = Arc::<str>::from(selected.spec());
        let prepare = Arc::clone(&self.ctx.prepare_provider);
        let internal_tx = self.internal_tx.clone();
        smol::spawn(async move {
            let result = prepare(Arc::clone(&spec))
                .await
                .map_err(|error| (spec, error));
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
        result: Result<PreparedProvider, (Arc<str>, ConfigChangeError)>,
    ) {
        let result = match result {
            Ok(provider) => self.place_runtime(&target, session, Some(provider)),
            Err((spec, error)) => {
                // The checkpoint may have changed since prefetch. Reuse the error
                // only if shared preparation selects the same model under its lease.
                let mut ctx = self.ctx.clone();
                let prepare = Arc::clone(&ctx.prepare_provider);
                let failure = Mutex::new(Some(error));
                ctx.prepare_provider = Arc::new(move |selected| {
                    if selected == spec
                        && let Some(error) = failure.lock_unpoisoned().take()
                    {
                        return Box::pin(async move { Err(error) });
                    }
                    prepare(selected)
                });
                self.place_runtime_with(&ctx, &target, session, None)
            }
        };
        self.report_placement(target, result);
    }

    pub(super) fn place_runtime(
        &mut self,
        target: &RuntimeTarget,
        session: AppSession,
        provider: Option<PreparedProvider>,
    ) -> Result<(), String> {
        self.place_runtime_with(&self.ctx.clone(), target, session, provider)
    }

    pub(super) fn place_runtime_with(
        &mut self,
        ctx: &SpawnCtx,
        target: &RuntimeTarget,
        session: AppSession,
        provider: Option<PreparedProvider>,
    ) -> Result<(), String> {
        let (runtime, kind) = match target {
            RuntimeTarget::Open { .. } => return self.open_runtime(ctx, session, provider),
            RuntimeTarget::Replace { runtime, kind, .. } => (runtime, kind),
        };
        let idx = self.runtime_position(runtime).ok_or(RUNTIME_GONE_ERR)?;
        // Taking a blank tab was decided before the model was prepared; the
        // user may have typed or started work there since, so look again.
        if kind.is_none() && !self.blank_and_idle(idx) {
            return self.open_runtime(ctx, session, provider);
        }
        if self.sessions[idx].lock_lost {
            return Err(LOCK_LOST_REPLACEMENT_ERR.into());
        }
        let implementation = matches!(kind, Some(SessionReplacementKind::Linked))
            .then(|| session.meta.input_draft.clone())
            .flatten();
        let prepared = if matches!(kind, Some(SessionReplacementKind::Reset { .. })) {
            let runtime = &self.sessions[idx];
            let reset =
                ResetSeed::from_root(runtime.handles.session.root(), &runtime.app.permissions)
                    .map_err(|error| error.to_string())?
                    .with_session(session.clone());
            let reset = ctx.on_saved_defaults(reset, &session.model, provider.as_ref());
            ctx.prepare_runtime_with_options(
                session,
                provider,
                PrepareOptions {
                    permission_base: Some(Arc::clone(&runtime.app.permissions)),
                    reset: Some(reset),
                    expected_cwd: Some(self.ctx.workspace_cwd.clone()),
                    ..Default::default()
                },
                None,
            )
            .map_err(|error| error.to_string())?
        } else {
            ctx.prepare_replacement_runtime(session, provider, &self.sessions[idx])?
        };
        let reset_journal = matches!(kind, Some(SessionReplacementKind::Reset { .. }))
            .then(|| self.sessions[idx].handles.manager_and_root().0.journal());
        if matches!(kind, Some(SessionReplacementKind::Planning)) {
            let mut old =
                replace_session_runtime(&mut self.sessions[idx], prepared, &self.ctx.model_slot)?;
            self.sync_orchestration();
            self.sessions[idx].activate_deferred();
            old.cancel_background_work();
            smol::spawn(async move {
                let SessionRuntime {
                    handles,
                    coordinator,
                    session_lock,
                    checkpoint,
                    ..
                } = old;
                handles.suspend().await;
                if let Err(error) = checkpoint.drain().await {
                    warn!(%error, "planning switch writer drain failed");
                }
                let _ = coordinator.close().await;
                if let Err(error) = release_lock_state(session_lock) {
                    warn!(%error, "planning switch lock release failed");
                }
            })
            .detach();
        } else {
            self.replace_prepared_runtime(idx, prepared)?;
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
            let spec = self.sessions[idx].app.root_config().model.spec();
            self.sessions[idx].app.record_recent_model(&spec);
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

    pub(super) fn open_runtime(
        &mut self,
        ctx: &SpawnCtx,
        session: AppSession,
        provider: Option<PreparedProvider>,
    ) -> Result<(), String> {
        if let Some(idx) = self.position(session.id) {
            self.set_focused(idx);
            return Ok(());
        }
        let runtime = ctx
            .prepare_runtime_with_provider(session, provider)
            .and_then(|prepared| prepared.activate(&ctx.model_slot, None))
            .map_err(|error| error.to_string())?;
        let idx = self.push_runtime(runtime);
        self.set_focused(idx);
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
            && !session.app.has_content()
            && manager.journal().snapshot().posts.is_empty()
            && session.app.input_box.buffer.value().is_empty()
    }

    pub(super) fn report_placement(&mut self, target: RuntimeTarget, result: Result<(), String>) {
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
                    self.sessions[idx].app.flash(error);
                }
            }
        }
    }

    pub(super) fn runtime_position(&self, runtime: &Arc<()>) -> Option<usize> {
        self.sessions
            .iter()
            .position(|session| Arc::ptr_eq(runtime, &session.handles.identity()))
    }

    pub(super) fn replace_prepared_runtime(
        &mut self,
        idx: usize,
        prepared: PreparedSessionRuntime,
    ) -> Result<(), String> {
        let old = replace_session_runtime(&mut self.sessions[idx], prepared, &self.ctx.model_slot)?;
        self.sync_orchestration();
        self.sessions[idx].activate_deferred();
        smol::spawn(self.retire_runtime(idx, old, ())).detach();
        Ok(())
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
        handles.manager_and_root().0.retire_plugin_session();
        let retired_id = app.state.projection.id;
        let replaced_session = retired_id != self.sessions[idx].id();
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
        let shutdown = handles.shutdown();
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
            if let Err(error) = smol::unblock(move || release_lock_state(session_lock)).await {
                warn!(%error, "old session lock release failed");
            }
            drop(held);
            if replaced_session {
                if let Some((provider, conversation_id)) = ended_conversation {
                    end_conversation_detached(&provider, conversation_id, ConversationEnd::Closed);
                }
                let _ = coordinator.close().await;
            }
        }
    }

    pub(super) fn fire_session_reset(&self, idx: usize, ended_id: MakimaId) {
        self.sessions[idx]
            .app
            .lua_event_handle
            .fire_autocmd("SessionReset", json!({ "session_id": ended_id }));
    }

    pub(super) fn back_to_planning(&mut self, idx: usize, id: MakimaId) {
        self.sessions[idx].app.persist_input();
        if let Some(parent) = self.position(id) {
            self.set_focused(parent);
            let session_lock = self.sessions[idx].session_lock.take();
            let old = self.remove_runtime(idx);
            smol::spawn(async move {
                old.handles.suspend().await;
                if let Err(error) = old.checkpoint.drain().await {
                    warn!(%error, "planning switch writer drain failed");
                }
                let _ = old.coordinator.close().await;
                if let Err(error) = release_lock_state(session_lock) {
                    warn!(%error, "planning switch lock release failed");
                }
            })
            .detach();
            return;
        }
        match AppSession::load(id, &self.ctx.storage) {
            Ok(session) => self.request_replacement(
                idx,
                SessionReplacementRequest {
                    session,
                    kind: SessionReplacementKind::Planning,
                    provider: None,
                },
            ),
            Err(error) => self.sessions[idx].app.flash(error.to_string()),
        }
    }

    pub(super) fn request_replacement(&mut self, idx: usize, request: SessionReplacementRequest) {
        let SessionReplacementRequest {
            mut session,
            kind,
            provider,
        } = request;
        if matches!(kind, SessionReplacementKind::Reset { .. })
            && let Some(saved) = self.ctx.saved_model()
        {
            session.model = saved.spec();
        }
        if let Err(error) = ensure_replacement_lock_available(&self.sessions[idx], session.id) {
            self.sessions[idx].app.flash(error.into());
            return;
        }
        let target = RuntimeTarget::Replace {
            runtime: self.sessions[idx].handles.identity(),
            kind: Some(kind),
            reply: None,
        };
        if let Some(provider) = provider {
            let result = self.place_runtime(&target, session, Some(provider));
            self.report_placement(target, result);
        } else {
            self.bring_up(target, session);
        }
    }

    pub(super) fn set_focused(&mut self, next: usize) {
        assign_session_focus(
            &mut self.sessions[self.focused].app,
            &mut self.focused,
            next,
        );
    }

    /// Focus a live session, or bring a stored one up: in place when the
    /// focused session is a blank idle one (nothing worth keeping), otherwise
    /// as a new runtime so the session you came from stays live. A stored
    /// session from another directory, or one held open by a live process
    /// elsewhere, is rejected.
    pub(super) fn focus_session(&mut self, id: MakimaId, reply: flume::Sender<UiReply>) {
        if let Err(error) = self.request_focus(id, reply.clone()) {
            let _ = reply.send(Err(error));
        }
    }

    pub(super) fn request_focus(
        &mut self,
        id: MakimaId,
        reply: flume::Sender<UiReply>,
    ) -> Result<(), String> {
        if let Some(i) = self.position(id) {
            self.set_focused(i);
            let _ = reply.send(Ok(json!(true)));
            return Ok(());
        }
        let session = AppSession::load(id, &self.ctx.storage)
            .map_err(|e| format!("Failed to load session: {e}"))?;
        let open_elsewhere = session_lock::open_elsewhere(&self.sessions_dir, &id);
        if let Some(block) =
            session_lock::resume_block(&session.cwd, &self.ctx.workspace_cwd, open_elsewhere)
        {
            return Err(block.to_string());
        }
        let target = if self.blank_and_idle(self.focused) {
            let current = &self.sessions[self.focused];
            if current.lock_lost {
                return Err(LOCK_LOST_REPLACEMENT_ERR.into());
            }
            let runtime = current.handles.identity();
            self.sessions[self.focused].app.persist_input();
            RuntimeTarget::Replace {
                runtime,
                kind: None,
                reply: Some(reply),
            }
        } else {
            RuntimeTarget::Open { reply }
        };
        self.bring_up(target, session);
        Ok(())
    }
}
