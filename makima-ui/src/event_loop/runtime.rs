use std::future::Future;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use color_eyre::Result;
use color_eyre::eyre::eyre;

use arc_swap::ArcSwap;
use makima_agent::actor::{ActorIdentity, ConfigCommit, ToolLifecycleTrigger};
use makima_agent::session::coordinator::{SessionCoordinatorError, SessionCoordinatorHandle};
use makima_agent::session::{PreparedSession, SessionPersistence};
use makima_agent::{AgentRef, CancelToken, CancelTrigger, McpHandle};
use makima_domain::StoredThinking;
use makima_domain::id::MakimaId;
use makima_lua::{
    AgentLifecycle, InputState, Prompt, PromptWhen, SessionServices, SessionSource, TurnStatus,
    UiReply,
};
use makima_providers::PreparedProvider;
use makima_storage::StorageError;
use makima_storage::plugin_session::PluginSession;
use makima_storage::session_lock::{ClaimedSessionLock, SessionPublicationGuard};
use makima_storage::sessions::SessionError;
use makima_storage::store::StoreError;
use tracing::warn;

use crate::agent::{ProviderSlot, RuntimeChannels};
use crate::app::{App, Msg, Notice, PreparedApp, SubmitOutcome};
use crate::app::{EMPTY_PROMPT_ERR, REPLACEMENT_IN_PROGRESS};
use crate::components::{Action, SessionReplacementKind};
use crate::repaint::Dirty;

use super::views::ViewFlags;
use super::{
    AGENT_SHUTDOWN_TIMEOUT, LOCK_LOST_REPLACEMENT_ERR, LOCK_UNAVAILABLE_REPLACEMENT_ERR,
    NOT_LIVE_ERR, PendingPlanApproval, RunNotificationState, SESSION_OP_TIMEOUT, SessionLockState,
    SessionStatus, release_lock_state, release_when_saved, stop_runtime_after_recovery_failure,
};

pub(super) const SESSION_OP_TIMEOUT_ERR: &str = "session operation timed out";
pub(super) const STORAGE_DISCONNECTED_FLASH: &str = "storage disconnected";
pub(super) const CONFIRM_OWNERSHIP_ACTION: &str = "confirm this process still owns the session";

/// A store failure an operation run off the loop hands back to it.
#[derive(Debug)]
pub(super) struct StoreFailure {
    pub(super) message: String,
    pub(super) disconnected: bool,
}

impl StoreFailure {
    /// A disconnected store reads the same whatever failed, naming {action}.
    pub(super) fn new(disconnected: bool, action: &str, message: impl FnOnce() -> String) -> Self {
        let message = if disconnected {
            disconnected_flash(action)
        } else {
            message()
        };
        Self {
            message,
            disconnected,
        }
    }
}

pub(super) fn disconnected_flash(action: &str) -> String {
    format!("{STORAGE_DISCONNECTED_FLASH}: could not {action}")
}

pub(super) fn session_store_disconnected(error: &SessionError) -> bool {
    matches!(
        error,
        SessionError::Store(StoreError::Disconnected)
            | SessionError::Storage(StorageError::Store(StoreError::Disconnected))
    )
}

pub(super) fn rollback_startup_runtimes(mut runtimes: Vec<SessionRuntime>) {
    for runtime in &mut runtimes {
        runtime.cancel_background_work();
        if let Err(error) = release_lock_state(runtime.session_lock.take()) {
            warn!(id = %runtime.id(), %error, "startup rollback lock release failed");
        }
    }
    for runtime in runtimes {
        runtime.handles.suspend().detach();
    }
}

static NEXT_RUNTIME_GENERATION: AtomicU64 = AtomicU64::new(1);

/// Closes {coordinator}, waiting at most `SESSION_OP_TIMEOUT` for its loop to
/// finish. One already closed or retired has nothing left to wait for.
pub(super) async fn close_coordinator(coordinator: &SessionCoordinatorHandle) {
    let closed = bounded_session_op(
        async {
            match coordinator.close().await {
                Ok(()) | Err(SessionCoordinatorError::StaleSession(_)) => Ok(()),
                Err(error) => Err(error.to_string()),
            }
        },
        SESSION_OP_TIMEOUT,
    )
    .await;
    if let Err(error) = closed {
        warn!(%error, "session coordinator close failed");
    }
}

pub(super) struct CoordinatorRetirement(SessionCoordinatorHandle);

impl Drop for CoordinatorRetirement {
    fn drop(&mut self) {
        self.0.retire();
    }
}

/// Config commits held back until the projection has the records they wrote.
struct ConfigSync {
    commits: usize,
    synced: flume::Receiver<()>,
}

pub(super) struct SessionRuntime {
    pub(super) generation: u64,
    pub(super) lifetime_cancel: CancelToken,
    pub(super) lifetime_trigger: Option<CancelTrigger>,
    pub(super) config_commits: flume::Receiver<ConfigCommit>,
    /// The last root commit the app followed, so the next one can tell what
    /// changed.
    pub(super) projected_config: Option<ConfigCommit>,
    config_sync: Option<ConfigSync>,
    pub(super) app: App,
    pub(super) handles: RuntimeChannels,
    pub(super) model_slot: Arc<ProviderSlot>,
    pub(super) coordinator: SessionCoordinatorHandle,
    pub(super) checkpoint: SessionPersistence,
    pub(super) _coordinator_retirement: CoordinatorRetirement,
    pub(super) last_status: SessionStatus,
    pub(super) notifications: RunNotificationState,
    pub(super) session_lock: Option<SessionLockState>,
    pub(super) lock_lost: bool,
    /// The session was deleted in another makima while open here.
    pub(super) deleted: bool,
    pub(super) restore_pending: bool,
    pub(super) pending_approval: Option<PendingPlanApproval>,
    /// An update or tick may have changed what this session shows, so its
    /// views are compared again before the next publish.
    pub(super) view_dirty: bool,
    pub(super) view_flags: ViewFlags,
    #[cfg(test)]
    pub(super) test_storage: Option<tempfile::TempDir>,
}

/// Where a session goes once the model it needs is prepared.
#[derive(Clone)]
pub(super) enum RuntimeTarget {
    /// A new focused tab, answering the `makima.session.focus` that asked.
    Open { reply: flume::Sender<UiReply> },
    /// In place of the runtime `runtime` identifies.
    Replace {
        runtime: ActorIdentity,
        kind: Option<SessionReplacementKind>,
        reply: Option<flume::Sender<UiReply>>,
        /// A reset's saved default thinking, read off the loop.
        saved_thinking: Option<StoredThinking>,
    },
}

pub(super) struct PreparedSessionRuntime {
    pub(super) app: PreparedApp,
    pub(super) prepared: PreparedSession,
    pub(super) lease: Option<ClaimedSessionLock>,
    pub(super) model_slot: Arc<ProviderSlot>,
    pub(super) config_commits: flume::Receiver<ConfigCommit>,
    pub(super) cwd: Arc<ArcSwap<PathBuf>>,
    pub(super) mcp_handle: Option<McpHandle>,
    pub(super) provider: Option<PreparedProvider>,
    pub(super) resumed: bool,
    #[cfg(test)]
    pub(super) before_publish: Option<Box<dyn FnOnce() -> Result<(), String> + Send>>,
}

impl PreparedSessionRuntime {
    pub(super) fn take_lease(&mut self) -> Option<SessionLockState> {
        self.lease.take().map(SessionLockState::Held)
    }

    pub(super) fn activate(
        mut self,
        startup_model_slot: &ProviderSlot,
        session_lock: Option<SessionLockState>,
    ) -> Result<SessionRuntime> {
        let lock = session_lock.or_else(|| self.take_lease());
        self.publish(startup_model_slot, lock)
            .map_err(|(error, _)| eyre!(error))
    }

    pub(super) fn publish(
        self,
        startup_model_slot: &ProviderSlot,
        session_lock: Option<SessionLockState>,
    ) -> std::result::Result<SessionRuntime, (String, Option<SessionLockState>)> {
        let Some(guard) = session_lock
            .as_ref()
            .and_then(SessionLockState::publication_guard)
        else {
            return Err((LOCK_UNAVAILABLE_REPLACEMENT_ERR.into(), session_lock));
        };
        #[cfg(test)]
        if let Some(hook) = self.before_publish
            && let Err(error) = hook()
        {
            return Err((error, session_lock));
        }
        let checkpoint = self
            .prepared
            .session()
            .writer()
            .expect("persistent session");
        let prepared = self.prepared;
        let created = !prepared.session().was_existing();
        let probe = guard.clone();
        let port = self.app.app.lua_event_handle.clone();
        let published = smol::block_on(async move {
            validate_publication_guard(probe).await?;
            let session = prepared
                .publish()
                .await
                .map_err(|error| error.to_string())?;
            let client = port
                .open_session(
                    session.session_id.id().to_string(),
                    SessionSource::new(session.root().clone(), &session.events).with_services(
                        SessionServices {
                            mailbox: Some(session.mailbox().clone()),
                            config: session.template().config.clone(),
                            answers: session.answers.clone(),
                        },
                    ),
                )
                .await?;
            Ok::<_, String>((session, client))
        });
        let (session, client) = match published {
            Ok(published) => published,
            Err(error) => {
                // A session created here that failed to publish, as during
                // a store outage, must not land empty once the store is back.
                if created {
                    checkpoint.abandon();
                }
                return Err((error, session_lock));
            }
        };
        if let Some(provider) = self.provider {
            startup_model_slot.install(provider.model, provider.provider);
        }
        let coordinator = session.coordinator.clone();
        let handles = RuntimeChannels::new(session, client, self.cwd, self.mcp_handle);
        let mut app = self.app.activate();
        if let Some(binding) = PluginSession::new(app.state.projection.id, guard) {
            handles.manager_and_root().0.bind_plugin_session(binding);
        }
        handles.apply_to_app(&mut app);
        app.refresh_session_projection();
        app.coordinator = Some(coordinator.clone());
        let (lifetime_trigger, lifetime_cancel) = CancelToken::new();
        Ok(SessionRuntime {
            generation: NEXT_RUNTIME_GENERATION.fetch_add(1, Ordering::Relaxed),
            lifetime_cancel,
            lifetime_trigger: Some(lifetime_trigger),
            config_commits: self.config_commits,
            projected_config: None,
            config_sync: None,
            app,
            handles,
            model_slot: self.model_slot,
            _coordinator_retirement: CoordinatorRetirement(coordinator.clone()),
            coordinator,
            checkpoint,
            last_status: SessionStatus::Idle,
            notifications: RunNotificationState::default(),
            session_lock,
            lock_lost: false,
            deleted: false,
            restore_pending: self.resumed,
            pending_approval: None,
            view_dirty: true,
            view_flags: ViewFlags::default(),
            #[cfg(test)]
            test_storage: None,
        })
    }
}

/// Probes the store on the blocking pool, never on the awaiting thread.
pub(super) async fn validate_publication_guard(
    guard: SessionPublicationGuard,
) -> Result<(), String> {
    match smol::unblock(move || guard.owned()).await {
        Ok(true) => Ok(()),
        Ok(false) => Err(LOCK_LOST_REPLACEMENT_ERR.into()),
        Err(StoreError::Disconnected) => Err(disconnected_flash(CONFIRM_OWNERSHIP_ACTION)),
        Err(error) => Err(error.to_string()),
    }
}

pub(super) fn ensure_replacement_lock_available(
    current: &SessionRuntime,
    target_id: MakimaId,
) -> Result<(), &'static str> {
    if current.id() == target_id
        && matches!(current.session_lock, Some(SessionLockState::InFlight(_)))
    {
        Err(LOCK_UNAVAILABLE_REPLACEMENT_ERR)
    } else {
        Ok(())
    }
}

/// Activates `prepared` in place of `current` and hands back the outgoing
/// runtime. A deferred runner stays parked until the caller releases it. A
/// Activation failures return the target lock without rewriting the log.
pub(super) fn swap_session_runtime(
    current: &mut SessionRuntime,
    prepared: PreparedSessionRuntime,
    target_lock: Option<SessionLockState>,
    model_slot: &ProviderSlot,
) -> std::result::Result<SessionRuntime, (String, Option<SessionLockState>)> {
    let runtime = prepared.publish(model_slot, target_lock)?;
    Ok(install_runtime(current, runtime))
}

/// Puts the published {runtime} in place of {current}, carrying over what
/// belongs to the tab, and hands back the outgoing runtime.
pub(super) fn install_runtime(
    current: &mut SessionRuntime,
    mut runtime: SessionRuntime,
) -> SessionRuntime {
    runtime.app.exit_on_done = current.app.exit_on_done;
    runtime.app.storage_status = current.app.storage_status;
    runtime
        .app
        .storage_refusal
        .clone_from(&current.app.storage_refusal);
    runtime
        .app
        .input_box
        .replace_history_from(&mut current.app.input_box);
    current.cancel_background_work();
    let old = std::mem::replace(current, runtime);
    old.app
        .command_runtime
        .finish_theme_preview(old.app.command_target.id(), false);
    old
}

pub(super) fn replace_session_runtime(
    current: &mut SessionRuntime,
    mut prepared: PreparedSessionRuntime,
    model_slot: &ProviderSlot,
) -> Result<SessionRuntime, String> {
    let target_id = prepared.app.session_id();
    let same_id = current.id() == target_id;
    if current.lock_lost {
        return Err(LOCK_LOST_REPLACEMENT_ERR.into());
    }
    let target_lock = if same_id {
        match current.session_lock.take() {
            Some(state @ SessionLockState::Held(_)) => Some(state),
            state => {
                current.session_lock = state;
                return Err(LOCK_UNAVAILABLE_REPLACEMENT_ERR.into());
            }
        }
    } else {
        Some(
            prepared
                .take_lease()
                .ok_or(LOCK_UNAVAILABLE_REPLACEMENT_ERR)?,
        )
    };
    match swap_session_runtime(current, prepared, target_lock, model_slot) {
        Ok(old) => Ok(old),
        Err((error, target_lock)) => {
            if same_id {
                current.session_lock = target_lock;
                if let Some(guard) = current
                    .session_lock
                    .as_ref()
                    .and_then(SessionLockState::publication_guard)
                    && smol::block_on(validate_publication_guard(guard)).is_err()
                {
                    stop_runtime_after_recovery_failure(current, LOCK_LOST_REPLACEMENT_ERR);
                    return Err(LOCK_LOST_REPLACEMENT_ERR.into());
                }
            } else if let Err(release_error) = release_lock_state(target_lock) {
                warn!(%release_error, "replacement lock release failed after activation error");
            }
            Err(error)
        }
    }
}

impl SessionRuntime {
    /// Shuts the agents down and closes the coordinator.
    pub(super) async fn close(self) {
        let shutdown = self.handles.suspend();
        close_coordinator(&self.coordinator).await;
        shutdown.await;
    }

    /// Stops a runtime whose work carries on in another session (a planning
    /// switch): agents suspended and writer drained before the lock goes.
    pub(super) fn park(mut self) -> impl Future<Output = ()> + Send + 'static {
        self.cancel_background_work();
        let draft_saved = self.handles.events.sync();
        async move {
            let _ = draft_saved.recv_async().await;
            let session_lock = self.session_lock.take();
            self.handles.suspend().await;
            if let Err(error) = bounded_session_op(
                async {
                    self.checkpoint
                        .drain()
                        .await
                        .map_err(|error| error.to_string())
                },
                AGENT_SHUTDOWN_TIMEOUT,
            )
            .await
            {
                warn!(%error, "planning switch writer drain failed");
            }
            close_coordinator(&self.coordinator).await;
            if let Err(error) = release_when_saved(&self.checkpoint, session_lock).await {
                warn!(%error, "planning switch lock release failed");
            }
        }
    }

    pub(super) fn selected_live_agent(&self) -> Option<AgentRef> {
        let (manager, _) = self.handles.manager_and_root();
        let selected = manager.lookup(self.app.selected_agent_id()?).ok()?;
        selected.validate_live().is_ok().then_some(selected)
    }

    pub(super) fn cancel_background_work(&mut self) {
        if let Some(trigger) = self.lifetime_trigger.take() {
            trigger.cancel();
        }
    }

    /// Follows the config commits whose records reached the projection.
    pub(super) fn follow_config(&mut self) -> bool {
        if self.config_sync.is_none() && !self.config_commits.is_empty() {
            self.config_sync = Some(ConfigSync {
                commits: self.config_commits.len(),
                synced: self.handles.events.sync(),
            });
        }
        let Some(sync) = self
            .config_sync
            .take_if(|sync| sync.synced.try_recv() != Err(flume::TryRecvError::Empty))
        else {
            return false;
        };
        let commits: Vec<_> = self.config_commits.try_iter().take(sync.commits).collect();
        commits.iter().fold(false, |changed, commit| {
            self.project_config(commit) | changed
        })
    }

    pub(super) fn project_config(&mut self, commit: &ConfigCommit) -> bool {
        let (manager, root) = self.handles.manager_and_root();
        let Ok(actor) = manager.actor(root) else {
            return false;
        };
        if actor.identity() != commit.identity
            || self
                .projected_config
                .as_ref()
                .is_some_and(|projected| commit.generation <= projected.generation)
        {
            return false;
        }
        let previous = self.projected_config.replace(commit.clone()).map_or_else(
            || self.app.seed_mode(),
            |projected| projected.config.mode.clone(),
        );
        self.app.refresh_session_projection();
        self.app.project_root_mode(&previous, &commit.config.mode);
        self.settle_plan_approval();
        true
    }

    pub(super) fn config(&self) -> Option<Arc<makima_agent::EffectiveAgentConfig>> {
        let (manager, root) = self.handles.manager_and_root();
        manager.actor(root).ok()?.effective_config()
    }

    pub(super) fn id(&self) -> MakimaId {
        self.app.state.projection.id
    }

    pub(super) fn update(&mut self, msg: Msg) -> Vec<Action> {
        self.app.update(msg)
    }

    pub(super) fn submit_text(&mut self, text: String) -> Result<SubmitOutcome, String> {
        if self.app.restore_in_progress {
            return Err(crate::app::RESTORE_IN_PROGRESS.into());
        }
        if self.lock_lost {
            return Err(LOCK_LOST_REPLACEMENT_ERR.into());
        }
        if self.app.replacement_pending {
            return Err(REPLACEMENT_IN_PROGRESS.into());
        }
        if text.trim().is_empty() {
            return Err(EMPTY_PROMPT_ERR.to_owned());
        }
        let text = self.app.lua_event_handle.expand_references(&text)?;
        let root = self
            .root_input()
            .filter(|input| input.lifecycle == AgentLifecycle::Live)
            .ok_or(NOT_LIVE_ERR)?;
        // The run is drawn from its events, like any this client did not type.
        self.handles.events.prompt(Prompt {
            agent: root.agent,
            incarnation: None,
            text,
            images: Vec::new(),
            mcp_prompt: None,
            when: PromptWhen::Join,
            shown: None,
            draws: false,
        })?;
        self.reset_run_notifications();
        Ok(if takes_input_now(&root) {
            SubmitOutcome::Started
        } else {
            SubmitOutcome::Queued
        })
    }

    pub(super) fn activate_deferred(&mut self) {
        if std::mem::take(&mut self.restore_pending) {
            self.app.restore_resumed_session();
            let (manager, _) = self.handles.manager_and_root();
            let turns = manager
                .pending_continuation_count()
                .inspect_err(|error| warn!(%error, "continuing turns could not be counted"))
                .unwrap_or_default();
            let calls = manager
                .interrupted_call_count()
                .inspect_err(|error| warn!(%error, "interrupted calls could not be counted"))
                .unwrap_or_default();
            if let Some(message) =
                makima_agent::session::recovery::continuation_notice(turns, calls)
            {
                self.app.notify(Notice::warn(message));
            }
            self.app
                .lua_event_handle
                .session_restored(self.handles.session.session_id.id().to_string());
        }
        self.handles.release_runner();
    }

    /// New work cancels an `exit_on_done` exit still waiting on its drain.
    pub(super) fn reset_run_notifications(&mut self) {
        if self.notifications.waiting_for_drain() {
            self.app.clear_exit_request();
        }
        self.notifications.reset();
    }

    /// The root as the worker described it last.
    fn root_input(&self) -> Option<Arc<InputState>> {
        let handles = &self.handles;
        handles.events.input(handles.session.root().id())
    }

    pub(super) fn selected_input(&self) -> Option<Arc<InputState>> {
        self.handles.events.input(self.app.selected_agent_id()?)
    }

    pub(super) fn queue_is_empty(&self) -> bool {
        self.root_input().is_none_or(|input| input.queue.is_empty())
    }

    /// Whether the root has nothing to do and would take input at once.
    pub(super) fn root_is_free(&self) -> bool {
        self.root_input()
            .is_none_or(|input| takes_input_now(&input))
    }

    pub(super) fn quiescent(&self) -> bool {
        !self.lock_lost
            && !self.app.restore_in_progress
            && SessionStatus::of(&self.app) == SessionStatus::Idle
            && self.root_is_free()
    }
}

fn takes_input_now(input: &InputState) -> bool {
    input.status == TurnStatus::Idle && input.queue.is_empty() && !input.held
}

pub(super) fn drain_session_tool_lifecycles<'a>(
    sessions: impl IntoIterator<Item = &'a RuntimeChannels>,
) {
    // Cut every root before waiting on the first Lua writer.
    let mut drains = Vec::new();
    for handles in sessions {
        let (manager, id) = handles.manager_and_root();
        if let Ok(root) = manager.lookup(id) {
            for entry in manager.close_tool_lifecycles(id, None) {
                drains.push((root.clone(), entry));
            }
        }
    }
    let deadline = Instant::now() + AGENT_SHUTDOWN_TIMEOUT;
    for (root, entry) in drains {
        let result = smol::block_on(futures_lite::future::or(
            entry.tool.reconcile(root, ToolLifecycleTrigger::Closing),
            async {
                smol::Timer::at(deadline).await;
                Err("tool lifecycle drain timed out".into())
            },
        ));
        if let Err(error) = result {
            warn!(tool = entry.name(), %error, "conditional tool drain failed");
        }
    }
}

pub(super) fn tick_session(app: &mut App, focused: bool, now: Instant) -> (Dirty, Vec<Action>) {
    let (mut dirty, mut actions) = app.poll_login_picker();
    let (trusted, reload) = app.poll_trust_grant();
    dirty |= trusted;
    actions.extend(reload);
    if focused {
        dirty |= app.tick_at(now);
    } else {
        dirty |= app.float_mgr.tick();
        dirty |= app.tick_edge_scroll();
        dirty |= app.tick_error_expiry();
        dirty |= app.poll_image_paste();
        dirty |= app.btw_modal.poll();
        dirty |= app.git_branch.poll();
        dirty |= app.mcp_picker.refresh();
    }
    (dirty, actions)
}

pub(super) async fn bounded_session_op<T, F>(op: F, timeout: Duration) -> Result<T, String>
where
    F: std::future::Future<Output = Result<T, String>>,
{
    futures_lite::future::or(op, async move {
        smol::Timer::after(timeout).await;
        Err(SESSION_OP_TIMEOUT_ERR.to_owned())
    })
    .await
}
