//! Multi-session supervisor: every session owns an `App` + `RuntimeChannels` and
//! keeps draining agent events while backgrounded; only the focused session
//! renders and receives input. `SpawnCtx` carries the shared resources needed
//! to spawn session runtimes at any point.
//!
//! Terminal input arrives on a channel (see [`InputReader`]), so the loop
//! waits on every event source at once and wakes the moment a plugin action,
//! agent event, or keypress arrives instead of sleeping in `event::poll`.

use std::collections::{HashMap, HashSet};
use std::mem;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use color_eyre::Result;
use color_eyre::eyre::eyre;

use makima_agent::actor::ActorEvent;
use makima_agent::command::CustomCommand;
use makima_agent::headless::default_model_preparer;
use makima_agent::journal::SessionJournalSnapshot;
use makima_agent::permissions::PermissionManager;
use makima_agent::session::SessionPersistence;
use makima_agent::session::coordinator::ModelPreparer;
use makima_agent::tools::{FileWriteLocks, ToolRegistry};
use makima_agent::{AgentConfig, AgentEvent, mcp};
use makima_config::project::TrustQuestion;
use makima_config::{ProjectConfig, SessionDefaults, UiConfig};
use makima_domain::ModelPolicy;
use makima_domain::Timeouts;
use makima_domain::id::MakimaId;
use makima_lua::orchestration::{AgentOrchestration, Discovery, ModelCatalog};
use makima_lua::ui_sink::UiSink;
use makima_lua::{
    BarReader, EventHandle, HintReader, KeymapReader, ProviderUsageInvalidation,
    ProviderUsageReply, ToastEvent, ToastReader, UiAction,
};
use makima_providers::provider::Provider;
use makima_providers::{Model, ProviderRegistry};
use makima_storage::StateDir;
use makima_storage::defaults::DefaultsStore;
use makima_storage::ordered_saves::OrderedSaves;
use makima_storage::session_lock::{self, LockHeartbeat};
use makima_storage::store::{HistoryEntry, Store, StoreStatus};
use tracing::{info, warn};

use crate::AppSession;
use crate::agent::pending::PendingProvider;
use crate::agent::{AGENT_SHUTDOWN_TIMEOUT, ProviderChanged, ProviderSlot, SystemPromptOverride};
use crate::app::{App, Msg, Notice};
use crate::color_compat;
use crate::command_runtime::{CommandEvent, CommandRuntime};
use crate::components::arg_completion::{ModelArgSource, ThemeArgSource};
use crate::components::input::Submission;
use crate::components::{Action, ExitRequest};
use crate::input::InputReader;
use crate::model_capabilities::ModelCapabilityCache;
use crate::provider_usage::{ProviderUsageCoordinator, ProviderUsageInput};
use crate::repaint::{Dirty, IDLE_POLL};
use crate::stop::StopRequest;

use crate::terminal;
use ratatui::DefaultTerminal;
use smol::LocalExecutor;

/// Max events handled per frame so a flood cannot starve rendering.
const DRAIN_BUDGET: usize = 256;

mod actions;
mod approval;
mod commands;
mod config;
mod deletion;
mod input;
mod input_history;
mod lifecycle;
mod lock;
mod models;
mod notify;
mod orchestration;
mod runtime;
mod spawn;
mod startup;
#[cfg(test)]
mod tests;
mod toast_timers;
mod ui_actions;
mod usage;
mod views;
mod wake;

use actions::WakeOperation;
use approval::{ApprovalStep, PendingPlanApproval};
use commands::{CommandReply, completed};
use config::{
    ConfigTarget, DefaultsSave, SessionOpKind, dispatch_mode_commit, dispatch_option_change,
    prepare_config_change, reserve_config_change, runtime_config_mutations,
};
use deletion::delete_session;
use input::{assign_session_focus, prepare_terminal_handoff};
use lifecycle::{NewTab, Opening};
use lock::{
    LOCK_LOST_MSG, LOCK_LOST_REPLACEMENT_ERR, LOCK_UNAVAILABLE_REPLACEMENT_ERR, LockSettlement,
    SessionLockState, claim_lock, complete_runtime_heartbeat, release_lock_state,
    release_when_saved, settle_lock_state, start_runtime_heartbeat,
    stop_runtime_after_recovery_failure,
};
use models::discover_models;
use notify::{RunNotificationState, SessionStatus, is_current_top_level};
use orchestration::OrchestrationRevision;
use runtime::close_coordinator;
use runtime::{
    PreparedSessionRuntime, RuntimeTarget, SessionRuntime, bounded_session_op,
    drain_session_tool_lifecycles, ensure_replacement_lock_available, replace_session_runtime,
    tick_session,
};
use spawn::SpawnCtx;
use toast_timers::ToastTimers;
use views::PublishedViews;
use wake::{InternalEvent, Wake};

const SESSION_OP_TIMEOUT: Duration = Duration::from_secs(30);
/// A retiring runtime suspends its agents and drains its writer, each within
/// `AGENT_SHUTDOWN_TIMEOUT`, then releases its lease.
const RETIREMENT_TIMEOUT: Duration = AGENT_SHUTDOWN_TIMEOUT.saturating_mul(3);
const NOT_LIVE_ERR: &str = "session not live";

fn has_unsaved(writer: &SessionPersistence) -> bool {
    writer.status().unsaved_records > 0
}

/// What shutdown tells the user, once the terminal is theirs again, about a
/// writer that still holds records it could not save.
fn unsaved_notice(writer: &SessionPersistence) -> Option<String> {
    let status = writer.status();
    if status.unsaved_records == 0 {
        return None;
    }
    let reason = status
        .error
        .map(|error| format!(" ({})", error.message))
        .unwrap_or_default();
    let notice = format!(
        "{} records of session {} were not saved{reason}",
        status.unsaved_records,
        writer.session_id()
    );
    warn!(notice, "exiting with unsaved session records");
    Some(notice)
}

/// Waits for every writer at once, at most {timeout}, so one stalled writer
/// takes no time from the others. The wait and its limit run on this thread and
/// a writer saves on its own, so a blocked executor holds up neither.
fn drain_writers(writers: &[SessionPersistence], timeout: Duration) {
    let executor = LocalExecutor::new();
    let drains: Vec<_> = writers
        .iter()
        .map(|writer| executor.spawn(writer.drain()))
        .collect();
    let drained = async {
        for drain in drains {
            let _ = drain.await;
        }
        Ok(())
    };
    let _ = smol::block_on(executor.run(bounded_session_op(drained, timeout)));
}

/// Posts every change of the store's status until the loop is gone. Local
/// stores never change; a remote one does when its connection drops.
fn watch_storage_status(store: Arc<dyn Store>, events: flume::Sender<InternalEvent>) {
    smol::spawn(async move {
        let mut last = (StoreStatus::Connected, None);
        loop {
            let changed = store.subscribe_status();
            let current = (store.status(), store.refusal());
            if current != last {
                let (status, refusal) = current.clone();
                if events
                    .send(InternalEvent::StorageStatus { status, refusal })
                    .is_err()
                {
                    return;
                }
                last = current;
            }
            changed.await;
        }
    })
    .detach();
}

pub(crate) struct ShutdownReport {
    pub exit: ExitRequest,
    pub tabs: Vec<Arc<SessionJournalSnapshot>>,
    pub focused: usize,
    /// One line per session whose records were not saved, printed after
    /// the terminal is restored.
    pub unsaved: Vec<String>,
    /// Sessions deleted in another makima while open here.
    pub deleted: Vec<MakimaId>,
}

impl ShutdownReport {
    /// The focused session to offer resuming on exit: one with content that
    /// still exists.
    pub fn resumable(&self) -> Option<(MakimaId, String)> {
        self.tabs
            .get(self.focused)
            .filter(|session| session.has_content())
            .filter(|session| !self.deleted.contains(&session.id))
            .map(|session| (session.id, session.title().to_owned()))
    }
}

pub enum StartupSessions {
    Open(Box<AppSession>),
    /// The last session, or a new one when its log cannot be read.
    Latest(Box<AppSession>),
    Reload(Vec<Arc<SessionJournalSnapshot>>),
}

pub struct EventLoopParams {
    pub cwd: PathBuf,
    pub model: Model,
    pub needs_login: bool,
    pub explicit_model: bool,
    pub commands: Vec<CustomCommand>,
    pub sessions: StartupSessions,
    pub focused: usize,
    pub startup_warnings: Vec<String>,
    pub storage: StateDir,
    pub config: AgentConfig,
    pub ui_config: UiConfig,
    pub input_history_size: usize,
    pub permissions: Arc<PermissionManager>,
    pub timeouts: Timeouts,
    pub exit_on_done: bool,
    pub command_registry: makima_commands::CommandRegistry,
    /// One-shot startup request to open the session picker (bare `-c`).
    pub session_picker: bool,
    pub keymap_reader: KeymapReader,
    pub hint_reader: HintReader,
    pub bar_reader: BarReader,
    pub toast_reader: ToastReader,
    pub ui_action_rx: flume::Receiver<UiAction>,
    pub lua_event_handle: EventHandle,
    pub model_policy: Arc<ModelPolicy>,
    pub providers: Arc<ProviderRegistry>,
    pub session_defaults: SessionDefaults,
    pub project_config: ProjectConfig,
    pub trust_question: Option<TrustQuestion>,
    pub startup_notice: Option<String>,
    pub system_prompt_override: Option<String>,
    pub append_system_prompt: Option<String>,
    pub stop: StopRequest,
}

pub(crate) struct EventLoop<'t> {
    terminal: &'t mut DefaultTerminal,
    stop: StopRequest,
    sessions: Vec<SessionRuntime>,
    focused: usize,
    session_picker: bool,
    last_focused: Option<MakimaId>,
    /// The session and window of the question that had the keys in the last
    /// frame, and since when. `None` also after an ignored Enter, until the next
    /// frame.
    drawn_question: Option<((MakimaId, u32), Instant)>,
    terminal_focused: bool,
    notifier: Option<terminal::TerminalNotifier>,
    ctx: SpawnCtx,
    orchestration: Arc<AgentOrchestration>,
    orchestration_revisions: Vec<OrchestrationRevision>,
    orchestration_focus: Option<usize>,
    last_heartbeat: Instant,
    input: InputReader,
    next_wake_source: usize,
    warn_rx: flume::Receiver<String>,
    warn_tx: flume::Sender<String>,
    ui_action_rx: flume::Receiver<UiAction>,
    command_rx: flume::Receiver<CommandEvent>,
    provider_change_rx: flume::Receiver<ProviderChanged>,
    provider_usage: ProviderUsageCoordinator<flume::Sender<ProviderUsageReply>>,
    next_status_invalidation: u64,
    pending_status_invalidation: Option<ProviderUsageInvalidation>,
    internal_tx: flume::Sender<InternalEvent>,
    internal_rx: flume::Receiver<InternalEvent>,
    model_discovery: Discovery,
    startup_prepares: Vec<smol::Task<()>>,
    /// Runtimes stopping off the loop, each holding its session lease until
    /// it is released, and the writer whose records it leaves; shutdown
    /// waits for them and reports those records.
    retiring: Vec<(smol::Task<()>, Option<SessionPersistence>)>,
    /// Runtimes opening off the loop; shutdown parks what they open.
    openings: Vec<smol::Task<()>>,
    /// The store's last status and refusal, which a new tab starts with.
    storage: (StoreStatus, Option<String>),
    /// Sessions opening off the loop, each with the targets that asked for
    /// it again meanwhile; they are answered when it lands.
    opening_sessions: HashMap<MakimaId, Vec<RuntimeTarget>>,
    /// The stored prompts as a plugin last listed them, oldest first.
    listed_prompts: Arc<Vec<HistoryEntry>>,
    toast_timers: ToastTimers,
    views: PublishedViews,
    /// Blocked MCP tools already reported as unknown to their server.
    reported_blocked_tools: HashSet<String>,
}

impl<'t> EventLoop<'t> {
    pub(crate) fn new(terminal: &'t mut DefaultTerminal, params: EventLoopParams) -> Result<Self> {
        let prepare = default_model_preparer(Arc::clone(&params.providers));
        Self::new_with(terminal, params, prepare, InputReader::spawn)
    }

    fn new_with(
        terminal: &'t mut DefaultTerminal,
        params: EventLoopParams,
        prepare_provider: ModelPreparer,
        input: impl FnOnce() -> InputReader,
    ) -> Result<Self> {
        let EventLoopParams {
            cwd,
            model,
            needs_login,
            explicit_model,
            commands,
            sessions,
            focused,
            mut startup_warnings,
            storage,
            config,
            ui_config,
            input_history_size,
            permissions,
            timeouts,
            exit_on_done,
            command_registry,
            session_picker,
            keymap_reader,
            hint_reader,
            bar_reader,
            toast_reader,
            ui_action_rx,
            lua_event_handle,
            model_policy,
            providers,
            session_defaults,
            project_config,
            trust_question,
            startup_notice,
            system_prompt_override,
            append_system_prompt,
            stop,
        } = params;

        lua_event_handle.set_clock_format(crate::clock::resolved(ui_config.clock_format));

        startup::apply_config_theme(ui_config.theme.as_deref(), &mut startup_warnings);

        let startup_pending = (!needs_login).then(|| Arc::new(PendingProvider::default()));
        let provider = match &startup_pending {
            Some(pending) => Arc::clone(pending) as Arc<dyn Provider>,
            None => makima_providers::provider::unconfigured(),
        };
        let (model_slot, provider_change_rx) = ProviderSlot::new(model.clone(), provider);
        let initial_provider = model_slot.load().provider.identity();
        let (internal_tx, internal_rx) = flume::unbounded();
        let (warn_tx, warn_rx) = flume::unbounded::<String>();
        DefaultsStore::shared(&storage).report_failures_to({
            let warn_tx = warn_tx.clone();
            move |message| warn_tx.try_send(message.to_owned()).is_ok()
        });
        let catalog = ModelCatalog::new(Arc::clone(&providers), Arc::clone(&model_policy));

        let notifier = terminal::TerminalNotifier::new(ui_config.notifications);
        let model_capabilities = ModelCapabilityCache::provider_adjusted(Arc::clone(&providers), {
            let internal_tx = internal_tx.clone();
            move || {
                let _ = internal_tx.send(InternalEvent::ModelCapabilitiesResolved);
            }
        });
        let model_completion = Arc::new(ModelArgSource::new(
            catalog.clone(),
            Arc::clone(&model_capabilities),
        ));
        let theme_completion = Arc::new(ThemeArgSource::new(
            crate::theme::default_provider().clone(),
        ));
        let (mcp_handle, mcp_config_errors) = smol::block_on(mcp::start(
            &cwd,
            project_config.clone(),
            command_registry.clone(),
        ));
        let (command_runtime, command_rx) = CommandRuntime::new(
            &commands,
            command_registry,
            model_completion,
            theme_completion,
        );
        let command_runtime = Arc::new(command_runtime);
        let mut ctx = SpawnCtx {
            initial_model_override: explicit_model,
            workspace_cwd: cwd.to_string_lossy().into_owned(),
            file_write_locks: Arc::new(FileWriteLocks::new()),
            prepare_provider,
            providers,
            storage,
            config,
            ui_config,
            input_history_size,
            permissions,
            timeouts,
            keymap_reader,
            hint_reader,
            bar_reader,
            toast_reader,
            lua_event_handle,
            mcp_handle,
            mcp_config_errors,
            model_slot,
            catalog,
            model_policy,
            session_defaults,
            project_config,
            system_prompt: SystemPromptOverride {
                override_text: system_prompt_override,
                append_text: append_system_prompt,
            },
            command_runtime,
            model_capabilities,
            trust_question,
        };

        match ctx.storage.store() {
            Ok(store) => watch_storage_status(store, internal_tx.clone()),
            Err(error) => warn!(%error, "storage status is not watched"),
        }
        let (mut runtimes, prepares) =
            startup::open_runtimes(&ctx, sessions, &model, startup_pending)?;
        ctx.initial_model_override = false;
        let startup_prepares = prepares
            .into_iter()
            .map(|prepare| prepare.spawn(Arc::clone(&ctx.prepare_provider), internal_tx.clone()))
            .collect();
        let focused = focused.min(runtimes.len() - 1);
        let app = &mut runtimes[focused].app;
        app.exit_on_done = exit_on_done;
        startup::flash_notices(
            app,
            needs_login,
            &ctx.mcp_config_errors,
            startup_notice,
            startup_warnings,
        );

        let orchestration = Arc::new(AgentOrchestration::default());
        ctx.catalog.attach(&orchestration);
        ctx.lua_event_handle
            .install_orchestration_services(orchestration.clone());
        let model_discovery = discover_models(
            &ctx.catalog,
            model.id.provider.to_string(),
            warn_tx.clone(),
            internal_tx.clone(),
        );
        let mut event_loop = Self {
            terminal,
            stop,
            sessions: runtimes,
            focused,
            session_picker,
            last_focused: None,
            drawn_question: None,
            terminal_focused: false,
            notifier,
            ctx,
            orchestration,
            orchestration_revisions: Vec::new(),
            orchestration_focus: None,
            last_heartbeat: Instant::now(),
            input: input(),
            warn_rx,
            warn_tx,
            ui_action_rx,
            command_rx,
            provider_change_rx,
            provider_usage: ProviderUsageCoordinator::new(initial_provider),
            next_status_invalidation: 0,
            pending_status_invalidation: None,
            internal_tx,
            internal_rx,
            next_wake_source: 0,
            model_discovery,
            startup_prepares,
            retiring: Vec::new(),
            openings: Vec::new(),
            storage: (StoreStatus::Connected, None),
            opening_sessions: HashMap::new(),
            listed_prompts: Arc::default(),
            toast_timers: ToastTimers::default(),
            views: PublishedViews::default(),
            reported_blocked_tools: HashSet::new(),
        };
        event_loop.sync_orchestration();
        for runtime in &mut event_loop.sessions {
            runtime.activate_deferred();
        }
        Ok(event_loop)
    }

    fn focused_app(&mut self) -> &mut App {
        &mut self.sessions[self.focused].app
    }

    fn start(&mut self, initial_prompt: Option<String>) {
        self.sync_orchestration();
        if let Some(prompt) = initial_prompt {
            let sub = Submission {
                text: prompt,
                images: Vec::new(),
            };
            let actions = self.focused_app().handle_submit(sub);
            self.dispatch(self.focused, actions);
        } else if self.session_picker {
            self.focused_app().open_startup_session_picker();
        }
    }

    pub(crate) fn run(mut self, initial_prompt: Option<String>) -> Result<ShutdownReport> {
        self.start(initial_prompt);
        // The first frame always paints. After that only a poller, an event or
        // an animation tick owes another.
        let mut dirty = Dirty::YES;
        let mut motion = Dirty::NO;
        let mut paint_due: Option<Instant> = None;
        let result = loop {
            self.sync_orchestration();
            dirty |= self.tick();
            for runtime in &mut self.sessions {
                if runtime.app.take_pending_bell() {
                    terminal::ring_bell();
                }
            }
            match self.drain_channels() {
                Ok(d) => dirty |= d,
                Err(e) => break Err(e),
            }
            // Before the next frame: an editor or a suspend that the request
            // cut short did not take the terminal back.
            if self.stop.is_requested() {
                break Ok(());
            }
            let now = Instant::now();
            for (index, runtime) in self.sessions.iter_mut().enumerate() {
                if !runtime.lock_lost {
                    runtime.app.persist_typing(now);
                }
                let changed = runtime.app.refresh_session_projection();
                runtime.view_dirty |= changed;
                dirty |= Dirty::from(changed && index == self.focused);
            }
            let changed = dirty.take();
            if self.settle_frame(changed, motion.take()) {
                paint_due = None;
                if let Err(e) = self.paint() {
                    break Err(e);
                }
            }
            self.expire_toasts();

            if let Some(i) = self.sessions.iter().position(|rt| {
                rt.app.exit_request != ExitRequest::None && !rt.notifications.waiting_for_drain()
            }) {
                // A backgrounded session can finish an `exit_on_done` turn;
                // focus it so shutdown reports its exit code and id.
                self.set_focused(i);
                self.emit_notifications();
                break Ok(());
            }

            // Sleeping a whole frame instead of a fraction of one is what
            // makes a spinner cost 12 paints a second instead of 62.
            let cadence = self.sessions[self.focused].app.cadence();
            let now = Instant::now();
            let soonest_paint = cadence.paint().map(|paint| now + paint);
            paint_due = match (paint_due, soonest_paint) {
                (Some(pending), Some(soonest)) => Some(pending.min(soonest)),
                (pending, soonest) => pending.or(soonest),
            };
            let timeout = cadence
                .frame()
                .map_or(IDLE_POLL, |frame| frame.min(IDLE_POLL));
            let timeout = paint_due.map_or(timeout, |due| {
                timeout.min(due.saturating_duration_since(now))
            });
            match self.next_wake(timeout) {
                // Any event can change the screen, so paint after handling it
                // rather than asking every handler to prove it did.
                Some(wake) => {
                    dirty = Dirty::YES;
                    if let Err(e) = self.handle_wake(wake) {
                        break Err(e);
                    }
                }
                // Only the clock moved, so motion alone owes the frame once
                // its own deadline passes, however much sooner a poll woke
                // us. A deadline set before the sleep survives the cadence
                // going idle, so motion that just stopped still gets a last
                // paint to clear itself off the screen.
                None => motion |= Dirty::from(paint_due.is_some_and(|due| Instant::now() >= due)),
            }
        };
        // Fatal errors still save every session, kill MCP process groups,
        // and drain the storage writer before the process exits.
        let report = self.shutdown();
        result.map(|()| report)
    }

    /// Publishes the views and answers whether the focused session owes a
    /// paint. A frame owed to a change compares that session's views again,
    /// since the bars it draws re-read them; one owed to motion alone (a
    /// spinner, a countdown) redraws what the views already describe.
    fn settle_frame(&mut self, changed: bool, motion: bool) -> bool {
        self.sessions[self.focused].view_dirty |= changed;
        self.publish_views();
        changed || motion
    }

    /// Draws the focused session. An Enter answers no question before the frame
    /// is noted, so the two belong together.
    fn paint(&mut self) -> Result<()> {
        let app = &mut self.sessions[self.focused].app;
        self.terminal.draw(|f| {
            app.view(f);
            color_compat::downgrade_if_needed(f.buffer_mut());
        })?;
        self.note_drawn_question();
        Ok(())
    }

    /// Runs the timers of the toasts the focused session drew, so a toast
    /// expires within one idle poll of its deadline.
    fn expire_toasts(&mut self) {
        let app = &self.sessions[self.focused].app;
        for (id, epoch) in
            self.toast_timers
                .tick(Instant::now(), app.shown_toasts(), app.hovered_toast())
        {
            app.lua_event_handle
                .toast_event(id, ToastEvent::Expired { epoch });
        }
    }

    fn handle_wake(&mut self, wake: Wake) -> Result<()> {
        match &wake {
            Wake::Agent(index, _) | Wake::Actor(index, _) | Wake::Shell(index, _) => {
                if let Some(runtime) = self.sessions.get_mut(*index) {
                    runtime.view_dirty = true;
                }
            }
            Wake::Input(_) => self.sessions[self.focused].view_dirty = true,
            _ => self.mark_views_dirty(),
        }
        match wake {
            Wake::Input(ev) => self.handle_input(ev),
            Wake::InputGone => return Err(eyre!("terminal input reader stopped")),
            Wake::Ui(action) => self.render(action),
            Wake::Agent(i, envelope) => self.handle_agent(i, envelope),
            Wake::Actor(i, event) => {
                self.handle_actor_settlement(i, &event);
                self.sessions[i].app.handle_actor_event(event)
            }
            Wake::Shell(i, event) => self.sessions[i].app.handle_shell_event(event),
            Wake::Warn(warning) => self.focused_app().notify(Notice::warn(warning)),
            Wake::Command(command) => self.handle_command(command),
            Wake::ProviderChanged => self.handle_provider_change(),
            Wake::Internal(event) => self.handle_internal(event),
        }
        Ok(())
    }

    fn handle_internal(&mut self, event: InternalEvent) {
        match event {
            InternalEvent::StorageStatus { status, refusal } => {
                for runtime in &mut self.sessions {
                    runtime.app.storage_status = status;
                    runtime.app.storage_refusal.clone_from(&refusal);
                }
                self.storage = (status, refusal);
            }
            InternalEvent::AgentWoken {
                runtime,
                agent,
                operation,
                result,
            } => self.complete_agent_wake(&runtime, agent, operation, result),
            InternalEvent::PlanApprovalReady {
                session,
                runtime,
                request,
                result,
            } => {
                if let Some(idx) = self.position(session).filter(|idx| {
                    self.sessions[*idx].handles.identity() == runtime
                        && self.sessions[*idx]
                            .pending_approval
                            .as_ref()
                            .is_some_and(|pending| Arc::ptr_eq(&pending.identity, &request))
                }) {
                    self.complete_plan_approval(idx, result);
                }
            }
            InternalEvent::ModelsDiscovered => {
                self.ctx.model_capabilities.clear();
                self.refresh_discovered_models();
            }
            InternalEvent::ModelCapabilitiesResolved => {
                for runtime in &mut self.sessions {
                    if runtime.app.model_picker.is_open() {
                        runtime.app.pending_dirty |= Dirty::YES;
                    }
                }
            }
            InternalEvent::ModelRediscovered {
                id,
                provider,
                model,
            } => self.apply_rediscovered_model(&id, provider, model),
            InternalEvent::StartupPrepared {
                model,
                root,
                targets,
                result,
                fallback_waiter,
            } => self.complete_startup_prepare(model, root, targets, result, fallback_waiter),
            InternalEvent::ResetDefaultsRead {
                runtime,
                request,
                defaults,
            } => self.complete_reset_defaults(&runtime, *request, defaults),
            InternalEvent::RuntimePrepared {
                target,
                session,
                result,
            } => self.complete_bring_up(target, *session, result),
            InternalEvent::NewTabDefaultsRead { tab, saved } => self.open_new_tab_on(tab, saved),
            InternalEvent::RuntimeOpened { opening, result } => self.complete_open(opening, result),
            InternalEvent::NewTabPrepared {
                session,
                tab,
                result,
            } => self.complete_new_tab(*session, tab, result),
            InternalEvent::RewindCommitted {
                runtime,
                agent,
                result,
            } => self.complete_rewind(&runtime, agent, result),
            InternalEvent::SessionOp {
                session,
                runtime,
                kind,
                result,
            } => {
                let current = self
                    .position(session)
                    .is_some_and(|idx| self.sessions[idx].handles.identity() == runtime);
                if current {
                    self.handle_session_op(session, kind, result);
                }
            }
            InternalEvent::ProviderUsageFetched {
                fetch_id,
                provider,
                result,
            } => self.complete_provider_usage_fetch(fetch_id, provider, result),
            InternalEvent::SessionHeartbeat(runtime_generation) => {
                let Some(idx) = self
                    .sessions
                    .iter()
                    .position(|runtime| runtime.generation == runtime_generation)
                else {
                    return;
                };
                complete_runtime_heartbeat(&mut self.sessions[idx]);
            }
            InternalEvent::PlanningLoaded {
                runtime,
                id,
                result,
            } => self.complete_back_to_planning(&runtime, id, result),
            InternalEvent::FocusLoaded { id, reply, result } => {
                self.complete_focus(id, reply, result)
            }
            InternalEvent::PromptsListed { listed, reply_tx } => {
                self.complete_prompt_list(listed, reply_tx);
            }
            InternalEvent::PromptRemoved {
                id,
                removed,
                reply_tx,
            } => self.complete_prompt_removal(id, removed, reply_tx),
            InternalEvent::StorageFlash(message) => {
                self.focused_app().notify(Notice::error(message))
            }
        }
    }

    /// Only the focused session is drawn, so only it can owe a frame; focusing
    /// another is an event, and events always repaint. Background sessions
    /// still drain their floats, or a plugin writing to a window nobody is
    /// looking at would lose the output.
    fn tick(&mut self) -> Dirty {
        let mut dirty = Dirty::NO;
        let now = Instant::now();
        if now.duration_since(self.last_heartbeat) >= session_lock::HEARTBEAT_INTERVAL {
            self.last_heartbeat = now;
            for runtime in &mut self.sessions {
                start_runtime_heartbeat(runtime, &self.internal_tx);
            }
        }
        let mut login_actions: Vec<(usize, Vec<Action>)> = Vec::new();
        let mut approvals = Vec::new();
        for (i, rt) in self.sessions.iter_mut().enumerate() {
            if matches!(rt.session_lock, Some(SessionLockState::InFlight(_))) {
                complete_runtime_heartbeat(rt);
            }
            if !matches!(rt.session_lock, Some(SessionLockState::InFlight(_)))
                && let Some(step) = rt
                    .pending_approval
                    .as_mut()
                    .and_then(|pending| pending.waiting_for_lock.take())
            {
                approvals.push((i, step));
            }
            let mut runtime_dirty = rt.app.sync_writer_warning();
            while let Ok(commit) = rt.config_commits.try_recv() {
                runtime_dirty |= Dirty::from(rt.project_config(&commit));
            }
            let (session_dirty, actions) = tick_session(&mut rt.app, i == self.focused, now);
            runtime_dirty |= session_dirty;
            rt.view_dirty |= runtime_dirty == Dirty::YES;
            rt.poll_view_flags();
            rt.poll_restore_end();
            dirty |= runtime_dirty;
            if !actions.is_empty() {
                login_actions.push((i, actions));
            }
        }
        for (i, actions) in login_actions {
            self.dispatch(i, actions);
        }
        for (i, step) in approvals {
            self.complete_plan_approval(i, Ok(step));
            dirty = Dirty::YES;
        }
        if let Some(mcp) = &self.ctx.mcp_handle {
            let unknown =
                mcp.unknown_blocked_tools(&self.ctx.config.disabled_tools, ToolRegistry::global());
            if startup::notice_unknown_blocked_tools(
                &mut self.sessions[self.focused].app,
                &unknown,
                &mut self.reported_blocked_tools,
            ) {
                dirty = Dirty::YES;
            }
        }
        dirty
    }

    /// The actor settled: publish the one identity-bearing queue-settled
    /// notification on the same guaranteed agent channel every other frontend
    /// event uses. The actor already checked emptiness and ticket drain under
    /// its own lock, so this never races a concurrent push.
    fn handle_actor_settlement(&mut self, idx: usize, event: &ActorEvent) {
        let ActorEvent::Idle {
            settled: Some(identity),
            ..
        } = event
        else {
            return;
        };
        let rt = &mut self.sessions[idx];
        let _ =
            makima_agent::EventSender::with_identity(rt.handles.agent_tx.clone(), Some(*identity))
                .send(AgentEvent::QueueSettled);
    }

    fn handle_agent(&mut self, idx: usize, envelope: Box<makima_agent::Envelope>) {
        let rt = &mut self.sessions[idx];
        rt.app.adopt_actor_presentation(&envelope);
        let current = is_current_top_level(rt.app.run_id, &envelope);
        match &envelope.event {
            AgentEvent::QueueSettled => {
                if current {
                    rt.notifications.on_drain();
                }
                return;
            }
            AgentEvent::QueueItemConsumed { .. } if current => {
                rt.notifications.on_queue_item_consumed();
                if rt.app.exit_on_done {
                    rt.app.clear_exit_request();
                }
            }
            AgentEvent::TurnComplete(turn) => {
                rt.app.refresh_session_projection();
                if current {
                    rt.notifications.on_turn_complete(&turn.message);
                }
            }
            event if current => rt.notifications.on_done(event),
            _ => {}
        }
        let actions = self.sessions[idx].app.update(Msg::Agent(envelope));
        self.dispatch(idx, actions);
        if self.sessions[idx].app.take_pending_bell() {
            terminal::ring_bell();
        }
    }

    fn drain_channels(&mut self) -> Result<Dirty> {
        let mut dirty = Dirty::NO;
        // Leftovers beyond the budget are picked up right after the next draw.
        for _ in 0..DRAIN_BUDGET {
            match self.next_wake(Duration::ZERO) {
                Some(wake) => {
                    self.handle_wake(wake)?;
                    dirty = Dirty::YES;
                }
                None => break,
            }
        }

        self.emit_focus_change();
        dirty |= self.start_mailbox_runs();
        for runtime in &self.sessions {
            let (manager, id) = runtime.handles.manager_and_root();
            let idle = runtime.quiescent() && runtime.app.exit_request == ExitRequest::None;
            let notifications = manager.tool_lifecycle_notifications(id, idle);
            if !notifications.is_empty()
                && let Ok(root) = manager.lookup(id)
            {
                for (entry, trigger) in notifications {
                    let (root, manager) = (root.clone(), manager.clone());
                    smol::spawn(async move {
                        if let Err(error) = entry.tool.reconcile(root, trigger).await {
                            warn!(tool = entry.name(), %error, "conditional tool callback failed");
                            manager.fail_tool_lifecycle(id, &entry);
                        }
                    })
                    .detach();
                }
            }
        }
        self.emit_status_changes();
        self.emit_notifications();
        // An `exit_on_done` exit waits on the settled notification; a dead agent
        // loop can never send it, so fail instead of hanging forever.
        if let Some(runtime) = self.sessions.iter().find(|rt| {
            rt.app.exit_request != ExitRequest::None
                && rt.notifications.waiting_for_drain()
                && rt.handles.is_finished()
                && rt.handles.events.is_empty()
        }) {
            return Err(eyre!(
                "agent for session {} stopped before queue drain",
                runtime.id()
            ));
        }
        Ok(dirty)
    }

    fn start_mailbox_runs(&mut self) -> Dirty {
        let ready: Vec<_> = self
            .sessions
            .iter()
            .enumerate()
            .filter_map(|(index, runtime)| {
                if !runtime.quiescent() {
                    return None;
                }
                let preamble = runtime.handles.claim_mailbox_wake();
                (!preamble.is_empty()).then_some((index, preamble))
            })
            .collect();

        let dirty = Dirty::from(!ready.is_empty());
        for (index, preamble) in ready {
            self.sessions[index].view_dirty = true;
            let actions = self.sessions[index].app.start_mailbox_run(preamble);
            self.dispatch(index, actions);
        }
        dirty
    }

    /// The slot the status line, usage panel, and new-session default are
    /// about. Sessions own their models, so "current provider" means the
    /// focused tab's, falling back to the startup slot before any tab exists.
    fn focused_model_slot(&self) -> &Arc<ProviderSlot> {
        self.sessions
            .get(self.focused)
            .map_or(&self.ctx.model_slot, |rt| &rt.model_slot)
    }

    /// Runs {work}, which stops a runtime and releases its lease, off the
    /// loop; shutdown waits for it instead of exiting with the lease held.
    /// The runtime was live until then, so the tabs still had it registered.
    /// A retired {writer} that still holds unsaved records keeps retrying
    /// them, and shutdown reports them.
    fn retire_in_background(
        &mut self,
        writer: Option<SessionPersistence>,
        work: impl Future<Output = ()> + Send + 'static,
    ) {
        self.retiring.retain(|(task, writer)| {
            !task.is_finished() || writer.as_ref().is_some_and(has_unsaved)
        });
        let orchestration = Arc::clone(&self.orchestration);
        // It may hold a whole runtime, which is too big to nest by value.
        let work = Box::pin(work);
        let work = async move {
            work.await;
            orchestration.forget_stopped();
        };
        self.retiring.push((smol::spawn(work), writer));
    }

    /// Waits for the runtimes still opening and parks what they opened, so
    /// shutdown releases their leases with the rest.
    fn settle_openings(&mut self, deadline: Instant) {
        let openings = mem::take(&mut self.openings);
        let joined = smol::block_on(bounded_session_op(
            async {
                for opening in openings {
                    opening.await;
                }
                Ok(())
            },
            deadline.saturating_duration_since(Instant::now()),
        ));
        if let Err(error) = joined {
            warn!(%error, "opening sessions did not finish before shutdown");
        }
        let opened: Vec<_> = self.internal_rx.try_iter().collect();
        for event in opened {
            if let InternalEvent::RuntimeOpened {
                result: Ok(runtime),
                ..
            } = event
            {
                self.retire_opened(*runtime);
            }
        }
    }

    /// Waits for the runtimes still retiring, then cancels the rest, which
    /// drops and so releases the leases they hold. Returns their writers.
    fn join_retiring(&mut self, deadline: Instant) -> Vec<SessionPersistence> {
        let (tasks, writers): (Vec<_>, Vec<_>) = mem::take(&mut self.retiring).into_iter().unzip();
        let joined = smol::block_on(bounded_session_op(
            async {
                for task in tasks {
                    task.await;
                }
                Ok(())
            },
            deadline.saturating_duration_since(Instant::now()),
        ));
        if let Err(error) = joined {
            warn!(%error, "retiring sessions did not stop before shutdown");
        }
        writers.into_iter().flatten().collect()
    }

    /// Keeps a stop request waiting while {writer} still retries its records:
    /// after a `/reload` nothing else would.
    fn defer_until_saved(&self, writer: SessionPersistence) {
        let deferral = self.stop.defer();
        smol::spawn(async move {
            if let Err(error) = writer.settle().await {
                warn!(%error, "session writer stopped with unsaved records");
            }
            drop(deferral);
        })
        .detach();
    }

    fn save_drafts(&mut self) {
        for runtime in &mut self.sessions {
            runtime.save_drafts();
        }
    }

    fn shutdown(mut self) -> ShutdownReport {
        self.save_drafts();
        self.startup_prepares.clear();
        self.model_discovery = Discovery::idle();
        self.drive_provider_usage(ProviderUsageInput::Shutdown);
        let started = Instant::now();
        let mut phase_start = started;
        let mut lap = || {
            let elapsed = phase_start.elapsed().as_millis() as u64;
            phase_start = Instant::now();
            elapsed
        };
        let exit = self.sessions[self.focused].app.exit_request;
        drain_session_tool_lifecycles(self.sessions.iter().map(|rt| &rt.handles));
        for rt in &self.sessions {
            rt.handles.manager_and_root().0.retire_plugin_session();
        }
        for rt in &mut self.sessions {
            rt.cancel_background_work();
        }
        let kill_mcp_ms = lap();
        let heartbeat_deadline = Instant::now() + AGENT_SHUTDOWN_TIMEOUT;
        let mut tabs = Vec::with_capacity(self.sessions.len());
        let mut agent_tasks = Vec::with_capacity(self.sessions.len());
        let mut coordinators = Vec::with_capacity(self.sessions.len());
        let mut heartbeats = Vec::with_capacity(self.sessions.len());
        let mut writers = Vec::with_capacity(self.sessions.len());
        let mut deleted_sessions = Vec::new();
        for rt in self.sessions.drain(..) {
            let SessionRuntime {
                mut app,
                handles,
                coordinator,
                session_lock,
                deleted,
                checkpoint,
                ..
            } = rt;
            if deleted {
                deleted_sessions.push(app.state.projection.id);
            }
            app.input_box.settle_history(heartbeat_deadline);
            let heartbeat_timeout = heartbeat_deadline.saturating_duration_since(Instant::now());
            let settled_lock = settle_lock_state(session_lock, heartbeat_timeout);
            match settled_lock {
                LockSettlement::Held(lease) => {
                    heartbeats.push(LockHeartbeat::spawn(lease, || {}));
                }
                LockSettlement::TimedOut => {
                    warn!(id = %app.state.projection.id, "session lock heartbeat timed out during shutdown");
                }
                LockSettlement::Lost | LockSettlement::None => {}
            }
            writers.push(checkpoint);
            coordinators.push(coordinator);
            // `app` drops at the end of this iteration, closing the
            // channels the agent loop waits on, so `join_all` can finish.
            tabs.push(handles.manager_and_root().0.journal());
            agent_tasks.push(handles.suspend());
        }
        let save_sessions_ms = lap();
        crate::agent::join_all(agent_tasks, AGENT_SHUTDOWN_TIMEOUT);
        let retirement_deadline = Instant::now() + RETIREMENT_TIMEOUT;
        self.settle_openings(retirement_deadline);
        writers.extend(self.join_retiring(retirement_deadline));
        // Dropping the handles is the teardown: the coordinator's loop ends
        // when its channel closes and unregisters on the way out, and `Close`
        // persists nothing. Awaiting it would buy nothing and could hang exit
        // behind a turn that never finishes.
        drop(coordinators);
        let join_agents_ms = lap();
        if let Some(ref h) = self.ctx.mcp_handle {
            smol::block_on(h.shutdown());
        }
        let mcp_shutdown_ms = lap();
        drain_writers(&writers, AGENT_SHUTDOWN_TIMEOUT);
        writers.retain(has_unsaved);
        let unsaved = writers.iter().filter_map(unsaved_notice).collect();
        for writer in writers {
            self.defer_until_saved(writer);
        }
        if !OrderedSaves::flush_all(AGENT_SHUTDOWN_TIMEOUT) {
            warn!("settings and input history saves did not finish before shutdown");
        }
        let storage_drain_ms = lap();
        drop(heartbeats);
        let release_locks_ms = lap();
        info!(
            kill_mcp_ms,
            save_sessions_ms,
            join_agents_ms,
            mcp_shutdown_ms,
            storage_drain_ms,
            release_locks_ms,
            total_ms = started.elapsed().as_millis() as u64,
            "ui shutdown phases"
        );
        ShutdownReport {
            exit,
            tabs: tabs.iter().map(|journal| journal.projection()).collect(),
            focused: self.focused,
            unsaved,
            deleted: deleted_sessions,
        }
    }
}
