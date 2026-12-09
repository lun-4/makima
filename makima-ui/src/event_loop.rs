//! Multi-session supervisor: every session owns an `App` + `RuntimeChannels` and
//! keeps draining agent events while backgrounded; only the focused session
//! renders and receives input. `SpawnCtx` carries the shared resources needed
//! to spawn session runtimes at any point.
//!
//! Terminal input arrives on a channel (see [`InputReader`]), so the loop
//! waits on every event source at once and wakes the moment a plugin action,
//! agent event, or keypress arrives instead of sleeping in `event::poll`.

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

use color_eyre::Result;
use color_eyre::eyre::eyre;

use makima_agent::actor::{ActorEvent, PreparedModel};
use makima_agent::command::CustomCommand;
use makima_agent::headless::default_model_preparer;
use makima_agent::journal::SessionJournalSnapshot;
use makima_agent::permissions::PermissionManager;
use makima_agent::rewind::RewindOutcome;
use makima_agent::session::PrepareOptions;
use makima_agent::session::coordinator::ModelPreparer;
use makima_agent::tools::FileWriteLocks;
use makima_agent::{AgentConfig, AgentEvent, mcp};
use makima_config::project::TrustQuestion;
use makima_config::{ModelPolicy, ProjectConfig, SessionDefaults, UiConfig};
use makima_lua::orchestration::{AgentOrchestration, Discovery, ModelCatalog};
use makima_lua::ui_sink::UiSink;
use makima_lua::{
    EventHandle, HintReader, KeymapReader, ProviderUsageInvalidation, ProviderUsageReply,
    StatusContentReader, UiAction,
};
use makima_providers::Timeouts;
use makima_providers::provider::Provider;
use makima_providers::{Model, ProviderRegistry};
use makima_storage::StateDir;
use makima_storage::defaults::DefaultsStore;
use makima_storage::id::{MakimaId, MakimaIdParseError};
use makima_storage::session_lock::{self, ClaimedSessionLock};
use makima_storage::sessions::SESSIONS_DIR;
use tracing::{info, warn};

use crate::AppSession;
use crate::agent::pending::PendingProvider;
use crate::agent::{ProviderChange, ProviderSlot, SystemPromptOverride};
use crate::app::{App, Msg};
use crate::color_compat;
use crate::command_runtime::{CLOSED_TARGET_ERR, CommandEvent, CommandRuntime};
use crate::components::arg_completion::{ModelArgSource, ThemeArgSource};
use crate::components::input::Submission;
use crate::components::{Action, ExitRequest};
use crate::input::InputReader;
use crate::model_capabilities::ModelCapabilityCache;
use crate::provider_usage::{ProviderUsageCoordinator, ProviderUsageInput};
use crate::repaint::{Dirty, IDLE_POLL};

use crate::terminal;
use crate::theme::ThemesProvider;

/// Max events handled per frame so a flood cannot starve rendering.
const DRAIN_BUDGET: usize = 256;

fn claim_lock(dir: &Path, id: &MakimaId) -> Result<ClaimedSessionLock> {
    session_lock::claim(dir, id)?.ok_or_else(|| eyre!(session_lock::OPEN_ELSEWHERE_MSG))
}

mod actions;
mod approval;
mod commands;
mod config;
mod input;
mod lifecycle;
mod lock;
mod models;
mod notify;
mod orchestration;
mod runtime;
mod spawn;
#[cfg(test)]
mod tests;
mod ui_actions;
mod usage;
mod wake;

use actions::WakeOperation;
use approval::{ApprovalStep, PendingPlanApproval};
use config::{
    SessionOpKind, dispatch_mode_commit, dispatch_option_change, dispatch_option_toggle,
    prepare_config_change, reserve_config_change, runtime_config_mutations,
};
use lifecycle::NewTab;
use lock::{
    LockSettlement, RenewingDeletionLease, SessionLockState, complete_runtime_heartbeat,
    release_lock_state, settle_lock_state, start_runtime_heartbeat,
    stop_runtime_after_recovery_failure,
};
use models::{StartupPrepare, discover_models};
use notify::{RunNotificationState, SessionStatus, is_current_top_level};
use orchestration::OrchestrationRevision;
use runtime::{
    PreparedSessionRuntime, RuntimeTarget, SessionRuntime, complete_option_toggle,
    drain_session_tool_lifecycles, ensure_replacement_lock_available, replace_session_runtime,
    rollback_startup_runtimes, selected_agent, selected_graph_agent,
};
use spawn::SpawnCtx;
use wake::{InternalEvent, Wake};

const GLOBAL_WAKE_SOURCES: usize = 6;
const SESSION_WAKE_SOURCES: usize = 3;
const AGENT_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(3);
const SESSION_OP_TIMEOUT: Duration = Duration::from_secs(30);
const SESSION_OP_TIMEOUT_ERR: &str = "session operation timed out";
const REWIND_UNCERTAIN: &str = "Rewind applied, but durability is uncertain";
const CONFIG_EXPIRED_ERR: &str = "configuration preparation expired";
const UNSUPPORTED_AGENT_OPTION_PREFIX: &str = "unsupported agent option";
const PROVIDER_USAGE_CHANGED_ERR: &str = "provider changed while fetching usage";
const PROVIDER_USAGE_SHUTDOWN_ERR: &str = "UI shut down while fetching usage";
const NOT_LIVE_ERR: &str = "session not live";
const NO_MAILBOX_ERR: &str = "no live session to move a tool call in";
const MOVED_BACKGROUND_PREFIX: &str = "Moved to the background: ";
const STARTUP_FALLBACK_NOT_ADOPTED: &str =
    "startup model fallback did not replace the pending provider";
const UNKNOWN_PROVIDER: &str = "Unknown";
#[cfg(test)]
const RECOVERY_ACTIVATION_FAILED: &str = "recovery activation failed";
const RUNTIME_GONE_ERR: &str = "session closed while its model was preparing";
const LOCK_LOST_MSG: &str = "Session lock lost to another process; stopping without saving";
const LOCK_LOST_REPLACEMENT_ERR: &str = "session lock was lost; replacement is disabled";
const LOCK_UNAVAILABLE_REPLACEMENT_ERR: &str =
    "session lock ownership is unavailable; replacement is disabled";

static NEXT_RUNTIME_GENERATION: AtomicU64 = AtomicU64::new(1);
/// Sessions this process published as a tab, kept across plugin reloads, so
/// bringing one back is a tab switch and not a resume.
static OPENED_SESSIONS: LazyLock<Mutex<HashSet<MakimaId>>> = LazyLock::new(Mutex::default);

pub(crate) struct ShutdownReport {
    pub exit: ExitRequest,
    pub tabs: Vec<Arc<SessionJournalSnapshot>>,
    pub focused: usize,
}

pub enum StartupSessions {
    Open(Box<AppSession>),
    Reload(Vec<MakimaId>),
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
    pub status_content_reader: StatusContentReader,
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
}

fn assign_session_focus(outgoing: &mut App, focused: &mut usize, next: usize) {
    if *focused != next {
        let dirty = outgoing.cancel_middle_scroll();
        outgoing.pending_dirty |= dirty;
        *focused = next;
    }
}

fn prepare_terminal_handoff<'a>(
    apps: impl IntoIterator<Item = &'a mut App>,
    terminal_focused: &mut bool,
) {
    for app in apps {
        let dirty = app.cancel_middle_scroll();
        app.pending_dirty |= dirty;
    }
    *terminal_focused = false;
}

fn tick_session(app: &mut App, focused: bool, now: Instant) -> (Dirty, Vec<Action>) {
    let (mut dirty, actions) = app.poll_login_picker();
    if focused {
        dirty |= app.tick_at(now);
    } else {
        dirty |= app.float_mgr.tick();
        dirty |= app.tick_edge_scroll();
        dirty |= app.tick_error_expiry();
        dirty |= app.poll_image_paste();
        dirty |= app.btw_modal.poll();
        dirty |= app.status_bar.poll_branch_update();
        dirty |= app.mcp_picker.refresh();
    }
    (dirty, actions)
}

fn parse_session_id(id: &str) -> Result<MakimaId, String> {
    id.parse().map_err(|e: MakimaIdParseError| e.to_string())
}

pub(crate) struct EventLoop<'t> {
    terminal: &'t mut ratatui::DefaultTerminal,
    sessions: Vec<SessionRuntime>,
    focused: usize,
    session_picker: bool,
    last_focused: Option<MakimaId>,
    terminal_focused: bool,
    notifier: Option<terminal::TerminalNotifier>,
    ctx: SpawnCtx,
    orchestration: Arc<AgentOrchestration>,
    orchestration_revisions: Vec<OrchestrationRevision>,
    orchestration_focus: Option<usize>,
    sessions_dir: PathBuf,
    last_heartbeat: Instant,
    input: InputReader,
    next_wake_source: usize,
    warn_rx: flume::Receiver<String>,
    warn_tx: flume::Sender<String>,
    ui_action_rx: flume::Receiver<UiAction>,
    command_rx: flume::Receiver<CommandEvent>,
    provider_change_rx: flume::Receiver<ProviderChange>,
    provider_usage: ProviderUsageCoordinator<flume::Sender<ProviderUsageReply>>,
    next_status_invalidation: u64,
    pending_status_invalidation: Option<ProviderUsageInvalidation>,
    internal_tx: flume::Sender<InternalEvent>,
    internal_rx: flume::Receiver<InternalEvent>,
    model_discovery: Discovery,
    startup_prepares: Vec<smol::Task<()>>,
}

impl<'t> EventLoop<'t> {
    pub(crate) fn new(
        terminal: &'t mut ratatui::DefaultTerminal,
        params: EventLoopParams,
    ) -> Result<Self> {
        let prepare = default_model_preparer(Arc::clone(&params.providers));
        Self::new_with(terminal, params, prepare, InputReader::spawn)
    }

    fn new_with(
        terminal: &'t mut ratatui::DefaultTerminal,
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
            status_content_reader,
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
        } = params;

        lua_event_handle.set_clock_format(crate::clock::resolved(ui_config.clock_format));

        // Apply the config theme before the warmup thread spawns, or warmup
        // could bake the syntax palette from the old theme. Only the
        // in-memory name is set, so the user's saved pick survives.
        if let Some(ref name) = ui_config.theme {
            let provider = crate::theme::default_provider();
            match provider.install(name) {
                Ok(()) => provider.select(name),
                Err(e) => startup_warnings.push(format!("config ui.theme: {e}")),
            }
        }

        // Seed the highlight palette for the active theme synchronously. For a
        // saved (non-config) theme `install` never runs, so without this the
        // palette only lands on the warmup thread and plugins that cache
        // `theme_color` at load (e.g. the splash) bake the fallback instead of
        // the real theme. Cheap: it only swaps the theme + a few UI colors; the
        // expensive syntax-set build stays on the warmup thread.
        crate::highlight::refresh_syntax_theme();

        static PROCESS_WARMUP: std::sync::Once = std::sync::Once::new();
        PROCESS_WARMUP.call_once(|| {
            makima_highlight::pool::spawn(crate::highlight::warmup);
            crate::update::spawn_check();
        });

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
        let catalog = ModelCatalog::offline(Arc::clone(&providers), &model_policy);
        let sessions_dir = storage.ensure_subdir(SESSIONS_DIR)?;

        let notifier = terminal::TerminalNotifier::new(ui_config.notifications);
        let model_capabilities = ModelCapabilityCache::provider_adjusted(Arc::clone(&providers), {
            let internal_tx = internal_tx.clone();
            move || {
                let _ = internal_tx.send(InternalEvent::ModelCapabilitiesResolved);
            }
        });
        let model_completion = Arc::new(ModelArgSource::new(
            catalog.specs(),
            Arc::clone(&model_capabilities),
        ));
        let theme_completion = Arc::new(ThemeArgSource::new(
            crate::theme::default_provider().clone(),
        ));
        let (command_runtime, command_rx) = CommandRuntime::new(
            &commands,
            command_registry,
            model_completion,
            theme_completion,
        );
        let command_runtime = Arc::new(command_runtime);
        let (mcp_handle, mcp_config_errors) =
            smol::block_on(mcp::start(&cwd, project_config.clone()));
        let mut ctx = SpawnCtx {
            initial_model_override: explicit_model,
            workspace_cwd: cwd.to_string_lossy().into_owned(),
            file_write_locks: Arc::new(FileWriteLocks::new()),
            prepare_provider,
            providers,
            storage,
            sessions_dir: sessions_dir.clone(),
            config,
            ui_config,
            input_history_size,
            permissions,
            timeouts,
            keymap_reader,
            hint_reader,
            status_content_reader,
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

        let (sessions, reloading) = match sessions {
            StartupSessions::Open(session) => (vec![*session], false),
            StartupSessions::Reload(ids) => (
                ids.into_iter()
                    .map(|id| AppSession::load(id, &ctx.storage))
                    .collect::<Result<Vec<_>, _>>()?,
                true,
            ),
        };
        let mut runtimes = Vec::with_capacity(sessions.len());
        let mut on_startup_provider = Vec::new();
        let mut prepares = Vec::new();
        for session in sessions {
            let pending = Arc::new(PendingProvider::default());
            let runtime = ctx
                .prepare_runtime_with_options(
                    session,
                    None,
                    PrepareOptions {
                        expected_cwd: (!reloading).then(|| ctx.workspace_cwd.clone()),
                        ..Default::default()
                    },
                    Some(Arc::clone(&pending)),
                )
                .and_then(|prepared| prepared.activate(&ctx.model_slot, None));
            let runtime = match runtime {
                Ok(runtime) => runtime,
                Err(error) => {
                    rollback_startup_runtimes(runtimes);
                    return Err(error);
                }
            };
            if let Some(config) = runtime.config() {
                let seeded = (
                    runtime.id(),
                    PreparedModel {
                        model: config.model.clone(),
                        provider: Arc::clone(&config.provider),
                    },
                );
                let spec = config.model.spec();
                if spec == model.spec() {
                    on_startup_provider.push(seeded);
                } else {
                    prepares.push(StartupPrepare {
                        spec: Arc::from(spec),
                        pending,
                        root: false,
                        targets: vec![seeded],
                    });
                }
            }
            runtimes.push(runtime);
        }
        ctx.initial_model_override = false;
        if let Some(pending) = startup_pending {
            prepares.push(StartupPrepare {
                spec: Arc::from(model.spec()),
                pending,
                root: true,
                targets: on_startup_provider,
            });
        }
        if runtimes.is_empty() {
            return Err(eyre!("event loop needs at least one session"));
        }
        let startup_prepares = prepares
            .into_iter()
            .map(|prepare| prepare.spawn(Arc::clone(&ctx.prepare_provider), internal_tx.clone()))
            .collect();
        let focused = focused.min(runtimes.len() - 1);
        let app = &mut runtimes[focused].app;
        app.exit_on_done = exit_on_done;
        if needs_login {
            app.login_picker.open();
        }
        if !ctx.mcp_config_errors.is_empty() {
            let msg = format!("MCP config error: {}", ctx.mcp_config_errors);
            app.flash(msg);
        }
        if let Some(notice) = startup_notice {
            app.flash(notice);
        }
        for w in startup_warnings {
            app.flash(w);
        }

        let orchestration = Arc::new(AgentOrchestration::new(ctx.catalog.specs()));
        ctx.catalog.attach(&orchestration);
        ctx.lua_event_handle
            .install_orchestration_services(orchestration.clone());
        let model_discovery = discover_models(
            &ctx.catalog,
            Arc::clone(&ctx.model_policy),
            model.provider.to_string(),
            warn_tx.clone(),
            internal_tx.clone(),
        );
        let mut event_loop = Self {
            terminal,
            sessions: runtimes,
            focused,
            session_picker,
            last_focused: None,
            terminal_focused: false,
            notifier,
            ctx,
            orchestration,
            orchestration_revisions: Vec::new(),
            orchestration_focus: None,
            sessions_dir,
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
        let mut paint_due: Option<Instant> = None;
        let result = loop {
            self.sync_orchestration();
            dirty |= self.tick();
            if self.sessions[self.focused].app.take_pending_bell() {
                ring_bell();
            }
            match self.drain_channels() {
                Ok(d) => dirty |= d,
                Err(e) => break Err(e),
            }
            for (index, runtime) in self.sessions.iter_mut().enumerate() {
                if !runtime.lock_lost {
                    runtime.app.persist_input();
                }
                let changed = runtime.app.refresh_session_projection();
                dirty |= Dirty::from(changed && index == self.focused);
            }
            if dirty.take() {
                paint_due = None;
                let app = &mut self.sessions[self.focused].app;
                if let Err(e) = self.terminal.draw(|f| {
                    app.view(f);
                    color_compat::downgrade_if_needed(f.buffer_mut());
                }) {
                    break Err(e.into());
                }
            }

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
                None => dirty |= Dirty::from(paint_due.is_some_and(|due| Instant::now() >= due)),
            }
        };
        // Fatal errors still save every session, kill MCP process groups,
        // and drain the storage writer before the process exits.
        let report = self.shutdown();
        result.map(|()| report)
    }

    fn handle_wake(&mut self, wake: Wake) -> Result<()> {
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
            Wake::Warn(warning) => self.focused_app().flash(warning),
            Wake::Command(command) => self.handle_command(command),
            Wake::ProviderChanged(change) => self.handle_provider_change(change),
            Wake::Internal(event) => self.handle_internal(event),
        }
        Ok(())
    }

    fn handle_internal(&mut self, event: InternalEvent) {
        match event {
            InternalEvent::AgentWoken {
                runtime,
                agent,
                operation,
                result,
            } => {
                let Some(idx) = self.runtime_position(&runtime) else {
                    return;
                };
                self.sync_orchestration();
                let app = &mut self.sessions[idx].app;
                match operation {
                    WakeOperation::Input(_) => app.input_wake_pending = false,
                    WakeOperation::Rewind => app.rewind_pending = false,
                }
                if let Err(error) = result {
                    app.flash(error);
                } else if app.selected_agent_id() != Some(agent) {
                    app.flash(CLOSED_TARGET_ERR.into());
                } else {
                    match operation {
                        WakeOperation::Input(submission) => {
                            let actions = app.handle_submit(submission);
                            self.dispatch(idx, actions);
                        }
                        WakeOperation::Rewind => self.handle_action(idx, Action::BeginRewind),
                    }
                }
            }
            InternalEvent::PlanApprovalReady {
                session,
                runtime,
                request,
                result,
            } => {
                if let Some(idx) = self.position(session).filter(|idx| {
                    Arc::ptr_eq(&runtime, &self.sessions[*idx].handles.identity())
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
                spec,
                provider,
                model,
            } => self.apply_rediscovered_model(&spec, provider, model),
            InternalEvent::StartupPrepared {
                spec,
                root,
                targets,
                result,
                fallback_waiter,
            } => self.complete_startup_prepare(spec, root, targets, result, fallback_waiter),
            InternalEvent::RuntimePrepared {
                target,
                session,
                result,
            } => self.complete_bring_up(target, *session, result),
            InternalEvent::NewTabPrepared {
                session,
                tab,
                result,
            } => self.complete_new_tab(*session, tab, result),
            InternalEvent::RewindCommitted {
                runtime,
                agent,
                result,
            } => {
                if let Some(idx) = self.runtime_position(&runtime) {
                    let rt = &mut self.sessions[idx];
                    rt.app.rewind_pending = false;
                    let (manager, root) = rt.handles.manager_and_root();
                    match result {
                        Ok(RewindOutcome::Fork {
                            history,
                            draft,
                            warning,
                        }) => {
                            rt.app.refresh_session_projection();
                            if agent == root {
                                rt.app.finish_root_rewind(draft);
                            } else {
                                rt.app.finish_child_rewind(
                                    manager.reference(agent),
                                    history,
                                    draft,
                                );
                            }
                            if let Some(warning) = warning {
                                rt.app.flash(format!("{REWIND_UNCERTAIN}: {warning}"));
                            }
                        }
                        Ok(RewindOutcome::PlanningSession(parent)) if agent == root => {
                            self.back_to_planning(idx, parent.session);
                        }
                        Ok(RewindOutcome::PlanningSession(_)) => {}
                        Err(error) => rt.app.flash(error),
                    }
                }
            }
            InternalEvent::SessionOp {
                session,
                runtime,
                kind,
                result,
            } => {
                let current = self.position(session).is_some_and(|idx| {
                    Arc::ptr_eq(&runtime, &self.sessions[idx].handles.identity())
                });
                if current {
                    self.handle_session_op(session, kind, result);
                }
            }
            InternalEvent::ProviderUsageFetched {
                fetch_id,
                provider,
                result,
            } => {
                let current = self.focused_model_slot().load().provider.identity();
                if provider != current {
                    let outputs = self
                        .provider_usage
                        .handle(ProviderUsageInput::Transition { provider: current });
                    self.handle_provider_usage_outputs(outputs);
                }
                let outputs = self.provider_usage.handle(ProviderUsageInput::Completed {
                    fetch_id,
                    provider,
                    result,
                });
                self.handle_provider_usage_outputs(outputs);
            }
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
            while let Ok(commit) = rt.config_commits.try_recv() {
                if rt.project_config(&commit) {
                    dirty = Dirty::YES;
                }
            }
            dirty |= rt.app.sync_writer_warning();
            let (session_dirty, actions) = tick_session(&mut rt.app, i == self.focused, now);
            dirty |= session_dirty;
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
            ring_bell();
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

    fn shutdown(mut self) -> ShutdownReport {
        self.startup_prepares.clear();
        self.model_discovery = Discovery::idle();
        let outputs = self.provider_usage.handle(ProviderUsageInput::Shutdown);
        self.handle_provider_usage_outputs(outputs);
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
        let mut session_leases = Vec::with_capacity(self.sessions.len());
        let mut writers = Vec::with_capacity(self.sessions.len());
        for rt in self.sessions.drain(..) {
            let SessionRuntime {
                mut app,
                handles,
                coordinator,
                session_lock,
                lock_lost,
                checkpoint,
                ..
            } = rt;
            let heartbeat_timeout = heartbeat_deadline.saturating_duration_since(Instant::now());
            let settled_lock = settle_lock_state(session_lock, heartbeat_timeout);
            match settled_lock {
                LockSettlement::Held(lease) => {
                    if !lock_lost {
                        app.persist_input();
                    }
                    session_leases.push((app.state.projection.id, lease));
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
            agent_tasks.push(handles.shutdown());
        }
        let save_sessions_ms = lap();
        crate::agent::join_all(agent_tasks, AGENT_SHUTDOWN_TIMEOUT);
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
        for writer in writers {
            let _ = smol::block_on(bounded_session_op(
                async { writer.drain().await.map_err(|error| error.to_string()) },
                AGENT_SHUTDOWN_TIMEOUT,
            ));
            let status = writer.status();
            if status.unsaved_records > 0 {
                eprintln!(
                    "Warning: exiting with {} unsaved session records{}",
                    status.unsaved_records,
                    status
                        .error
                        .map(|error| format!(": {error}"))
                        .unwrap_or_default()
                );
            }
        }
        let storage_drain_ms = lap();
        for (id, lease) in session_leases {
            if let Err(error) = lease.release() {
                warn!(%id, %error, "session lock release failed");
            }
        }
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
        }
    }
}

async fn bounded_session_op<T, F>(op: F, timeout: Duration) -> Result<T, String>
where
    F: std::future::Future<Output = Result<T, String>>,
{
    futures_lite::future::or(op, async move {
        smol::Timer::after(timeout).await;
        Err(SESSION_OP_TIMEOUT_ERR.to_owned())
    })
    .await
}

fn ring_bell() {
    use std::io::Write;
    let mut out = std::io::stdout().lock();
    let _ = out.write_all(b"\x07");
    let _ = out.flush();
}
