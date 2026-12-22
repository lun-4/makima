use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use color_eyre::Result;
use color_eyre::eyre::eyre;

use futures_lite::future::or;
use makima_agent::journal::SessionJournalSnapshot;
use makima_agent::{AgentConfig, AgentEvent};
use makima_config::UiConfig;
use makima_config::project::TrustQuestion;
use makima_domain::ModelPolicy;
use makima_domain::id::MakimaId;
use makima_lua::session_host::{SHUTDOWN_LIMIT, session_has_content};
use makima_lua::ui_sink::UiSink;
use makima_lua::{
    AskNews, BarReader, CommandMenuReader, HintReader, KeymapReader, LuaPort, McpReader,
    ShutdownResult, ToastEvent, ToastReader, UiAction,
};
use makima_storage::store::StoreStatus;
use tracing::{info, warn};

use crate::app::{App, Msg, Notice};
use crate::color_compat;
use crate::command_runtime::CommandRuntime;
use crate::components::arg_completion::ThemeCompletion;
use crate::components::input::Submission;
use crate::components::{Action, ExitRequest};
use crate::input::InputReader;
use crate::repaint::{Dirty, IDLE_POLL};

use crate::terminal;
use ratatui::DefaultTerminal;

/// Max events handled per frame so a flood cannot starve rendering.
const DRAIN_BUDGET: usize = 256;

mod actions;
mod approval;
mod commands;
mod config;
mod input;
mod lifecycle;
mod lock;
mod notify;
mod runtime;
mod spawn;
mod startup;
#[cfg(test)]
mod tests;
mod toast_timers;
mod ui_actions;
mod views;
mod wake;

use actions::WakeOperation;
use approval::PendingPlanApproval;
use config::{SessionOpKind, dispatch_configure, dispatch_yolo};
use input::{assign_session_focus, prepare_terminal_handoff};
use lifecycle::{NewTab, Opening};
use lock::LOCK_LOST_ERR;
use notify::{RunNotificationState, SessionStatus, is_current_top_level};
use runtime::{RuntimeTarget, SessionRuntime, tick_session};
use spawn::TabCtx;
use toast_timers::ToastTimers;
use views::PublishedViews;
use wake::{InternalEvent, Wake};

/// How long the worker gets to answer for the last input history and settings.
const SAVE_TIMEOUT: Duration = Duration::from_secs(3);
/// The worker keeps to its own limit, so this only guards against one that is
/// stuck.
const WORKER_SHUTDOWN_TIMEOUT: Duration = SHUTDOWN_LIMIT.saturating_add(Duration::from_secs(1));
const WORKER_STUCK: &str = "the session worker did not finish in time";
const NOT_LIVE_ERR: &str = "session not live";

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
            .filter(|session| session_has_content(session))
            .filter(|session| !self.deleted.contains(&session.id))
            .map(|session| (session.id, session.title().to_owned()))
    }
}

/// The sessions the TUI starts with, one per tab.
pub enum StartupSessions {
    New,
    Resume(MakimaId),
    Reload(Vec<MakimaId>),
}

pub struct EventLoopParams {
    pub needs_login: bool,
    pub sessions: StartupSessions,
    pub focused: usize,
    pub startup_warnings: Vec<String>,
    pub config: AgentConfig,
    pub ui_config: UiConfig,
    pub input_history_size: usize,
    pub exit_on_done: bool,
    pub command_menu: CommandMenuReader,
    /// One-shot startup request to open the session picker (bare `-c`).
    pub session_picker: bool,
    pub keymap_reader: KeymapReader,
    pub hint_reader: HintReader,
    pub bar_reader: BarReader,
    pub toast_reader: ToastReader,
    pub mcp_reader: McpReader,
    pub ui_action_rx: flume::Receiver<UiAction>,
    pub lua_event_handle: LuaPort,
    pub model_policy: Arc<ModelPolicy>,
    pub trust_question: Option<TrustQuestion>,
    pub startup_notice: Option<String>,
}

pub(crate) struct EventLoop<'t> {
    terminal: &'t mut DefaultTerminal,
    sessions: Vec<SessionRuntime>,
    focused: usize,
    session_picker: bool,
    last_focused: Option<MakimaId>,
    terminal_focused: bool,
    notifier: Option<terminal::TerminalNotifier>,
    ctx: TabCtx,
    input: InputReader,
    next_wake_source: usize,
    ui_action_rx: flume::Receiver<UiAction>,
    internal_tx: flume::Sender<InternalEvent>,
    internal_rx: flume::Receiver<InternalEvent>,
    /// The store's last status and refusal, which a new tab starts with.
    storage: (StoreStatus, Option<String>),
    /// Sessions that the worker opens now, each with the targets that asked
    /// for it again meanwhile; they are answered when it lands.
    opening_sessions: HashMap<MakimaId, Vec<RuntimeTarget>>,
    toast_timers: ToastTimers,
    views: PublishedViews,
    /// The theme generation the host has.
    appearance: Option<u64>,
}

impl<'t> EventLoop<'t> {
    pub(crate) fn new(terminal: &'t mut DefaultTerminal, params: EventLoopParams) -> Result<Self> {
        Self::new_with(terminal, params, InputReader::spawn)
    }

    fn new_with(
        terminal: &'t mut DefaultTerminal,
        params: EventLoopParams,
        input: impl FnOnce() -> InputReader,
    ) -> Result<Self> {
        let EventLoopParams {
            needs_login,
            sessions,
            focused,
            mut startup_warnings,
            config,
            ui_config,
            input_history_size,
            exit_on_done,
            command_menu,
            session_picker,
            keymap_reader,
            hint_reader,
            bar_reader,
            toast_reader,
            mcp_reader,
            ui_action_rx,
            lua_event_handle,
            model_policy,
            trust_question,
            startup_notice,
        } = params;
        #[cfg(test)]
        let host = lua_event_handle.sessions_for_test().clone();

        lua_event_handle.set_clock_format(crate::clock::resolved(ui_config.clock_format));

        startup::apply_config_theme(ui_config.theme.as_deref(), &mut startup_warnings);

        let (internal_tx, internal_rx) = flume::unbounded();
        let notifier = terminal::TerminalNotifier::new(ui_config.notifications);
        let command_runtime = Arc::new(CommandRuntime::new(
            command_menu,
            Arc::new(ThemeCompletion::new(
                crate::theme::default_provider().clone(),
            )),
        ));
        let ctx = TabCtx {
            #[cfg(test)]
            storage: host.ctx_for_test().storage.clone(),
            config,
            ui_config,
            input_history_size,
            keymap_reader,
            hint_reader,
            bar_reader,
            toast_reader,
            mcp_reader,
            lua_event_handle,
            model_policy,
            command_runtime,
            trust_question,
            #[cfg(test)]
            preparer: Arc::new(std::sync::Mutex::new(Arc::clone(
                &host.ctx_for_test().prepare_provider,
            ))),
            #[cfg(test)]
            host,
        };
        let mut runtimes = startup::open_runtimes(&ctx, sessions)?;
        let focused = focused.min(runtimes.len() - 1);
        let app = &mut runtimes[focused].app;
        app.exit_on_done = exit_on_done;
        startup::flash_notices(
            app,
            needs_login,
            ctx.mcp_reader.load_full().config_error.as_deref(),
            startup_notice,
            startup_warnings,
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
            input: input(),
            ui_action_rx,
            internal_tx,
            internal_rx,
            next_wake_source: 0,
            storage: (StoreStatus::Connected, None),
            opening_sessions: HashMap::new(),
            toast_timers: ToastTimers::default(),
            views: PublishedViews::default(),
            appearance: None,
        };
        event_loop.publish_appearance();
        event_loop.sync_plan_forms();
        for runtime in &mut event_loop.sessions {
            runtime.sync_hold();
            runtime.activate_deferred();
        }
        Ok(event_loop)
    }

    fn focused_app(&mut self) -> &mut App {
        &mut self.sessions[self.focused].app
    }

    fn start(&mut self, initial_prompt: Option<String>) {
        self.sync_plan_forms();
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
            self.sync_plan_forms();
            dirty |= self.tick();
            if self.sessions[self.focused].app.take_pending_bell() {
                terminal::ring_bell();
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
                runtime.view_dirty |= changed;
                dirty |= Dirty::from(changed && index == self.focused);
            }
            let changed = dirty.take();
            if self.settle_frame(changed, motion.take()) {
                paint_due = None;
                let app = &mut self.sessions[self.focused].app;
                if let Err(e) = self.terminal.draw(|f| {
                    app.view(f);
                    color_compat::downgrade_if_needed(f.buffer_mut());
                }) {
                    break Err(e.into());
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
        // After a fatal error too, the worker saves every session, kills MCP
        // process groups and drains the storage writer before the process
        // exits.
        let report = self.shutdown();
        result.map(|()| report)
    }

    /// Publishes the views and answers whether the focused session owes a
    /// paint. A frame owed to a change compares that session's views again,
    /// since the bars it draws re-read them; one owed to motion alone (a
    /// spinner, a countdown) redraws what the views already describe.
    fn settle_frame(&mut self, changed: bool, motion: bool) -> bool {
        self.sessions[self.focused].view_dirty |= changed;
        self.publish_appearance();
        self.publish_views();
        changed || motion
    }

    /// The host draws finished tool bodies in our colours, so it hears of a
    /// new theme before the frame that asks for them.
    fn publish_appearance(&mut self) {
        let generation = makima_highlight::theme_generation();
        if self.appearance.replace(generation) != Some(generation) {
            self.ctx
                .lua_event_handle
                .set_appearance(self.ctx.ui_config.tool_output_lines);
        }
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
            Wake::Agent(index, _)
            | Wake::Ask(index, _)
            | Wake::Approval(index, _)
            | Wake::Command(index, _)
            | Wake::Resumed(index)
            | Wake::Actor(index, _)
            | Wake::Shell(index, _)
            | Wake::Changed(index) => {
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
            Wake::Ask(i, news) => self.handle_ask(i, news),
            Wake::Approval(i, news) => self.complete_plan_approval(i, news),
            Wake::Actor(i, event) => self.sessions[i].app.handle_actor_event(event),
            Wake::Shell(i, event) => self.sessions[i].app.handle_shell_event(event),
            // The loop reads the projection and the views before it draws.
            Wake::Changed(_) => {}
            Wake::Command(i, event) => self.handle_command(i, event),
            Wake::Resumed(i) => self.sessions[i].app.redraw_session(),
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
            } => self.complete_agent_wake(runtime, agent, operation, result),
            InternalEvent::PlanRead {
                runtime,
                agent,
                result,
            } => self.complete_plan_read(runtime, agent, result),
            InternalEvent::RuntimeOpened { opening, result } => self.complete_open(opening, result),
            InternalEvent::RewindCommitted {
                runtime,
                agent,
                result,
            } => self.complete_rewind(runtime, agent, result),
            InternalEvent::SessionOp {
                runtime,
                kind,
                result,
            } => self.handle_session_op(runtime, kind, result),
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
        let mut login_actions: Vec<(usize, Vec<Action>)> = Vec::new();
        for (i, rt) in self.sessions.iter_mut().enumerate() {
            let mut runtime_dirty = Dirty::from(rt.follow_end());
            runtime_dirty |= Dirty::from(rt.follow_config());
            let (session_dirty, actions) = tick_session(&mut rt.app, i == self.focused, now);
            runtime_dirty |= session_dirty;
            rt.view_dirty |= runtime_dirty == Dirty::YES;
            rt.poll_restoring();
            dirty |= runtime_dirty;
            if !actions.is_empty() {
                login_actions.push((i, actions));
            }
        }
        for (i, actions) in login_actions {
            self.dispatch(i, actions);
        }
        dirty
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
            AgentEvent::StreamClosed => rt.stream_closed = true,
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

    fn handle_ask(&mut self, idx: usize, news: AskNews) {
        let actions = self.sessions[idx].app.update(Msg::Ask(news));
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
        for runtime in &mut self.sessions {
            runtime.sync_hold();
        }
        self.emit_status_changes();
        self.emit_notifications();
        // An `exit_on_done` exit waits on the settled notification; a dead agent
        // loop can never send it, so fail instead of hanging forever.
        if let Some(runtime) = self.sessions.iter().find(|rt| {
            rt.app.exit_request != ExitRequest::None
                && rt.notifications.waiting_for_drain()
                && rt.stream_closed
                && rt.handles.events.is_empty()
        }) {
            return Err(eyre!(
                "agent for session {} stopped before queue drain",
                runtime.id()
            ));
        }
        Ok(dirty)
    }

    fn shutdown(mut self) -> ShutdownReport {
        let started = Instant::now();
        let exit = self.sessions[self.focused].app.exit_request;
        for rt in &mut self.sessions {
            if !rt.lock_lost {
                rt.app.persist_input();
            }
        }
        let ending = self.ctx.lua_event_handle.shutdown();
        let ended = smol::block_on(or(
            async { ending.await.map_err(|refusal| refusal.message) },
            async {
                smol::Timer::after(WORKER_SHUTDOWN_TIMEOUT).await;
                Err(WORKER_STUCK.to_owned())
            },
        ));
        let ShutdownResult { unsaved, deleted } = ended.unwrap_or_else(|error| {
            warn!(%error, "the sessions may not be saved");
            ShutdownResult::default()
        });
        let worker_ms = started.elapsed().as_millis() as u64;
        let deadline = Instant::now() + SAVE_TIMEOUT;
        let mut tabs = Vec::with_capacity(self.sessions.len());
        for rt in &mut self.sessions {
            rt.app.refresh_session_projection();
            tabs.push(rt.app.session_projection());
        }
        if !self.ctx.lua_event_handle.settle_saves(deadline) {
            warn!("theme, recent models and input history may not be saved");
        }
        info!(
            worker_ms,
            total_ms = started.elapsed().as_millis() as u64,
            "ui shutdown phases"
        );
        ShutdownReport {
            exit,
            tabs,
            focused: self.focused,
            unsaved,
            deleted,
        }
    }
}
