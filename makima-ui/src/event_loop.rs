use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use color_eyre::Result;
use color_eyre::eyre::{Report, bail, eyre};

use futures::future::join_all;
use futures_lite::future::or;
use makima_agent::AgentEvent;
use makima_config::env::ClientEnv;
use makima_domain::id::MakimaId;
use makima_lua::session_host::SHUTDOWN_LIMIT;
use makima_lua::{OpenSession, SessionsElsewhere, ToastEvent};
use makima_storage::ordered_saves::OrderedSaves;
use tracing::{info, warn};

use crate::app::outbox::{ForLoop, Room};
use crate::app::{App, Msg, Notice, OtherToast};
use crate::color_compat;
use crate::components::input::Submission;
use crate::components::{Action, ExitRequest};
use crate::input::InputReader;
use crate::repaint::{Dirty, IDLE_POLL};
use crate::workers::{Launcher, TabWorker};
use makima_agent::stop::StopRequest;

use crate::terminal;
use ratatui::DefaultTerminal;

mod actions;
mod approval;
mod commands;
mod config;
mod handoff;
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
use handoff::{Handoff, TOO_LATE};
use input::{assign_session_focus, prepare_terminal_handoff};
use lifecycle::{NewTab, Opening};
use notify::{RunNotificationState, SessionStatus, is_current_top_level};
use runtime::{Place, RuntimeTarget, SessionRuntime, tick_session};
use spawn::{Greeting, OwnWorker, StartWorker, TabCtx};
use startup::ShownNotices;
use toast_timers::ToastTimers;
use views::PublishedViews;
use wake::{InternalEvent, Wake};

/// How long the worker gets to answer for the last input history and settings.
const SAVE_TIMEOUT: Duration = Duration::from_secs(3);
/// The worker keeps to its own limit, so this only guards against one that is
/// stuck.
const WORKER_SHUTDOWN_TIMEOUT: Duration = SHUTDOWN_LIMIT.saturating_add(Duration::from_secs(1));
/// How long leaving waits for what the user just sent.
const SEND_TIMEOUT: Duration = Duration::from_secs(3);
const SEND_POLL: Duration = Duration::from_millis(10);
const STILL_SENDING: &str = "Waiting until the session has what you sent";
const WORKER_STUCK: &str = "a session did not finish in time";
const NOT_LIVE_ERR: &str = "session not live";
const TAB_STOPPED: &str = "A session in another tab stopped";
const TAB_LOST: &str = "A tab did not come back with the reload";
const NO_TABS_ERR: &str = "event loop needs at least one session";
const DAEMON_KEEPS_WORKER: &str =
    "the ukai daemon runs a session of this makima; close that tab before you reload";
const RELOAD_FAILED: &str = "Reload failed, so everything goes on as it was";
const RELOADING: &str = "Reloading: the plugins start anew";
const LAUNCH_PANICKED: &str = "starting the plugins failed unexpectedly";
const NO_HOST_ERR: &str = "a reload needs a new session host";

/// What a tab showed when the loop ended.
#[derive(Clone)]
pub(crate) struct LeftTab {
    pub id: MakimaId,
    pub title: String,
    pub has_content: bool,
    /// How to open its session once more.
    pub again: OpenSession,
}

impl LeftTab {
    fn of(app: &App) -> Self {
        let (id, saved) = (app.session_id(), app.saved());
        Self {
            id,
            title: saved.title().to_owned(),
            has_content: saved.has_content(),
            again: saved.reopen(id),
        }
    }
}

pub(crate) struct ShutdownReport {
    pub exit: ExitRequest,
    pub tabs: Vec<LeftTab>,
    pub focused: usize,
    /// What the tabs go on in after a reload.
    pub reloaded: Reloaded,
    /// One line per session whose records were not saved, printed after
    /// the terminal is restored.
    pub unsaved: Vec<String>,
    /// Sessions deleted in another makima while open here.
    pub deleted: Vec<MakimaId>,
    /// The titles of the sessions that go on with a daemon.
    pub kept: Vec<String>,
    /// The focused one is among them.
    pub focused_kept: bool,
}

impl ShutdownReport {
    /// The focused session to offer resuming on exit: one with content that
    /// still exists.
    pub fn resumable(&self) -> Option<(MakimaId, String)> {
        self.tabs
            .get(self.focused)
            .filter(|session| !self.focused_kept && session.has_content)
            .filter(|session| !self.deleted.contains(&session.id))
            .map(|session| (session.id, session.title.clone()))
    }
}

/// The sessions the TUI starts with, one per tab.
pub enum StartupSessions {
    New(TabWorker),
    Resume(TabWorker, OpenSession),
    Reload(Reloaded),
}

impl StartupSessions {
    /// What the first worker found for this terminal.
    pub(crate) fn env(&self) -> ClientEnv {
        match self {
            Self::New(worker) | Self::Resume(worker, _) => worker.setup.env.clone(),
            Self::Reload(Reloaded { host, .. }) => host
                .as_ref()
                .map(|host| host.0.env.clone())
                .unwrap_or_default(),
        }
    }
}

/// What the tabs of a loop that ended to reload showed last, and the new host
/// for them.
#[derive(Default)]
pub struct Reloaded {
    host: Option<Box<(TabCtx, Greeting)>>,
    tabs: Vec<LeftTab>,
    focused: usize,
}

pub struct EventLoopParams {
    pub sessions: StartupSessions,
    pub launcher: Arc<dyn Launcher>,
    /// May have the sessions that the user opens.
    pub elsewhere: Option<Arc<dyn SessionsElsewhere>>,
    /// What the user is told on the first frame, next to what the workers say.
    pub startup_warnings: Vec<String>,
    pub exit_on_done: bool,
    /// One-shot startup request to open the session picker (bare `-c`).
    pub session_picker: bool,
    pub stop: StopRequest,
}

/// What the loop starts with.
struct Start {
    /// For all of {tabs}.
    ctx: TabCtx,
    greeting: Greeting,
    tabs: Vec<OpenSession>,
    focused: usize,
    reloads: bool,
    start_worker: StartWorker,
    elsewhere: Option<Arc<dyn SessionsElsewhere>>,
    warnings: Vec<String>,
    exit_on_done: bool,
    session_picker: bool,
    stop: StopRequest,
}

impl TryFrom<EventLoopParams> for Start {
    type Error = Report;

    fn try_from(params: EventLoopParams) -> Result<Self> {
        let EventLoopParams {
            sessions,
            launcher,
            elsewhere,
            startup_warnings: warnings,
            exit_on_done,
            session_picker,
            stop,
        } = params;
        let reloads = matches!(sessions, StartupSessions::Reload(_));
        let ((ctx, greeting), tabs, focused) = match sessions {
            StartupSessions::New(worker) => {
                let session = OpenSession::New {
                    model: None,
                    id: None,
                };
                (TabCtx::new(worker), vec![session], 0)
            }
            StartupSessions::Resume(worker, session) => (TabCtx::new(worker), vec![session], 0),
            StartupSessions::Reload(Reloaded {
                host,
                tabs,
                focused,
            }) => {
                let tabs = tabs.into_iter().map(|tab| tab.again).collect();
                (*host.ok_or_else(|| eyre!(NO_HOST_ERR))?, tabs, focused)
            }
        };
        Ok(Self {
            ctx,
            greeting,
            tabs,
            focused,
            reloads,
            start_worker: Arc::new(move |fallback| launcher.launch(fallback).map(TabCtx::new)),
            elsewhere,
            warnings,
            exit_on_done,
            session_picker,
            stop,
        })
    }
}

pub(crate) struct EventLoop<'t> {
    terminal: &'t mut DefaultTerminal,
    stop: StopRequest,
    sessions: Vec<SessionRuntime>,
    focused: usize,
    session_picker: bool,
    last_focused: Option<MakimaId>,
    terminal_focused: bool,
    notifier: Option<terminal::TerminalNotifier>,
    own: OwnWorker,
    /// See [`EventLoopParams::elsewhere`].
    elsewhere: Option<Arc<dyn SessionsElsewhere>>,
    /// Of the one worker that a test gives all its tabs.
    #[cfg(test)]
    ctx: TabCtx,
    input: InputReader,
    next_wake_source: usize,
    internal_tx: flume::Sender<InternalEvent>,
    internal_rx: flume::Receiver<InternalEvent>,
    /// Sessions that the worker opens now, each with the targets that asked
    /// for it again meanwhile; they are answered when it lands.
    opening_sessions: HashMap<MakimaId, Vec<RuntimeTarget>>,
    views: PublishedViews,
    shown_notices: ShownNotices,
    reloaded: Reloaded,
    /// The host that a reload waits for.
    starting: Option<flume::Receiver<Result<(TabCtx, Greeting), String>>>,
    /// When the user, who wants to leave, waits no longer for what was sent.
    leaving_by: Option<Instant>,
}

/// How a reload stands.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Reload {
    Starting,
    Ready,
    Refused,
}

/// Before the first frame of whatever shows sessions.
pub fn prepare_theme() {
    startup::apply_config_theme(None, &mut Vec::new());
}

impl<'t> EventLoop<'t> {
    pub(crate) fn new(terminal: &'t mut DefaultTerminal, params: EventLoopParams) -> Result<Self> {
        Self::new_with(terminal, params.try_into()?, InputReader::spawn)
    }

    fn new_with(
        terminal: &'t mut DefaultTerminal,
        start: Start,
        input: impl FnOnce() -> InputReader,
    ) -> Result<Self> {
        let Start {
            ctx,
            mut greeting,
            tabs,
            focused,
            reloads,
            start_worker,
            elsewhere,
            mut warnings,
            exit_on_done,
            session_picker,
            stop,
        } = start;
        let focused = focused.min(tabs.len().saturating_sub(1));
        if tabs.is_empty() {
            bail!(NO_TABS_ERR);
        }
        startup::apply_config_theme(ctx.ui_config.theme.as_deref(), &mut warnings);
        let notifier = terminal::TerminalNotifier::new(ctx.ui_config.notifications);

        let own = (!ctx.worker.state().is_daemons).then(|| ctx.clone());
        let opened = startup::open_runtimes(&ctx, tabs, reloads)?;
        let lost_before = opened.iter().take(focused).filter(|tab| tab.is_err());
        let focused = focused - lost_before.count();
        let mut runtimes = Vec::with_capacity(opened.len());
        for opened in opened {
            match opened {
                Ok(runtime) => runtimes.push(runtime),
                Err(refusal) => warnings.push(format!("{TAB_LOST}: {refusal}")),
            }
        }
        let focused = focused.min(runtimes.len().saturating_sub(1));
        let mut shown_notices = ShownNotices::default();
        runtimes[focused].app.exit_on_done = exit_on_done;
        greeting.warnings.append(&mut warnings);
        shown_notices.greet(&mut runtimes[focused], greeting);

        let mut event_loop = Self {
            stop,
            focused,
            session_picker,
            elsewhere,
            ..Self::with_tabs(
                terminal,
                runtimes,
                notifier,
                OwnWorker::new(start_worker, own),
                input(),
                shown_notices,
            )
        };
        event_loop.show_tabs();
        Ok(event_loop)
    }

    fn with_tabs(
        terminal: &'t mut DefaultTerminal,
        sessions: Vec<SessionRuntime>,
        notifier: Option<terminal::TerminalNotifier>,
        own: OwnWorker,
        input: InputReader,
        shown_notices: ShownNotices,
    ) -> Self {
        let (internal_tx, internal_rx) = flume::unbounded();
        Self {
            terminal,
            stop: StopRequest::default(),
            focused: 0,
            session_picker: false,
            last_focused: None,
            terminal_focused: false,
            notifier,
            own,
            elsewhere: None,
            #[cfg(test)]
            ctx: sessions[0].ctx.clone(),
            sessions,
            input,
            internal_tx,
            internal_rx,
            next_wake_source: 0,
            opening_sessions: HashMap::new(),
            views: PublishedViews::default(),
            shown_notices,
            reloaded: Reloaded::default(),
            starting: None,
            leaving_by: None,
        }
    }

    fn show_tabs(&mut self) {
        self.publish_appearance();
        self.sync_plan_forms();
        for runtime in &mut self.sessions {
            runtime.sync_hold();
            runtime.activate_deferred();
        }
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
        let result = self.run_until_exit();
        // After a fatal error too, the worker saves every session, kills MCP
        // process groups and drains the storage writer before the process
        // exits.
        let report = self.shutdown();
        result.map(|()| report)
    }

    fn run_until_exit(&mut self) -> Result<()> {
        // The first frame always paints. After that only a poller, an event or
        // an animation tick owes another.
        let mut dirty = Dirty::YES;
        let mut motion = Dirty::NO;
        let mut paint_due: Option<Instant> = None;
        loop {
            self.sync_plan_forms();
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
                break self.finish_sending();
            }
            let now = Instant::now();
            for (index, runtime) in self.sessions.iter_mut().enumerate() {
                runtime.app.persist_typing(now);
                let changed = runtime.app.follow_saved();
                runtime.view_dirty |= changed;
                dirty |= Dirty::from(changed && index == self.focused);
            }
            dirty |= self.share_toasts();
            let changed = dirty.take();
            if self.settle_frame(changed, motion.take()) {
                paint_due = None;
                if let Err(e) = self.paint() {
                    break Err(e);
                }
            }
            self.expire_toasts();

            let leaving = self.leaving();
            if leaving.is_none() {
                self.leaving_by = None;
            }
            self.forget_reload();
            if let Some(i) = leaving.filter(|_| !self.is_still_sending()) {
                let reloads = self.sessions[i].app.exit_request == ExitRequest::Reload;
                let reload = match reloads {
                    true => self.follow_reload(i),
                    false => Reload::Ready,
                };
                match reload {
                    Reload::Starting => {}
                    Reload::Refused => {
                        dirty = Dirty::YES;
                        continue;
                    }
                    Reload::Ready => {
                        // A backgrounded session can finish an `exit_on_done`
                        // turn; focus it so shutdown reports its exit code and
                        // id.
                        self.set_focused(i);
                        self.emit_notifications();
                        break Ok(());
                    }
                }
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
            let timeout = match self.sessions.iter().any(|rt| rt.app.has_heard()) {
                true => Duration::ZERO,
                false => timeout,
            };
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
        }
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

    fn publish_appearance(&self) {
        for runtime in &self.sessions {
            runtime.ctx.publish_appearance();
        }
    }

    /// Goes on with a reload that {asked} wants: starts a new host for the tabs,
    /// off the loop, and tells once it is there. A config or plugin that does not
    /// load leaves the running one alone, and the user hears why.
    fn follow_reload(&mut self, asked: usize) -> Reload {
        if self.sessions.iter().any(SessionRuntime::is_kept_by_daemon) {
            return self.refuse_reload(asked, DAEMON_KEEPS_WORKER.to_owned());
        }
        let mut handoffs = self.sessions.iter().filter_map(|tab| tab.handoff.as_ref());
        if handoffs.any(Handoff::is_going) {
            return self.refuse_reload(asked, TOO_LATE.to_owned());
        }
        let Some(starting) = self.starting.take() else {
            let (start, fallback) = (Arc::clone(&self.own.start), self.focused_model());
            let (reply, started) = flume::bounded(1);
            smol::unblock(move || {
                let _ = reply.send(start(Some(fallback)));
            })
            .detach();
            self.starting = Some(started);
            self.sessions[asked].app.notify(Notice::info(RELOADING));
            return Reload::Starting;
        };
        let started = match starting.try_recv() {
            Err(flume::TryRecvError::Empty) => {
                self.starting = Some(starting);
                return Reload::Starting;
            }
            Err(flume::TryRecvError::Disconnected) => Err(LAUNCH_PANICKED.to_owned()),
            Ok(started) => started,
        };
        match started {
            Ok(host) => {
                // The tabs follow once the sessions are over.
                self.reloaded = Reloaded {
                    host: Some(Box::new(host)),
                    tabs: Vec::new(),
                    focused: self.focused,
                };
                Reload::Ready
            }
            Err(error) => self.refuse_reload(asked, format!("{RELOAD_FAILED}: {error}")),
        }
    }

    /// The tab that wants to leave. A quit goes before a reload, which may wait
    /// a long time for its host.
    fn leaving(&self) -> Option<usize> {
        let wants = |reloads: bool| {
            self.sessions.iter().position(|rt| {
                let request = &rt.app.exit_request;
                *request != ExitRequest::None
                    && (*request == ExitRequest::Reload) == reloads
                    && !rt.notifications.waiting_for_drain()
            })
        };
        wants(false).or_else(|| wants(true))
    }

    /// Lets the new host go when nobody waits for it any more, as when a turn
    /// began meanwhile: the next reload is for what the config says then.
    fn forget_reload(&mut self) {
        let mut tabs = self.sessions.iter();
        if !tabs.any(|tab| tab.app.exit_request == ExitRequest::Reload) {
            self.starting = None;
        }
    }

    fn refuse_reload(&mut self, asked: usize, why: String) -> Reload {
        let app = &mut self.sessions[asked].app;
        app.clear_exit_request();
        app.notify(Notice::error(why));
        Reload::Refused
    }

    /// Draws the focused session. An Enter answers no question before the frame
    /// is noted, so the two belong together.
    fn paint(&mut self) -> Result<()> {
        let app = &mut self.sessions[self.focused].app;
        self.terminal.draw(|f| {
            app.view(f);
            color_compat::downgrade_if_needed(f.buffer_mut());
        })?;
        self.sessions[self.focused].app.run_errands();
        Ok(())
    }

    /// What a plugin in any tab says to everybody shows in the focused one.
    fn share_toasts(&mut self) -> Dirty {
        let mut others = Vec::new();
        let mut heard = vec![&self.sessions[self.focused].ctx.worker];
        for runtime in &self.sessions {
            let worker = &runtime.ctx.worker;
            if heard.iter().any(|heard| heard.is_same(worker)) {
                continue;
            }
            heard.push(worker);
            for entry in runtime.app.global_toasts() {
                others.push(OtherToast {
                    tab: runtime.id().to_string(),
                    entry,
                    port: runtime.app.lua_event_handle.clone(),
                });
            }
        }
        self.sessions[self.focused].app.share_toasts(others)
    }

    /// Runs the timers of the toasts the focused session drew, so a toast
    /// expires within one idle poll of its deadline.
    fn expire_toasts(&mut self) {
        let SessionRuntime {
            app, toast_timers, ..
        } = &mut self.sessions[self.focused];
        for (id, epoch) in toast_timers.tick(
            Instant::now(),
            app.shown_toasts(),
            app.screen.pointer.hovered_toast(),
        ) {
            app.toast_event(id, ToastEvent::Expired { epoch });
        }
    }

    fn handle_wake(&mut self, wake: Wake) -> Result<()> {
        match &wake {
            Wake::Line(index, _) | Wake::Ui(index, _) => {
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
            Wake::Ui(i, action) => self.render_in(i, action),
            Wake::Line(i, line) => {
                self.sessions[i].app.hear_line(line);
                self.go_on(i);
            }
            Wake::Internal(event) => self.handle_internal(event),
        }
        Ok(())
    }

    /// Goes on with all that was heard of the session at {idx}, in the order in which its worker said it.
    /// Tells whether there was anything. A burst does not keep the other tabs, the keys and the screen
    /// waiting: what is left over comes in the next turn.
    fn go_on(&mut self, idx: usize) -> bool {
        let generation = self.sessions[idx].generation;
        let began = Instant::now();
        let mut is_news = self.sessions[idx].app.hear_some_lines(began);
        let mut room = Room::since(began);
        while room.takes_more(Instant::now()) {
            // What came of an event may have closed the tab.
            let Some(idx) = self.runtime_position(generation) else {
                break;
            };
            let app = &mut self.sessions[idx].app;
            is_news |= app.go_on_with_heard();
            is_news |= app.take_late_answers();
            self.settle_approval(idx);
            let Some(news) = self.sessions[idx].app.take_for_loop() else {
                break;
            };
            is_news = true;
            match news {
                ForLoop::Event(envelope) => self.handle_agent(idx, envelope),
                ForLoop::Command(event) => self.handle_command(idx, event),
                ForLoop::Resumed => self.sessions[idx].app.resume_session(),
            }
        }
        is_news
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
            InternalEvent::Handoff(news) => self.go_on_handing_over(news),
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
        self.sync_front();
        let mut dirty = Dirty::NO;
        let now = Instant::now();
        let mut login_actions: Vec<(usize, Vec<Action>)> = Vec::new();
        let mut lost = Vec::new();
        let mut went_on = HashSet::new();
        for generation in self
            .sessions
            .iter()
            .map(|rt| rt.generation)
            .collect::<Vec<_>>()
        {
            let went = self
                .runtime_position(generation)
                .is_some_and(|idx| self.go_on(idx));
            // The worker may have said that it is over.
            let position = self.runtime_position(generation);
            let has_ended = position.is_some_and(|idx| self.sessions[idx].follow_end());
            if went || has_ended {
                went_on.insert(generation);
            }
        }
        for (i, rt) in self.sessions.iter_mut().enumerate() {
            let mut runtime_dirty = Dirty::from(went_on.contains(&rt.generation));
            if rt.app.take_pending_bell() {
                terminal::ring_bell();
            }
            if rt.follow_worker() {
                runtime_dirty = Dirty::YES;
                lost.push((i, rt.app.title()));
            }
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
        // Each tab says why. The one in front does not show that.
        lost.retain(|(i, _)| *i != self.focused);
        for (_, title) in lost {
            let text = format!("{TAB_STOPPED}: {title}");
            self.focused_app().notify(Notice::error(text));
        }
        #[cfg(debug_assertions)]
        for rt in &mut self.sessions {
            rt.app.write_conversations();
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
                rt.app.follow_saved();
                if current {
                    rt.notifications.on_turn_complete(&turn.message);
                }
            }
            event if current => rt.notifications.on_done(event),
            _ => {}
        }
        let app = &mut self.sessions[idx].app;
        let actions = app.update(Msg::Agent(envelope));
        self.dispatch(idx, actions);
        if self.sessions[idx].app.take_pending_bell() {
            terminal::ring_bell();
        }
    }

    fn drain_channels(&mut self) -> Result<Dirty> {
        let mut dirty = Dirty::NO;
        // Leftovers beyond the budget are picked up right after the next draw.
        let mut room = Room::since(Instant::now());
        while room.takes_more(Instant::now()) {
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
                && rt.has_gone_on_with_all()
        }) {
            return Err(eyre!(
                "agent for session {} stopped before queue drain",
                runtime.id()
            ));
        }
        Ok(dirty)
    }

    /// Whether something that the user sent is on its way to a worker, which gets
    /// a moment more while the user sees why. Then it is kept as a draft.
    fn is_still_sending(&mut self) -> bool {
        let mut runtimes = self.sessions.iter();
        let waits = |app: &App| app.is_sending() || app.reads_images();
        if !runtimes.any(|runtime| !runtime.ctx.worker.state().is_lost && waits(&runtime.app)) {
            return false;
        }
        let now = Instant::now();
        let until = match self.leaving_by {
            Some(until) => until,
            None => {
                let app = &mut self.sessions[self.focused].app;
                app.notify(Notice::info(STILL_SENDING));
                *self.leaving_by.insert(now + SEND_TIMEOUT)
            }
        };
        now < until
    }

    /// Gives what the user sent the same moment when a signal ends the TUI, but
    /// draws nothing: the terminal may be somebody else's by now.
    fn finish_sending(&mut self) -> Result<()> {
        while self.is_still_sending() {
            thread::sleep(SEND_POLL);
            let _ = self.tick();
            let _ = self.drain_channels()?;
        }
        Ok(())
    }

    /// Every worker that still answers, once, with the title of a session it has.
    fn live_workers(&self) -> Vec<(String, TabCtx)> {
        let mut workers: Vec<(String, TabCtx)> = Vec::with_capacity(self.sessions.len());
        for runtime in &self.sessions {
            let ctx = &runtime.ctx;
            if !ctx.worker.state().is_lost
                && !workers
                    .iter()
                    .any(|(_, known)| known.worker.is_same(&ctx.worker))
            {
                workers.push((runtime.app.title(), ctx.clone()));
            }
        }
        workers
    }

    fn save_drafts(&mut self) {
        for runtime in &mut self.sessions {
            runtime.app.persist_input();
        }
    }

    fn shutdown(mut self) -> ShutdownReport {
        let started = Instant::now();
        let exit = self.sessions[self.focused].app.exit_request;
        let mut unsaved = Vec::new();
        for rt in &mut self.sessions {
            unsaved.extend(rt.app.leave_input());
            rt.app.remember_what_no_session_has();
        }
        let workers = self.live_workers();
        let ended = smol::block_on(join_all(workers.iter().map(|(title, ctx)| async move {
            let ending = ctx.lua_event_handle.shutdown();
            let ended = or(
                async { ending.await.map_err(|refusal| refusal.message) },
                async {
                    smol::Timer::after(WORKER_SHUTDOWN_TIMEOUT).await;
                    Err(WORKER_STUCK.to_owned())
                },
            );
            ended.await.map_err(|error| {
                warn!(title, %error, "a session may not be saved");
                format!("{title:?} may not be saved: {error}")
            })
        })));
        let mut deleted = Vec::new();
        let mut kept = Vec::new();
        let focused = &self.sessions[self.focused].ctx.worker;
        let mut focused_kept = false;
        for (ended, (title, ctx)) in ended.into_iter().zip(&workers) {
            let result = match ended {
                Ok(result) => result,
                Err(error) => {
                    unsaved.push(error);
                    let theirs = self.sessions.iter();
                    let theirs = theirs.filter(|rt| rt.ctx.worker.is_same(&ctx.worker));
                    unsaved.extend(theirs.flat_map(|rt| rt.app.draft_not_kept()));
                    continue;
                }
            };
            unsaved.extend(result.unsaved);
            deleted.extend(result.deleted);
            if result.kept {
                focused_kept |= ctx.worker.is_same(focused);
                kept.push(title.clone());
            }
        }
        let worker_ms = started.elapsed().as_millis() as u64;
        let deadline = Instant::now() + SAVE_TIMEOUT;
        let mut tabs = Vec::with_capacity(self.sessions.len());
        for rt in &mut self.sessions {
            rt.app.hear_saved();
            tabs.push(LeftTab::of(&rt.app));
        }
        self.reloaded.tabs.clone_from(&tabs);
        for (title, ctx) in &workers {
            if !ctx.lua_event_handle.settle_saves(deadline) {
                warn!(title, "recent models and input history may not be saved");
            }
        }
        if !OrderedSaves::flush_all(deadline.saturating_duration_since(Instant::now())) {
            warn!("the theme may not be saved");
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
            reloaded: self.reloaded,
            unsaved,
            deleted,
            kept,
            focused_kept,
        }
    }
}
