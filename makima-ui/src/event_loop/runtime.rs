use std::mem;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use makima_agent::AgentId;
use makima_agent::manager::AgentIncarnation;
use makima_agent::session::recovery::continuation_notice;
use makima_domain::id::MakimaId;
use makima_lua::{
    Admission, AgentLifecycle, InputState, Interrupted, Prompt, PromptWhen, SessionClient,
    ShownConfig, TurnStatus, UiReply, Unanswered, activation,
};
use tracing::warn;

use crate::agent::RuntimeChannels;
use crate::app::late::Sent;
use crate::app::{App, EMPTY_PROMPT_ERR, Msg, Notice, Phase, SubmitOutcome};
use crate::components::{Action, SessionReplacementKind};
use crate::repaint::Dirty;

use super::{
    Greeting, NOT_LIVE_ERR, PendingPlanApproval, RunNotificationState, SessionStatus, TabCtx,
    ToastTimers,
};

static NEXT_RUNTIME_GENERATION: AtomicU64 = AtomicU64::new(1);

pub(super) struct SessionRuntime {
    id: MakimaId,
    /// Tells it apart from an earlier runtime of the tab or the session, so
    /// that a late answer for one of those is ignored.
    pub(super) generation: u64,
    /// The worker that has the session.
    pub(super) ctx: TabCtx,
    /// The last root configuration the app followed, so the next one can tell
    /// what changed.
    pub(super) projected_config: Option<Arc<ShownConfig>>,
    pub(super) app: App,
    pub(super) handles: RuntimeChannels,
    /// What the worker has to say about how the session opened.
    pub(super) warnings: Vec<String>,
    pub(super) last_status: SessionStatus,
    pub(super) notifications: RunNotificationState,
    /// No agent of the session tells anything any more.
    pub(super) stream_closed: bool,
    pub(super) pending_approval: Option<PendingPlanApproval>,
    /// An update or tick may have changed what this session shows, so its
    /// views are compared again before the next publish.
    pub(super) view_dirty: bool,
    /// The app was filling in restored tool bodies at the last look, which
    /// another thread ends without waking the loop.
    pub(super) restoring: bool,
    /// What the worker was told last; see [`Self::sync_hold`].
    pub(super) held: bool,
    pub(super) toast_timers: ToastTimers,
    /// What plugins of this tab named the terminal window.
    pub(super) window_title: Option<String>,
    /// What its new worker has to tell, until the tab is placed.
    pub(super) greeting: Option<Greeting>,
    #[cfg(test)]
    pub(super) test_storage: Option<tempfile::TempDir>,
}

/// Where a session goes once it is open, and who is told.
#[derive(Clone)]
pub(super) struct RuntimeTarget {
    pub(super) place: Place,
    /// Whoever asked. Without one the tab hears why it failed.
    pub(super) reply: Option<flume::Sender<UiReply>>,
}

/// A runtime is named by its generation.
#[derive(Clone)]
pub(super) enum Place {
    NewTab,
    /// In place of a runtime with nothing worth keeping, or a new tab when it
    /// has something by then or is gone.
    Blank(u64),
    /// In place of this one, which waits for it.
    Of(u64, SessionReplacementKind),
}

/// Puts the opened {runtime} in place of {current}, carrying over what
/// belongs to the tab, and hands back the outgoing runtime.
pub(super) fn install_runtime(
    current: &mut SessionRuntime,
    mut runtime: SessionRuntime,
) -> SessionRuntime {
    runtime.app.exit_on_done = current.app.exit_on_done;
    if runtime.ctx.worker.is_same(&current.ctx.worker) {
        runtime.window_title.clone_from(&current.window_title);
    }
    runtime
        .app
        .input_box
        .replace_history_from(&mut current.app.input_box);
    let mut old = mem::replace(current, runtime);
    old.app.command_palette.finish_theme_preview(false);
    old
}

impl SessionRuntime {
    pub(super) fn new(
        id: MakimaId,
        ctx: TabCtx,
        mut app: App,
        handles: RuntimeChannels,
        resumed: bool,
        warnings: Vec<String>,
    ) -> Self {
        app.login_picker.use_browser_of(&ctx.env);
        if resumed {
            app.hold_draft();
        }
        Self {
            id,
            generation: NEXT_RUNTIME_GENERATION.fetch_add(1, Ordering::Relaxed),
            ctx,
            projected_config: None,
            app,
            handles,
            warnings,
            last_status: SessionStatus::Idle,
            notifications: RunNotificationState::default(),
            stream_closed: false,
            pending_approval: None,
            view_dirty: true,
            restoring: false,
            held: false,
            toast_timers: ToastTimers::default(),
            window_title: None,
            greeting: None,
            #[cfg(test)]
            test_storage: None,
        }
    }

    /// Whether the selected agent runs now, and which one it is.
    pub(super) fn selected_live_agent(&self) -> Option<AgentId> {
        self.app
            .selected_agent_id()
            .filter(|agent| self.is_live(*agent))
    }

    pub(super) fn is_live(&self, agent: AgentId) -> bool {
        let input = self.handles.events.input(agent);
        input.is_some_and(|input| input.lifecycle == AgentLifecycle::Live)
    }

    /// What {agent} runs as, unless it does not run.
    pub(super) fn live_activation(&self, agent: AgentId) -> Option<AgentIncarnation> {
        let input = self.handles.events.input(agent)?;
        (input.lifecycle == AgentLifecycle::Live).then_some(activation(agent, input.incarnation?))
    }

    /// Follows the root's configuration once it changed.
    pub(super) fn follow_config(&mut self) -> bool {
        let root = self.handles.root;
        let Some(config) = self.app.agent_config(root) else {
            return false;
        };
        if self
            .projected_config
            .as_ref()
            .is_some_and(|projected| Arc::ptr_eq(projected, &config))
        {
            return false;
        }
        let mode = config.mode.clone();
        let previous = self
            .projected_config
            .replace(config)
            .map_or_else(|| self.app.seed_mode(), |projected| projected.mode.clone());
        self.app.refresh_session_projection();
        self.app.project_root_mode(&previous, &mode);
        self.settle_plan_approval();
        true
    }

    pub(super) fn id(&self) -> MakimaId {
        self.id
    }

    pub(super) fn update(&mut self, msg: Msg) -> Vec<Action> {
        self.app.update(msg)
    }

    pub(super) fn submit_text(&mut self, text: String) -> Result<SubmitOutcome, String> {
        if let Some(reason) = self.app.phase.refusal() {
            return Err(reason.into());
        }
        if text.trim().is_empty() {
            return Err(EMPTY_PROMPT_ERR.to_owned());
        }
        let root = self
            .root_input()
            .filter(|input| input.lifecycle == AgentLifecycle::Live)
            .ok_or(NOT_LIVE_ERR)?;
        let (events, agent) = (self.handles.events.clone(), root.agent);
        match self.app.lua_event_handle.expand_references(&text) {
            Ok(text) => {
                // One that was sent before this waited for the same worker, and goes first.
                self.app.take_late_answers();
                submit(&mut self.app, &events, agent, text)?;
            }
            Err(Unanswered::Refused(error)) => return Err(error),
            late => {
                let sent = sent(text.clone(), false);
                self.app.once_taken(late, sent, move |app, expanded| {
                    let sent = expanded.and_then(|text| submit(app, &events, agent, text));
                    if let Err(error) = sent {
                        app.give_back(text, Vec::new(), &error);
                    }
                });
            }
        }
        self.reset_run_notifications();
        Ok(if takes_input_now(&root) {
            SubmitOutcome::Started
        } else {
            SubmitOutcome::Queued
        })
    }

    /// Lets the agents run, now that the session is on screen: what they do
    /// from here on comes after what was restored, and nothing they went on
    /// with is counted as interrupted.
    pub(super) fn activate_deferred(&mut self) {
        let restores = !self.app.is_shown();
        if restores {
            self.app.restore_resumed_session();
        }
        self.app.join_run();
        for warning in mem::take(&mut self.warnings) {
            self.app.notify(Notice::warn(warning));
        }
        if restores {
            // The worker counts before it lets them run, also when it is busy.
            // A daemon let them run before this client came.
            let runs_already = self.ctx.worker.state().is_daemons();
            let interrupted = self.handles.events.interrupted();
            self.app
                .once_answered(interrupted, move |app, interrupted| {
                    let Interrupted { turns, calls } = interrupted
                        .inspect_err(|error| warn!(%error, "interrupted work could not be counted"))
                        .unwrap_or_default();
                    let turns = if runs_already { 0 } else { turns };
                    if let Some(message) = continuation_notice(turns, calls) {
                        app.notify(Notice::warn(message));
                    }
                });
            self.app
                .lua_event_handle
                .session_restored(self.id.to_string());
        }
        self.app
            .lua_event_handle
            .activate_session(self.id.to_string());
    }

    /// New work cancels an `exit_on_done` exit still waiting on its drain.
    pub(super) fn reset_run_notifications(&mut self) {
        if self.notifications.waiting_for_drain() {
            self.app.clear_exit_request();
        }
        self.notifications.reset();
    }

    /// Tells the worker when the root being idle is no reason for a tool to go
    /// on: this client leaves with the run, or a plugin's window waits for the
    /// user.
    pub(super) fn sync_hold(&mut self) {
        let held = self.app.exit_on_done || self.app.question_window_active();
        if mem::replace(&mut self.held, held) != held {
            self.handles.events.hold(held);
        }
    }

    /// Whether a ukai daemon goes on with the worker when this client ends.
    pub(super) fn is_kept_by_daemon(&self) -> bool {
        let worker = self.ctx.worker.state();
        worker.is_daemons() && !worker.is_lost
    }

    /// The root as the worker described it last.
    fn root_input(&self) -> Option<Arc<InputState>> {
        let handles = &self.handles;
        handles.events.input(handles.root)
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
        self.app.phase == Phase::Live
            && SessionStatus::of(&self.app) == SessionStatus::Idle
            && self.root_is_free()
    }
}

/// Prompts {agent}. The run is drawn from its events, like any this client did
/// not type.
fn prompt(
    events: &SessionClient,
    agent: AgentId,
    text: String,
) -> Result<Admission, Unanswered<Admission>> {
    events.prompt(Prompt {
        agent,
        incarnation: None,
        text,
        images: Vec::new(),
        mcp_prompt: None,
        when: PromptWhen::Join,
        shown: None,
        draws: false,
    })
}

fn sent(text: String, is_delivered: bool) -> Sent {
    Sent {
        text,
        images: Vec::new(),
        is_delivered,
        chat: None,
    }
}

/// Fails for a prompt that was refused, and gives it back to the user when that
/// comes late.
fn submit(
    app: &mut App,
    events: &SessionClient,
    agent: AgentId,
    text: String,
) -> Result<(), String> {
    let admission = prompt(events, agent, text.clone());
    if let Err(Unanswered::Refused(error)) = admission {
        return Err(error);
    }
    app.once_taken(admission, sent(text.clone(), true), |app, admission| {
        if let Err(error) = admission {
            app.give_back(text, Vec::new(), &error);
        }
    });
    Ok(())
}

fn takes_input_now(input: &InputState) -> bool {
    input.status == TurnStatus::Idle && input.queue.is_empty() && !input.held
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
        dirty |= app.promote_deferred_if_ready();
        dirty |= app.tick_edge_scroll();
        dirty |= app.tick_error_expiry();
        dirty |= app.poll_image_paste();
        dirty |= app.btw_modal.poll();
        dirty |= app.mcp_picker.refresh();
    }
    (dirty, actions)
}
