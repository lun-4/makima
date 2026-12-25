use std::path::Path;
use std::time::Duration;

use futures::future::join_all;
use futures_lite::future::or;

use makima_agent::AgentId;
use makima_lua::{
    AgentLifecycle, ConfigureChange, KeymapTarget, RewindResult, SaveDefaults, Unanswered,
};
use tracing::warn;

use crate::app::shell::ShellEvent;
use crate::app::{App, CLOSED_AGENT_ERR, Notice};
use crate::command_runtime::CLOSED_TARGET_ERR;
use crate::components::input::Submission;
use crate::components::{Action, SessionReplacementKind};

use crate::stop::StopRequest;
use crate::terminal;
use ratatui::DefaultTerminal;

use super::{
    EventLoop, InternalEvent, SessionOpKind, SessionStatus, dispatch_configure, dispatch_yolo,
    prepare_terminal_handoff,
};

/// What an editor shows for the text of the input.
const INPUT_FILE: &str = "input.md";
const SUSPEND_SAVE_TIMEOUT: Duration = Duration::from_millis(500);
const MOVED_BACKGROUND_PREFIX: &str = "Moved to the background: ";

pub(super) enum WakeOperation {
    Input(Submission),
    Rewind,
    Keybind(u64),
}

impl EventLoop<'_> {
    /// The agent behind a deferred operation is awake: carry on with it. A
    /// message, a command or a key goes to its agent whichever chat is in
    /// front, but a rewind is dropped once the user has moved to another agent.
    pub(super) fn complete_agent_wake(
        &mut self,
        runtime: u64,
        agent: AgentId,
        operation: WakeOperation,
        result: Result<(), String>,
    ) {
        let Some(idx) = self.runtime_position(runtime) else {
            return;
        };
        self.sync_plan_forms();
        let app = &mut self.sessions[idx].app;
        match operation {
            WakeOperation::Input(submission) => {
                let actions = app.finish_input_wake(agent, submission, result);
                self.dispatch(idx, actions);
            }
            WakeOperation::Rewind => {
                app.phase.end_rewind();
                if let Err(error) = result {
                    app.notify(Notice::error(error));
                } else if app.selected_agent_id() != Some(agent) {
                    app.notify(Notice::error(CLOSED_TARGET_ERR));
                } else {
                    self.handle_action(idx, Action::BeginRewind);
                }
            }
            WakeOperation::Keybind(id) => match result {
                Ok(()) => self.run_keybind_on(idx, id, Some(agent)),
                Err(error) => app.notify(Notice::error(error)),
            },
        }
    }

    pub(super) fn complete_rewind(
        &mut self,
        runtime: u64,
        agent: AgentId,
        result: Result<RewindResult, String>,
    ) {
        let Some(idx) = self.runtime_position(runtime) else {
            return;
        };
        let rt = &mut self.sessions[idx];
        rt.app.phase.end_rewind();
        let root = rt.handles.root;
        match result {
            Ok(RewindResult::Forked { draft }) => {
                rt.app.refresh_session_projection();
                if agent == root {
                    rt.app.finish_root_rewind(draft);
                } else {
                    rt.app.finish_child_rewind(agent, draft);
                }
            }
            Ok(RewindResult::PlanningSession { session }) if agent == root => {
                self.back_to_planning(idx, session);
            }
            Ok(RewindResult::PlanningSession { .. }) => {}
            Err(error) => rt.app.notify(Notice::error(error)),
        }
    }

    /// Lends the terminal to {run} (an editor, a suspend) with input paused;
    /// the terminal's focus is unknown until the next event proves it.
    fn hand_off_terminal<T>(
        &mut self,
        run: impl FnOnce(&mut DefaultTerminal, &StopRequest) -> T,
    ) -> T {
        self.save_drafts();
        prepare_terminal_handoff(
            self.sessions.iter_mut().map(|rt| &mut rt.app),
            &mut self.terminal_focused,
        );
        let result = {
            let _pause = self.input.pause();
            run(self.terminal, &self.stop)
        };
        self.terminal_focused = false;
        result
    }

    /// Saves the drafts and waits, for a moment at most, until the workers have
    /// them: a suspend stops this process with whatever it did not send yet.
    pub(super) fn store_drafts(&mut self) {
        self.save_drafts();
        let heard = self.sessions.iter().map(|runtime| {
            let heard = runtime.handles.events.sync();
            async move { heard.recv_async().await }
        });
        let stored = smol::block_on(or(
            async {
                join_all(heard).await;
                true
            },
            async {
                smol::Timer::after(SUSPEND_SAVE_TIMEOUT).await;
                false
            },
        ));
        if !stored {
            warn!("drafts were not stored before the suspend");
        }
    }

    /// Exits with the editor's status code; `-1` (flashed on the session's
    /// app) when the editor could not be launched.
    pub(super) fn open_editor(&mut self, idx: usize, path: &Path) -> i32 {
        let env = self.sessions[idx].ctx.env.clone();
        match self.hand_off_terminal(|terminal, stop| {
            terminal::open_in_editor(path, &env, terminal, stop)
        }) {
            Ok(code) => code,
            Err(e) => {
                self.sessions[idx].app.notify(Notice::error(e));
                -1
            }
        }
    }

    pub(super) fn dispatch(&mut self, idx: usize, actions: Vec<Action>) {
        for action in actions {
            self.handle_action(idx, action);
        }
    }

    pub(super) fn handle_action(&mut self, idx: usize, action: Action) {
        self.sync_plan_forms();
        match action {
            Action::CancelAgent => {
                self.sessions[idx].notifications.reset();
            }
            Action::MoveToBackground { agent } => {
                let runtime = &mut self.sessions[idx];
                let moved = runtime.handles.events.move_to_background(agent);
                runtime.app.once_answered(moved, |app, moved| {
                    app.notify(match moved {
                        Ok(id) => Notice::info(format!("{MOVED_BACKGROUND_PREFIX}{id}")),
                        Err(error) => Notice::error(error),
                    });
                });
            }
            Action::WakeForInput { agent, submission } => {
                self.wake_agent(idx, agent, WakeOperation::Input(submission));
            }
            Action::BeginRewind => {
                let selected = self.sessions[idx].selected_input();
                if let Some(input) = &selected
                    && input.lifecycle == AgentLifecycle::Dormant
                {
                    self.wake_agent(idx, input.agent, WakeOperation::Rewind);
                    return;
                }
                let rt = &mut self.sessions[idx];
                let result = selected
                    .filter(|input| input.lifecycle == AgentLifecycle::Live)
                    .ok_or_else(|| Unanswered::Refused(CLOSED_TARGET_ERR.to_owned()))
                    .and_then(|input| rt.handles.events.begin_rewind(input.agent));
                rt.app.once_answered(result, |app, result| {
                    app.phase.end_rewind();
                    match result {
                        Ok(offer) => app.show_rewind(offer),
                        Err(error) => app.notify(Notice::error(error)),
                    }
                });
            }
            Action::CommitRewind(index) => {
                let rt = &mut self.sessions[idx];
                let offer = rt.app.rewind_offer.take();
                let Some(offer) = offer.filter(|offer| index < offer.targets().len()) else {
                    rt.app.phase.end_rewind();
                    return;
                };
                let runtime = rt.generation;
                let agent = offer.agent_id();
                let committed = offer.commit(index);
                let tx = self.internal_tx.clone();
                smol::spawn(async move {
                    let result = committed.await;
                    let _ = tx.send(InternalEvent::RewindCommitted {
                        runtime,
                        agent,
                        result,
                    });
                })
                .detach();
            }
            Action::ReplaceSession(kind) => self.request_replacement(idx, kind),
            Action::SetYolo(enabled) => {
                dispatch_yolo(&self.sessions[idx], enabled, &self.internal_tx);
            }
            Action::ChangeModel(model) => self.dispatch_model_selection(
                idx,
                self.sessions[idx].app.selected_activation(),
                model.into(),
                SaveDefaults::Named,
            ),
            Action::SelectPinnedModel { target, selection } => {
                self.dispatch_model_selection(
                    idx,
                    Some(target),
                    selection,
                    SaveDefaults::WithModel,
                );
            }
            Action::RunKeybind(id) => self.run_keybind(idx, id),
            Action::SelectModel {
                selection,
                model_picked,
            } => {
                self.note_if_deferred(idx, "model");
                let target = self.sessions[idx].app.selected_activation();
                let saves = if model_picked {
                    SaveDefaults::WithModel
                } else {
                    SaveDefaults::Named
                };
                self.dispatch_model_selection(idx, target, selection, saves);
            }
            Action::ChangeMode(id) => {
                let Some(target) = self.sessions[idx].selected_live_agent() else {
                    self.sessions[idx]
                        .app
                        .notify(Notice::error(CLOSED_TARGET_ERR));
                    return;
                };
                dispatch_configure(
                    &self.sessions[idx],
                    target,
                    None,
                    ConfigureChange::Mode { id },
                    SessionOpKind::ModeChanged,
                    &self.internal_tx,
                );
            }
            Action::ApprovePlan {
                clear_context,
                selection,
                model_picked,
                parallel,
                path,
            } => {
                self.sessions[idx].approve_plan(
                    clear_context,
                    selection,
                    model_picked,
                    parallel,
                    path,
                );
            }
            Action::CancelPlanApproval => self.sessions[idx].end_plan_approval(),
            Action::RefreshProvider { slug } => self.refresh_provider(idx, slug),
            Action::AssignTier(model, tier) => {
                let rt = &mut self.sessions[idx];
                let answer = rt.handles.events.assign_tier(model, tier, true);
                rt.app.once_answered(answer, App::on_told);
            }
            Action::UnassignTier(model, tier) => {
                let rt = &mut self.sessions[idx];
                let answer = rt.handles.events.assign_tier(model, tier, false);
                rt.app.once_answered(answer, App::on_told);
            }
            Action::ToggleMcp(server_name, enabled) => {
                let port = &self.sessions[idx].app.lua_event_handle;
                port.toggle_mcp(server_name, enabled);
            }
            Action::AgentCommand { agent, submission } => {
                let Some(target) = self.sessions[idx].live_activation(agent) else {
                    let app = &mut self.sessions[idx].app;
                    return app.notify_not_sent(agent, CLOSED_AGENT_ERR);
                };
                let Submission { text, images } = submission.clone();
                self.run_command(idx, Some(target), text, images);
                let app = &mut self.sessions[idx].app;
                app.accept_submission_in(app.chat_key(agent), &submission);
            }
            Action::ShellCommand {
                agent,
                submission,
                command,
                visible,
            } => {
                let rt = &mut self.sessions[idx];
                let Some(target) = agent.filter(|agent| rt.is_live(*agent)) else {
                    match agent {
                        Some(agent) => rt.app.notify_not_sent(agent, CLOSED_AGENT_ERR),
                        None => rt.app.notify(Notice::error(CLOSED_TARGET_ERR)),
                    }
                    return;
                };
                let id = rt.app.shell.reserve_for(target);
                rt.app
                    .accept_shell_command(target, &submission, &command, visible);
                rt.app.handle_shell_event(ShellEvent::Start {
                    id: id.clone(),
                    command: command.clone(),
                });
                rt.handles.events.run_shell(target, id, command, visible);
            }
            Action::ReadPlan(agent) => self.read_plan(idx, agent),
            Action::RunCommand { text, images } => {
                let target = self.sessions[idx].app.selected_activation();
                self.run_command(idx, target, text, images);
            }
            Action::EditPlan(agent) => {
                let rt = &mut self.sessions[idx];
                if !rt.app.plan_edit_runs() {
                    let session = rt.id().to_string();
                    rt.app.plan_edit = rt.app.lua_event_handle.edit_plan(session, agent);
                }
            }
            Action::EditInputInEditor => {
                let current_text = self.sessions[idx].app.input_box.buffer.value();
                let env = self.sessions[idx].ctx.env.clone();
                match self.hand_off_terminal(|terminal, stop| {
                    terminal::edit_temp_content(INPUT_FILE, &current_text, &env, terminal, stop)
                }) {
                    Ok(edited) => {
                        self.sessions[idx].app.refresh_at_ref_labels(&edited);
                        self.sessions[idx].app.input_box.edit_input(&edited, 0);
                    }
                    Err(e) => self.sessions[idx].app.notify(Notice::error(e)),
                }
            }
            Action::Btw(question, images) => {
                self.sessions[idx].app.start_btw(question, images);
            }
            Action::Suspend => {
                self.store_drafts();
                self.hand_off_terminal(terminal::suspend);
            }
            Action::Bell => terminal::ring_bell(),
            Action::RefreshModels => {
                let runtime = &self.sessions[idx];
                let session = runtime.id().to_string();
                runtime.app.lua_event_handle.refresh_models(session);
            }
            Action::ManualExit => self.sessions[idx].notifications.on_manual_exit(),
            Action::RestartWorker => {
                self.request_replacement(idx, SessionReplacementKind::Restarted);
            }
        }
    }

    /// A change accepted while a turn runs applies to later turns. Say so: a
    /// command that is accepted and deferred should not look ignored.
    pub(super) fn note_if_deferred(&mut self, idx: usize, what: &str) {
        if SessionStatus::of(&self.sessions[idx].app) != SessionStatus::Idle {
            self.sessions[idx].app.notify(Notice::info(format!(
                "{what} applies when this turn finishes"
            )));
        }
    }

    /// Runs keymap callback {id} pinned to the agent selected when the key was
    /// pressed, so later focus changes do not retarget it. A dormant agent is
    /// woken first when the callback asked for that.
    pub(super) fn run_keybind(&mut self, idx: usize, id: u64) {
        let runtime = &self.sessions[idx];
        let sleeping = runtime
            .selected_input()
            .filter(|input| input.lifecycle == AgentLifecycle::Dormant);
        if let Some(input) = sleeping
            && runtime.app.keybind_wakes_agent(id)
        {
            return self.wake_agent(idx, input.agent, WakeOperation::Keybind(id));
        }
        self.run_keybind_on(idx, id, runtime.app.selected_agent_id());
    }

    fn run_keybind_on(&mut self, idx: usize, id: u64, agent: Option<AgentId>) {
        self.sync_plan_forms();
        let runtime = &self.sessions[idx];
        let target = agent.map(|agent| KeymapTarget {
            session_id: runtime.id().to_string(),
            agent,
        });
        if !runtime
            .app
            .lua_event_handle
            .run_keybind_callback(id, target)
        {
            tracing::warn!(keybind_id = id, "keybind callback queue is full");
        }
    }

    pub(super) fn wake_agent(&self, idx: usize, agent: AgentId, operation: WakeOperation) {
        let runtime = self.sessions[idx].generation;
        let woken = self.sessions[idx].handles.events.wake(agent);
        let tx = self.internal_tx.clone();
        smol::spawn(async move {
            let result = woken.await;
            let _ = tx.send(InternalEvent::AgentWoken {
                runtime,
                agent,
                operation,
                result,
            });
        })
        .detach();
    }
}
