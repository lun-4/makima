use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use color_eyre::Result;
use tracing::warn;

use makima_agent::AgentId;
use makima_agent::actor::ActorIdentity;
use makima_agent::rewind::RewindOutcome;
use makima_agent::{AgentRef, CancelToken, McpCommand};
use makima_lua::orchestration::{OrchestrationServices, PinnedCommandTarget, TrustedTarget};

use crate::agent::shared_queue::QueueItem;
use crate::app::shell::ShellEvent;
use crate::app::{CLOSED_AGENT_ERR, Notice, RESTORE_IN_PROGRESS, is_dormant};
use crate::command_runtime::CLOSED_TARGET_ERR;
use crate::components::Action;
use crate::components::input::Submission;

use crate::stop::StopRequest;
use crate::terminal;
use ratatui::DefaultTerminal;

use super::runtime::bounded_session_op;
use super::{
    ConfigTarget, DefaultsSave, EventLoop, InternalEvent, NOT_LIVE_ERR, SessionStatus,
    dispatch_mode_commit, dispatch_option_change, prepare_terminal_handoff,
};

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
        runtime: &ActorIdentity,
        agent: AgentId,
        operation: WakeOperation,
        result: Result<(), String>,
    ) {
        let Some(idx) = self.runtime_position(runtime) else {
            return;
        };
        self.sync_orchestration();
        let app = &mut self.sessions[idx].app;
        match operation {
            WakeOperation::Input(submission) => {
                let actions = app.finish_input_wake(agent, submission, result);
                self.dispatch(idx, actions);
            }
            WakeOperation::Rewind => {
                app.rewind_pending = false;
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
        runtime: &ActorIdentity,
        agent: AgentId,
        result: Result<RewindOutcome, String>,
    ) {
        let Some(idx) = self.runtime_position(runtime) else {
            return;
        };
        let rt = &mut self.sessions[idx];
        rt.app.rewind_pending = false;
        let (manager, root) = rt.handles.manager_and_root();
        match result {
            Ok(RewindOutcome::Fork { history, draft }) => {
                rt.app.refresh_session_projection();
                if agent == root {
                    rt.app.finish_root_rewind(draft);
                } else {
                    rt.app
                        .finish_child_rewind(manager.reference(agent), history, draft);
                }
            }
            Ok(RewindOutcome::PlanningSession(parent)) if agent == root => {
                self.back_to_planning(idx, parent.session);
            }
            Ok(RewindOutcome::PlanningSession(_)) => {}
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

    /// Saves the drafts and waits, for a moment at most, until the store has
    /// them: a suspend stops the writers too.
    pub(super) fn store_drafts(&mut self) {
        self.save_drafts();
        let stored = smol::block_on(bounded_session_op(
            async {
                for runtime in &self.sessions {
                    let drained = runtime.checkpoint.drain().await;
                    drained.map_err(|error| error.to_string())?;
                }
                Ok(())
            },
            SUSPEND_SAVE_TIMEOUT,
        ));
        if let Err(error) = stored {
            warn!(%error, "drafts were not stored before the suspend");
        }
    }

    pub(super) fn target_runtime_index(&self, target: &AgentRef) -> Result<usize, String> {
        self.sessions
            .iter()
            .position(|runtime| {
                let (manager, root) = runtime.handles.manager_and_root();
                manager
                    .lookup(root)
                    .is_ok_and(|root| root.same_manager(target))
            })
            .ok_or_else(|| NOT_LIVE_ERR.to_owned())
    }

    pub(super) fn pinned_editor_path(
        &self,
        target: &AgentRef,
        path: &Path,
    ) -> Result<(usize, PathBuf), String> {
        let index = self.target_runtime_index(target)?;
        let actor = self.target_actor(index, ConfigTarget::Live(target))?;
        let config = actor.effective_config().ok_or(NOT_LIVE_ERR)?;
        Ok((index, config.context.cwd().join(path)))
    }

    /// Exits with the editor's status code; `-1` (flashed on the session's
    /// app) when the editor could not be launched.
    pub(super) fn open_editor(&mut self, idx: usize, path: &Path) -> i32 {
        match self
            .hand_off_terminal(|terminal, stop| terminal::open_in_editor(path, terminal, stop))
        {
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
        if self.sessions[idx].app.restore_in_progress
            && !matches!(action, Action::ManualExit | Action::CancelAgent)
        {
            self.sessions[idx]
                .app
                .notify(Notice::warn(RESTORE_IN_PROGRESS));
            return;
        }
        self.sync_orchestration();
        match action {
            Action::SendMessage(input) => {
                let rt = &mut self.sessions[idx];
                rt.reset_run_notifications();
                let run_id = rt.app.run_id;
                rt.handles.queue.push_mailbox(QueueItem {
                    input: *input,
                    displayed: Some(run_id),
                });
            }
            Action::CancelAgent => {
                self.sessions[idx].notifications.reset();
            }
            Action::MoveToBackground { agent } => {
                let (manager, _) = self.sessions[idx].handles.manager_and_root();
                let notice = match manager.move_latest_call(agent) {
                    Ok(id) => Notice::info(format!("{MOVED_BACKGROUND_PREFIX}{id}")),
                    Err(error) => Notice::error(error.to_string()),
                };
                self.sessions[idx].app.notify(notice);
            }
            Action::WakeForInput { target, submission } => {
                self.wake_agent(idx, target, WakeOperation::Input(submission));
            }
            Action::BeginRewind => {
                let target = self.sessions[idx].selected_graph_agent();
                if let Some(target) = target.as_ref().filter(|target| is_dormant(target)) {
                    self.wake_agent(idx, target.clone(), WakeOperation::Rewind);
                    return;
                }
                let target = target.filter(|target| target.validate_live().is_ok());
                let rt = &mut self.sessions[idx];
                let result = target
                    .ok_or_else(|| CLOSED_TARGET_ERR.to_owned())
                    .and_then(|target| target.begin_rewind().map_err(|error| error.to_string()));
                rt.app.rewind_pending = false;
                match result {
                    Ok(guard) => rt.app.show_rewind(guard),
                    Err(error) => rt.app.notify(Notice::error(error)),
                }
            }
            Action::CommitRewind(index) => {
                let rt = &mut self.sessions[idx];
                let Some(guard) = rt.app.rewind_guard.take() else {
                    rt.app.rewind_pending = false;
                    return;
                };
                let Some(target) = guard.targets().get(index).map(|target| target.id.clone())
                else {
                    rt.app.rewind_pending = false;
                    return;
                };
                let runtime = rt.handles.identity();
                let agent = guard.agent_id();
                let tx = self.internal_tx.clone();
                smol::spawn(async move {
                    let result = guard
                        .commit(target)
                        .await
                        .map_err(|error| error.to_string());
                    let _ = tx.send(InternalEvent::RewindCommitted {
                        runtime,
                        agent,
                        result,
                    });
                })
                .detach();
            }
            Action::ReplaceSession(request) => self.request_replacement(idx, *request),
            Action::ToggleSessionOption { id } => {
                dispatch_option_change(&self.sessions[idx], id, None, &self.internal_tx);
            }
            Action::SetSessionOption { id, enabled } => {
                dispatch_option_change(&self.sessions[idx], id, Some(enabled), &self.internal_tx);
            }
            Action::ChangeModel(model) => self.dispatch_model_selection(
                idx,
                self.selected_pinned_target(idx),
                model.into(),
                None,
                DefaultsSave::Named,
            ),
            Action::SelectPinnedModel { target, selection } => {
                self.dispatch_model_selection(
                    idx,
                    Some(*target),
                    selection,
                    None,
                    DefaultsSave::WithModel,
                );
            }
            Action::RunKeybind(id) => self.run_keybind(idx, id),
            Action::SelectModel {
                selection,
                model_picked,
            } => {
                self.note_if_deferred(idx, "model");
                let target = self.selected_pinned_target(idx);
                let saves = if model_picked {
                    DefaultsSave::WithModel
                } else {
                    DefaultsSave::Named
                };
                self.dispatch_model_selection(idx, target, selection, None, saves);
            }
            Action::ChangeMode(mode) => dispatch_mode_commit(
                &self.sessions[idx],
                self.sessions[idx]
                    .selected_live_agent()
                    .ok_or_else(|| CLOSED_TARGET_ERR.to_owned()),
                &self.ctx.storage,
                self.ctx.lua_event_handle.mode_registry(),
                Some(Arc::clone(&self.orchestration)),
                self.internal_tx.clone(),
                mode,
            ),
            Action::ApprovePlan {
                clear_context,
                selection,
                model_picked,
                parallel,
                path,
            } => {
                self.prepare_plan_approval(
                    idx,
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
                self.ctx.providers.tiers().assign(model, tier);
            }
            Action::UnassignTier(model, tier) => {
                self.ctx.providers.tiers().unassign(&model, tier);
            }
            Action::ToggleMcp(server_name, enabled) => {
                self.sessions[idx].handles.send_mcp(McpCommand::Toggle {
                    server: server_name,
                    enabled,
                });
            }
            Action::AgentCommand { agent, submission } => {
                let target = self
                    .trusted_target(idx, agent)
                    .and_then(PinnedCommandTarget::pin);
                let app = &mut self.sessions[idx].app;
                match target {
                    Ok(target) => app.run_command(app.chat_key(agent), Some(target), &submission),
                    Err(error) => app.notify_not_sent(agent, &error),
                }
            }
            Action::ShellCommand {
                agent,
                submission,
                command,
                visible,
            } => {
                let rt = &mut self.sessions[idx];
                let Some(target) = agent.and_then(|agent| rt.live_agent(agent)) else {
                    match agent {
                        Some(agent) => rt.app.notify_not_sent(agent, CLOSED_AGENT_ERR),
                        None => rt.app.notify(Notice::error(CLOSED_TARGET_ERR)),
                    }
                    return;
                };
                let id = rt.app.shell.reserve_for(target.id());
                rt.app
                    .accept_shell_command(target.id(), &submission, &command, visible);
                let (trigger, cancel) = CancelToken::new();
                rt.app.shell.add_trigger_for(id.clone(), trigger);
                let tx = rt.shell_tx.clone();
                let config = self.ctx.config.clone();
                smol::spawn(async move {
                    let _ = tx.send(ShellEvent::Start {
                        id: id.clone(),
                        command: command.clone(),
                    });
                    let result = target
                        .run_shell(&command, visible, &config, &cancel, |content| {
                            let _ = tx.send(ShellEvent::Output {
                                id: id.clone(),
                                content: content.into(),
                            });
                        })
                        .await;
                    let (output, is_error) = match result {
                        Ok(result) => (result.output, result.is_error),
                        Err(error) => (error.to_string(), true),
                    };
                    let _ = tx.send(ShellEvent::Done {
                        id,
                        output,
                        is_error,
                    });
                })
                .detach();
            }
            Action::OpenEditor(path) => {
                self.open_editor(idx, &path);
            }
            Action::EditInputInEditor => {
                let current_text = self.sessions[idx].app.input_box.buffer.value();
                match self.hand_off_terminal(|terminal, stop| {
                    terminal::edit_temp_content(&current_text, terminal, stop)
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
            Action::RefreshModels => self.refresh_models(),
            Action::ManualExit => self.sessions[idx].notifications.on_manual_exit(),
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
        if let Some(target) = runtime.selected_graph_agent().filter(is_dormant)
            && runtime.app.keybind_wakes_agent(id)
        {
            self.wake_agent(idx, target, WakeOperation::Keybind(id));
            return;
        }
        self.run_keybind_on(idx, id, runtime.app.selected_agent_id());
    }

    fn run_keybind_on(&mut self, idx: usize, id: u64, agent: Option<AgentId>) {
        self.sync_orchestration();
        let target = agent.and_then(|agent| self.trusted_target(idx, agent).ok());
        if !self.sessions[idx]
            .app
            .lua_event_handle
            .run_keybind_callback(id, target)
        {
            tracing::warn!(keybind_id = id, "keybind callback queue is full");
        }
    }

    fn trusted_target(&self, idx: usize, agent: AgentId) -> Result<TrustedTarget, String> {
        let target = self.sessions[idx]
            .live_agent(agent)
            .ok_or(CLOSED_AGENT_ERR)?;
        let template = OrchestrationServices::template(&*self.orchestration, &target)?;
        Ok(TrustedTarget { target, template })
    }

    pub(super) fn wake_agent(&self, idx: usize, target: AgentRef, operation: WakeOperation) {
        let runtime = self.sessions[idx].handles.identity();
        let tx = self.internal_tx.clone();
        smol::spawn(async move {
            let result = target.wake().await.map_err(|error| error.to_string());
            let _ = tx.send(InternalEvent::AgentWoken {
                runtime,
                agent: target.id(),
                operation,
                result,
            });
        })
        .detach();
    }

    pub(super) fn selected_pinned_target(&self, idx: usize) -> Option<PinnedCommandTarget> {
        self.ctx
            .command_runtime
            .target_admission(&self.sessions[idx].app.command_target)
    }
}
