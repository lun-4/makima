use std::path::{Path, PathBuf};
use std::sync::Arc;

use color_eyre::Result;

use makima_agent::{AgentRef, CancelToken, GraphLifecycle, McpCommand};
use makima_lua::orchestration::{OrchestrationServices, PinnedCommandTarget, TrustedTarget};

use crate::agent::shared_queue::QueueItem;
use crate::app::shell::ShellEvent;
use crate::command_runtime::CLOSED_TARGET_ERR;
use crate::components::Action;
use crate::components::input::Submission;

use crate::terminal;

use super::{
    EventLoop, InternalEvent, MOVED_BACKGROUND_PREFIX, NO_MAILBOX_ERR, NOT_LIVE_ERR, SessionStatus,
    dispatch_mode_commit, dispatch_option_change, dispatch_option_toggle, prepare_terminal_handoff,
    ring_bell, selected_agent, selected_graph_agent,
};

pub(super) enum WakeOperation {
    Input(Submission),
    Rewind,
}

impl EventLoop<'_> {
    pub(super) fn prepare_terminal_handoff(&mut self) {
        prepare_terminal_handoff(
            self.sessions.iter_mut().map(|rt| &mut rt.app),
            &mut self.terminal_focused,
        );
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
        let actor = self.target_actor(index, target)?;
        let config = actor.effective_config().ok_or(NOT_LIVE_ERR)?;
        Ok((index, config.context.cwd().join(path)))
    }

    /// Exits with the editor's status code; `-1` (flashed on the session's
    /// app) when the editor could not be launched.
    pub(super) fn open_editor(&mut self, idx: usize, path: &Path) -> i32 {
        self.prepare_terminal_handoff();
        let result = {
            let _pause = self.input.pause();
            terminal::open_in_editor(path, self.terminal)
        };
        self.terminal_focused = false;
        match result {
            Ok(code) => code,
            Err(e) => {
                self.sessions[idx].app.flash(e);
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
            && !matches!(action, Action::ManualExit | Action::CancelAgent { .. })
        {
            self.sessions[idx]
                .app
                .flash(crate::app::RESTORE_IN_PROGRESS.into());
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
            Action::CancelAgent { .. } => {
                self.sessions[idx].notifications.reset();
            }
            Action::MoveToBackground { agent } => {
                let moved = self.sessions[idx]
                    .handles
                    .mailbox()
                    .map(|mailbox| mailbox.move_latest_for(agent));
                let message = match moved {
                    Some(Ok(id)) => format!("{MOVED_BACKGROUND_PREFIX}{id}"),
                    Some(Err(error)) => error.to_string(),
                    None => NO_MAILBOX_ERR.into(),
                };
                self.sessions[idx].app.flash(message);
            }
            Action::WakeForInput { target, submission } => {
                self.wake_agent(idx, target, WakeOperation::Input(submission));
            }
            Action::BeginRewind => {
                let target = selected_graph_agent(&self.sessions[idx]);
                if let Some(target) = target.as_ref()
                    && target
                        .snapshot()
                        .is_ok_and(|node| node.graph_lifecycle == GraphLifecycle::Dormant)
                {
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
                    Err(error) => rt.app.flash(error),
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
                dispatch_option_toggle(&self.sessions[idx], id, &self.internal_tx);
            }
            Action::SetSessionOption { id, enabled } => {
                dispatch_option_change(&self.sessions[idx], id, Some(enabled), &self.internal_tx);
            }
            Action::ChangeDirectory(path) => {
                let result = self
                    .selected_target(idx)
                    .ok_or_else(|| CLOSED_TARGET_ERR.to_owned())
                    .and_then(|target| self.dispatch_target_directory(idx, &target, path));
                if let Err(error) = result {
                    self.sessions[idx].app.flash(format!("cd: {error}"));
                }
            }
            Action::ChangeModel(spec) => self.dispatch_model_selection(
                idx,
                self.selected_pinned_target(idx),
                makima_commands::ModelSelection {
                    spec: Some(Arc::from(spec)),
                    ..Default::default()
                },
                None,
            ),
            Action::SelectPinnedModel { target, selection } => {
                self.dispatch_model_selection(idx, Some(*target), selection, None);
            }
            Action::RunKeybind(id) => self.run_keybind(idx, id),
            Action::SelectModel(selection) => {
                self.note_if_deferred(idx, "model");
                let target = self.selected_pinned_target(idx);
                self.dispatch_model_selection(idx, target, selection, None);
            }
            Action::ChangeMode(mode) => dispatch_mode_commit(
                &self.sessions[idx],
                selected_agent(&self.sessions[idx]).ok_or_else(|| CLOSED_TARGET_ERR.to_owned()),
                &self.ctx.storage,
                self.ctx.lua_event_handle.mode_registry(),
                Some(Arc::clone(&self.orchestration)),
                self.internal_tx.clone(),
                mode,
            ),
            Action::ApprovePlan {
                clear_context,
                selection,
                parallel,
                path,
            } => {
                self.prepare_plan_approval(idx, clear_context, selection, parallel, path);
            }
            Action::CancelPlanApproval => self.sessions[idx].end_plan_approval(),
            Action::RefreshProvider { slug } => self.refresh_provider(idx, slug),
            Action::AssignTier(spec, tier) => {
                makima_providers::model_registry::set_and_persist(spec, tier, &self.ctx.storage);
            }
            Action::UnassignTier(spec, tier) => {
                makima_providers::model_registry::unset_and_persist(&spec, tier, &self.ctx.storage);
            }
            Action::Compact(instructions) => {
                let result = self
                    .selected_target(idx)
                    .ok_or_else(|| CLOSED_TARGET_ERR.to_owned())
                    .and_then(|target| self.target_actor(idx, &target))
                    .and_then(|actor| {
                        let run_id = actor.reserve_presentation(actor.presentation_id());
                        actor
                            .push_compact(run_id, instructions)
                            .map(drop)
                            .map_err(|error| error.to_string())
                    });
                if let Err(error) = result {
                    self.sessions[idx].app.flash(error);
                }
            }
            Action::ToggleMcp(server_name, enabled) => {
                self.sessions[idx].handles.send_mcp(McpCommand::Toggle {
                    server: server_name,
                    enabled,
                });
            }
            Action::ShellCommand {
                submission,
                command,
                visible,
            } => {
                let Some(target) = self.selected_target(idx) else {
                    self.sessions[idx].app.flash(CLOSED_TARGET_ERR.into());
                    return;
                };
                let rt = &mut self.sessions[idx];
                let id = rt.app.shell.reserve_for(target.id());
                rt.app.accept_shell_command(&submission, &command, visible);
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
                self.prepare_terminal_handoff();
                let current_text = self.sessions[idx].app.input_box.buffer.value();
                let result = {
                    let _pause = self.input.pause();
                    terminal::edit_temp_content(&current_text, self.terminal)
                };
                self.terminal_focused = false;
                match result {
                    Ok(edited) => {
                        self.sessions[idx].app.refresh_at_ref_labels(&edited);
                        self.sessions[idx].app.input_box.set_input(edited);
                    }
                    Err(e) => self.sessions[idx].app.flash(e),
                }
            }
            Action::Btw(question, images) => {
                self.sessions[idx].app.start_btw(question, images);
            }
            Action::Suspend => {
                self.prepare_terminal_handoff();
                let _pause = self.input.pause();
                terminal::suspend(self.terminal);
                self.terminal_focused = false;
            }
            Action::Bell => ring_bell(),
            Action::RefreshModels => self.refresh_models(),
            Action::ManualExit => self.sessions[idx].notifications.on_manual_exit(),
        }
    }

    /// A change accepted while a turn runs applies to later turns. Say so: a
    /// command that is accepted and deferred should not look ignored.
    pub(super) fn note_if_deferred(&mut self, idx: usize, what: &str) {
        if SessionStatus::of(&self.sessions[idx].app) != SessionStatus::Idle {
            self.sessions[idx]
                .app
                .flash(format!("{what} applies when this turn finishes"));
        }
    }

    /// Runs a command for a keymap or event callback against the agent that
    /// callback was pinned to, in the session that owns it.
    /// Pins the keymap callback to the agent selected when the key was
    /// pressed, so later focus changes do not retarget it.
    pub(super) fn run_keybind(&mut self, idx: usize, id: u64) {
        self.sync_orchestration();
        let target = self.selected_target(idx).and_then(|target| {
            OrchestrationServices::template(&*self.orchestration, &target)
                .ok()
                .map(|template| TrustedTarget { target, template })
        });
        if !self.sessions[idx]
            .app
            .lua_event_handle
            .run_keybind_callback(id, target)
        {
            tracing::warn!(keybind_id = id, "keybind callback queue is full");
        }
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

    pub(super) fn selected_target(&self, idx: usize) -> Option<AgentRef> {
        selected_agent(&self.sessions[idx])
    }

    pub(super) fn selected_pinned_target(&self, idx: usize) -> Option<PinnedCommandTarget> {
        self.ctx
            .command_runtime
            .target_admission(&self.sessions[idx].app.command_target)
    }
}
