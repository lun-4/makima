use makima_agent::SubmitWhen;
use makima_agent::actor::TurnAdmissionOptions;
use makima_agent::{AgentInput, AgentRef, TurnOrigin, TurnProvenance};
use makima_lua::ui_sink::UiSink;
use makima_lua::{BuiltinAction, NoticeLevel, UiAction, WinEvent};

use crate::app::Notice;
use crate::command_runtime::CLOSED_TARGET_ERR;
use crate::components::ExitRequest;

use crate::terminal;

use super::EventLoop;

const UNHANDLED_NOTICE: &str = "unhandled notice";

impl UiSink for EventLoop<'_> {
    /// The TUI shows notices only through a `makima.notify` handler, so one
    /// that reaches here had none or was declined. It is logged, never posted
    /// back to Lua, where it would come straight back.
    fn notify(&mut self, text: String, level: NoticeLevel) {
        match level {
            NoticeLevel::Info => tracing::info!(notice = %text, "{UNHANDLED_NOTICE}"),
            NoticeLevel::Warn => tracing::warn!(notice = %text, "{UNHANDLED_NOTICE}"),
            NoticeLevel::Error => tracing::error!(notice = %text, "{UNHANDLED_NOTICE}"),
        }
    }

    fn render(&mut self, action: UiAction) {
        match action {
            UiAction::ToolWake {
                root,
                message,
                fence,
                after,
                plugin,
                generation,
            } => {
                // The regular mailbox is consulted before plugin continuations.
                let _ = self.start_mailbox_runs();
                if let Some(rt) = self.sessions.iter().find(|rt| {
                    let (manager, id) = rt.handles.manager_and_root();
                    root.id() == id && manager.same_manager(&root.manager())
                }) && rt.quiescent()
                    && !rt.lock_lost
                    && rt.app.exit_request == ExitRequest::None
                    && let Ok(actor) = root.manager().actor(root.id())
                {
                    let _ = actor.submit(
                        AgentInput {
                            message,
                            images: Vec::new(),
                            preamble: Vec::new(),
                            prompt: None,
                            resend: None,
                        },
                        None,
                        String::new(),
                        TurnAdmissionOptions {
                            when: SubmitWhen::After {
                                turn: after,
                                tool_fence: Some(fence),
                            },
                            provenance: TurnProvenance {
                                origin: TurnOrigin::Plugin,
                                plugin: Some(plugin.to_string()),
                                plugin_generation: Some(generation),
                                ..Default::default()
                            },
                            ..Default::default()
                        },
                    );
                }
            }
            UiAction::Notice { text, level } => self.notify(text, level),
            UiAction::MessageLabelChanged(label) => {
                for session in &mut self.sessions {
                    session.app.message_labels.invalidate(label);
                }
            }
            UiAction::SetWindowTitle(title) => {
                if let Err(error) = terminal::set_window_title(&title) {
                    tracing::warn!(%error, "failed to set window title");
                }
            }
            UiAction::OpenEditor {
                target,
                path,
                reply_tx,
            } => {
                let pinned = target
                    .as_ref()
                    .ok_or_else(|| CLOSED_TARGET_ERR.to_owned())
                    .and_then(|target| self.pinned_editor_path(target, &path));
                let code = match pinned {
                    Ok((index, path)) => self.open_editor(index, &path),
                    Err(error) => {
                        self.focused_app().notify(Notice::error(error));
                        -1
                    }
                };
                let _ = reply_tx.send(code);
            }
            UiAction::OpenListPicker {
                target,
                id,
                items,
                config,
                reply_tx,
            } => {
                if let Some(index) = self.action_tab(target.as_ref()) {
                    let picker = &mut self.sessions[index].app.lua_picker;
                    picker.open(id, items, config, reply_tx);
                    picker.awaited = target.is_some();
                }
            }
            UiAction::OpenWin {
                target,
                buf,
                config,
                focus,
                event_tx,
                cmd_rx,
            } => {
                let Some(index) = self.action_tab(target.as_ref()) else {
                    let _ = event_tx.try_send(WinEvent::Close);
                    return;
                };
                let app = &mut self.sessions[index].app;
                app.handle_open_win(buf, config, focus, event_tx, cmd_rx);
                if focus && target.is_some() {
                    app.float_mgr.await_newest();
                }
                // An active (non-deferred) ask rings now; a deferred one rings
                // on promotion. Draining here keeps the active path immediate.
                if app.take_pending_bell() {
                    terminal::ring_bell();
                }
            }
            UiAction::Session { req, reply_tx } => {
                self.handle_session_request(req, reply_tx);
            }
            UiAction::ProviderUsageAck(ack) => {
                self.handle_provider_usage_ack(ack);
            }
            UiAction::UsageFetch { force, reply_tx } => {
                self.request_provider_usage(force, reply_tx);
            }
            UiAction::WinSaveView { reply_tx } => {
                let _ = reply_tx.send(self.focused_app().win_view());
            }
            UiAction::WinRestView { scroll_top } => {
                self.focused_app().set_scroll_top(scroll_top);
            }
            UiAction::FocusAgent(agent) => self.focused_app().open_agent_chat(agent),
            UiAction::ListInputHistory { reply_tx } => self.list_prompts(reply_tx),
            UiAction::RecallInputHistory {
                target,
                id,
                reply_tx,
            } => {
                let _ = reply_tx.send(self.recall_prompt(target.as_ref(), id));
            }
            UiAction::RemoveInputHistory { id, reply_tx } => self.remove_prompt(id, reply_tx),
            UiAction::Builtin {
                target,
                action,
                anchor,
            } => {
                if let Some(index) = self.action_tab(target.as_ref()) {
                    let app = &mut self.sessions[index].app;
                    let actions = match action {
                        BuiltinAction::PlanSubmit => app.submit_plan(target.as_ref()),
                        _ => app.run_anchored_builtin(action, anchor),
                    };
                    self.dispatch(index, actions);
                }
            }
        }
    }
}

impl EventLoop<'_> {
    /// The tab {target} asked from, or the tab on screen when no agent asked.
    /// `None` once the tab of the agent is closed or replaced: the user would
    /// take what opens elsewhere for a request of another agent.
    fn action_tab(&self, target: Option<&AgentRef>) -> Option<usize> {
        let Some(target) = target else {
            return Some(self.focused);
        };
        self.target_runtime_index(target)
            .inspect_err(
                |error| tracing::debug!(agent = %target.id(), %error, "plugin action dropped"),
            )
            .ok()
    }
}
