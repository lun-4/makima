use makima_agent::actor::TurnAdmissionOptions;
use makima_agent::{AgentInput, TurnOrigin, TurnProvenance};
use makima_lua::UiAction;
use makima_lua::ui_sink::UiSink;

use crate::command_runtime::CLOSED_TARGET_ERR;
use crate::components::ExitRequest;
use crate::provider_usage::{ProviderUsageInput, ProviderUsageRequestKind};

use crate::terminal;

use super::{EventLoop, ring_bell};

impl UiSink for EventLoop<'_> {
    fn notify(&mut self, text: String) {
        self.focused_app().flash(text);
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
                    let _ = actor.admit_turn_with_options(
                        AgentInput {
                            message,
                            images: Vec::new(),
                            preamble: Vec::new(),
                            prompt: None,
                        },
                        None,
                        String::new(),
                        TurnAdmissionOptions {
                            idle_only: true,
                            after_turn: Some(after),
                            tool_fence: Some(fence),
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
            UiAction::Flash(text) => self.notify(text),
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
                        self.focused_app().flash(error);
                        -1
                    }
                };
                let _ = reply_tx.send(code);
            }
            UiAction::OpenListPicker {
                id,
                items,
                config,
                reply_tx,
            } => {
                self.focused_app()
                    .lua_picker
                    .open(id, items, config, reply_tx);
            }
            UiAction::OpenWin {
                buf,
                config,
                focus,
                event_tx,
                cmd_rx,
            } => {
                let app = self.focused_app();
                app.handle_open_win(buf, config, focus, event_tx, cmd_rx);
                // An active (non-deferred) ask rings now; a deferred one rings
                // on promotion. Draining here keeps the active path immediate.
                if app.take_pending_bell() {
                    ring_bell();
                }
            }
            UiAction::Session { req, reply_tx } => {
                self.handle_session_request(req, reply_tx);
            }
            UiAction::ProviderUsageAck(ack) => {
                self.handle_provider_usage_ack(ack);
            }
            UiAction::UsageFetch { force, reply_tx } => {
                let provider = self.focused_model_slot().load().provider.identity();
                let outputs = self
                    .provider_usage
                    .handle(ProviderUsageInput::Transition { provider });
                self.handle_provider_usage_outputs(outputs);
                let kind = if force {
                    ProviderUsageRequestKind::Forced
                } else {
                    ProviderUsageRequestKind::Ordinary
                };
                let outputs = self.provider_usage.handle(ProviderUsageInput::Request {
                    provider,
                    kind,
                    waiter: reply_tx,
                });
                self.handle_provider_usage_outputs(outputs);
            }
            UiAction::WinSaveView { reply_tx } => {
                let _ = reply_tx.send(self.focused_app().win_view());
            }
            UiAction::WinRestView { scroll_top } => {
                self.focused_app().set_scroll_top(scroll_top);
            }
            UiAction::Builtin(action) => {
                let actions = self.focused_app().run_builtin(action);
                self.dispatch(self.focused, actions);
            }
        }
    }
}
