use makima_lua::ui_sink::UiSink;
use makima_lua::{
    Asker, BuiltinAction, Handover, NoticeLevel, StorageState, UiAction, WinEvent, WorkerNotice,
};
use makima_storage::store::StoreStatus;

use crate::app::Notice;
use crate::command_runtime::CLOSED_TARGET_ERR;
use crate::repaint::Dirty;

use crate::terminal;

use super::{EventLoop, NOT_LIVE_ERR};

const UNHANDLED_NOTICE: &str = "unhandled notice";
const WORKER_ACTION: &str = "an action the worker handles reached the frontend";

/// The tab that an action of its worker is for.
struct Tab<'l, 't> {
    event_loop: &'l mut EventLoop<'t>,
    idx: usize,
}

pub(super) fn name_window(title: &str) {
    if let Err(error) = terminal::set_window_title(title) {
        tracing::warn!(%error, "failed to set window title");
    }
}

impl UiSink for Tab<'_, '_> {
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
        let Self { event_loop, idx } = self;
        let idx = *idx;
        match action {
            UiAction::For { .. }
            | UiAction::ToolWake { .. }
            | UiAction::OpenEditor { .. }
            | UiAction::UsageFetch { .. }
            | UiAction::ListInputHistory { .. }
            | UiAction::RecallInputHistory { .. }
            | UiAction::RemoveInputHistory { .. }
            | UiAction::ToggleHandover { .. }
            | UiAction::ProviderUsageAck(_) => tracing::error!("{WORKER_ACTION}"),
            UiAction::Notice { text, level } => self.notify(text, level),
            UiAction::Storage(state) => event_loop.follow_storage(idx, state),
            UiAction::Handover(state) => event_loop.follow_handover(idx, state),
            UiAction::WorkerNotice(WorkerNotice {
                session_id,
                level,
                text,
            }) => {
                let named = session_id.and_then(|id| event_loop.position(id));
                let notice = match level.into() {
                    NoticeLevel::Info => Notice::info(text),
                    NoticeLevel::Warn => Notice::warn(text),
                    NoticeLevel::Error => Notice::error(text),
                };
                event_loop.sessions[named.unwrap_or(idx)].app.notify(notice);
            }
            UiAction::MessageLabelChanged(label) => {
                event_loop.sessions[idx]
                    .app
                    .message_labels
                    .invalidate(label);
            }
            UiAction::SetWindowTitle(title) => {
                if idx == event_loop.focused {
                    name_window(&title);
                }
                event_loop.sessions[idx].window_title = Some(title);
            }
            UiAction::EditCopy {
                session_id,
                path,
                copy: _copy,
                reply_tx,
            } => {
                let index = session_id.map_or(Some(idx), |id| event_loop.position(id));
                let code = match index {
                    Some(index) => event_loop.open_editor(index, &path),
                    None => {
                        let app = &mut event_loop.sessions[idx].app;
                        app.notify(Notice::error(CLOSED_TARGET_ERR));
                        -1
                    }
                };
                let _ = reply_tx.send(code);
            }
            UiAction::OpenListPicker {
                asker,
                id,
                items,
                config,
                reply_tx,
            } => {
                if let Some(tab) = event_loop.asking_tab(idx, asker) {
                    let picker = &mut event_loop.sessions[tab].app.lua_picker;
                    picker.open(id, items, config, reply_tx);
                    picker.awaited = asker.is_some();
                }
            }
            UiAction::OpenWin {
                asker,
                buf,
                config,
                focus,
                event_tx,
                cmd_rx,
            } => {
                let Some(tab) = event_loop.asking_tab(idx, asker) else {
                    let _ = event_tx.try_send(WinEvent::Close);
                    return;
                };
                let app = &mut event_loop.sessions[tab].app;
                app.handle_open_win(buf, config, focus, event_tx, cmd_rx);
                if focus && asker.is_some() {
                    app.float_mgr.await_newest();
                }
                // An active (non-deferred) ask rings now; a deferred one rings
                // on promotion. Draining here keeps the active path immediate.
                if app.take_pending_bell() {
                    terminal::ring_bell();
                }
            }
            UiAction::Session { req, reply_tx } => {
                event_loop.handle_session_request(idx, req, reply_tx);
            }
            UiAction::WinSaveView { reply_tx } => {
                let _ = reply_tx.send(event_loop.sessions[idx].app.win_view());
            }
            UiAction::WinRestView { scroll_top } => {
                event_loop.sessions[idx].app.set_scroll_top(scroll_top);
            }
            UiAction::FocusAgent(agent) => {
                event_loop.sessions[idx].app.open_agent_chat(agent);
            }
            UiAction::RecallPrompt {
                session_id,
                agent,
                id,
                listed,
                reply_tx,
            } => {
                let asked = session_id.map_or(Some(idx), |id| event_loop.position(id));
                let recalled = asked.ok_or(NOT_LIVE_ERR).and_then(|asked| {
                    let app = &mut event_loop.sessions[asked].app;
                    let actions = app.recall_prompt(agent, id, &listed)?;
                    event_loop.dispatch(asked, actions);
                    Ok(())
                });
                let _ = reply_tx.send(recalled.map_err(str::to_owned));
            }
            UiAction::PromptRemoved(id) => {
                for runtime in &mut event_loop.sessions {
                    runtime.app.input_box.forget(id);
                }
            }
            UiAction::Builtin {
                asker,
                action,
                anchor,
            } => {
                if let Some(tab) = event_loop.asking_tab(idx, asker) {
                    let app = &mut event_loop.sessions[tab].app;
                    let actions = match action {
                        BuiltinAction::PlanSubmit => {
                            app.submit_plan(asker.map(|asker| asker.agent))
                        }
                        _ => app.run_anchored_builtin(action, anchor),
                    };
                    event_loop.dispatch(tab, actions);
                }
            }
        }
    }
}

impl EventLoop<'_> {
    /// Performs {action} of the worker behind the tab at {idx}. When several
    /// tabs share it, that is the one the user looks at.
    pub(super) fn render_in(&mut self, idx: usize, action: UiAction) {
        let focused = &self.sessions[self.focused].ctx.worker;
        let idx = if self.sessions[idx].ctx.worker.is_same(focused) {
            self.focused
        } else {
            idx
        };
        // A window that the plugin closed before this would take the keys for
        // what comes now, which the next frame shows.
        for runtime in &mut self.sessions {
            runtime.view_dirty |= runtime.app.float_mgr.tick() == Dirty::YES;
        }
        Tab {
            event_loop: self,
            idx,
        }
        .render(action);
    }

    fn follow_handover(&self, idx: usize, state: Handover) {
        let worker = &self.sessions[idx].ctx.worker;
        if state == Handover::Done {
            worker.release();
        }
        worker.state().handover = state;
    }

    /// The store of a tab's worker went away or came back, or turns the worker
    /// away.
    fn follow_storage(&self, idx: usize, state: StorageState) {
        let StorageState {
            disconnected_since_ms,
            refusal,
        } = state;
        let mut worker = self.sessions[idx].ctx.worker.state();
        worker.storage = disconnected_since_ms.map_or(StoreStatus::Connected, |since_ms| {
            StoreStatus::Disconnected { since_ms }
        });
        worker.refusal = refusal;
    }

    /// The tab that {asker} waits in, or the one at {idx} when no agent asked.
    /// `None` once the tab of the agent is closed or replaced: the user would
    /// take what opens elsewhere for a request of another agent.
    fn asking_tab(&self, idx: usize, asker: Option<Asker>) -> Option<usize> {
        let Some(session) = asker.and_then(|asker| asker.session_id) else {
            return Some(idx);
        };
        let tab = self.position(session);
        if tab.is_none() {
            tracing::debug!(%session, "plugin action dropped");
        }
        tab
    }
}
