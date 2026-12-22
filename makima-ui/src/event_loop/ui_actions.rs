use makima_lua::ui_sink::UiSink;
use makima_lua::{NoticeLevel, UiAction};

use crate::app::Notice;
use crate::command_runtime::CLOSED_TARGET_ERR;

use crate::terminal;

use super::EventLoop;

const UNHANDLED_NOTICE: &str = "unhandled notice";
const WORKER_ACTION: &str = "an action the worker handles reached the frontend";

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
            UiAction::ToolWake { .. }
            | UiAction::UsageFetch { .. }
            | UiAction::ProviderUsageAck(_) => tracing::error!("{WORKER_ACTION}"),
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
                    terminal::ring_bell();
                }
            }
            UiAction::Session { req, reply_tx } => {
                self.handle_session_request(req, reply_tx);
            }
            UiAction::WinSaveView { reply_tx } => {
                let _ = reply_tx.send(self.focused_app().win_view());
            }
            UiAction::WinRestView { scroll_top } => {
                self.focused_app().set_scroll_top(scroll_top);
            }
            UiAction::Builtin { action, anchor } => {
                let actions = self.focused_app().run_anchored_builtin(action, anchor);
                self.dispatch(self.focused, actions);
            }
        }
    }
}
