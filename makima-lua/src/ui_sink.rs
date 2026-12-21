//! Where Lua UI requests end up. Every frontend gets the same [`UiAction`]s
//! and declares what it renders through its [`UiSink`]; an action a sink
//! declines is dropped, which closes its reply channel, so the Lua caller
//! gets `NO_UI_ERR` at once instead of waiting.

use crate::{NoticeLevel, UiAction};

pub const NO_UI_ERR: &str = "no interactive UI attached";

pub trait UiSink {
    /// Shows a notification in the frontend's own idiom.
    fn notify(&mut self, text: String, level: NoticeLevel);

    /// Renders {action}. The default shows notifications and declines the
    /// rest.
    fn render(&mut self, action: UiAction) {
        if let UiAction::Notice { text, level } = action {
            self.notify(text, level);
        }
    }
}

/// Who renders a host's UI actions; every frontend names one when it spawns
/// its host, so none is left without a reader.
pub enum HostUi {
    /// The frontend drains `PluginHost::ui_action_rx` on its own loop.
    Frontend,
    /// The host renders on this sink from a thread of its own.
    Sink(Box<dyn UiSink + Send>),
}

/// The sink of a frontend without an interactive UI: notifications go to
/// stderr, which no headless protocol uses for its output. A warning or an
/// error is prefixed with its level; an info notice is printed as is.
pub struct HeadlessUi;

impl UiSink for HeadlessUi {
    fn notify(&mut self, text: String, level: NoticeLevel) {
        match level {
            NoticeLevel::Info => eprintln!("{text}"),
            NoticeLevel::Warn | NoticeLevel::Error => eprintln!("{}: {text}", level.as_str()),
        }
    }
}

/// Renders every action from {actions} on {sink} until the host closes the
/// channel.
pub(crate) fn serve(actions: flume::Receiver<UiAction>, mut sink: Box<dyn UiSink + Send>) {
    while let Ok(action) = actions.recv() {
        sink.render(action);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Recording(Vec<(String, NoticeLevel)>);

    impl UiSink for Recording {
        fn notify(&mut self, text: String, level: NoticeLevel) {
            self.0.push((text, level));
        }
    }

    const NOTICE: &str = "saved";

    #[test]
    fn default_render_shows_notifications_and_declines_the_rest() {
        let (reply_tx, reply_rx) = flume::bounded::<crate::WinView>(1);
        let mut sink = Recording(Vec::new());
        sink.render(UiAction::Notice {
            text: NOTICE.into(),
            level: NoticeLevel::Warn,
        });
        sink.render(UiAction::WinSaveView { reply_tx });
        assert_eq!(sink.0, [(NOTICE.to_owned(), NoticeLevel::Warn)]);
        assert!(reply_rx.recv().is_err());
    }
}
