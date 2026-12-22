#[cfg(test)]
pub(crate) mod live;
#[cfg(test)]
mod runtime_tests;
#[cfg(test)]
pub(crate) mod shared_queue;

use makima_agent::AgentId;
use makima_lua::SessionClient;

use crate::app::{App, RESTORE_PRESENTATION};

#[cfg(test)]
use self::live::LiveSession;

/// A tab's end of its session.
pub(crate) struct RuntimeChannels {
    /// All the UI reads of the session: its projection and its events.
    pub(crate) events: SessionClient,
    pub(crate) root: AgentId,
    /// What the worker has open, for tests that look past the client.
    #[cfg(test)]
    pub(crate) live: LiveSession,
}

impl RuntimeChannels {
    pub(crate) fn apply_to_app(&self, app: &mut App) {
        let root = self.root;
        app.chats[0].agent_id = Some(root);
        app.agent_chat_index.insert(root, 0);
        #[cfg(test)]
        {
            app.root_agent = Some(self.live.session.root().clone());
            app.root_actor = self.live.session.root().actor().ok();
        }
        app.session_client = Some(self.events.clone());
        app.command_palette.connect(self.events.clone());
        app.models.connect(self.events.clone());
        app.login_picker.connect(self.events.clone());
        app.queue.set_session(self.events.clone(), root);
        let bodies = self.events.body_sink(root, RESTORE_PRESENTATION);
        app.body_sink = Some(bodies.clone());
        for chat in &mut app.chats {
            chat.set_body_sink(Some(bodies.clone()));
            chat.set_restore_agent(chat.agent_id);
        }
    }
}
