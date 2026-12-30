#[cfg(test)]
pub(crate) mod live;
#[cfg(test)]
mod runtime_tests;
#[cfg(test)]
pub(crate) mod shared_queue;

use makima_agent::AgentId;
use makima_lua::SessionClient;

use crate::app::App;
use crate::app::outbox::Outbox;

#[cfg(test)]
use self::live::LiveSession;

/// A tab's end of its session.
pub(crate) struct RuntimeChannels {
    /// The way to the session. What comes over it goes through the outbox of the app.
    pub(crate) events: SessionClient,
    pub(crate) root: AgentId,
    /// What the worker has open, for tests that look past the client.
    #[cfg(test)]
    pub(crate) live: LiveSession,
}

impl RuntimeChannels {
    pub(crate) fn apply_to_app(&self, app: &mut App, outbox: Outbox) {
        let root = self.root;
        app.chats[0].agent_id = Some(root);
        app.agent_chat_index.insert(root, 0);
        app.follows_worker = true;
        app.connect_session(self.events.clone(), outbox, root);
        let bodies = self.events.body_sink();
        app.body_sink = Some(bodies.clone());
        for chat in &mut app.chats {
            chat.set_body_sink(Some(bodies.clone()));
            chat.set_restore_agent(chat.agent_id);
        }
    }
}
