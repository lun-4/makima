use makima_agent::{AgentId, AgentInput};
use makima_lua::{InputState, QueueEntryKind};

use super::{MessageQueue, QueuedMessage, SubmitOutcome, visible};
use crate::agent::shared_queue::{QueueItem, actor_queue};
use crate::app::App;

fn texts(state: &InputState) -> Vec<String> {
    visible(state)
        .filter_map(|entry| match &entry.kind {
            QueueEntryKind::Message { text, .. } => Some(text.clone()),
            QueueEntryKind::Compact { .. } => None,
        })
        .collect()
}

impl MessageQueue {
    pub(crate) fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn texts_of(&self, agent: Option<AgentId>) -> Vec<String> {
        agent
            .and_then(|agent| self.input(agent))
            .map_or_else(Vec::new, |state| texts(&state))
    }

    pub(crate) fn root_text_messages(&self) -> Vec<String> {
        self.texts_of(self.root)
    }

    pub(crate) fn text_messages(&self) -> Vec<String> {
        self.texts_of(self.target_id)
    }
}

impl App {
    pub(crate) fn submit_prompt(&mut self, msg: QueuedMessage) -> SubmitOutcome {
        let outcome = self.submit_prompt_to(self.selected_agent_id(), msg);
        self.follow_outbox();
        outcome
    }

    /// Deferred path: the agent is busy, so park the message and let
    /// `QueueItemConsumed` draw it once the agent picks it up. Returns
    /// false when there is no root, meaning the message was dropped.
    pub(crate) fn queue_and_notify(&mut self, msg: QueuedMessage) -> bool {
        let Some(root) = self.root_actor() else {
            return false;
        };
        let QueuedMessage { text, images } = msg;
        let input = AgentInput::new(text, images);
        let pushed = actor_queue(root.into()).try_push(QueueItem {
            input,
            displayed: None,
        });
        self.hear_until_now();
        pushed.is_ok()
    }
}
