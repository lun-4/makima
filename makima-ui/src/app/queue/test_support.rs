use makima_agent::actor::AgentActorHandle;

use crate::agent::shared_queue::{QueueItem, QueueSender, QueuedMessage, pending_texts};
use crate::app::App;
use crate::app::queue::MessageQueue;

impl MessageQueue {
    pub(crate) fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub(crate) fn clear_root_user_work(&mut self) {
        if let Some(ref shared) = self.shared {
            shared.clear_user_work();
        }
        self.unfocus_root();
    }

    pub(crate) fn root_actor(&self) -> Option<&AgentActorHandle> {
        self.shared.as_ref().map(QueueSender::actor)
    }

    pub(crate) fn root_text_messages(&self) -> Vec<String> {
        self.shared
            .as_ref()
            .map_or(Vec::new(), QueueSender::text_messages)
    }

    pub(crate) fn text_messages(&self) -> Vec<String> {
        pending_texts(self.entries())
    }
}

impl App {
    /// Deferred path: the agent is busy, so park the message and let
    /// `QueueItemConsumed` draw it once the agent picks it up. Returns
    /// false when there is no shared queue, meaning the message was dropped.
    pub(crate) fn queue_and_notify(&mut self, msg: QueuedMessage) -> bool {
        let Some(ref shared) = self.queue.shared else {
            return false;
        };
        let input = self.build_agent_input(&msg);
        shared
            .try_push(QueueItem {
                input,
                displayed: None,
            })
            .is_ok()
    }
}
