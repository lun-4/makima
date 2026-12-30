use makima_agent::actor::PendingQueueEntry;
use tracing::warn;

use super::{QueueItem, QueueSender, visible_pending};

fn pending_texts(entries: Vec<PendingQueueEntry>) -> Vec<String> {
    entries
        .into_iter()
        .filter_map(|entry| match entry {
            PendingQueueEntry::Message(entry) => Some(entry.text),
            PendingQueueEntry::Compact { .. } => None,
        })
        .collect()
}

impl QueueSender {
    pub(crate) fn push(&self, entry: QueueItem) {
        if let Err(error) = self.try_push(entry) {
            warn!(error = %error, "agent queue push failed");
        }
    }

    pub(crate) fn text_messages(&self) -> Vec<String> {
        pending_texts(visible_pending(&self.actor))
    }
}
