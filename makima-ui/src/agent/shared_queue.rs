//! The root actor's scheduling queue, for fixtures that look past the session
//! client.

use makima_agent::SubmissionPresentation;
use std::sync::Arc;

use makima_agent::AgentInput;
use makima_agent::actor::{
    ActorError, AgentActorHandle, PendingQueueEntry, TurnAdmissionOptions, TurnOrigin,
    TurnProvenance,
};

mod test_support;

pub(crate) struct QueueItem {
    pub(crate) input: AgentInput,
    /// The presentation the UI already drew the bubble under, which the turn
    /// keeps. `None` when the user typed while the agent was busy: the turn
    /// gets a fresh presentation and the UI draws on `QueueItemConsumed`.
    pub(crate) displayed: Option<u64>,
}

/// Queue facade shared with the app. Clones all reference the same actor.
#[derive(Clone)]
pub(crate) struct QueueSender {
    actor: Arc<AgentActorHandle>,
}

pub(crate) fn actor_queue(actor: Arc<AgentActorHandle>) -> QueueSender {
    QueueSender { actor }
}

/// The pending work a queue panel shows: compacts, and messages whose bubble
/// is not drawn yet, in FIFO order.
pub(crate) fn visible_pending(actor: &AgentActorHandle) -> Vec<PendingQueueEntry> {
    actor
        .pending_queue()
        .into_iter()
        .filter(|entry| match entry {
            PendingQueueEntry::Message(entry) => !entry.already_displayed,
            PendingQueueEntry::Compact { .. } => true,
        })
        .collect()
}

impl QueueSender {
    /// The presentation the app should treat as current; the actor owns the
    /// counter.
    pub(crate) fn current_run_id(&self) -> u64 {
        self.actor.presentation_id()
    }

    pub(crate) fn try_push(
        &self,
        QueueItem { input, displayed }: QueueItem,
    ) -> Result<(), ActorError> {
        self.actor.submit(
            input,
            None,
            String::new(),
            TurnAdmissionOptions {
                provenance: TurnProvenance {
                    origin: TurnOrigin::User,
                    ..Default::default()
                },
                presentation: SubmissionPresentation {
                    id: displayed,
                    already_displayed: displayed.is_some(),
                    ..Default::default()
                },
                ..Default::default()
            },
        )?;
        Ok(())
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.actor.pending_queue().is_empty()
    }
}
