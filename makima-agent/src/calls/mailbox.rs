use makima_domain::LockExt;
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use flume::TrySendError;
use makima_domain::id::MakimaId;
use makima_providers::Message;
use thiserror::Error;

const MAILBOX_CAPACITY: usize = 100;

#[derive(Default)]
struct State {
    pending: VecDeque<Message>,
    wake: bool,
    watchers: Vec<flume::Sender<()>>,
}

#[derive(Debug, Error)]
#[error("session not live: {0}")]
pub struct MailboxError(MakimaId);

/// What plugins tell a session's main agent through `makima.session.notify`.
/// It exists only in memory and drops the oldest message when it is full.
#[derive(Clone)]
pub struct SessionMailbox {
    session_id: MakimaId,
    state: Arc<Mutex<State>>,
}

pub struct PreparedSessionMailbox(SessionMailbox);

impl SessionMailbox {
    pub fn new(session_id: MakimaId) -> Self {
        Self {
            session_id,
            state: Arc::default(),
        }
    }

    pub fn prepare(session_id: MakimaId) -> PreparedSessionMailbox {
        PreparedSessionMailbox(Self::new(session_id))
    }

    pub fn open(session_id: MakimaId) -> Result<Self, MailboxError> {
        crate::session::coordinator::SessionCoordinatorHandle::resolve(session_id)
            .and_then(|coordinator| coordinator.mailbox())
            .map_err(|_| MailboxError(session_id))
    }

    pub fn notify(session_id: MakimaId, text: String, wake: bool) -> Result<(), MailboxError> {
        let mailbox = Self::open(session_id)?;
        mailbox.push(text, wake);
        Ok(())
    }

    pub fn push(&self, text: String, wake: bool) {
        let mut state = self.state.lock_unpoisoned();
        if state.pending.len() == MAILBOX_CAPACITY {
            state.pending.pop_front();
        }
        state.pending.push_back(Message::observation(text));
        state.wake |= wake;
        if wake {
            state.watchers.retain(|watcher| {
                !matches!(watcher.try_send(()), Err(TrySendError::Disconnected(_)))
            });
        }
    }

    /// Hears of each message that asks for a run. Several within one wait
    /// count as one.
    pub fn watch(&self) -> flume::Receiver<()> {
        let (watcher, wakes) = flume::bounded(1);
        self.state.lock_unpoisoned().watchers.push(watcher);
        wakes
    }

    pub fn drain(&self) -> Vec<Message> {
        let mut state = self.state.lock_unpoisoned();
        state.wake = false;
        state.pending.drain(..).collect()
    }

    pub fn claim_wake(&self) -> Vec<Message> {
        let mut state = self.state.lock_unpoisoned();
        if !state.wake {
            return Vec::new();
        }
        state.wake = false;
        state.pending.drain(..).collect()
    }

    /// Whether a pending message asks for a run of its own.
    pub fn wakes(&self) -> bool {
        self.state.lock_unpoisoned().wake
    }

    pub fn session_id(&self) -> MakimaId {
        self.session_id
    }
}

impl PreparedSessionMailbox {
    pub fn mailbox(&self) -> SessionMailbox {
        self.0.clone()
    }

    pub fn activate(self) -> SessionMailbox {
        self.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(message: &Message) -> &str {
        message.user_text().unwrap()
    }

    #[test]
    fn prepared_mailbox_preserves_state_on_activation() {
        let prepared = SessionMailbox::prepare(MakimaId::generate());
        let mailbox = prepared.mailbox();
        mailbox.push("ready".into(), true);

        let activated = prepared.activate();
        assert_eq!(
            activated.claim_wake().iter().map(text).collect::<Vec<_>>(),
            ["ready"]
        );
    }

    #[test]
    fn notifications_drain_in_order_and_clear_wake() {
        let id = MakimaId::generate();
        let mailbox = SessionMailbox::new(id);
        mailbox.push("first".into(), true);
        mailbox.push("second".into(), true);

        let messages = mailbox.drain();
        assert_eq!(
            messages.iter().map(text).collect::<Vec<_>>(),
            ["first", "second"]
        );
        assert!(messages.iter().all(Message::is_observation));
        assert!(mailbox.claim_wake().is_empty());
    }

    #[test]
    fn a_watcher_hears_only_of_waking_messages() {
        let mailbox = SessionMailbox::new(MakimaId::generate());
        let wakes = mailbox.watch();
        mailbox.push("quiet".into(), false);
        assert!(wakes.is_empty());
        mailbox.push("one".into(), true);
        mailbox.push("two".into(), true);
        assert_eq!(wakes.drain().count(), 1);
    }

    #[test]
    fn quiet_notifications_do_not_claim_a_wake() {
        let mailbox = SessionMailbox::new(MakimaId::generate());
        mailbox.push("built".into(), false);

        assert!(mailbox.claim_wake().is_empty());
        assert_eq!(mailbox.drain().len(), 1);
    }

    #[test]
    fn waking_notification_claims_all_pending_messages() {
        let mailbox = SessionMailbox::new(MakimaId::generate());
        mailbox.push("quiet".into(), false);
        mailbox.push("wake".into(), true);

        let messages = mailbox.claim_wake();
        assert_eq!(
            messages.iter().map(text).collect::<Vec<_>>(),
            ["quiet", "wake"]
        );
        assert!(mailbox.drain().is_empty());
    }

    #[test]
    fn notifications_drop_the_oldest_message_at_capacity() {
        let mailbox = SessionMailbox::new(MakimaId::generate());
        for index in 0..=MAILBOX_CAPACITY {
            mailbox.push(index.to_string(), false);
        }

        let messages = mailbox.drain();
        assert_eq!(messages.len(), MAILBOX_CAPACITY);
        assert_eq!(text(&messages[0]), "1");
        assert_eq!(text(messages.last().unwrap()), MAILBOX_CAPACITY.to_string());
    }

    #[test]
    fn clones_share_state_without_owning_registration_lifetime() {
        let first = SessionMailbox::new(MakimaId::generate());
        let second = first.clone();
        first.push("built".into(), false);

        assert_eq!(second.drain().len(), 1);
        assert!(first.drain().is_empty());
    }
}
