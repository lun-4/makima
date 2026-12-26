use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use flume::{Receiver, RecvError, Sender, TryRecvError};
use makima_domain::LockExt;
use makima_domain::id::{AgentId, MakimaId};
use serde::Serialize;
use thiserror::Error;

use crate::permissions::PermissionAnswer;

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize)]
pub struct AnswerKey {
    agent_id: AgentId,
    ask_id: MakimaId,
}

impl AnswerKey {
    /// The key a client names, in an answer or in a request it rebuilt.
    pub fn from_parts(agent_id: AgentId, ask_id: MakimaId) -> Self {
        Self { agent_id, ask_id }
    }

    pub fn ask_id(&self) -> MakimaId {
        self.ask_id
    }

    pub fn agent_id(&self) -> AgentId {
        self.agent_id
    }
}

#[derive(Debug, Error)]
#[error("this ask is no longer pending in the session")]
pub struct AnswerError;

#[derive(Debug, Default)]
struct Asks {
    pending: HashMap<AnswerKey, Sender<String>>,
    /// Hear of every ask that ended without an answer.
    watchers: Vec<Sender<AnswerKey>>,
}

#[derive(Debug, Clone, Default)]
pub struct AnswerRouter(Arc<Mutex<Asks>>);

impl AnswerRouter {
    pub fn register(&self, agent_id: AgentId) -> PendingAnswer {
        let key = AnswerKey {
            agent_id,
            ask_id: MakimaId::generate(),
        };
        let (tx, rx) = flume::bounded(1);
        self.0.lock_unpoisoned().pending.insert(key.clone(), tx);
        PendingAnswer {
            router: self.clone(),
            key,
            rx,
        }
    }

    pub fn answer(&self, key: AnswerKey, payload: String) -> Result<(), AnswerError> {
        let tx = self
            .0
            .lock_unpoisoned()
            .pending
            .remove(&key)
            .ok_or(AnswerError)?;
        tx.try_send(payload).map_err(|_| AnswerError)
    }

    pub fn is_pending(&self, key: &AnswerKey) -> bool {
        self.0.lock_unpoisoned().pending.contains_key(key)
    }

    /// Whether an agent waits for an answer.
    pub fn has_pending(&self) -> bool {
        !self.0.lock_unpoisoned().pending.is_empty()
    }

    /// The asks from now on that nobody waits for any more although they got
    /// no answer. One can arrive before the event that asked, so look at
    /// [`Self::is_pending`] when that comes.
    pub fn watch_withdrawn(&self) -> Receiver<AnswerKey> {
        let (watcher, withdrawn) = flume::unbounded();
        self.0.lock_unpoisoned().watchers.push(watcher);
        withdrawn
    }

    pub fn same_router(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }

    /// Denies permission asks the client can no longer answer, such as after
    /// its input closed. An ask that is already gone needs no answer.
    pub fn refuse_permissions(&self, keys: impl IntoIterator<Item = AnswerKey>) {
        for key in keys {
            let _ = self.answer(key, PermissionAnswer::Deny.encode());
        }
    }
}

#[derive(Debug)]
pub struct PendingAnswer {
    router: AnswerRouter,
    key: AnswerKey,
    rx: Receiver<String>,
}

impl PendingAnswer {
    pub fn key(&self) -> AnswerKey {
        self.key.clone()
    }

    pub async fn recv(&self) -> Result<String, RecvError> {
        self.rx.recv_async().await
    }

    pub fn try_recv(&self) -> Result<String, TryRecvError> {
        self.rx.try_recv()
    }

    pub fn is_empty(&self) -> bool {
        self.rx.is_empty()
    }

    /// Takes the ask back. Returns whether it was still open.
    pub(crate) fn withdraw(&self) -> bool {
        let mut asks = self.router.0.lock_unpoisoned();
        let was_open = asks.pending.remove(&self.key).is_some();
        if was_open {
            asks.watchers
                .retain(|watcher| watcher.send(self.key.clone()).is_ok());
        }
        was_open
    }
}

impl Drop for PendingAnswer {
    fn drop(&mut self) {
        self.withdraw();
    }
}

#[cfg(test)]
mod tests {
    use test_case::test_case;

    use super::AnswerRouter;
    use makima_domain::id::AgentId;

    const FIRST: &str = "first response";
    const SECOND: &str = "second response";

    #[test_case(true; "same_agent")]
    #[test_case(false; "different_agents")]
    fn concurrent_asks_receive_only_their_own_answer(same_agent: bool) {
        let router = AnswerRouter::default();
        let agent = AgentId::generate();
        let first = router.register(agent);
        let second = router.register(if same_agent {
            agent
        } else {
            AgentId::generate()
        });

        router.answer(second.key(), SECOND.into()).unwrap();
        assert!(first.is_empty());
        assert_eq!(second.try_recv().unwrap(), SECOND);
        assert!(router.answer(second.key(), FIRST.into()).is_err());
        router.answer(first.key(), FIRST.into()).unwrap();
        assert_eq!(first.try_recv().unwrap(), FIRST);
    }

    #[test_case(true; "answered")]
    #[test_case(false; "given_up")]
    fn only_an_ask_without_an_answer_is_withdrawn(answered: bool) {
        let router = AnswerRouter::default();
        let withdrawn = router.watch_withdrawn();
        let pending = router.register(AgentId::generate());
        let key = pending.key();
        assert!(router.is_pending(&key));
        if answered {
            router.answer(key.clone(), FIRST.into()).unwrap();
        }
        drop(pending);
        assert!(!router.is_pending(&key));
        assert_eq!(withdrawn.try_recv().ok(), (!answered).then_some(key));
    }

    #[test]
    fn answers_cannot_cross_sessions_or_reach_a_replacement_ask() {
        let router = AnswerRouter::default();
        let other = AnswerRouter::default();
        let agent = AgentId::generate();
        let pending = router.register(agent);
        let stale = pending.key();
        assert!(other.answer(stale.clone(), FIRST.into()).is_err());
        drop(pending);
        let replacement = router.register(agent);
        assert!(router.answer(stale, FIRST.into()).is_err());
        assert!(replacement.is_empty());
    }
}
