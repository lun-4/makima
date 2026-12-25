//! Cooperative cancellation with parent-to-child propagation.
//!
//! `CancelTrigger` fires on Drop, so cleanup happens even if the trigger is forgotten.
//! `cancelled()` uses a double-check around the listener to close the TOCTOU window between flag read and listener registration.

use makima_domain::LockExt;
use std::collections::HashMap;
use std::fmt::{self, Debug, Formatter};
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::Instant;

use event_listener::Event;
use makima_storage::checkpoint::CheckpointPublication;

use crate::actor::{ActorError, TurnTicket};
use crate::manager::{AgentManagerHandle, ManagerError};
use crate::types::{AgentId, TurnCancellationReason};

const RACE_CANCELLED: &str = "cancelled";

pub enum CancelScope {
    Turn(TurnTicket),
    Subtree(AgentId),
    ToolUse(String),
}

#[derive(Clone)]
pub struct SessionCancellation {
    manager: AgentManagerHandle,
    root: AgentId,
    tools: Arc<CancelMap<String>>,
    startup: Arc<Mutex<Option<CancelTrigger>>>,
}

impl SessionCancellation {
    pub fn new(
        manager: AgentManagerHandle,
        root: AgentId,
        tools: Arc<CancelMap<String>>,
        startup: Option<CancelTrigger>,
    ) -> Self {
        Self {
            manager,
            root,
            tools,
            startup: Arc::new(Mutex::new(startup)),
        }
    }

    pub fn cancel(&self, scope: CancelScope) -> Result<(), ManagerError> {
        match scope {
            CancelScope::Turn(ticket) => Self::cancel_turn(&self.manager, &ticket),
            CancelScope::Subtree(agent) => {
                if agent == self.root {
                    if let Some(trigger) = self.startup.lock_unpoisoned().take() {
                        trigger.cancel();
                    }
                    self.tools.cancel_all();
                }
                self.manager.cancel_subtree(agent)
            }
            CancelScope::ToolUse(id) => {
                self.tools.cancel_or_precancel(id);
                Ok(())
            }
        }
    }

    pub fn cancel_turn(
        manager: &AgentManagerHandle,
        ticket: &TurnTicket,
    ) -> Result<(), ManagerError> {
        let actor = manager.actor_for_ticket(ticket)?;
        let agent_id = actor.agent_id();
        let turn_id = ticket.turn_id();
        actor.cancel_turn(turn_id).map_err(|error| match error {
            ActorError::Closed | ActorError::Shutdown => ManagerError::NonLiveAgent(agent_id),
            _ => ManagerError::InactiveTurn { agent_id, turn_id },
        })
    }
}

#[derive(Default)]
struct CancellationState {
    publications: Vec<Weak<CheckpointPublication>>,
    children: Vec<Weak<Shared>>,
}

struct Shared {
    cancelled: OnceLock<Instant>,
    state: Mutex<CancellationState>,
    publication_gate: Arc<Mutex<()>>,
    event: Event,
    _parent_registration: Option<CancelRegistration>,
    /// Cleared by [`CancelToken::unlink`], so a parent firing no longer
    /// reaches this token. A token born under an already-fired parent is
    /// fired at birth and never needs the link.
    parent_linked: AtomicBool,
}

impl Shared {
    fn cancelled_at(&self) -> Option<Instant> {
        self.cancelled.get().copied().or_else(|| {
            self._parent_registration
                .as_ref()
                .filter(|_| self.parent_linked.load(Ordering::Acquire))
                .and_then(|registration| registration.source.cancelled_at())
        })
    }

    fn fire(&self, at: Instant) {
        let _gate = self.publication_gate.lock_unpoisoned();
        self.fire_locked(at);
    }

    fn fire_locked(&self, at: Instant) {
        let state = self.state.lock_unpoisoned();
        if self.cancelled.set(at).is_err() {
            return;
        }
        for publication in state.publications.iter().filter_map(Weak::upgrade) {
            publication.cancel();
        }
        let children: Vec<_> = state.children.iter().filter_map(Weak::upgrade).collect();
        drop(state);
        for child in children {
            if child.parent_linked.load(Ordering::Acquire) {
                child.fire_locked(at);
            }
        }
        self.event.notify(usize::MAX);
    }
}

/// Keeps a request registered with its cancellation source until completion.
#[must_use]
pub struct PublicationRegistration {
    source: Weak<Shared>,
    publication: Arc<CheckpointPublication>,
}

impl PublicationRegistration {
    pub(crate) fn cancel(&self) {
        self.publication.cancel();
    }
}

impl Drop for PublicationRegistration {
    fn drop(&mut self) {
        if let Some(source) = self.source.upgrade() {
            let publication = Arc::downgrade(&self.publication);
            source
                .state
                .lock_unpoisoned()
                .publications
                .retain(|registered| !registered.ptr_eq(&publication));
        }
    }
}

pub struct PublicationGuard(CheckpointPublication);

impl Debug for PublicationGuard {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("PublicationGuard").finish_non_exhaustive()
    }
}

impl PublicationGuard {
    pub(crate) fn new(publication: CheckpointPublication) -> Self {
        Self(publication)
    }

    pub(crate) fn register(
        publication: &CheckpointPublication,
        registrations: &mut Vec<Weak<Self>>,
    ) -> Arc<Self> {
        registrations.retain(|registration| registration.strong_count() > 0);
        let guard = Arc::new(Self(publication.clone()));
        registrations.push(Arc::downgrade(&guard));
        guard
    }

    pub(crate) fn cancel_all(registrations: &mut Vec<Weak<Self>>) {
        for guard in registrations.drain(..).filter_map(|guard| guard.upgrade()) {
            guard.0.cancel();
        }
    }
}

impl Drop for PublicationGuard {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

struct CancelRegistration {
    source: Arc<Shared>,
    child: Weak<Shared>,
}

impl Drop for CancelRegistration {
    fn drop(&mut self) {
        self.source
            .state
            .lock_unpoisoned()
            .children
            .retain(|registered| !registered.ptr_eq(&self.child));
    }
}

/// Fires once, from the first trigger to drop, then keeps the winning reason.
struct ReasonedShared {
    cause: Mutex<Option<CancelCause>>,
    event: Event,
}

#[derive(Clone, Copy)]
enum CancelCause {
    Stop(TurnCancellationReason),
    /// Unwind the runtime without cancelling the persisted turn.
    Suspend,
}

impl ReasonedShared {
    fn fire(&self, cause: CancelCause) {
        let mut current = self.cause.lock_unpoisoned();
        if current.is_some() {
            return;
        }
        *current = Some(cause);
        drop(current);
        self.event.notify(usize::MAX);
    }
}

#[derive(Clone)]
pub struct CancelToken(Arc<Shared>);

pub struct CancelTrigger(Arc<Shared>);

/// Single-fire cancellation that records the first reason to win.
///
/// Dropping any trigger fires the shared flag; the first reason stored wins
/// even when several sources race. `Agent::run` reads the winner once, when
/// it constructs the terminal [`TurnOutcome::Cancelled`], so the outcome is
/// never mutated after emission.
#[derive(Clone)]
pub struct ReasonedCancelToken(Arc<ReasonedShared>);

#[derive(Clone)]
pub struct ReasonedCancelTrigger(Arc<ReasonedShared>);

impl ReasonedCancelToken {
    pub fn new() -> (ReasonedCancelTrigger, Self) {
        let shared = Arc::new(ReasonedShared {
            cause: Mutex::new(None),
            event: Event::new(),
        });
        (ReasonedCancelTrigger(Arc::clone(&shared)), Self(shared))
    }

    pub fn none() -> Self {
        Self(Arc::new(ReasonedShared {
            cause: Mutex::new(None),
            event: Event::new(),
        }))
    }

    pub fn is_cancelled(&self) -> bool {
        self.reason().is_some()
    }

    pub fn reason(&self) -> Option<TurnCancellationReason> {
        self.0.cause.lock_unpoisoned().map(|cause| match cause {
            CancelCause::Stop(reason) => reason,
            CancelCause::Suspend => TurnCancellationReason::Shutdown,
        })
    }

    pub(crate) fn is_suspended(&self) -> bool {
        matches!(*self.0.cause.lock_unpoisoned(), Some(CancelCause::Suspend))
    }

    pub(crate) fn unless_suspended(&self, effect: impl FnOnce()) {
        let cause = self.0.cause.lock_unpoisoned();
        if !matches!(*cause, Some(CancelCause::Suspend)) {
            effect();
        }
    }

    pub(crate) async fn suspended(&self) {
        self.cancelled().await;
        if !self.is_suspended() {
            std::future::pending::<()>().await;
        }
    }

    /// Waits until the token fires, returning the winning reason.
    pub async fn cancelled(&self) -> TurnCancellationReason {
        loop {
            if let Some(reason) = self.reason() {
                return reason;
            }
            let listener = self.0.event.listen();
            if let Some(reason) = self.reason() {
                return reason;
            }
            listener.await;
        }
    }

    pub async fn race<T>(
        &self,
        future: impl Future<Output = T>,
    ) -> Result<T, TurnCancellationReason> {
        if let Some(reason) = self.reason() {
            return Err(reason);
        }
        futures_lite::future::race(async { Ok(future.await) }, async {
            Err(self.cancelled().await)
        })
        .await
    }
}

impl ReasonedCancelTrigger {
    pub fn cancel(self, reason: TurnCancellationReason) {
        self.0.fire(CancelCause::Stop(reason));
    }

    pub(crate) fn suspend(self) {
        self.0.fire(CancelCause::Suspend);
    }
}

impl Drop for ReasonedCancelTrigger {
    fn drop(&mut self) {
        self.0.fire(CancelCause::Stop(TurnCancellationReason::User));
    }
}

impl CancelToken {
    pub fn new() -> (CancelTrigger, Self) {
        let shared = Arc::new(Shared {
            cancelled: OnceLock::new(),
            state: Mutex::default(),
            publication_gate: Arc::default(),
            event: Event::new(),
            _parent_registration: None,
            parent_linked: AtomicBool::new(false),
        });
        (CancelTrigger(Arc::clone(&shared)), Self(shared))
    }

    pub fn none() -> Self {
        Self(Arc::new(Shared {
            cancelled: OnceLock::new(),
            state: Mutex::default(),
            publication_gate: Arc::default(),
            event: Event::new(),
            _parent_registration: None,
            parent_linked: AtomicBool::new(false),
        }))
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancelled_at().is_some()
    }

    /// When the token fired. It is one instant for all that a trigger reaches.
    pub fn cancelled_at(&self) -> Option<Instant> {
        self.0.cancelled_at()
    }

    #[cfg(test)]
    pub(crate) fn publication_gate_held(&self) -> bool {
        self.0.publication_gate.try_lock().is_err()
    }

    pub fn with_effect<T>(tokens: &[&Self], effect: impl FnOnce() -> T) -> Option<T> {
        let mut gates = tokens
            .iter()
            .map(|token| &token.0.publication_gate)
            .collect::<Vec<_>>();
        gates.sort_unstable_by_key(|gate| Arc::as_ptr(gate));
        gates.dedup_by(|left, right| Arc::ptr_eq(left, right));
        let _guards = gates
            .iter()
            .map(|gate| gate.lock_unpoisoned())
            .collect::<Vec<_>>();
        if tokens.iter().any(|token| token.is_cancelled()) {
            return None;
        }
        Some(effect())
    }

    pub async fn race<T>(&self, future: impl Future<Output = T>) -> Result<T, String> {
        if self.is_cancelled() {
            return Err(RACE_CANCELLED.into());
        }
        futures_lite::future::race(async { Ok(future.await) }, async {
            self.cancelled().await;
            Err(RACE_CANCELLED.into())
        })
        .await
    }

    pub async fn cancelled(&self) {
        loop {
            if self.is_cancelled() {
                return;
            }
            let listener = self.0.event.listen();
            if self.is_cancelled() {
                return;
            }
            listener.await;
        }
    }

    pub fn register_publication(
        &self,
        publication: &CheckpointPublication,
    ) -> PublicationRegistration {
        let mut state = self.0.state.lock_unpoisoned();
        let publication = Arc::new(publication.clone());
        if self.is_cancelled() {
            publication.cancel();
        } else {
            state.publications.push(Arc::downgrade(&publication));
        }
        PublicationRegistration {
            source: Arc::downgrade(&self.0),
            publication,
        }
    }

    /// Serializes the request CAS with cancellation of this source.
    pub fn claim_publication(&self, publication: &CheckpointPublication) -> bool {
        self.claim_publication_if(publication, || true)
    }

    /// The predicate must inspect captured cheap state only; it runs under the cancellation guard.
    pub fn claim_publication_if(
        &self,
        publication: &CheckpointPublication,
        valid: impl FnOnce() -> bool,
    ) -> bool {
        let _gate = self.0.publication_gate.lock_unpoisoned();
        if self.is_cancelled() || !valid() {
            publication.cancel();
            return false;
        }
        publication.try_publish()
    }

    /// Removes this token from {parent}'s children, so {parent} firing no
    /// longer reaches it. A token under a parent that already fired is fired
    /// here instead, so it never escapes a cancel the parent has not drained.
    pub fn unlink(&self, parent: &CancelToken) {
        let mut state = parent.0.state.lock_unpoisoned();
        if let Some(at) = parent.cancelled_at() {
            drop(state);
            self.0.fire(at);
            return;
        }
        self.0.parent_linked.store(false, Ordering::Release);
        let own = Arc::as_ptr(&self.0);
        state
            .children
            .retain(|child| child.strong_count() > 0 && !std::ptr::eq(child.as_ptr(), own));
    }

    pub fn child(&self) -> (CancelTrigger, Self) {
        let _gate = self.0.publication_gate.lock_unpoisoned();
        let mut state = self.0.state.lock_unpoisoned();
        let shared = Arc::new_cyclic(|child| Shared {
            cancelled: OnceLock::new(),
            state: Mutex::default(),
            publication_gate: Arc::clone(&self.0.publication_gate),
            event: Event::new(),
            _parent_registration: Some(CancelRegistration {
                source: Arc::clone(&self.0),
                child: child.clone(),
            }),
            parent_linked: AtomicBool::new(true),
        });
        match self.cancelled_at() {
            Some(at) => shared.fire_locked(at),
            None => state.children.push(Arc::downgrade(&shared)),
        }
        (CancelTrigger(Arc::clone(&shared)), Self(shared))
    }
}

impl CancelTrigger {
    pub fn cancel(self) {
        self.cancel_at(Instant::now());
    }

    /// [`Self::cancel`], as if it had come {at} that instant. It lets a test end
    /// or stretch the time that a cancel leaves to others.
    pub fn cancel_at(self, at: Instant) {
        self.0.fire(at);
    }
}

impl Drop for CancelTrigger {
    fn drop(&mut self) {
        self.0.fire(Instant::now());
    }
}

/// Names one registration inside a key's list so its owner can retire it
/// without disturbing the others registered under the same key.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct CancelSlot(u64);

struct Slotted {
    slot: CancelSlot,
    trigger: Option<CancelTrigger>,
}

#[derive(Default)]
struct Entry {
    registrations: Vec<Slotted>,
    cancelled: bool,
}

pub struct CancelMap<K> {
    entries: Mutex<HashMap<K, Entry>>,
    next_slot: AtomicU64,
}

impl<K: Eq + std::hash::Hash> Default for CancelMap<K> {
    fn default() -> Self {
        Self::new()
    }
}

impl<K: Eq + std::hash::Hash> CancelMap<K> {
    pub fn new() -> Self {
        Self {
            entries: Mutex::new(HashMap::new()),
            next_slot: AtomicU64::new(0),
        }
    }

    /// Registers {trigger} under {id}, alongside any already there, and
    /// returns the slot to hand back to [`retire`](Self::retire).
    pub fn insert(&self, id: K, trigger: CancelTrigger) -> CancelSlot {
        let mut map = self.entries.lock_unpoisoned();
        let slot = CancelSlot(self.next_slot.fetch_add(1, Ordering::Relaxed));
        let entry = map.entry(id).or_default();
        let trigger = if entry.cancelled {
            drop(trigger);
            None
        } else {
            Some(trigger)
        };
        entry.registrations.push(Slotted { slot, trigger });
        slot
    }

    /// Retires one registration, dropping its trigger when it is still
    /// active and leaving its siblings alone.
    pub fn retire(&self, id: &K, slot: CancelSlot) {
        let mut map = self.entries.lock_unpoisoned();
        let Some(entry) = map.get_mut(id) else {
            return;
        };
        entry
            .registrations
            .retain(|registration| registration.slot != slot);
        if entry.registrations.is_empty() {
            map.remove(id);
        }
    }

    /// Cancels everything under {id} and marks later siblings cancelled.
    /// The entry stays until every registered sibling retires.
    pub fn cancel_or_precancel(&self, id: K) {
        let mut map = self.entries.lock_unpoisoned();
        let entry = map.entry(id).or_default();
        entry.cancelled = true;
        for registration in &mut entry.registrations {
            drop(registration.trigger.take());
        }
    }

    pub fn remove(&self, id: &K) {
        self.entries.lock_unpoisoned().remove(id);
    }

    #[cfg(test)]
    fn has_key(&self, id: &K) -> bool {
        self.entries.lock_unpoisoned().contains_key(id)
    }

    pub fn cancel_all(&self) {
        self.entries.lock_unpoisoned().drain();
    }
}

#[cfg(test)]
mod tests {
    use test_case::test_case;

    use super::*;

    const RACE_VALUE: u32 = 42;

    enum CancelAt {
        Never,
        Before,
        During,
    }

    #[test_case(false; "cancel")]
    #[test_case(true; "drop")]
    fn trigger_wakes_token(drop_trigger: bool) {
        smol::block_on(async {
            let (trigger, token) = CancelToken::new();
            assert!(!token.is_cancelled());
            if drop_trigger {
                drop(trigger);
            } else {
                trigger.cancel();
            }
            token.cancelled().await;
            assert!(token.is_cancelled());
        });
    }

    /// What a cancel leaves some time to shares that time, whenever it asks.
    #[test]
    fn all_that_a_trigger_reaches_have_its_instant() {
        let (trigger, token) = CancelToken::new();
        let (_child_trigger, child) = token.child();
        let (_grandchild_trigger, grandchild) = child.child();
        assert_eq!(child.cancelled_at(), None);
        let at = Instant::now();

        trigger.cancel_at(at);

        let (_late_trigger, late) = child.child();
        for token in [token, child, grandchild, late] {
            assert_eq!(token.cancelled_at(), Some(at));
        }
    }

    /// A cancel notes its instant before it reaches the children, so one of them
    /// can be unlinked in between.
    #[test]
    fn a_token_unlinked_from_a_fired_parent_has_its_instant() {
        let (_trigger, parent) = CancelToken::new();
        let (_child_trigger, child) = parent.child();
        let at = Instant::now();
        parent.0.cancelled.set(at).unwrap();

        child.unlink(&parent);

        assert_eq!(child.0.cancelled.get(), Some(&at));
    }

    #[test_case(CancelAt::Never, Ok(RACE_VALUE); "not_cancelled_returns_value")]
    #[test_case(CancelAt::Before, Err(RACE_CANCELLED.to_owned()); "already_cancelled")]
    #[test_case(CancelAt::During, Err(RACE_CANCELLED.to_owned()); "cancelled_concurrently")]
    fn race_outcome(cancel_at: CancelAt, expected: Result<u32, String>) {
        smol::block_on(async {
            let (trigger, token) = CancelToken::new();
            let completes = matches!(cancel_at, CancelAt::Never);
            let _kept = match cancel_at {
                CancelAt::Never => Some(trigger),
                CancelAt::Before => {
                    trigger.cancel();
                    None
                }
                CancelAt::During => {
                    smol::spawn(async move { trigger.cancel() }).detach();
                    None
                }
            };
            let future = async move {
                if !completes {
                    std::future::pending::<()>().await;
                }
                RACE_VALUE
            };
            assert_eq!(token.race(future).await, expected);
        });
    }

    #[test]
    fn child_cancelled_by_parent() {
        let (parent_trigger, parent_token) = CancelToken::new();
        let (_child_trigger, child_token) = parent_token.child();
        let publication = CheckpointPublication::default();
        let _registration = child_token.register_publication(&publication);
        parent_trigger.cancel();
        assert!(child_token.is_cancelled());
        assert!(publication.is_cancelled());
        assert!(!publication.try_publish());
    }

    #[test_case(false; "cancel_before_claim")]
    #[test_case(true; "cancel_after_claim")]
    fn publication_registration_orders_cancellation(claim_first: bool) {
        let (trigger, token) = CancelToken::new();
        let publication = CheckpointPublication::default();
        let registration = token.register_publication(&publication);
        if claim_first {
            assert!(token.claim_publication(&publication));
        }
        trigger.cancel();
        assert_eq!(publication.is_cancelled(), !claim_first);
        assert!(!publication.try_publish());
        drop(registration);
        assert!(token.0.state.lock().unwrap().publications.is_empty());
    }

    #[test]
    fn publication_registration_rejects_cancelled_source_and_deregisters_on_abort() {
        let (trigger, token) = CancelToken::new();
        let abandoned = CheckpointPublication::default();
        drop(token.register_publication(&abandoned));
        trigger.cancel();
        assert!(!abandoned.is_cancelled());
        let publication = CheckpointPublication::default();
        let _registration = token.register_publication(&publication);
        assert!(publication.is_cancelled());
        assert!(!token.claim_publication(&publication));
    }

    #[test]
    fn child_cancelled_by_own_trigger() {
        smol::block_on(async {
            let (_parent_trigger, parent_token) = CancelToken::new();
            let (child_trigger, child_token) = parent_token.child();
            child_trigger.cancel();
            child_token.cancelled().await;
            assert!(child_token.is_cancelled());
            assert!(!parent_token.is_cancelled());
        });
    }

    #[test]
    fn cancel_map_remove_clears_cancelled() {
        let map: CancelMap<String> = CancelMap::new();
        map.cancel_or_precancel("t1".to_owned());
        map.remove(&"t1".to_owned());
        let (trigger, token) = CancelToken::new();
        map.insert("t1".to_owned(), trigger);
        assert!(!token.is_cancelled(), "remove should clear cancellation");
    }

    #[test]
    fn cancel_map_cancel_all() {
        let map = CancelMap::new();
        let (t1, tok1) = CancelToken::new();
        let (t2, tok2) = CancelToken::new();
        map.insert("a".to_owned(), t1);
        map.insert("b".to_owned(), t2);
        map.cancel_all();
        assert!(tok1.is_cancelled());
        assert!(tok2.is_cancelled());
    }

    #[test]
    fn cancel_map_cancel_all_clears_cancelled() {
        let map: CancelMap<String> = CancelMap::new();
        map.cancel_or_precancel("t1".to_owned());
        map.cancel_all();
        let (trigger, token) = CancelToken::new();
        map.insert("t1".to_owned(), trigger);
        assert!(
            !token.is_cancelled(),
            "cancel_all should clear cancelled entries"
        );
    }

    /// One tool call can open several subagents. They used to evict each
    /// other, so the first died the moment the second registered.
    #[test]
    fn cancel_map_keeps_siblings_under_one_key() {
        let map = CancelMap::new();
        let (t1, tok1) = CancelToken::new();
        let (t2, tok2) = CancelToken::new();
        map.insert("x".to_owned(), t1);
        map.insert("x".to_owned(), t2);
        assert!(!tok1.is_cancelled(), "a sibling must not evict the first");
        assert!(!tok2.is_cancelled());

        map.cancel_or_precancel("x".to_owned());
        assert!(tok1.is_cancelled(), "cancelling the key stops them all");
        assert!(tok2.is_cancelled());
    }

    #[test]
    fn cancel_map_retire_leaves_siblings_running() {
        let map = CancelMap::new();
        let (t1, tok1) = CancelToken::new();
        let (t2, tok2) = CancelToken::new();
        let slot1 = map.insert("x".to_owned(), t1);
        map.insert("x".to_owned(), t2);

        map.retire(&"x".to_owned(), slot1);
        assert!(tok1.is_cancelled(), "retiring drops that trigger");
        assert!(!tok2.is_cancelled(), "the sibling keeps running");

        map.cancel_or_precancel("x".to_owned());
        assert!(tok2.is_cancelled());
    }

    /// The last one out clears the key so it can be reused.
    #[test]
    fn cancel_map_retiring_the_last_registration_clears_the_key() {
        let map = CancelMap::new();
        let (t1, _tok1) = CancelToken::new();
        let slot = map.insert("x".to_owned(), t1);
        assert!(map.has_key(&"x".to_owned()));

        map.retire(&"x".to_owned(), slot);
        assert!(!map.has_key(&"x".to_owned()), "empty key must be dropped");
    }

    /// Cancelling before anything registers has to catch every session the
    /// tool call goes on to open, not just the first one through the door.
    #[test]
    fn cancel_map_precancel_catches_every_later_sibling() {
        let map: CancelMap<String> = CancelMap::new();
        map.cancel_or_precancel("x".to_owned());

        let (t1, tok1) = CancelToken::new();
        let (t2, tok2) = CancelToken::new();
        let slot1 = map.insert("x".to_owned(), t1);
        let slot2 = map.insert("x".to_owned(), t2);
        assert!(tok1.is_cancelled());
        assert!(
            tok2.is_cancelled(),
            "the mark must outlive the first insert"
        );

        map.retire(&"x".to_owned(), slot1);
        assert!(map.has_key(&"x".to_owned()));
        map.retire(&"x".to_owned(), slot2);
        assert!(!map.has_key(&"x".to_owned()));
    }

    /// Pressing esc while a fan-out is running must also stop the sibling
    /// that starts a moment later.
    #[test]
    fn cancel_map_cancel_catches_a_sibling_registered_after() {
        let map = CancelMap::new();
        let (t1, tok1) = CancelToken::new();
        let slot1 = map.insert("x".to_owned(), t1);

        map.cancel_or_precancel("x".to_owned());
        assert!(tok1.is_cancelled());

        let (t2, tok2) = CancelToken::new();
        let slot2 = map.insert("x".to_owned(), t2);
        assert!(tok2.is_cancelled(), "cancel left no mark for the sibling");

        map.retire(&"x".to_owned(), slot1);
        assert!(map.has_key(&"x".to_owned()));
        map.retire(&"x".to_owned(), slot2);
        assert!(!map.has_key(&"x".to_owned()));

        let (t3, tok3) = CancelToken::new();
        map.insert("x".to_owned(), t3);
        assert!(
            !tok3.is_cancelled(),
            "the completed call must not poison a reused tool id"
        );
    }

    #[test_case(TurnCancellationReason::Closed, TurnCancellationReason::User; "closed_then_user")]
    #[test_case(TurnCancellationReason::User, TurnCancellationReason::Closed; "user_then_closed")]
    fn reasoned_token_first_reason_wins(
        first: TurnCancellationReason,
        second: TurnCancellationReason,
    ) {
        let (first_trigger, token) = ReasonedCancelToken::new();
        let second_trigger = first_trigger.clone();
        first_trigger.cancel(first);
        second_trigger.cancel(second);
        assert_eq!(token.reason(), Some(first));
        assert_eq!(smol::block_on(token.cancelled()), first);
    }

    #[test]
    fn reasoned_token_drop_uses_user_reason() {
        let (trigger, token) = ReasonedCancelToken::new();
        drop(trigger);
        let reason = smol::block_on(token.cancelled());
        assert_eq!(reason, TurnCancellationReason::User);
    }

    #[test]
    fn reasoned_token_race_returns_reason_when_cancelled() {
        smol::block_on(async {
            let (trigger, token) = ReasonedCancelToken::new();
            trigger.cancel(TurnCancellationReason::Shutdown);
            let result = token.race(std::future::pending::<()>()).await;
            assert_eq!(result.unwrap_err(), TurnCancellationReason::Shutdown);
        });
    }

    #[test]
    fn unlink_stops_propagation_and_leaves_siblings_alone() {
        let (parent_trigger, parent) = CancelToken::new();
        let (_unlinked_trigger, unlinked) = parent.child();
        let (_grandchild_trigger, grandchild) = unlinked.child();
        let (_sibling_trigger, sibling) = parent.child();

        unlinked.unlink(&parent);
        parent_trigger.cancel();
        assert!(sibling.is_cancelled());
        assert!(!unlinked.is_cancelled());
        assert!(!grandchild.is_cancelled());
    }

    #[test]
    fn unlink_under_an_already_cancelled_parent_fires_the_child() {
        let (parent_trigger, parent) = CancelToken::new();
        let (_child_trigger, child) = parent.child();
        parent_trigger.cancel();

        child.unlink(&parent);
        assert!(child.is_cancelled());
    }

    #[test]
    fn dropping_an_unlinked_child_fires_nothing_upward() {
        let (_parent_trigger, parent) = CancelToken::new();
        let (child_trigger, child) = parent.child();
        child.unlink(&parent);
        drop(child_trigger);
        assert!(child.is_cancelled());
        assert!(!parent.is_cancelled());
    }
}
