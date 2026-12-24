//! Session leases, kept by the store. A lease is the right to write one
//! session: the store fences every append and plugin state write by its token,
//! and a lease whose heartbeat lapsed for `STALE_AFTER` can be taken over.
//! A session whose lease is fresh and held by another owner is open elsewhere
//! and cannot be continued from here.
//!
//! The leases this process holds are tracked per state dir, so its own
//! sessions are never reported as open elsewhere.

use std::collections::HashMap;
use std::fmt::{self, Debug, Formatter};
use std::path::{Path, PathBuf};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::sync::{Arc, LazyLock, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use makima_domain::LockExt;
use makima_domain::id::MakimaId;
use serde::{Deserialize, Serialize};
use tracing::warn;

use crate::StateDir;
use crate::store::{LeaseToken, Store, StoreError, root_key};

pub const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(2);
pub const STALE_AFTER: Duration = Duration::from_secs(5);
const STALE_POLL: Duration = Duration::from_millis(100);
pub const OPEN_ELSEWHERE_MSG: &str = "session is open in another terminal; close it there first";

/// A plugin state slot no plugin can name: reading it is the store's fenced,
/// side-effect free ownership check.
const OWNERSHIP_PROBE: &str = "";

type HeldLeases = HashMap<PathBuf, HashMap<String, LeaseToken>>;

static HELD: LazyLock<Mutex<HeldLeases>> = LazyLock::new(Mutex::default);

/// Reasons a stored session cannot be continued from this run.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum ResumeBlock {
    #[error("session belongs to {0}; cd there and run `makima -c <ID>` from that directory")]
    OtherCwd(String),
    #[error("{OPEN_ELSEWHERE_MSG}")]
    OpenElsewhere,
}

pub fn resume_block(
    session_cwd: &str,
    current_cwd: &str,
    open_elsewhere: bool,
) -> Option<ResumeBlock> {
    if !crate::paths::dirs_equal(session_cwd, current_cwd) {
        return Some(ResumeBlock::OtherCwd(session_cwd.to_owned()));
    }
    open_elsewhere.then_some(ResumeBlock::OpenElsewhere)
}

/// The lease this process holds on session `id`, if any.
pub fn held(dir: &StateDir, id: &MakimaId) -> Option<LeaseToken> {
    HELD.lock_unpoisoned()
        .get(&root_key(dir))?
        .get(&id.to_string())
        .cloned()
}

/// Tokens of every lease this process holds under `dir`.
pub fn held_tokens(dir: &StateDir) -> Vec<String> {
    HELD.lock_unpoisoned()
        .get(&root_key(dir))
        .map(|leases| leases.values().map(|lease| lease.token.clone()).collect())
        .unwrap_or_default()
}

fn forget_held(root: &Path, lease: &LeaseToken) {
    let mut held = HELD.lock_unpoisoned();
    if let Some(leases) = held.get_mut(root)
        && leases.get(&lease.session_id) == Some(lease)
    {
        leases.remove(&lease.session_id);
    }
}

/// The sole identity-bearing lease for a claimed session.
pub struct ClaimedSessionLock {
    store: Arc<dyn Store>,
    root: PathBuf,
    lease: Box<LeaseToken>,
    released: bool,
    release_hooks: Vec<Box<dyn FnOnce() + Send>>,
}

impl Debug for ClaimedSessionLock {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClaimedSessionLock")
            .field("lease", &self.lease)
            .field("released", &self.released)
            .finish_non_exhaustive()
    }
}

/// The lease a write is fenced by, shared with whatever writes on its behalf.
#[derive(Clone)]
pub struct SessionPublicationGuard {
    store: Arc<dyn Store>,
    lease: LeaseToken,
}

impl Debug for SessionPublicationGuard {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_tuple("SessionPublicationGuard")
            .field(&self.lease)
            .finish()
    }
}

impl PartialEq for SessionPublicationGuard {
    fn eq(&self, other: &Self) -> bool {
        self.lease == other.lease
    }
}

impl Eq for SessionPublicationGuard {}

impl SessionPublicationGuard {
    pub fn lease(&self) -> &LeaseToken {
        &self.lease
    }

    pub fn store(&self) -> &Arc<dyn Store> {
        &self.store
    }

    pub fn session_id(&self) -> &str {
        &self.lease.session_id
    }

    /// Whether this lease still owns its session. Blocks on the store.
    pub fn owned(&self) -> Result<bool, StoreError> {
        match self
            .store
            .plugin_state_get(&self.lease, OWNERSHIP_PROBE, OWNERSHIP_PROBE)
        {
            Ok(_) => Ok(true),
            Err(StoreError::LeaseLost { .. }) => Ok(false),
            Err(error) => Err(error),
        }
    }
}

impl ClaimedSessionLock {
    pub fn on_release(&mut self, hook: impl FnOnce() + Send + 'static) {
        self.release_hooks.push(Box::new(hook));
    }

    pub fn lease(&self) -> &LeaseToken {
        &self.lease
    }

    pub fn publication_guard(&self) -> SessionPublicationGuard {
        SessionPublicationGuard {
            store: Arc::clone(&self.store),
            lease: LeaseToken::clone(&self.lease),
        }
    }

    /// Refreshes the lease while the store still has it as ours, and takes
    /// it back with the same token once it lapsed and nobody else took it.
    pub fn heartbeat(&mut self) -> Result<LockBeat, StoreError> {
        self.store.heartbeat(&self.lease)
    }

    pub fn release(mut self) -> Result<(), StoreError> {
        self.release_inner()
    }

    fn release_inner(&mut self) -> Result<(), StoreError> {
        for hook in self.release_hooks.drain(..) {
            hook();
        }
        self.released = true;
        forget_held(&self.root, &self.lease);
        self.store.release(&self.lease)
    }
}

impl Drop for ClaimedSessionLock {
    fn drop(&mut self) {
        if !self.released
            && let Err(error) = self.release_inner()
        {
            warn!(session_id = self.lease.session_id, %error, "session lease release failed; it lapses on its own");
        }
    }
}

/// Beats a claimed lease on a background thread until dropped. Dropping stops
/// and joins the thread, which owns the lease, so no beat lands after the
/// release; that also covers process shutdown, where no close path runs.
pub struct LockHeartbeat {
    stop_tx: mpsc::Sender<()>,
    thread: Option<JoinHandle<()>>,
    publication_guard: SessionPublicationGuard,
}

impl LockHeartbeat {
    /// Beats {lease} every `HEARTBEAT_INTERVAL`; {on_lost} runs once if
    /// another owner takes the session over.
    pub fn spawn(mut lease: ClaimedSessionLock, on_lost: impl FnOnce() + Send + 'static) -> Self {
        let publication_guard = lease.publication_guard();
        let (stop_tx, stop_rx) = mpsc::channel();
        let thread = std::thread::spawn(move || {
            while let Err(RecvTimeoutError::Timeout) = stop_rx.recv_timeout(HEARTBEAT_INTERVAL) {
                match lease.heartbeat() {
                    Ok(LockBeat::Lost) => {
                        warn!(
                            session_id = lease.lease.session_id,
                            "session lease heartbeat lost ownership"
                        );
                        on_lost();
                        return;
                    }
                    Err(error) => {
                        warn!(session_id = lease.lease.session_id, %error, "session lease heartbeat failed")
                    }
                    Ok(LockBeat::Claimed | LockBeat::Held) => {}
                }
            }
        });
        Self {
            stop_tx,
            thread: Some(thread),
            publication_guard,
        }
    }

    pub fn publication_guard(&self) -> SessionPublicationGuard {
        self.publication_guard.clone()
    }
}

impl Drop for LockHeartbeat {
    fn drop(&mut self) {
        let _ = self.stop_tx.send(());
        if self
            .thread
            .take()
            .is_some_and(|thread| thread.join().is_err())
        {
            warn!(
                session_id = self.publication_guard.session_id(),
                "session lease heartbeat thread terminated abnormally"
            );
        }
    }
}

/// Outcome of a `heartbeat` call.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum LockBeat {
    /// The lease was absent or stale and we now hold it.
    Claimed,
    /// We already held the lease; the beat refreshed it.
    Held,
    /// A fresh foreign lease exists: another owner holds this session and
    /// this process must not treat itself as the holder. Callers should stop
    /// beating (or surface the loss to the user).
    Lost,
}

/// Claims session `id` unless another owner holds a fresh lease on it.
/// Blocks on the store.
pub fn claim(dir: &StateDir, id: &MakimaId) -> Result<Option<ClaimedSessionLock>, StoreError> {
    claim_after(dir, id, None)
}

/// [`claim`] for whoever takes over from the owner of `previous`, also while
/// that lease is still fresh. The lease keeps its token.
pub fn claim_after(
    dir: &StateDir,
    id: &MakimaId,
    previous: Option<&LeaseToken>,
) -> Result<Option<ClaimedSessionLock>, StoreError> {
    let store = dir.store()?;
    let Some(lease) = store.claim(&id.to_string(), std::process::id(), previous)? else {
        return Ok(None);
    };
    let root = root_key(dir);
    HELD.lock_unpoisoned()
        .entry(root.clone())
        .or_default()
        .insert(lease.session_id.clone(), lease.clone());
    Ok(Some(ClaimedSessionLock {
        store,
        root,
        lease: Box::new(lease),
        released: false,
        release_hooks: Vec::new(),
    }))
}

/// Blocks while a process that died still has {id} on paper, unless that is
/// {previous}, which can be taken over. One that lives renews its lease
/// meanwhile, so the session is still open elsewhere after this.
pub fn await_stale(
    dir: &StateDir,
    id: &MakimaId,
    previous: Option<&LeaseToken>,
) -> Result<(), StoreError> {
    let deadline = Instant::now() + STALE_AFTER + STALE_POLL;
    let held = held(dir, id);
    let own = previous.or(held.as_ref());
    let (store, id) = (dir.store()?, id.to_string());
    while store.open_elsewhere(&id, own)? && Instant::now() < deadline {
        thread::sleep(STALE_POLL);
    }
    Ok(())
}

/// True when another owner holds a fresh lease on the session. Blocks on the
/// store.
pub fn open_elsewhere(dir: &StateDir, id: &MakimaId) -> Result<bool, StoreError> {
    dir.store()?
        .open_elsewhere(&id.to_string(), held(dir, id).as_ref())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::{CwdKey, NewSession, RecordIn};
    use tempfile::{TempDir, tempdir};
    use test_case::test_case;

    const HERE: &str = "/here";
    const ELSEWHERE: &str = "/elsewhere";
    /// A pid no live process on this machine has.
    const FAKE_PID: u32 = u32::MAX - 1;

    fn state() -> (TempDir, StateDir) {
        let tmp = tempdir().unwrap();
        let dir = StateDir::from_path(tmp.path().to_path_buf());
        (tmp, dir)
    }

    fn foreign_claim(dir: &StateDir, id: &MakimaId) -> LeaseToken {
        dir.store()
            .unwrap()
            .claim(&id.to_string(), FAKE_PID, None)
            .unwrap()
            .unwrap()
    }

    #[test]
    fn a_successor_claims_a_fresh_lease_only_with_its_token() {
        let (_tmp, dir) = state();
        let id = MakimaId::generate();
        let previous = foreign_claim(&dir, &id);
        assert!(claim(&dir, &id).unwrap().is_none());
        let stranger = LeaseToken {
            token: "guess".to_owned(),
            ..previous.clone()
        };
        assert!(claim_after(&dir, &id, Some(&stranger)).unwrap().is_none());
        let claimed = claim_after(&dir, &id, Some(&previous)).unwrap().unwrap();
        assert_eq!(claimed.lease.token, previous.token);
        assert_eq!(claimed.lease.pid, std::process::id());
    }

    #[test_case(HERE, HERE, false; "same_cwd_free")]
    #[test_case(HERE, HERE, true; "same_cwd_open_elsewhere")]
    #[test_case(ELSEWHERE, HERE, false; "other_cwd_blocked")]
    #[test_case(ELSEWHERE, HERE, true; "other_cwd_wins_over_lock")]
    fn resume_block_matrix(session_cwd: &str, current_cwd: &str, open: bool) {
        let expected = if session_cwd != current_cwd {
            Some(ResumeBlock::OtherCwd(session_cwd.to_owned()))
        } else {
            open.then_some(ResumeBlock::OpenElsewhere)
        };
        assert_eq!(resume_block(session_cwd, current_cwd, open), expected);
    }

    #[test]
    fn open_elsewhere_display_uses_the_shared_message() {
        assert_eq!(ResumeBlock::OpenElsewhere.to_string(), OPEN_ELSEWHERE_MSG);
    }

    #[test]
    fn abnormal_heartbeat_thread_termination_releases_lock() {
        let (_tmp, dir) = state();
        let id = MakimaId::generate();
        let lease = claim(&dir, &id).unwrap().unwrap();
        let publication_guard = lease.publication_guard();
        let (stop_tx, _) = mpsc::channel();
        let thread = std::thread::spawn(move || {
            let _lease = lease;
            panic!("heartbeat failed");
        });
        drop(LockHeartbeat {
            stop_tx,
            thread: Some(thread),
            publication_guard,
        });
        assert!(claim(&dir, &id).unwrap().is_some());
    }

    #[test]
    fn dropping_heartbeat_releases_lock() {
        let (_tmp, dir) = state();
        let id = MakimaId::generate();
        let heartbeat = LockHeartbeat::spawn(claim(&dir, &id).unwrap().unwrap(), || {});
        assert!(claim(&dir, &id).unwrap().is_none());
        drop(heartbeat);
        assert!(claim(&dir, &id).unwrap().is_some());
    }

    #[test]
    fn claim_never_takes_fresh_foreign_lease() {
        let (_tmp, dir) = state();
        let id = MakimaId::generate();
        foreign_claim(&dir, &id);
        assert!(claim(&dir, &id).unwrap().is_none());
    }

    #[test]
    fn open_elsewhere_is_true_for_fresh_foreign_lease() {
        let (_tmp, dir) = state();
        let id = MakimaId::generate();
        foreign_claim(&dir, &id);
        assert!(open_elsewhere(&dir, &id).unwrap());
    }

    #[test]
    fn open_elsewhere_is_false_for_own_lease() {
        let (_tmp, dir) = state();
        let id = MakimaId::generate();
        let _lease = claim(&dir, &id).unwrap().unwrap();
        assert!(!open_elsewhere(&dir, &id).unwrap());
        assert_eq!(held_tokens(&dir).len(), 1);
    }

    #[test]
    fn open_elsewhere_is_false_when_absent() {
        let (_tmp, dir) = state();
        assert!(!open_elsewhere(&dir, &MakimaId::generate()).unwrap());
    }

    #[test]
    fn release_is_immediately_claimable_and_forgets_the_held_lease() {
        let (_tmp, dir) = state();
        let id = MakimaId::generate();
        let lease = claim(&dir, &id).unwrap().unwrap();
        let token = lease.lease().token.clone();
        lease.release().unwrap();

        assert!(held(&dir, &id).is_none());
        assert!(!held_tokens(&dir).contains(&token));
        claim(&dir, &id).unwrap().unwrap().release().unwrap();
    }

    #[test]
    fn release_runs_hooks_first() {
        let (_tmp, dir) = state();
        let id = MakimaId::generate();
        let mut lease = claim(&dir, &id).unwrap().unwrap();
        let (hook_tx, hook_rx) = mpsc::channel();
        lease.on_release(move || hook_tx.send(()).unwrap());
        lease.release().unwrap();
        hook_rx.try_recv().unwrap();
    }

    #[test]
    fn guard_ownership_follows_the_lease() {
        let (_tmp, dir) = state();
        let id = MakimaId::generate();
        let lease = claim(&dir, &id).unwrap().unwrap();
        let guard = lease.publication_guard();
        assert!(guard.owned().unwrap());

        lease.release().unwrap();
        assert!(!guard.owned().unwrap());
    }

    #[test]
    fn heartbeat_keeps_a_published_session_held() {
        let (_tmp, dir) = state();
        let id = MakimaId::generate();
        let mut lease = claim(&dir, &id).unwrap().unwrap();
        dir.store()
            .unwrap()
            .publish_session(
                lease.lease(),
                NewSession {
                    id: id.to_string(),
                    cwd: CwdKey::new(HERE),
                    parent_id: None,
                    model: String::new(),
                    log_version: 4,
                    created_at: 0,
                },
                0,
                vec![RecordIn {
                    kind: "header".into(),
                    payload: "{}".into(),
                }],
            )
            .unwrap();
        assert_eq!(lease.heartbeat().unwrap(), LockBeat::Held);
    }
}
