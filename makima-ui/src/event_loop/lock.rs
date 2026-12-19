use std::time::Duration;

use color_eyre::Result;
use color_eyre::eyre::eyre;
use makima_agent::session::SessionPersistence;
use makima_domain::id::MakimaId;
use makima_storage::StateDir;
use makima_storage::session_lock::{
    self, ClaimedSessionLock, LockHeartbeat, SessionPublicationGuard,
};
use makima_storage::store::StoreError;
use tracing::warn;

use crate::app::Notice;
use crate::components::ExitRequest;

use super::{AGENT_SHUTDOWN_TIMEOUT, InternalEvent, SessionRuntime, has_unsaved};

pub(super) const LOCK_LOST_MSG: &str =
    "Session lock lost to another process; stopping without saving";
pub(super) const SESSION_DELETED_MSG: &str =
    "Session was deleted in another makima; stopping without saving";
pub(super) const LOCK_LOST_REPLACEMENT_ERR: &str = "session lock was lost; replacement is disabled";
pub(super) const LOCK_UNAVAILABLE_REPLACEMENT_ERR: &str =
    "session lock ownership is unavailable; replacement is disabled";
const HEARTBEAT_TIMED_OUT: &str = "session lock heartbeat did not finish before shutdown timeout";

pub(super) enum SessionLockState {
    Held(ClaimedSessionLock),
    InFlight(flume::Receiver<HeartbeatCompletion>),
}

pub(super) struct HeartbeatCompletion {
    pub(super) result: Result<session_lock::LockBeat, StoreError>,
    pub(super) lease: Option<ClaimedSessionLock>,
    /// A lost lease whose session is gone: another makima deleted it.
    pub(super) deleted: bool,
}

impl SessionLockState {
    pub(super) fn publication_guard(&self) -> Option<SessionPublicationGuard> {
        match self {
            Self::Held(lease) => Some(lease.publication_guard()),
            Self::InFlight(_) => None,
        }
    }
}

/// Releasing blocks on the store, and the completion can drop on the UI
/// loop, so the release runs off it.
impl Drop for HeartbeatCompletion {
    fn drop(&mut self) {
        if let Some(lease) = self.lease.take() {
            smol::unblock(move || {
                if let Err(error) = lease.release() {
                    warn!(%error, "abandoned heartbeat lease release failed");
                }
            })
            .detach();
        }
    }
}

/// Stops {runtime} without saving once another process took its session,
/// or {deleted} it.
pub(super) fn mark_runtime_lock_lost(runtime: &mut SessionRuntime, deleted: bool) {
    runtime.handles.manager_and_root().0.retire_plugin_session();
    runtime.cancel_background_work();
    runtime.session_lock = None;
    runtime.lock_lost = true;
    runtime.deleted = deleted;
    runtime.end_plan_approval();
    let notice = if deleted {
        SESSION_DELETED_MSG
    } else {
        LOCK_LOST_MSG
    };
    runtime.app.notify(Notice::error(notice));
    runtime.app.exit_request = ExitRequest::Error;
    runtime.handles.cancel_root();
    warn!(id = %runtime.id(), deleted, "session lock lost; stopping without saving");
}

pub(super) fn stop_runtime_after_recovery_failure(runtime: &mut SessionRuntime, error: &str) {
    runtime.cancel_background_work();
    runtime.lock_lost = true;
    runtime.end_plan_approval();
    runtime.app.notify(Notice::error(error.to_owned()));
    runtime.app.exit_request = ExitRequest::Error;
    runtime.coordinator.retire();
    let (manager, root) = runtime.handles.manager_and_root();
    if let Err(close_error) = manager.close_subtree(root) {
        warn!(%close_error, "closing runtime after recovery activation failed");
    }
}

pub(super) fn apply_heartbeat_completion(
    runtime: &mut SessionRuntime,
    mut completion: HeartbeatCompletion,
) {
    match completion.result {
        Ok(session_lock::LockBeat::Held | session_lock::LockBeat::Claimed) => {
            let lease = completion.lease.take().expect("heartbeat completion lease");
            runtime.session_lock = Some(SessionLockState::Held(lease));
        }
        Ok(session_lock::LockBeat::Lost) => mark_runtime_lock_lost(runtime, completion.deleted),
        Err(ref error) => {
            let lease = completion.lease.take().expect("heartbeat completion lease");
            runtime.session_lock = Some(SessionLockState::Held(lease));
            warn!(id = %runtime.id(), %error, "session lock heartbeat failed");
        }
    }
}

pub(super) fn complete_runtime_heartbeat(runtime: &mut SessionRuntime) {
    let completion_rx = match runtime.session_lock.take() {
        Some(SessionLockState::InFlight(completion_rx)) => completion_rx,
        state => {
            runtime.session_lock = state;
            return;
        }
    };
    let Some(completion) = collect_heartbeat(completion_rx.clone(), None) else {
        runtime.session_lock = Some(SessionLockState::InFlight(completion_rx));
        return;
    };
    apply_heartbeat_completion(runtime, completion);
}

pub(super) fn start_runtime_heartbeat(
    runtime: &mut SessionRuntime,
    internal_tx: &flume::Sender<InternalEvent>,
) {
    start_runtime_heartbeat_with(runtime, internal_tx, |mut lease| {
        let result = lease.heartbeat();
        (lease, result)
    });
}

pub(super) fn start_runtime_heartbeat_with<F>(
    runtime: &mut SessionRuntime,
    internal_tx: &flume::Sender<InternalEvent>,
    heartbeat: F,
) where
    F: FnOnce(
            ClaimedSessionLock,
        ) -> (
            ClaimedSessionLock,
            Result<session_lock::LockBeat, StoreError>,
        ) + Send
        + 'static,
{
    let lease = match runtime.session_lock.take() {
        Some(SessionLockState::Held(lease)) => lease,
        state => {
            runtime.session_lock = state;
            return;
        }
    };
    let runtime_generation = runtime.generation;
    let internal_tx = internal_tx.clone();
    let (completion_tx, completion_rx) = flume::bounded(1);
    smol::spawn(async move {
        let (lease, result, deleted) = smol::unblock(move || {
            let (lease, result) = heartbeat(lease);
            let deleted = matches!(result, Ok(session_lock::LockBeat::Lost))
                && session_deleted(&lease.publication_guard());
            (lease, result, deleted)
        })
        .await;
        let completion = HeartbeatCompletion {
            result,
            lease: Some(lease),
            deleted,
        };
        if completion_tx.send(completion).is_ok() {
            let _ = internal_tx.send(InternalEvent::SessionHeartbeat(runtime_generation));
        }
    })
    .detach();
    runtime.session_lock = Some(SessionLockState::InFlight(completion_rx));
}

/// Whether the session {guard} leases is gone from the store. Blocks on it.
fn session_deleted(guard: &SessionPublicationGuard) -> bool {
    matches!(guard.store().journal_head(guard.session_id()), Ok(None))
}

pub(super) fn collect_heartbeat(
    completion_rx: flume::Receiver<HeartbeatCompletion>,
    timeout: Option<Duration>,
) -> Option<HeartbeatCompletion> {
    match timeout {
        Some(timeout) => completion_rx.recv_timeout(timeout).ok(),
        None => completion_rx.try_recv().ok(),
    }
}

pub(super) enum LockSettlement {
    Held(ClaimedSessionLock),
    Lost,
    TimedOut,
    None,
}

pub(super) fn settle_lock_state(
    state: Option<SessionLockState>,
    timeout: Duration,
) -> LockSettlement {
    match state {
        Some(SessionLockState::Held(lease)) => LockSettlement::Held(lease),
        Some(SessionLockState::InFlight(completion_rx)) => {
            let Some(mut completion) = collect_heartbeat(completion_rx, Some(timeout)) else {
                return LockSettlement::TimedOut;
            };
            match completion.result {
                Ok(session_lock::LockBeat::Lost) => LockSettlement::Lost,
                Ok(session_lock::LockBeat::Held | session_lock::LockBeat::Claimed) | Err(_) => {
                    LockSettlement::Held(
                        completion.lease.take().expect("heartbeat completion lease"),
                    )
                }
            }
        }
        None => LockSettlement::None,
    }
}

pub(super) fn release_lock_state(state: Option<SessionLockState>) -> Result<()> {
    match settle_lock_state(state, AGENT_SHUTDOWN_TIMEOUT) {
        LockSettlement::Held(lease) => Ok(lease.release()?),
        LockSettlement::Lost | LockSettlement::None => Ok(()),
        LockSettlement::TimedOut => Err(eyre!(HEARTBEAT_TIMED_OUT)),
    }
}

/// Releases {state} once {writer} saved what it still holds. While the store
/// is out of reach that waits: the lease keeps beating meanwhile, so the
/// records land under it once the store is back instead of being lost.
pub(super) async fn release_when_saved(
    writer: &SessionPersistence,
    state: Option<SessionLockState>,
) -> Result<()> {
    if !has_unsaved(writer) {
        return smol::unblock(move || release_lock_state(state)).await;
    }
    let lease = match smol::unblock(move || settle_lock_state(state, AGENT_SHUTDOWN_TIMEOUT)).await
    {
        LockSettlement::Held(lease) => lease,
        LockSettlement::TimedOut => return Err(eyre!(HEARTBEAT_TIMED_OUT)),
        LockSettlement::Lost | LockSettlement::None => return Ok(()),
    };
    let heartbeat = LockHeartbeat::spawn(lease, || {});
    if let Err(error) = writer.settle().await {
        warn!(%error, "retired session writer stopped with unsaved records");
    }
    smol::unblock(move || drop(heartbeat)).await;
    Ok(())
}

/// Blocks on the store.
pub(super) fn claim_lock(dir: &StateDir, id: &MakimaId) -> Result<ClaimedSessionLock> {
    session_lock::claim(dir, id)?.ok_or_else(|| eyre!(session_lock::OPEN_ELSEWHERE_MSG))
}
