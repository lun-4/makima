use std::sync::Arc;

use color_eyre::eyre::eyre;
use makima_agent::tools::offload::OffloadStore;
use makima_domain::id::MakimaId;
use makima_lua::UiReply;
use makima_storage::session_lock::{ClaimedSessionLock, LockHeartbeat, SessionPublicationGuard};
use makima_storage::sessions::SessionError;
use makima_storage::{StateDir, StorageError};
use serde_json::json;
use tracing::warn;

use super::{
    AGENT_SHUTDOWN_TIMEOUT, LOCK_LOST_MSG, LOCK_LOST_REPLACEMENT_ERR,
    LOCK_UNAVAILABLE_REPLACEMENT_ERR, LockSettlement, SessionLockState, SessionRuntime,
    bounded_session_op, claim_lock, settle_lock_state,
};

/// Deletes session {id}, stopping {runtime} first when it is open here. The
/// session's lock is held, and kept fresh, until it is gone from the store.
pub(super) async fn delete_session(
    mut runtime: Option<SessionRuntime>,
    storage: StateDir,
    id: MakimaId,
) -> UiReply {
    let session_lock = runtime.as_mut().and_then(|rt| rt.session_lock.take());
    let offload = runtime.as_ref().and_then(|rt| rt.handles.offload.clone());
    let lock_dir = storage.clone();
    let lease = smol::unblock(move || {
        match settle_lock_state(session_lock, AGENT_SHUTDOWN_TIMEOUT) {
            LockSettlement::Held(lease) => Ok(lease),
            LockSettlement::None => claim_lock(&lock_dir, &id),
            LockSettlement::Lost | LockSettlement::TimedOut => Err(eyre!(LOCK_LOST_MSG)),
        }
        .map(renew_during_deletion)
    })
    .await;
    let lease = match lease {
        Ok(lease) => lease,
        Err(error) => {
            if let Some(rt) = runtime {
                let (manager, root) = rt.handles.manager_and_root();
                if let Ok(actor) = manager.actor(root) {
                    actor.cancel_existing();
                }
                let settled = bounded_session_op(
                    async {
                        manager.wait_settled().await;
                        Ok(())
                    },
                    AGENT_SHUTDOWN_TIMEOUT,
                )
                .await;
                if let Err(error) = settled {
                    warn!(%id, %error, "agents of a session that could not be deleted did not settle");
                }
                rt.close().await;
            }
            return Err(error.to_string());
        }
    };
    if let Some(rt) = runtime {
        rt.close().await;
    }
    let guard = lease.publication_guard();
    let reply = smol::unblock(move || {
        delete_stored_session(&storage, id, &guard, offload.as_deref()).map(|()| json!(true))
    })
    .await;
    smol::unblock(move || drop(lease)).await;
    reply
}

/// Deletes session {id}, which a rewind emptied, once its tab is done with it.
pub(super) async fn discard_session(
    storage: StateDir,
    id: MakimaId,
    session_lock: Option<SessionLockState>,
    offload: Option<Arc<OffloadStore>>,
) -> Result<(), String> {
    smol::unblock(move || {
        let LockSettlement::Held(lease) = settle_lock_state(session_lock, AGENT_SHUTDOWN_TIMEOUT)
        else {
            return Err(LOCK_UNAVAILABLE_REPLACEMENT_ERR.into());
        };
        let guard = lease.publication_guard();
        let _lease = renew_during_deletion(lease);
        delete_stored_session(&storage, id, &guard, offload.as_deref())
    })
    .await
}

/// Keeps {lease} fresh on a background thread while a deletion runs; the
/// first beat lands now, as the lease may be close to stale already.
fn renew_during_deletion(mut lease: ClaimedSessionLock) -> LockHeartbeat {
    if let Err(error) = lease.heartbeat() {
        warn!(%error, "pending deletion heartbeat failed");
    }
    LockHeartbeat::spawn(lease, || {})
}

/// Forgets session {id} and deletes it from the store, as long as {guard}'s
/// lease still owns the session. One that is open here has an {offload} store,
/// which closes, and need not be saved yet. Blocks on the store.
pub(super) fn delete_stored_session(
    storage: &StateDir,
    id: MakimaId,
    guard: &SessionPublicationGuard,
    offload: Option<&OffloadStore>,
) -> Result<(), String> {
    if let Some(offload) = offload {
        offload.close_and_drain();
    }
    if !guard.owned().map_err(|error| error.to_string())? {
        return Err(LOCK_LOST_REPLACEMENT_ERR.to_owned());
    }
    match makima_agent::session::writer::delete(storage, id) {
        Err(SessionError::Storage(StorageError::NotFound(_))) if offload.is_some() => Ok(()),
        deleted => deleted.map_err(|error| error.to_string()),
    }
}
