use std::path::{Path, PathBuf};

use color_eyre::eyre::eyre;
use makima_lua::UiReply;
use makima_storage::id::MakimaId;
use makima_storage::session_lock::{ClaimedSessionLock, LockHeartbeat, SessionPublicationGuard};
use serde_json::json;
use tracing::warn;

use super::{
    AGENT_SHUTDOWN_TIMEOUT, LOCK_LOST_MSG, LOCK_LOST_REPLACEMENT_ERR,
    LOCK_UNAVAILABLE_REPLACEMENT_ERR, LockSettlement, SessionRuntime, bounded_session_op,
    claim_lock, settle_lock_state,
};

/// Deletes session {id}, stopping {runtime} first when it is open here. The
/// session's lock is held, and kept fresh, until its files are gone.
pub(super) async fn delete_session(
    mut runtime: Option<SessionRuntime>,
    sessions_dir: PathBuf,
    id: MakimaId,
) -> UiReply {
    let session_lock = runtime.as_mut().and_then(|rt| rt.session_lock.take());
    let store = runtime.as_ref().and_then(|rt| rt.handles.offload.clone());
    let lock_dir = sessions_dir.clone();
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
        if let Some(store) = &store {
            store.close_and_drain();
        }
        delete_stored_session(&sessions_dir, id, &guard).map(|()| json!(true))
    })
    .await;
    smol::unblock(move || drop(lease)).await;
    reply
}

/// Stops {runtime}, opened for a new tab that was then rejected, and deletes
/// the session it created.
pub(super) async fn discard_session(
    runtime: SessionRuntime,
    sessions_dir: PathBuf,
) -> Result<(), String> {
    let id = runtime.id();
    let SessionRuntime {
        app,
        handles,
        coordinator,
        session_lock,
        ..
    } = runtime;
    coordinator.retire();
    drop(app);
    handles.shutdown().await;
    match settle_lock_state(session_lock, AGENT_SHUTDOWN_TIMEOUT) {
        LockSettlement::Held(lease) => {
            smol::unblock(move || {
                let lease = renew_during_deletion(lease);
                delete_stored_session(&sessions_dir, id, &lease.publication_guard())
            })
            .await
        }
        _ => Err(LOCK_UNAVAILABLE_REPLACEMENT_ERR.into()),
    }
}

/// Keeps {lease} fresh on a background thread while a deletion runs; the
/// first beat lands now, as the lease may be close to stale already.
fn renew_during_deletion(mut lease: ClaimedSessionLock) -> LockHeartbeat {
    if let Err(error) = lease.heartbeat() {
        warn!(%error, "pending deletion heartbeat failed");
    }
    LockHeartbeat::spawn(lease, || {})
}

/// Forgets session {id} and deletes its files, as long as {guard}'s lease
/// still owns the lock.
fn delete_stored_session(
    sessions_dir: &Path,
    id: MakimaId,
    guard: &SessionPublicationGuard,
) -> Result<(), String> {
    makima_agent::session::writer::forget(sessions_dir, id).map_err(|error| error.to_string())?;
    guard
        .publish(|| makima_agent::session::writer::delete(sessions_dir, id))
        .map_err(|error| error.to_string())?
        .ok_or_else(|| LOCK_LOST_REPLACEMENT_ERR.to_owned())?
        .map_err(|error| error.to_string())
}
