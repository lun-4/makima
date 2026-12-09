use makima_domain::LockExt;
use std::io;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use makima_storage::session_lock::{self, ClaimedSessionLock, SessionPublicationGuard};
use tracing::warn;

use crate::components::ExitRequest;

use super::{AGENT_SHUTDOWN_TIMEOUT, InternalEvent, LOCK_LOST_MSG, SessionRuntime};

pub(super) enum SessionLockState {
    Held(ClaimedSessionLock),
    InFlight(flume::Receiver<HeartbeatCompletion>),
}

pub(super) struct HeartbeatCompletion {
    pub(super) result: io::Result<session_lock::LockBeat>,
    pub(super) lease: Option<ClaimedSessionLock>,
}

impl SessionLockState {
    pub(super) fn publication_guard(&self) -> Option<SessionPublicationGuard> {
        match self {
            Self::Held(lease) => Some(lease.publication_guard()),
            Self::InFlight(_) => None,
        }
    }
}

impl Drop for HeartbeatCompletion {
    fn drop(&mut self) {
        if let Some(lease) = self.lease.take() {
            let _ = lease.release();
        }
    }
}

pub(super) fn mark_runtime_lock_lost(runtime: &mut SessionRuntime) {
    runtime.handles.manager_and_root().0.retire_plugin_session();
    runtime.cancel_background_work();
    runtime.session_lock = None;
    runtime.lock_lost = true;
    runtime.end_plan_approval();
    runtime.app.flash(LOCK_LOST_MSG.into());
    runtime.app.exit_request = ExitRequest::Error;
    runtime.handles.cancel_root();
    warn!(id = %runtime.id(), "session lock lost to another process; stopping without saving");
}

pub(super) fn stop_runtime_after_recovery_failure(runtime: &mut SessionRuntime, error: &str) {
    runtime.cancel_background_work();
    runtime.lock_lost = true;
    runtime.end_plan_approval();
    runtime.app.flash(error.to_owned());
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
        Ok(session_lock::LockBeat::Lost) => mark_runtime_lock_lost(runtime),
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
    F: FnOnce(ClaimedSessionLock) -> (ClaimedSessionLock, io::Result<session_lock::LockBeat>)
        + Send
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
        let (lease, result) = smol::unblock(move || heartbeat(lease)).await;
        let completion = HeartbeatCompletion {
            result,
            lease: Some(lease),
        };
        if completion_tx.send(completion).is_ok() {
            let _ = internal_tx.send(InternalEvent::SessionHeartbeat(runtime_generation));
        }
    })
    .detach();
    runtime.session_lock = Some(SessionLockState::InFlight(completion_rx));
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

pub(super) struct RenewingDeletionLease {
    pub(super) lease: Option<Arc<Mutex<ClaimedSessionLock>>>,
    pub(super) wake: flume::Sender<()>,
    pub(super) done: flume::Receiver<()>,
}

impl RenewingDeletionLease {
    pub(super) fn new(lease: ClaimedSessionLock) -> Self {
        let lease = Arc::new(Mutex::new(lease));
        let worker_lease = Arc::clone(&lease);
        let (wake, wake_rx) = flume::bounded::<()>(1);
        let (done_tx, done) = flume::bounded(1);
        std::thread::spawn(move || {
            loop {
                match worker_lease.lock_unpoisoned().heartbeat() {
                    Ok(session_lock::LockBeat::Lost) => break,
                    Err(error) => warn!(%error, "pending deletion heartbeat failed"),
                    Ok(_) => {}
                }
                match wake_rx.recv_timeout(session_lock::HEARTBEAT_INTERVAL) {
                    Err(flume::RecvTimeoutError::Timeout) => {}
                    Ok(()) | Err(flume::RecvTimeoutError::Disconnected) => break,
                }
            }
            drop(worker_lease);
            let _ = done_tx.send(());
        });
        Self {
            lease: Some(lease),
            wake,
            done,
        }
    }

    pub(super) fn publication_guard(&self) -> session_lock::SessionPublicationGuard {
        self.lease
            .as_ref()
            .expect("held session lease")
            .lock_unpoisoned()
            .publication_guard()
    }
}

impl Drop for RenewingDeletionLease {
    fn drop(&mut self) {
        let _ = self.wake.send(());
        if self.lease.is_some() {
            let _ = self.done.recv_timeout(AGENT_SHUTDOWN_TIMEOUT);
        }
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

pub(super) fn release_lock_state(state: Option<SessionLockState>) -> io::Result<()> {
    match settle_lock_state(state, AGENT_SHUTDOWN_TIMEOUT) {
        LockSettlement::Held(lease) => lease.release(),
        LockSettlement::Lost | LockSettlement::None => Ok(()),
        LockSettlement::TimedOut => Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "session lock heartbeat did not finish before shutdown timeout",
        )),
    }
}
