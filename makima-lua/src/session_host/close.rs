use std::iter;
use std::sync::Arc;
use std::time::Instant;

use futures::future::BoxFuture;
use futures_lite::future::or;
use makima_agent::actor::ToolLifecycleTrigger;
use makima_agent::end_conversation_detached;
use makima_agent::session::coordinator::{SessionCoordinatorError, SessionCoordinatorHandle};
use makima_agent::session::{SessionHandle, SessionPersistence, writer};
use makima_domain::LockExt;
use makima_domain::id::MakimaId;
use makima_protocol::session::CloseReason;
use makima_providers::ConversationEnd;
use makima_providers::provider::Provider;
use makima_storage::StateDir;
use makima_storage::session_lock::{ClaimedSessionLock, LockHeartbeat, SessionPublicationGuard};
use tracing::warn;

use super::lock::{
    LOCK_LOST_MSG, LOCK_LOST_REPLACEMENT_ERR, LOCK_UNAVAILABLE_REPLACEMENT_ERR, LockSettlement,
    claim_lock, release_when_saved, settle_lock_state,
};
use super::runtime::SessionRuntime;
use super::shutdown::has_unsaved;
use super::{
    AGENT_SHUTDOWN_TIMEOUT, NOT_LIVE_ERR, SESSION_OP_TIMEOUT, SessionHost, session_has_content,
};

const CLOSE_STOPPED: &str = "the session was not closed in time";

pub(super) async fn bounded<T>(
    op: impl Future<Output = Result<T, String>>,
    timeout: std::time::Duration,
) -> Result<T, String> {
    const TIMED_OUT: &str = "session operation timed out";
    or(op, async move {
        smol::Timer::after(timeout).await;
        Err(TIMED_OUT.to_owned())
    })
    .await
}

/// Closes {coordinator}, waiting at most `SESSION_OP_TIMEOUT` for its loop to
/// finish. One already closed or retired has nothing left to wait for.
async fn close_coordinator(coordinator: &SessionCoordinatorHandle) {
    let closed = bounded(
        async {
            match coordinator.close().await {
                Ok(()) | Err(SessionCoordinatorError::StaleSession(_)) => Ok(()),
                Err(error) => Err(error.to_string()),
            }
        },
        SESSION_OP_TIMEOUT,
    )
    .await;
    if let Err(error) = closed {
        warn!(%error, "session coordinator close failed");
    }
}

pub(super) async fn suspend(session: Arc<SessionHandle>) {
    let report = session.manager.suspend(AGENT_SHUTDOWN_TIMEOUT).await;
    if !report.timed_out.is_empty() {
        warn!(
            joined = report.joined.len(),
            timed_out = ?report.timed_out,
            "agents did not suspend in time"
        );
    }
}

/// Lets the tools of {sessions} write what they still hold. Blocks on them.
pub(super) fn drain_tool_lifecycles<'a>(sessions: impl IntoIterator<Item = &'a SessionHandle>) {
    // Cut every root before waiting on the first Lua writer.
    let mut drains = Vec::new();
    for session in sessions {
        session.manager.end_cancelled_calls();
        let root = session.root();
        for entry in session.manager.close_tool_lifecycles(root.id(), None) {
            drains.push((root.clone(), entry));
        }
    }
    let deadline = Instant::now() + AGENT_SHUTDOWN_TIMEOUT;
    for (root, entry) in drains {
        let result = smol::block_on(or(
            entry.tool.reconcile(root, ToolLifecycleTrigger::Closing),
            async {
                smol::Timer::at(deadline).await;
                Err("tool lifecycle drain timed out".into())
            },
        ));
        if let Err(error) = result {
            warn!(tool = entry.name(), %error, "conditional tool drain failed");
        }
    }
}

impl SessionRuntime {
    /// Ends what plugins and background work do in the session, while its
    /// agents still run.
    async fn detach(&mut self) {
        self.cancel_background_work();
        let session = Arc::clone(&self.session);
        smol::unblock(move || drain_tool_lifecycles(iter::once(&*session))).await;
        self.session.manager.retire_plugin_session();
    }

    async fn drain_writer(&mut self) {
        let drained = bounded(
            async {
                let drained = self.checkpoint.drain().await;
                drained.map_err(|error| error.to_string())
            },
            AGENT_SHUTDOWN_TIMEOUT,
        )
        .await;
        if let Err(error) = drained {
            warn!(id = %self.id(), %error, "session writer drain failed");
        }
    }

    async fn release_lease(&mut self) {
        let lease = self.session_lock.take();
        if let Err(error) = release_when_saved(&self.checkpoint, lease).await {
            warn!(id = %self.id(), %error, "session lock release failed");
        }
    }

    /// Stops a session whose work carries on in another one (a planning
    /// switch): agents suspended and writer drained before the lease goes.
    pub(super) async fn park(mut self) {
        self.detach().await;
        suspend(Arc::clone(&self.session)).await;
        self.drain_writer().await;
        close_coordinator(&self.coordinator).await;
        self.release_lease().await;
    }

    /// Stops a session that another one took the place of. The lease stays
    /// until the agents are gone and the writer is drained.
    async fn retire(mut self, reset: bool) {
        self.detach().await;
        let conversation = self.sent_conversation();
        if reset {
            self.session.manager.journal().invalidate_state_access();
        }
        suspend(Arc::clone(&self.session)).await;
        if !self.has_ended() && self.session_lock.is_some() {
            self.drain_writer().await;
        }
        self.release_lease().await;
        if let Some((provider, conversation)) = conversation {
            end_conversation_detached(&provider, conversation, ConversationEnd::Closed);
        }
        close_coordinator(&self.coordinator).await;
    }

    /// The root's conversation, once its provider heard of it.
    fn sent_conversation(&self) -> Option<(Arc<dyn Provider>, Arc<str>)> {
        let projection = self.projection();
        let conversation = projection.root_history()?.conversation.clone()?;
        conversation.sent.as_ref()?;
        let config = self.session.root().effective_config().ok()??;
        Some((Arc::clone(&config.settings.provider), conversation.id))
    }

    /// Stops a session that nobody used and deletes it.
    async fn discard(mut self, storage: StateDir) -> Result<(), String> {
        self.detach().await;
        let id = self.id();
        self.coordinator.retire();
        suspend(Arc::clone(&self.session)).await;
        let lease = self.session_lock.take();
        smol::unblock(
            move || match settle_lock_state(lease, AGENT_SHUTDOWN_TIMEOUT) {
                LockSettlement::Held(lease) => {
                    let lease = renew_during_deletion(lease);
                    delete_stored_session(&storage, id, &lease.publication_guard(), true)
                }
                LockSettlement::Lost | LockSettlement::TimedOut | LockSettlement::None => {
                    Err(LOCK_UNAVAILABLE_REPLACEMENT_ERR.into())
                }
            },
        )
        .await
    }

    /// Whether deleting the session loses nothing: it was made here, and holds
    /// neither a message nor a prompt, such as an approved plan's.
    fn is_disposable(&self) -> bool {
        let shown = self.projection();
        !self.session.was_existing() && !session_has_content(&shown) && !shown.has_content()
    }

    async fn close(self) {
        let session = Arc::clone(&self.session);
        let shutdown = smol::spawn(suspend(session));
        close_coordinator(&self.coordinator).await;
        shutdown.await;
    }
}

/// Deletes session {id}, stopping {runtime} first when it is open here. The
/// session's lock is held, and kept fresh, until it is gone from the store.
async fn delete_session(
    mut runtime: Option<SessionRuntime>,
    storage: StateDir,
    id: MakimaId,
) -> Result<(), String> {
    if let Some(runtime) = &mut runtime {
        runtime.detach().await;
    }
    let session_lock = runtime.as_mut().and_then(|rt| rt.session_lock.take());
    let store = runtime.as_ref().and_then(|rt| rt.session.offload());
    let lock_dir = storage.clone();
    let lease = smol::unblock(move || {
        match settle_lock_state(session_lock, AGENT_SHUTDOWN_TIMEOUT) {
            LockSettlement::Held(lease) => Ok(lease),
            LockSettlement::None => claim_lock(&lock_dir, &id),
            LockSettlement::Lost | LockSettlement::TimedOut => Err(LOCK_LOST_MSG.to_owned()),
        }
        .map(renew_during_deletion)
    })
    .await;
    let lease = match lease {
        Ok(lease) => lease,
        Err(error) => {
            if let Some(runtime) = runtime {
                let manager = &runtime.session.manager;
                if let Ok(actor) = runtime.session.root().actor() {
                    actor.cancel_existing();
                }
                let settled = bounded(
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
                runtime.close().await;
            }
            return Err(error);
        }
    };
    let was_open = runtime.is_some();
    if let Some(runtime) = runtime {
        runtime.close().await;
    }
    smol::unblock(move || {
        if let Some(store) = &store {
            store.close_and_drain();
        }
        delete_stored_session(&storage, id, &lease.publication_guard(), was_open)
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
/// lease still owns the session. One that {was_open} here need not be saved
/// yet. Blocks on the store.
fn delete_stored_session(
    storage: &StateDir,
    id: MakimaId,
    guard: &SessionPublicationGuard,
    was_open: bool,
) -> Result<(), String> {
    if !guard.owned().map_err(|error| error.to_string())? {
        return Err(LOCK_LOST_REPLACEMENT_ERR.to_owned());
    }
    match writer::delete(storage, id) {
        Err(error) if was_open && error.is_not_found() => Ok(()),
        deleted => deleted.map_err(|error| error.to_string()),
    }
}

impl SessionHost {
    /// Runs {work}, which stops a runtime and releases its lease. It goes on
    /// when nobody waits for it, and shutdown waits for it instead of exiting
    /// with the lease held. A retired {writer} that still holds unsaved records
    /// keeps retrying them, and shutdown reports them. The runtime was live
    /// until {work} stopped it, so it is still registered for plugins.
    pub(super) fn retire_in_background(
        &self,
        writer: Option<SessionPersistence>,
        work: impl Future<Output = Result<(), String>> + Send + 'static,
    ) -> BoxFuture<'static, Result<(), String>> {
        let (reply, done) = flume::bounded(1);
        let orchestration = self
            .0
            .ctx
            .as_ref()
            .map(|ctx| Arc::clone(&ctx.orchestration));
        // It may hold a whole runtime, which is too big to nest by value.
        let work = Box::pin(work);
        let task = smol::spawn(async move {
            let done = work.await;
            if let Some(orchestration) = orchestration {
                orchestration.forget_stopped();
            }
            let _ = reply.send(done);
        });
        let mut tasks = self.0.tasks.lock_unpoisoned();
        tasks.retiring.retain(|(task, writer)| {
            !task.is_finished() || writer.as_ref().is_some_and(has_unsaved)
        });
        tasks.retiring.push((task, writer));
        Box::pin(async move {
            done.recv_async()
                .await
                .unwrap_or_else(|_| Err(CLOSE_STOPPED.into()))
        })
    }

    pub(super) fn take(&self, id: MakimaId) -> Option<SessionRuntime> {
        let runtime = self.0.runtimes.lock_unpoisoned().remove(&id)?;
        self.forget_served(id);
        Some(runtime)
    }

    /// Closes {id} once {settled} tells that everything its client sent was
    /// done. The session is gone for clients at once.
    pub(crate) fn close(
        &self,
        id: MakimaId,
        reason: CloseReason,
        settled: impl Future<Output = ()> + Send + 'static,
    ) -> BoxFuture<'static, Result<(), String>> {
        let closing = self.take(id).map(|runtime| {
            let disposed_from = (reason == CloseReason::Unused && runtime.is_disposable())
                .then(|| Some(self.0.ctx.as_ref()?.storage.clone()))
                .flatten();
            // What a deleted session did not save is nobody's loss.
            let writer = disposed_from.is_none().then(|| runtime.checkpoint.clone());
            self.retire_in_background(writer, async move {
                settled.await;
                if let Some(storage) = disposed_from {
                    return runtime.discard(storage).await;
                }
                match reason {
                    CloseReason::Unused | CloseReason::Parked => runtime.park().await,
                    CloseReason::Replaced => runtime.retire(false).await,
                    CloseReason::Reset => runtime.retire(true).await,
                }
                Ok(())
            })
        });
        closing.unwrap_or_else(|| Box::pin(async { Err(NOT_LIVE_ERR.into()) }))
    }

    /// Deletes {id}, open or not.
    pub(crate) fn delete(&self, id: MakimaId) -> BoxFuture<'static, Result<(), String>> {
        let storage = self.ctx().map(|ctx| ctx.storage.clone());
        let deleting = storage.map(|storage| {
            let runtime = self.take(id);
            if let Some(store) = runtime.as_ref().and_then(|rt| rt.session.offload()) {
                store.request_close();
            }
            self.retire_in_background(None, delete_session(runtime, storage, id))
        });
        deleting.unwrap_or_else(|refusal| Box::pin(async { Err(refusal.message) }))
    }
}
