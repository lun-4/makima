use std::mem;
use std::time::{Duration, Instant};

use futures::future::BoxFuture;
use makima_agent::session::SessionPersistence;
use makima_domain::LockExt;
use makima_protocol::session::{CloseReason, SessionEnd, ShutdownResult};
use makima_storage::defaults::flush_all as flush_defaults;
use makima_storage::ordered_saves::OrderedSaves;
use makima_storage::session_lock::LockHeartbeat;
use smol::LocalExecutor;
use tracing::{info, warn};

use super::close::{bounded, drain_tool_lifecycles, suspend};
use super::lock::{LockSettlement, settle_lock_state};
use super::runtime::SessionRuntime;
use super::{AGENT_SHUTDOWN_TIMEOUT, HostTasks, RETIREMENT_TIMEOUT, SessionHost};
use crate::orchestration::Discovery;

/// The longest a shutdown takes: tools, leases, agents, writers and settings
/// get `AGENT_SHUTDOWN_TIMEOUT` each, next to what is still retiring.
pub const SHUTDOWN_LIMIT: Duration =
    RETIREMENT_TIMEOUT.saturating_add(AGENT_SHUTDOWN_TIMEOUT.saturating_mul(5));

/// For a task that does not let go of its thread.
const CANCEL_TIMEOUT: Duration = Duration::from_millis(500);

pub(super) fn has_unsaved(writer: &SessionPersistence) -> bool {
    writer.status().unsaved_records > 0
}

/// What shutdown tells the user, once the terminal is theirs again, about a
/// writer that still holds records it could not save.
pub(super) fn unsaved_notice(writer: &SessionPersistence) -> Option<String> {
    let status = writer.status();
    if status.unsaved_records == 0 {
        return None;
    }
    let reason = status
        .error
        .map(|error| format!(" ({})", error.message))
        .unwrap_or_default();
    let notice = format!(
        "{} records of session {} were not saved{reason}",
        status.unsaved_records,
        writer.session_id()
    );
    warn!(notice, "exiting with unsaved session records");
    Some(notice)
}

/// Waits for every writer at once, at most {timeout}, so one stalled writer
/// takes no time from the others. The wait and its limit run on this thread and
/// a writer saves on its own, so a blocked executor holds up neither.
pub(super) fn drain_writers(writers: &[SessionPersistence], timeout: Duration) {
    let executor = LocalExecutor::new();
    let drains: Vec<_> = writers
        .iter()
        .map(|writer| executor.spawn(writer.drain()))
        .collect();
    let drained = async {
        for drain in drains {
            let _ = drain.await;
        }
        Ok(())
    };
    let _ = smol::block_on(executor.run(bounded(drained, timeout)));
}

/// False when {tasks} did not finish within {timeout}, which cancels the rest.
/// What they hold is gone then too: the executor drops a cancelled task when it
/// gets to it, and the process may be over before.
pub(super) fn join_all(mut tasks: Vec<smol::Task<()>>, timeout: Duration) -> bool {
    let joined = smol::block_on(bounded(
        async {
            for task in &mut tasks {
                task.await;
            }
            Ok(())
        },
        timeout,
    ));
    if joined.is_err() {
        let cancelled = async {
            for task in tasks {
                task.cancel().await;
            }
            Ok(())
        };
        let _ = smol::block_on(bounded(cancelled, CANCEL_TIMEOUT));
    }
    joined.is_ok()
}

impl SessionHost {
    /// Whether a client had every session end.
    pub(crate) fn has_shut_down(&self) -> bool {
        self.0.tasks.lock_unpoisoned().shut_down
    }

    /// Saves and releases every session, once {settled} tells that everything
    /// their clients sent was done. The second time there is nothing left.
    pub(crate) fn shutdown(
        &self,
        settled: impl Future<Output = ()> + Send + 'static,
    ) -> BoxFuture<'static, ShutdownResult> {
        let host = self.clone();
        Box::pin(async move {
            settled.await;
            smol::unblock(move || host.shutdown_blocking()).await
        })
    }

    fn shutdown_blocking(&self) -> ShutdownResult {
        if let Some(custody) = self.custody() {
            custody.call_off();
        }
        let _shutting_down = self.0.shutting_down.lock_unpoisoned();
        let HostTasks {
            openings, retiring, ..
        } = {
            let mut tasks = self.0.tasks.lock_unpoisoned();
            if tasks.shut_down {
                return ShutdownResult::default();
            }
            tasks.shut_down = true;
            tasks.startup_prepares.clear();
            tasks.watches.clear();
            tasks.model_discovery = Discovery::idle();
            HostTasks {
                openings: mem::take(&mut tasks.openings),
                retiring: mem::take(&mut tasks.retiring),
                ..HostTasks::default()
            }
        };
        let started = Instant::now();
        let mut phase_start = started;
        let mut lap = || {
            let elapsed = phase_start.elapsed().as_millis() as u64;
            phase_start = Instant::now();
            elapsed
        };
        let (unused, mut sessions) = self.take_all();
        drain_tool_lifecycles(sessions.iter().map(|runtime| &*runtime.session));
        for runtime in &mut sessions {
            runtime.session.manager.retire_plugin_session();
            runtime.cancel_background_work();
        }
        let drain_tools_ms = lap();
        let heartbeat_deadline = Instant::now() + AGENT_SHUTDOWN_TIMEOUT;
        let mut deleted = Vec::new();
        let mut agents = Vec::with_capacity(sessions.len());
        let mut heartbeats = Vec::with_capacity(sessions.len());
        let mut writers = Vec::with_capacity(sessions.len());
        for runtime in &mut sessions {
            if runtime.ended.get() == Some(SessionEnd::Deleted) {
                deleted.push(runtime.id());
            }
            let timeout = heartbeat_deadline.saturating_duration_since(Instant::now());
            match settle_lock_state(runtime.session_lock.take(), timeout) {
                LockSettlement::Held(lease) => {
                    heartbeats.push(LockHeartbeat::spawn(lease, || {}));
                }
                LockSettlement::TimedOut => {
                    warn!(id = %runtime.id(), "session lock heartbeat timed out during shutdown");
                }
                LockSettlement::Lost | LockSettlement::None => {}
            }
            writers.push(runtime.checkpoint.clone());
            agents.push(smol::spawn(suspend(runtime.session.clone())));
        }
        let settle_leases_ms = lap();
        if !join_all(agents, AGENT_SHUTDOWN_TIMEOUT) {
            warn!("agents did not finish within {AGENT_SHUTDOWN_TIMEOUT:?}, forcing shutdown");
        }
        let retirement_deadline = Instant::now() + RETIREMENT_TIMEOUT;
        for runtime in unused {
            self.put_back(runtime);
        }
        let mut unsaved = self.settle_retiring(openings, retiring, retirement_deadline);
        // Dropping the runtimes is the teardown: the coordinator's loop ends
        // when its channel closes and unregisters on the way out, and `Close`
        // persists nothing. Awaiting it would buy nothing and could hang exit
        // behind a turn that never finishes.
        drop(sessions);
        let join_agents_ms = lap();
        if let Some(mcp) = self.0.ctx.as_ref().and_then(|ctx| ctx.mcp_handle.as_ref()) {
            smol::block_on(mcp.shutdown());
        }
        let mcp_shutdown_ms = lap();
        drain_writers(&writers, AGENT_SHUTDOWN_TIMEOUT);
        unsaved.extend(writers.iter().filter_map(unsaved_notice));
        if !OrderedSaves::flush_all(AGENT_SHUTDOWN_TIMEOUT) {
            warn!("settings saves did not finish before shutdown");
        }
        unsaved.extend(flush_defaults());
        let storage_drain_ms = lap();
        drop(heartbeats);
        let release_locks_ms = lap();
        info!(
            drain_tools_ms,
            settle_leases_ms,
            join_agents_ms,
            mcp_shutdown_ms,
            storage_drain_ms,
            release_locks_ms,
            total_ms = started.elapsed().as_millis() as u64,
            "session shutdown phases"
        );
        ShutdownResult {
            unsaved,
            deleted,
            kept: false,
        }
    }

    /// Every session, those that no client ran apart.
    fn take_all(&self) -> (Vec<SessionRuntime>, Vec<SessionRuntime>) {
        let runtimes = mem::take(&mut *self.0.runtimes.lock_unpoisoned());
        runtimes
            .into_values()
            .inspect(|runtime| self.forget_served(runtime.id()))
            .partition(|runtime| runtime.session.runner_start_is_pending())
    }

    fn put_back(&self, runtime: SessionRuntime) {
        self.0
            .runtimes
            .lock_unpoisoned()
            .insert(runtime.id(), runtime);
    }

    /// Waits for the sessions still opening and closes them with the others
    /// that no client ran, then waits for what is still retiring. The rest is
    /// cancelled, which releases the leases it holds. Tells which records
    /// could not be saved.
    pub(super) fn settle_retiring(
        &self,
        openings: Vec<smol::Task<()>>,
        mut retiring: Vec<(smol::Task<()>, Option<SessionPersistence>)>,
        deadline: Instant,
    ) -> Vec<String> {
        let left = || deadline.saturating_duration_since(Instant::now());
        if !join_all(openings, left()) {
            warn!("opening sessions did not finish before shutdown");
        }
        let unused: Vec<_> = self.0.runtimes.lock_unpoisoned().keys().copied().collect();
        for id in unused {
            drop(self.close(id, CloseReason::Unused, async {}));
        }
        retiring.append(&mut self.0.tasks.lock_unpoisoned().retiring);
        let (tasks, writers): (Vec<_>, Vec<_>) = retiring.into_iter().unzip();
        if !join_all(tasks, left()) {
            warn!("retiring sessions did not stop before shutdown");
        }
        writers
            .iter()
            .flatten()
            .filter_map(unsaved_notice)
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::{Duration, Instant, join_all};

    const SHORT_TIMEOUT: Duration = Duration::from_millis(50);

    #[test]
    fn join_all_stuck_task_returns_after_shared_timeout() {
        let start = Instant::now();
        let joined = join_all(
            vec![
                smol::spawn(async {}),
                smol::spawn(futures_lite::future::pending::<()>()),
            ],
            SHORT_TIMEOUT,
        );
        assert!(!joined);
        assert!(start.elapsed() >= SHORT_TIMEOUT);
    }
}
