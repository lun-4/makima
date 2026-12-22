//! What fixtures of this crate and of frontends do to the host's sessions.

use std::path::Path;
use std::sync::Arc;

use makima_agent::AgentConfig;
use makima_agent::headless::default_model_preparer;
use makima_agent::permissions::PermissionManager;
use makima_agent::session::recovery::OpenSessionError;
use makima_agent::session::writer::{SessionWriter, StoredSession};
use makima_agent::session::{PrepareOptions, SessionPersistence, SessionSource};
use makima_agent::test_util::{GateCall, GateStore};
use makima_agent::tools::FileWriteLocks;
use makima_commands::CommandRegistry;
use makima_config::{PermissionsConfig, ProjectConfig, SessionDefaults, ToolOutputLines};
use makima_domain::id::MakimaId;
use makima_domain::{LockExt, ModelPolicy, Timeouts};
use makima_protocol::frontend::WorkerNotice;
use makima_protocol::session::{OpenedSession, StorageState};
use makima_providers::{PreparedProvider, ProviderRegistry};
use makima_storage::StateDir;
use makima_storage::session_lock::{ClaimedSessionLock, LockBeat};
use makima_storage::sessions::SessionRecord;
use makima_storage::store::{Store, StoreError};

use super::lock::{
    SessionLockState, claim_lock, mark_runtime_lock_lost, release_lock_state,
    start_runtime_heartbeat_with, stop_runtime_after_recovery_failure,
};
use super::open::Shown;
use super::pending::PendingProvider;
use super::runtime::{
    PreparedSessionRuntime, ProviderSource, SessionRuntime, replace_same_session,
    runtime_config_mutations,
};
use super::{HostCtx, Refusal, SessionHost, SystemPromptOverride, follow_store};
use crate::EventHandle;
use crate::orchestration::{AgentOrchestration, ConfigMutationReserver, ModelCatalog};
use crate::plan_approval::{LinkedSession, LinkedSessions};
use crate::provider_usage::ProviderSlot;

const NOT_OPEN: &str = "the host has the session open";

impl HostCtx {
    /// Opens sessions for {dir}, where it also keeps its state. New ones start
    /// on {startup}.
    pub fn for_test(
        events: EventHandle,
        dir: &Path,
        startup: PreparedProvider,
        providers: Arc<ProviderRegistry>,
        catalog: ModelCatalog,
    ) -> Self {
        let orchestration = Arc::new(AgentOrchestration::new(catalog.models()));
        catalog.attach(&orchestration);
        let project_config = ProjectConfig::for_project(dir);
        Self {
            events,
            orchestration,
            linked: LinkedSessions::default(),
            explicit_model: false,
            workspace_cwd: dir.to_string_lossy().into_owned(),
            file_write_locks: Arc::new(FileWriteLocks::new()),
            prepare_provider: default_model_preparer(Arc::clone(&providers)),
            providers,
            storage: StateDir::from_path(dir.to_path_buf()),
            config: AgentConfig::default(),
            tool_output_lines: ToolOutputLines::default(),
            permissions: Arc::new(PermissionManager::new(
                PermissionsConfig::default(),
                dir.to_path_buf(),
                project_config.clone(),
                Arc::default(),
            )),
            timeouts: Timeouts::default(),
            mcp_handle: None,
            mcp_config_error: None,
            model_slot: ProviderSlot::new(startup.model, startup.provider).0,
            catalog,
            model_policy: Arc::default(),
            session_defaults: SessionDefaults::default(),
            project_config,
            system_prompt: SystemPromptOverride::default(),
            commands: CommandRegistry::new(),
        }
    }

    /// Prepares {seed}, saved or not. A new one starts on the model that is
    /// supplied.
    pub(super) fn prepare_seed(
        &self,
        mut seed: StoredSession,
        provider: ProviderSource,
        change: impl FnOnce(&mut PrepareOptions),
    ) -> Result<PreparedSessionRuntime, OpenSessionError> {
        let source = if seed.checkpoint_required() {
            SessionSource::Existing(seed.id)
        } else {
            if let Some(provider) = &provider.supplied {
                seed.model = provider.model.id.clone();
            }
            SessionSource::ExistingOrNew(seed)
        };
        let mut options = self.expecting_cwd();
        change(&mut options);
        self.prepare_runtime(source, provider, options)
    }
}

impl SessionHost {
    /// A host of sessions that a fixture opens with {ctx}. It watches nothing
    /// by itself.
    pub fn for_test(ctx: HostCtx) -> Self {
        Self::with_ctx(Some(ctx))
    }

    pub fn ctx_for_test(&self) -> &HostCtx {
        self.0.ctx.as_ref().expect("the host opens sessions")
    }

    /// Hands {test} the live session {id}.
    pub fn with_runtime<T>(
        &self,
        id: MakimaId,
        test: impl FnOnce(&mut SessionRuntime) -> T,
    ) -> Option<T> {
        self.0.runtimes.lock_unpoisoned().get_mut(&id).map(test)
    }

    /// Opens {seed} as a fixture made it, saved or not, with {provider} at hand.
    /// Blocks on the store.
    pub fn open_seed_for_test(
        &self,
        seed: StoredSession,
        provider: Option<PreparedProvider>,
    ) -> Result<OpenedSession, Refusal> {
        self.open_seed_with(seed, provider.into(), |_| {})
    }

    /// Like [`Self::open_seed_for_test`], opened as {change} says.
    pub fn open_changed_for_test(
        &self,
        seed: StoredSession,
        change: impl FnOnce(&mut PrepareOptions),
    ) -> Result<OpenedSession, Refusal> {
        self.open_seed_with(seed, ProviderSource::default(), change)
    }

    /// Like [`Self::open_seed_for_test`], on {waiter} until
    /// [`Self::await_provider_for_test`] prepares the real provider.
    pub fn open_waiting_for_test(
        &self,
        seed: StoredSession,
        provider: PreparedProvider,
        waiter: Arc<PendingProvider>,
    ) -> Result<OpenedSession, Refusal> {
        let provider = ProviderSource {
            supplied: Some(provider),
            pending: Some(waiter),
        };
        self.open_seed_with(seed, provider, |_| {})
    }

    pub fn await_provider_for_test(&self, session: MakimaId, waiter: Arc<PendingProvider>) {
        self.await_provider(session, waiter);
    }

    fn open_seed_with(
        &self,
        seed: StoredSession,
        provider: ProviderSource,
        change: impl FnOnce(&mut PrepareOptions),
    ) -> Result<OpenedSession, Refusal> {
        let ctx = self.ctx()?;
        let prepared = ctx
            .prepare_seed(seed, provider, change)
            .map_err(|error| error.to_string())?;
        Ok(self.publish(ctx, prepared, None)?)
    }

    /// Opens {seed} in place of the live session it was made from, and lets go
    /// of that.
    pub fn reopen_seed_for_test(&self, seed: StoredSession) -> Result<OpenedSession, Refusal> {
        let ctx = self.ctx()?;
        let mut runtimes = self.0.runtimes.lock_unpoisoned();
        let current = runtimes.get_mut(&seed.id).expect(NOT_OPEN);
        let prepared = ctx
            .prepare_same_session(seed, None, current)
            .map_err(|error| error.to_string())?;
        let old = replace_same_session(ctx, current, prepared)?;
        self.serve_runtime(current);
        let opened = Shown::of(current).describe(Vec::new());
        drop(runtimes);
        self.retire_replaced(old, false);
        Ok(opened)
    }

    /// Lets go of session {id} without saving, as if it had been closed.
    pub fn release_for_test(&self, id: MakimaId) {
        let runtime = self.0.runtimes.lock_unpoisoned().remove(&id);
        self.forget_served(id);
        if let Some(mut runtime) = runtime {
            release_lock_state(runtime.session_lock.take()).expect("the lease is released");
        }
    }

    /// Has another process take session {id}, or delete it.
    pub fn lose_lease_for_test(&self, id: MakimaId, deleted: bool) {
        self.with_runtime(id, |runtime| mark_runtime_lock_lost(runtime, deleted))
            .expect(NOT_OPEN);
    }

    /// {seed} as it is saved once its root exists. It is open nowhere then.
    pub fn rooted_for_test(&self, seed: StoredSession) -> StoredSession {
        let prepared = self
            .ctx_for_test()
            .prepare_seed(seed, ProviderSource::default(), |_| {})
            .expect("the session is prepared");
        prepared
            .prepared
            .stored()
            .expect("persistent session")
            .clone()
    }

    /// Saves the records that {session}, open nowhere, has on top of what is
    /// stored.
    pub fn append_for_test(&self, session: &StoredSession) {
        let storage = &self.ctx_for_test().storage;
        let saved = StoredSession::load(session.id, storage).expect("the session is stored");
        let from = saved.next_state_seq();
        let revisions = session.agent_revisions().iter();
        let mut records: Vec<_> = session
            .state()
            .iter()
            .map(|record| (record.seq, SessionRecord::State { d: record.clone() }))
            .chain(revisions.map(|(seq, record)| {
                let d = record.clone();
                (*seq, SessionRecord::Agent { seq: *seq, d })
            }))
            .filter(|(seq, _)| *seq >= from)
            .collect();
        records.sort_by_key(|(seq, _)| *seq);
        let records = records.into_iter().map(|(_, record)| record).collect();
        let lease = claim_lock(storage, &session.id).expect("the session is free");
        let writer = SessionWriter::open_session(storage, session).expect("the writer opens");
        smol::block_on(writer.append_owned(records, lease.publication_guard()))
            .expect("the records are saved");
        lease.release().expect("the lease is released");
    }

    /// Has the writer of {id} hold a record that is not confirmed before
    /// {stuck} ends, so that draining it waits out its whole bound.
    pub fn stick_writer_for_test(&self, id: MakimaId, stuck: flume::Receiver<()>) {
        const NEVER_CONFIRMED: &str = "never confirmed";
        let storage = &self.ctx_for_test().storage;
        let stored = StoredSession::load(id, storage).expect("the session is stored");
        let store = GateStore::new(storage.store().expect("the store opens"), move |call| {
            if let GateCall::Append(_) = call {
                let _ = stuck.recv();
            }
            Ok(())
        });
        let writer = SessionWriter::with_store(Arc::new(store), &stored);
        self.with_runtime(id, |runtime| {
            let lease = runtime.session_lock.as_ref();
            writer.bind_publication_guard(lease.and_then(SessionLockState::publication_guard));
            drop(writer.append(vec![SessionRecord::Title {
                title: NEVER_CONFIRMED.into(),
            }]));
            runtime.checkpoint = SessionPersistence::from_writer(Arc::new(writer.clone()));
            let journal = runtime.session.manager.journal();
            journal.replace_writer_for_test(writer);
        })
        .expect(NOT_OPEN);
    }

    /// Stops session {id} as if it could not go on.
    pub fn fail_session_for_test(&self, id: MakimaId, error: &str) {
        self.with_runtime(id, |runtime| {
            stop_runtime_after_recovery_failure(runtime, error);
        })
        .expect(NOT_OPEN);
    }

    /// Has {session} wait to be opened as the implementation of a plan.
    pub fn keep_linked_for_test(&self, session: StoredSession, provider: PreparedProvider) {
        let linked = LinkedSession { session, provider };
        self.ctx_for_test().linked.keep(linked);
    }

    /// Has {heartbeat} stand in for the next beat of {id}'s lease.
    pub fn beat_for_test(
        &self,
        id: MakimaId,
        heartbeat: impl FnOnce(ClaimedSessionLock) -> (ClaimedSessionLock, Result<LockBeat, StoreError>)
        + Send
        + 'static,
    ) {
        self.with_runtime(id, |runtime| {
            start_runtime_heartbeat_with(runtime, self, heartbeat);
        })
        .expect(NOT_OPEN);
    }

    pub fn config_mutations_for_test(&self, id: MakimaId) -> ConfigMutationReserver {
        let orchestration = &self.ctx_for_test().orchestration;
        self.with_runtime(id, |runtime| {
            runtime_config_mutations(runtime, orchestration)
        })
        .expect(NOT_OPEN)
    }

    /// Limits the agents of {id} to {policy}.
    pub fn set_model_policy_for_test(&self, id: MakimaId, policy: Arc<ModelPolicy>) {
        let orchestration = &self.ctx_for_test().orchestration;
        self.with_runtime(id, |runtime| {
            runtime.model_policy = Some(policy);
            runtime.registered = None;
            runtime.register(orchestration);
        })
        .expect(NOT_OPEN);
    }

    pub fn refresh_model_for_test(
        &self,
        id: MakimaId,
        expected: PreparedProvider,
        replacement: PreparedProvider,
    ) {
        self.refresh_root_model(id, expected, replacement, None);
    }

    /// Follows {store} as if it were the worker's.
    pub fn follow_store_for_test(&self, store: Arc<dyn Store>) {
        self.watch(follow_store(store, Arc::clone(&self.0.storage)));
    }

    pub fn storage_for_test(&self) -> Arc<StorageState> {
        self.0.storage.load_full()
    }

    pub fn try_notice_for_test(&self) -> Option<WorkerNotice> {
        self.0.notices.1.try_recv().ok()
    }
}
