mod give;
mod lease;
mod leaving;
mod opening;
mod provider;
mod state;

use std::ops::Deref;
use std::sync::Arc;

use makima_agent::McpHandle;
use makima_agent::mcp::test_support::gated_session;
use makima_agent::mcp::unknown_tools_warning;
use makima_agent::session::writer::StoredSession;
use makima_agent::test_util::{GateCall, GateStore};
use makima_agent::tools::ToolRegistry;
use makima_domain::id::MakimaId;
use makima_providers::provider::{BoxFuture, Provider};
use makima_providers::{
    AgentError, Invocation, Message, Model, ModelId, ModelSettings, PreparedProvider,
    ProviderEvent, ProviderRegistry, RequestDelivery, StreamResponse, test_util,
};
use makima_storage::StateDir;
use makima_storage::session_state::{StateChange, StoredAgentConfig, StoredStateRecord};
use makima_storage::store::{LeaseToken, SqliteStore, install};
use serde_json::Value;
use tempfile::TempDir;

use super::lock::release_lock_state;
use super::runtime::{PreparedSessionRuntime, ProviderSource, SessionRuntime, publish_claimed};
use super::{AGENT_SHUTDOWN_TIMEOUT, HostCtx, SessionHost, report_unknown_blocked_tools};
use crate::PluginHost;
use crate::bundle::BUNDLE;
use crate::orchestration::ModelCatalog;
use crate::test_support::{InMemoryFs, block_on_bounded, spawn_host};

const PROVIDER: &str = "session-host";
const STARTUP_MODEL: &str = "startup";
const OTHER_PROVIDER: &str = "openai";
/// A pid no live process on this machine has.
const FAKE_PID: u32 = u32::MAX - 1;
const NOT_OPEN: &str = "the host has the session open";

/// Never answers. {keys} tells it apart from another one.
struct StubProvider {
    keys: usize,
}

impl Provider for StubProvider {
    fn stream_message<'a>(
        &'a self,
        _model: &'a Model,
        _messages: &'a [Message],
        _system: &'a str,
        _tools: &'a Value,
        _event_tx: &'a flume::Sender<ProviderEvent>,
        _opts: ModelSettings,
        _session_id: Option<&'a makima_domain::id::SessionRef>,
        _invocation: &'a Invocation,
        _delivery: RequestDelivery,
    ) -> BoxFuture<'a, Result<StreamResponse, AgentError>> {
        Box::pin(std::future::pending())
    }

    fn key_count(&self) -> usize {
        self.keys
    }
}

fn prepared(model: ModelId, keys: usize) -> PreparedProvider {
    PreparedProvider {
        model: Model::from_id(model),
        provider: Arc::new(StubProvider { keys }),
    }
}

/// A host that opens real sessions on a store of its own.
pub(crate) struct Fixture {
    pub(crate) host: SessionHost,
    pub(crate) plugins: PluginHost,
    dir: TempDir,
}

impl Deref for Fixture {
    type Target = HostCtx;

    fn deref(&self) -> &HostCtx {
        self.host.ctx_for_test()
    }
}

impl Fixture {
    pub(crate) fn new() -> Self {
        Self::with(|_| {})
    }

    pub(crate) fn with(change: impl FnOnce(&mut HostCtx)) -> Self {
        let providers = Arc::new(test_util::offline_ids(&[PROVIDER, OTHER_PROVIDER]));
        let catalog = ModelCatalog::new(Arc::clone(&providers), Arc::default());
        let startup = prepared(ModelId::new(PROVIDER, STARTUP_MODEL), 1);
        Self::on(startup, providers, catalog, change)
    }

    fn on(
        startup: PreparedProvider,
        providers: Arc<ProviderRegistry>,
        catalog: ModelCatalog,
        change: impl FnOnce(&mut HostCtx),
    ) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let plugins = spawn_host(
            BUNDLE,
            Arc::new(ToolRegistry::new()),
            Arc::new(InMemoryFs::new()),
            None,
            None,
        );
        let mut ctx = HostCtx::for_test(
            plugins.event_handle(),
            dir.path(),
            startup,
            providers,
            catalog,
        );
        change(&mut ctx);
        Self {
            host: SessionHost::for_test(ctx),
            plugins,
            dir,
        }
    }

    pub(crate) fn blank(&self) -> StoredSession {
        StoredSession::new(self.model_slot.load().model.id.clone(), &self.workspace_cwd)
    }

    /// A blank session that the store has.
    fn saved_blank(&self) -> StoredSession {
        let mut session = self.blank();
        session.save(&self.storage).unwrap();
        session
    }

    pub(crate) fn load(&self, id: MakimaId) -> StoredSession {
        StoredSession::load(id, &self.storage).unwrap()
    }

    fn prepare(&self, seed: StoredSession) -> PreparedSessionRuntime {
        self.prepare_seed(seed, ProviderSource::default(), |_| {})
            .unwrap()
    }

    /// A session that runs, but that the host does not know of.
    fn runtime(&self, seed: StoredSession) -> SessionRuntime {
        let runtime = publish_claimed(self, self.prepare(seed)).unwrap();
        runtime.session.activate();
        runtime
    }

    /// Has the host open {seed}.
    pub(crate) fn open(&self, seed: StoredSession) -> MakimaId {
        let opened = self.host.open_seed_for_test(seed, None).unwrap();
        self.host.activate(&opened.session_id.to_string());
        opened.session_id
    }

    pub(crate) fn live<T>(&self, id: MakimaId, look: impl FnOnce(&mut SessionRuntime) -> T) -> T {
        self.host.with_runtime(id, look).expect(NOT_OPEN)
    }

    fn rooted(&self, seed: StoredSession) -> StoredSession {
        self.host.rooted_for_test(seed)
    }

    fn append(&self, session: &StoredSession) {
        self.host.append_for_test(session);
    }

    fn payloads(&self, id: MakimaId) -> Vec<String> {
        let store = self.storage.store().unwrap();
        let records = store.load_all(&id.to_string()).unwrap();
        records.into_iter().map(|record| record.payload).collect()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = smol::block_on(self.host.shutdown(async {}));
    }
}

/// What {session} has saved of its root's configuration.
fn root_config(session: &StoredSession) -> StoredAgentConfig {
    let root = session.root_agent_id().unwrap();
    let view = session.latest_state().unwrap();
    view.scopes[&Some(root)].config.clone().unwrap()
}

/// Has the root of {session} go on with {config}.
fn push_root_config(session: &mut StoredSession, config: StoredAgentConfig) {
    session.push_state(StoredStateRecord {
        seq: session.next_state_seq(),
        agent: session.root_agent_id(),
        generation: 1,
        change: StateChange::Config(config),
    });
}

/// The session as {runtime} has it now. A seed from before it opened would
/// number its records again.
fn current_seed(runtime: &SessionRuntime) -> StoredSession {
    runtime.projection().to_session()
}

fn release(mut runtime: SessionRuntime) {
    let report = smol::block_on(runtime.session.manager.shutdown(AGENT_SHUTDOWN_TIMEOUT));
    assert!(report.timed_out.is_empty());
    release_lock_state(runtime.session_lock.take()).unwrap();
}

/// Moves the lease this process holds on {id} to a live foreign owner in one
/// step: a release first would let this process's heartbeat reclaim it.
fn hand_lease_to_another_process(storage: &StateDir, id: MakimaId) {
    SqliteStore::open(storage.path())
        .unwrap()
        .take_over_lease(&id.to_string(), FAKE_PID)
        .unwrap();
}

fn claim_as_another_process(storage: &StateDir, id: MakimaId) -> LeaseToken {
    storage
        .store()
        .unwrap()
        .claim(&id.to_string(), FAKE_PID, None)
        .unwrap()
        .expect("foreign claim succeeds")
}

/// Holds the first lease claim made after it is installed, so a session that
/// opens stays in flight. Hands back its id once the claim is entered, and a
/// sender that lets the claim go on.
pub(crate) fn hold_next_claim(
    storage: &StateDir,
) -> (flume::Receiver<MakimaId>, flume::Sender<()>) {
    let (entered_tx, entered) = flume::bounded(1);
    let (release, released) = flume::bounded::<()>(1);
    let mut held = false;
    let store = GateStore::new(storage.store().unwrap(), move |call| {
        if let GateCall::Claim(id) = call
            && !held
        {
            held = true;
            entered_tx.send(id.parse().unwrap()).unwrap();
            released.recv().unwrap();
        }
        Ok(())
    });
    install(storage, Arc::new(store));
    (entered, release)
}

/// Shuts the host down as its worker does.
fn shut_down(host: &SessionHost) -> makima_protocol::session::ShutdownResult {
    block_on_bounded(host.shutdown(async {}))
}

#[test]
fn a_blocked_tool_that_its_server_lacks_is_told_once_the_server_is_there() {
    const KNOWN: &str = "stub.get";
    const UNKNOWN: &str = "stub.missing";
    let (mcp, publish, _commands) = gated_session(&[(KNOWN, "")]);
    let (notices, told) = flume::unbounded();
    let blocked = [KNOWN, UNKNOWN].map(str::to_owned).to_vec();
    let _watch = smol::spawn(report_unknown_blocked_tools(
        McpHandle::clone(&mcp),
        blocked,
        Arc::new(ToolRegistry::new()),
        notices,
    ));
    assert!(told.is_empty(), "the server still connects");
    publish();
    let notice = block_on_bounded(told.recv_async()).unwrap();
    assert_eq!(notice.text, unknown_tools_warning(&[UNKNOWN]));
}
