//! Dispatch-level regression for same-process per-path write serialization.
//!
//! Loads the real `batch`, `edit`, `write`, `memory`, and `skill` plugins
//! onto an in-memory backend and routes every child through
//! `makima-agent::tool_dispatch::run` via the real `makima.agent.call_tool`, so
//! the keyed write lock surrounds the complete Lua read-modify-write
//! handler. The bypass-lock reproducer below proves the green test would
//! catch the old last-writer-wins interleaving: identical inputs, no lock,
//! deterministic lost update.

#![cfg(test)]

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use makima_agent::agent::tool_dispatch;
use makima_agent::mcp::test_support::stub_session_with_result;
use makima_agent::tools::offload::OffloadStore;
use makima_agent::tools::{CallOrigin, ToolContext, ToolRegistry, TurnToolBindings};
use makima_agent::{AgentMode, ToolDoneEvent};
use makima_config::PluginsConfig;
use serde_json::{Map, Value, json};

use crate::api::fs::{FsBackend, InMemoryFs, InMemoryOffloadBackend};
use crate::test_support::PluginHostTestExt;

const FILE: &str = "/tmp/writelock/file.txt";
const STATE_DIR: &str = crate::test_support::TEST_STATE_DIR;
const GUARDED_FILE: &str = "/tmp/writelock/guarded.txt";
const INJECTED_FAILURE: &str = "injected failure";
const LONG_LINE_CHANGED_FRAGMENT: &str = "longer than agent.max_line_bytes";
const GUARDED_LONG_LINE_BYTES: usize = 1500;

fn boot_with_backend(
    plugins: &[&str],
    backend: Arc<dyn FsBackend>,
    opts: HashMap<String, Map<String, Value>>,
) -> (Arc<ToolRegistry>, crate::PluginHost) {
    let registry = Arc::new(ToolRegistry::new());
    let mut host = crate::test_support::spawn_host(
        Arc::clone(&registry),
        backend,
        Some(PathBuf::from(crate::test_support::TEST_STATE_DIR)),
        None,
    );
    let config = PluginsConfig {
        enabled: true,
        names: plugins.iter().map(|s| s.to_string()).collect(),
        opts,
    };
    host.load_builtins(&config).unwrap();
    (registry, host)
}

fn boot(fs: Arc<InMemoryFs>, plugins: &[&str]) -> (Arc<ToolRegistry>, crate::PluginHost) {
    boot_with_backend(plugins, fs as _, HashMap::new())
}

fn shared_ctx(registry: &Arc<ToolRegistry>) -> ToolContext {
    let mut ctx = makima_agent::tools::test_support::stub_ctx(&AgentMode::Build);
    ctx.registry = Arc::clone(registry);
    ctx.turn_bindings = Arc::new(TurnToolBindings::capture(
        &ctx.registry,
        &ctx.local_tools,
        ctx.mcp.as_ref(),
    ));
    ctx
}

fn dispatch(ctx: &ToolContext, id: &str, name: &str, input: Value) -> ToolDoneEvent {
    smol::block_on(tool_dispatch::run(
        id.into(),
        name,
        &input,
        ctx,
        CallOrigin::Nested,
    ))
}

/// The fs API makes a rooted path absolute against the cwd, and on Windows a
/// rooted path without a drive is not absolute, so seeds must use the same
/// spelling the tools resolve to.
fn resolve(path: &str) -> PathBuf {
    std::env::current_dir().unwrap().join(path)
}

fn file_content(fs: &InMemoryFs, path: &str) -> String {
    let path = resolve(path);
    fs.files()
        .into_iter()
        .find(|(p, _)| *p == path)
        .map(|(_, bytes)| String::from_utf8(bytes).expect("utf8 content"))
        .expect("file exists on the backend")
}

fn edit_opts() -> HashMap<String, Map<String, Value>> {
    HashMap::from([(
        "edit".to_string(),
        Map::from_iter([
            ("edit_lines".to_string(), json!(true)),
            ("insert_lines".to_string(), json!(true)),
        ]),
    )])
}

#[test]
fn batch_edits_same_file_preserve_all_replacements() {
    let fs = Arc::new(InMemoryFs::new());
    fs.seed(&resolve(FILE), b"alpha\nbeta\ngamma\n".to_vec());
    let (registry, _host) = boot(Arc::clone(&fs), &["batch", "edit", "write"]);
    let ctx = shared_ctx(&registry);

    let done = dispatch(
        &ctx,
        "batch1",
        "batch",
        json!({
            "tool_calls": [
                {"tool": "edit", "parameters": {
                    "path": FILE, "old_string": "alpha", "new_string": "ALPHA"}},
                {"tool": "edit", "parameters": {
                    "path": FILE, "old_string": "gamma", "new_string": "GAMMA"}},
            ]
        }),
    );

    assert!(!done.is_error, "batch failed: {}", done.output.as_text());
    assert!(
        done.output
            .as_text()
            .contains("All 2 tools executed successfully."),
        "every child must report success: {}",
        done.output.as_text()
    );
    assert_eq!(file_content(&fs, FILE), "ALPHA\nbeta\nGAMMA\n");
}

/// Manual red light for the batch regression: same real plugins, but the
/// two edit invocations bypass the dispatch lock and hit a backend that
/// holds both reads until they share one snapshot. The last write wins,
/// exactly the race the lock prevents. If the green batch test ever stops
/// exercising serialization (lock removed, or handlers called directly),
/// this fixture still proves the mechanism that would catch it.
#[test]
fn edit_handlers_bypassing_lock_lose_updates() {
    let barrier = ReadBarrierFs::new();
    barrier
        .fs
        .seed(&resolve(FILE), b"alpha\nbeta\ngamma\n".to_vec());
    let (registry, _host) = boot_with_backend(&["edit"], Arc::clone(&barrier) as _, HashMap::new());
    let ctx = shared_ctx(&registry);

    let entry = registry.get("edit").expect("edit tool registered");
    let inv_a = entry
        .tool
        .parse(&json!({"path": FILE, "old_string": "alpha", "new_string": "ALPHA"}))
        .expect("parse");
    let inv_b = entry
        .tool
        .parse(&json!({"path": FILE, "old_string": "gamma", "new_string": "GAMMA"}))
        .expect("parse");

    let ctx_a = ctx.clone();
    let ctx_b = ctx.clone();
    let a = smol::spawn(async move { inv_a.execute(&ctx_a).await });
    let b = smol::spawn(async move { inv_b.execute(&ctx_b).await });
    let both = smol::block_on(barrier.both_read());
    assert_eq!(both, 2, "both edits must read before either writes");
    barrier.release_reads();
    let done = smol::block_on(async { (a.await, b.await) });

    assert!(done.0.output.as_ref().is_ok());
    assert!(done.1.output.as_ref().is_ok());

    let content = file_content(&barrier.fs, FILE);
    assert_ne!(
        content, "ALPHA\nbeta\nGAMMA\n",
        "the bypassed race must lose one update"
    );
    assert!(
        content == "ALPHA\nbeta\ngamma\n" || content == "alpha\nbeta\nGAMMA\n",
        "exactly one replacement survives the race: {content:?}"
    );
}

#[test]
fn mutable_tools_share_path_lock() {
    // edit + multiedit over disjoint regions of one file.
    let fs = Arc::new(InMemoryFs::new());
    fs.seed(&resolve(FILE), b"aaa\nbbb\nccc\nddd\n".to_vec());
    let (registry, _host) =
        boot_with_backend(&["edit", "write"], Arc::clone(&fs) as _, edit_opts());
    let ctx = shared_ctx(&registry);
    let d1 = dispatch(
        &ctx,
        "m1",
        "edit",
        json!({"path": FILE, "old_string": "aaa", "new_string": "AAA"}),
    );
    let d2 = dispatch(
        &ctx,
        "m2",
        "multiedit",
        json!({"path": FILE, "edits": [
            {"old_string": "ccc", "new_string": "CCC"},
            {"old_string": "ddd", "new_string": "DDD"},
        ]}),
    );
    assert!(!d1.is_error, "edit failed: {}", d1.output.as_text());
    assert!(!d2.is_error, "multiedit failed: {}", d2.output.as_text());
    assert_eq!(file_content(&fs, FILE), "AAA\nbbb\nCCC\nDDD\n");

    // edit + edit_lines: the line tool shares the same key.
    let fs = Arc::new(InMemoryFs::new());
    fs.seed(&resolve(FILE), b"one\ntwo\nthree\n".to_vec());
    let (registry, _host) =
        boot_with_backend(&["edit", "write"], Arc::clone(&fs) as _, edit_opts());
    let ctx = shared_ctx(&registry);
    let d1 = dispatch(
        &ctx,
        "e1",
        "edit",
        json!({"path": FILE, "old_string": "one", "new_string": "ONE"}),
    );
    let d2 = dispatch(
        &ctx,
        "e2",
        "edit_lines",
        json!({"path": FILE, "start": 3, "end": 3, "new_string": "THREE"}),
    );
    assert!(!d1.is_error, "edit failed: {}", d1.output.as_text());
    assert!(!d2.is_error, "edit_lines failed: {}", d2.output.as_text());
    assert_eq!(file_content(&fs, FILE), "ONE\ntwo\nTHREE\n");

    // edit + write overlap: a serialized outcome is entirely one handler's
    // result; a raced one would be a torn mix.
    let fs = Arc::new(InMemoryFs::new());
    fs.seed(&resolve(FILE), b"old\n".to_vec());
    let (registry, _host) =
        boot_with_backend(&["edit", "write"], Arc::clone(&fs) as _, edit_opts());
    let ctx = shared_ctx(&registry);
    let d1 = dispatch(
        &ctx,
        "w1",
        "edit",
        json!({"path": FILE, "old_string": "old", "new_string": "new"}),
    );
    let d2 = dispatch(
        &ctx,
        "w2",
        "write",
        json!({"path": FILE, "content": "written\n"}),
    );
    assert!(!d1.is_error, "edit failed: {}", d1.output.as_text());
    assert!(!d2.is_error, "write failed: {}", d2.output.as_text());
    let content = file_content(&fs, FILE);
    assert!(
        content == "new\n" || content == "written\n",
        "serialized outcome only, got: {content:?}"
    );

    // insert_lines joins the same namespace.
    let fs = Arc::new(InMemoryFs::new());
    fs.seed(&resolve(FILE), b"a\nc\n".to_vec());
    let (registry, _host) =
        boot_with_backend(&["edit", "write"], Arc::clone(&fs) as _, edit_opts());
    let ctx = shared_ctx(&registry);
    let d1 = dispatch(
        &ctx,
        "i1",
        "edit",
        json!({"path": FILE, "old_string": "c", "new_string": "C"}),
    );
    let d2 = dispatch(
        &ctx,
        "i2",
        "insert_lines",
        json!({"path": FILE, "line": 1, "new_string": "b"}),
    );
    assert!(!d1.is_error, "edit failed: {}", d1.output.as_text());
    assert!(!d2.is_error, "insert_lines failed: {}", d2.output.as_text());
    assert_eq!(file_content(&fs, FILE), "a\nb\nC\n");
}

/// The built-in write and edit handlers must pick the atomic whole-file
/// write, never a plain one.
#[test]
fn edit_and_write_handlers_use_atomic_write() {
    let watch = Watch::new();
    watch.fs.seed(&resolve(FILE), b"before\n".to_vec());
    let (registry, _host) = boot_with_watch(&watch, &["edit", "write"]);
    let ctx = shared_ctx(&registry);

    let edit = dispatch(
        &ctx,
        "e1",
        "edit",
        json!({"path": FILE, "old_string": "before", "new_string": "after"}),
    );
    assert!(!edit.is_error, "edit failed: {}", edit.output.as_text());

    let write = dispatch(
        &ctx,
        "w1",
        "write",
        json!({"path": FILE, "content": "next\n"}),
    );
    assert!(!write.is_error, "write failed: {}", write.output.as_text());

    assert!(
        watch.atomic.load(Ordering::SeqCst),
        "handlers must use atomic_write"
    );
    assert!(
        !watch.plain.load(Ordering::SeqCst),
        "handlers must not use plain write"
    );
}

#[test]
fn memory_handler_uses_atomic_write() {
    let watch = Watch::new();
    let (registry, _host) = boot_with_watch(&watch, &["memory"]);
    let ctx = shared_ctx(&registry);

    let done = dispatch(
        &ctx,
        "m1",
        "memory",
        json!({"command": "write", "path": "notes.md", "content": "body", "tags": ["t"]}),
    );
    assert!(!done.is_error, "memory failed: {}", done.output.as_text());
    assert!(
        watch.atomic.load(Ordering::SeqCst),
        "memory must use atomic_write"
    );
    assert!(
        !watch.plain.load(Ordering::SeqCst),
        "memory must not use plain write"
    );
}

#[test]
fn skill_handler_uses_atomic_write() {
    let watch = Watch::new();
    let (registry, _host) = boot_with_watch(&watch, &["skill"]);
    let ctx = shared_ctx(&registry);

    let done = dispatch(&ctx, "s1", "skill", json!({"name": "makima-plugin-dev"}));
    assert!(!done.is_error, "skill failed: {}", done.output.as_text());
    assert!(
        watch.atomic.load(Ordering::SeqCst),
        "skill must use atomic_write"
    );
    assert!(
        !watch.plain.load(Ordering::SeqCst),
        "skill must not use plain write"
    );
}

fn boot_with_watch(watch: &Watch, plugins: &[&str]) -> (Arc<ToolRegistry>, crate::PluginHost) {
    boot_with_backend(plugins, Arc::new(watch.clone()) as _, HashMap::new())
}

/// Records which whole-file write method a handler picked, delegating all
/// I/O to an in-memory backend.
#[derive(Clone)]
struct Watch {
    fs: Arc<InMemoryFs>,
    atomic: Arc<AtomicBool>,
    plain: Arc<AtomicBool>,
}

impl Watch {
    fn new() -> Self {
        Self {
            fs: Arc::new(InMemoryFs::new()),
            atomic: Arc::new(AtomicBool::new(false)),
            plain: Arc::new(AtomicBool::new(false)),
        }
    }
}

impl FsBackend for Watch {
    fn read(&self, path: PathBuf) -> crate::api::fs::BoxFuture<'_, std::io::Result<String>> {
        self.fs.read(path)
    }
    fn read_bytes(&self, path: PathBuf) -> crate::api::fs::BoxFuture<'_, std::io::Result<Vec<u8>>> {
        self.fs.read_bytes(path)
    }
    fn stat(
        &self,
        path: PathBuf,
    ) -> crate::api::fs::BoxFuture<'_, std::io::Result<crate::api::fs::FsMeta>> {
        self.fs.stat(path)
    }
    fn write(
        &self,
        path: PathBuf,
        content: Vec<u8>,
    ) -> crate::api::fs::BoxFuture<'_, std::io::Result<()>> {
        self.plain.store(true, Ordering::SeqCst);
        self.fs.write(path, content)
    }
    fn atomic_write(
        &self,
        path: PathBuf,
        content: Vec<u8>,
    ) -> crate::api::fs::BoxFuture<'_, std::io::Result<()>> {
        self.atomic.store(true, Ordering::SeqCst);
        self.fs.atomic_write(path, content)
    }
    fn rm(
        &self,
        path: PathBuf,
        recursive: bool,
        force: bool,
    ) -> crate::api::fs::BoxFuture<'_, std::io::Result<()>> {
        self.fs.rm(path, recursive, force)
    }
    fn mkdir(
        &self,
        path: PathBuf,
        parents: bool,
    ) -> crate::api::fs::BoxFuture<'_, std::io::Result<()>> {
        self.fs.mkdir(path, parents)
    }
    fn dir(
        &self,
        path: PathBuf,
        max_depth: u32,
    ) -> crate::api::fs::BoxFuture<'_, Result<Vec<(String, &'static str)>, crate::api::fs::FsError>>
    {
        self.fs.dir(path, max_depth)
    }
    fn glob(
        &self,
        patterns: Vec<String>,
        path: Option<String>,
        limit: Option<usize>,
        gitignore: bool,
        sort_mtime: bool,
    ) -> crate::api::fs::BoxFuture<'_, Result<Vec<String>, crate::api::fs::FsError>> {
        self.fs.glob(patterns, path, limit, gitignore, sort_mtime)
    }
    fn grep(
        &self,
        params: makima_agent::tools::grep::GrepParams,
    ) -> crate::api::fs::BoxFuture<
        '_,
        Result<(PathBuf, Vec<makima_agent::GrepFileEntry>), crate::api::fs::FsError>,
    > {
        self.fs.grep(params)
    }
}

/// Read barrier for the bypass-lock reproducer: the first two reads park
/// until both have arrived, then both are handed the exact snapshot the
/// second read captured, so the two handlers transform identical input no
/// matter which write lands first. Later reads (restores) bypass the gate.
struct ReadBarrierFs {
    fs: InMemoryFs,
    reads: Arc<AtomicUsize>,
    both_tx: Arc<flume::Sender<()>>,
    both_rx: Arc<flume::Receiver<()>>,
    release_tx: Arc<flume::Sender<()>>,
    release_rx: Arc<flume::Receiver<()>>,
    snapshot: std::sync::Mutex<Option<String>>,
}

impl ReadBarrierFs {
    fn new() -> Arc<Self> {
        let (both_tx, both_rx) = flume::unbounded();
        let (release_tx, release_rx) = flume::unbounded();
        Arc::new(Self {
            fs: InMemoryFs::new(),
            reads: Arc::new(AtomicUsize::new(0)),
            both_tx: Arc::new(both_tx),
            both_rx: Arc::new(both_rx),
            release_tx: Arc::new(release_tx),
            release_rx: Arc::new(release_rx),
            snapshot: std::sync::Mutex::new(None),
        })
    }

    async fn both_read(&self) -> usize {
        let _ = self.both_rx.recv_async().await;
        self.reads.load(Ordering::SeqCst)
    }

    fn release_reads(&self) {
        // One token per parked reader; both readers get the snapshot the
        // second read captured, so identical input regardless of order.
        self.release_tx.send(()).ok();
        self.release_tx.send(()).ok();
    }
}

impl FsBackend for ReadBarrierFs {
    fn read(&self, path: PathBuf) -> crate::api::fs::BoxFuture<'_, std::io::Result<String>> {
        let reads = Arc::clone(&self.reads);
        let both_tx = Arc::clone(&self.both_tx);
        let release_rx = Arc::clone(&self.release_rx);
        let snapshot = &self.snapshot;
        let fs = &self.fs;
        Box::pin(async move {
            let n = reads.fetch_add(1, Ordering::SeqCst) + 1;
            if n <= 2 {
                if n == 2 {
                    let content = fs.read(path).await?;
                    *snapshot.lock().expect("barrier snapshot poisoned") = Some(content);
                    both_tx.send(()).ok();
                }
                let _ = release_rx.recv_async().await;
                return Ok(snapshot
                    .lock()
                    .expect("barrier snapshot poisoned")
                    .clone()
                    .unwrap());
            }
            fs.read(path).await
        })
    }
    fn read_bytes(&self, path: PathBuf) -> crate::api::fs::BoxFuture<'_, std::io::Result<Vec<u8>>> {
        self.fs.read_bytes(path)
    }
    fn stat(
        &self,
        path: PathBuf,
    ) -> crate::api::fs::BoxFuture<'_, std::io::Result<crate::api::fs::FsMeta>> {
        self.fs.stat(path)
    }
    fn write(
        &self,
        path: PathBuf,
        content: Vec<u8>,
    ) -> crate::api::fs::BoxFuture<'_, std::io::Result<()>> {
        self.fs.write(path, content)
    }
    fn atomic_write(
        &self,
        path: PathBuf,
        content: Vec<u8>,
    ) -> crate::api::fs::BoxFuture<'_, std::io::Result<()>> {
        self.fs.atomic_write(path, content)
    }
    fn rm(
        &self,
        path: PathBuf,
        recursive: bool,
        force: bool,
    ) -> crate::api::fs::BoxFuture<'_, std::io::Result<()>> {
        self.fs.rm(path, recursive, force)
    }
    fn mkdir(
        &self,
        path: PathBuf,
        parents: bool,
    ) -> crate::api::fs::BoxFuture<'_, std::io::Result<()>> {
        self.fs.mkdir(path, parents)
    }
    fn dir(
        &self,
        path: PathBuf,
        max_depth: u32,
    ) -> crate::api::fs::BoxFuture<'_, Result<Vec<(String, &'static str)>, crate::api::fs::FsError>>
    {
        self.fs.dir(path, max_depth)
    }
    fn glob(
        &self,
        patterns: Vec<String>,
        path: Option<String>,
        limit: Option<usize>,
        gitignore: bool,
        sort_mtime: bool,
    ) -> crate::api::fs::BoxFuture<'_, Result<Vec<String>, crate::api::fs::FsError>> {
        self.fs.glob(patterns, path, limit, gitignore, sort_mtime)
    }
    fn grep(
        &self,
        params: makima_agent::tools::grep::GrepParams,
    ) -> crate::api::fs::BoxFuture<
        '_,
        Result<(PathBuf, Vec<makima_agent::GrepFileEntry>), crate::api::fs::FsError>,
    > {
        self.fs.grep(params)
    }
}

fn dispatch_async(
    ctx: &ToolContext,
    id: &'static str,
    name: &'static str,
    input: Value,
) -> impl std::future::Future<Output = ToolDoneEvent> {
    let ctx = ctx.clone();
    let input = input.clone();
    async move { tool_dispatch::run(id.into(), name, &input, &ctx, CallOrigin::Nested).await }
}

/// Records the order of backend operations and can park the first `read`
/// (proof that the first handler is mid-mutation) or the first `stat` of the
/// exact armed path (the memory delete's note existence check) behind a
/// release token. Everything else delegates to the in-memory backend. The
/// parked handler holds its write lock, so a second same-path dispatch must
/// stay blocked at the gate: the event log then proves the lock, not luck,
/// ordered the mutations.
struct ProbeFs {
    fs: InMemoryFs,
    events: Arc<Mutex<Vec<String>>>,
    read_armed: Arc<AtomicBool>,
    read_arrival_tx: flume::Sender<()>,
    read_arrival_rx: flume::Receiver<()>,
    read_release_tx: flume::Sender<()>,
    read_release_rx: flume::Receiver<()>,
    stat_gate: Mutex<Option<PathBuf>>,
    stat_arrival_tx: flume::Sender<()>,
    stat_arrival_rx: flume::Receiver<()>,
    stat_release_tx: flume::Sender<()>,
    stat_release_rx: flume::Receiver<()>,
}

impl ProbeFs {
    fn new() -> Arc<Self> {
        let (read_arrival_tx, read_arrival_rx) = flume::unbounded();
        let (read_release_tx, read_release_rx) = flume::unbounded();
        let (stat_arrival_tx, stat_arrival_rx) = flume::unbounded();
        let (stat_release_tx, stat_release_rx) = flume::unbounded();
        Arc::new(Self {
            fs: InMemoryFs::new(),
            events: Arc::new(Mutex::new(Vec::new())),
            read_armed: Arc::new(AtomicBool::new(false)),
            read_arrival_tx,
            read_arrival_rx,
            read_release_tx,
            read_release_rx,
            stat_gate: Mutex::new(None),
            stat_arrival_tx,
            stat_arrival_rx,
            stat_release_tx,
            stat_release_rx,
        })
    }

    fn arm_read_gate(&self) {
        self.read_armed.store(true, Ordering::SeqCst);
    }

    fn arm_stat_gate(&self, target: PathBuf) {
        *self.stat_gate.lock().expect("stat gate poisoned") = Some(target);
    }

    async fn wait_read(&self) {
        self.read_arrival_rx.recv_async().await.ok();
    }

    async fn wait_stat(&self) {
        self.stat_arrival_rx.recv_async().await.ok();
    }

    fn release_read_gate(&self) {
        self.read_release_tx.send(()).ok();
    }

    fn release_stat_gate(&self) {
        self.stat_release_tx.send(()).ok();
    }

    fn events(&self) -> Vec<String> {
        self.events.lock().expect("probe events poisoned").clone()
    }

    fn clear_events(&self) {
        self.events.lock().expect("probe events poisoned").clear();
    }
}

impl FsBackend for ProbeFs {
    fn read(&self, path: PathBuf) -> crate::api::fs::BoxFuture<'_, std::io::Result<String>> {
        let fs = &self.fs;
        let armed = Arc::clone(&self.read_armed);
        let arrival = self.read_arrival_tx.clone();
        let release = self.read_release_rx.clone();
        let events = Arc::clone(&self.events);
        Box::pin(async move {
            events
                .lock()
                .expect("probe events poisoned")
                .push("read".into());
            if armed.swap(false, Ordering::SeqCst) {
                arrival.send(()).ok();
                release.recv_async().await.ok();
            }
            fs.read(path).await
        })
    }
    fn read_bytes(&self, path: PathBuf) -> crate::api::fs::BoxFuture<'_, std::io::Result<Vec<u8>>> {
        self.fs.read_bytes(path)
    }
    fn stat(
        &self,
        path: PathBuf,
    ) -> crate::api::fs::BoxFuture<'_, std::io::Result<crate::api::fs::FsMeta>> {
        let fs = &self.fs;
        let stat_gate = &self.stat_gate;
        let arrival = self.stat_arrival_tx.clone();
        let release = self.stat_release_rx.clone();
        let events = Arc::clone(&self.events);
        Box::pin(async move {
            events
                .lock()
                .expect("probe events poisoned")
                .push("stat".into());
            let gated = stat_gate
                .lock()
                .expect("stat gate poisoned")
                .take_if(|target| *target == path)
                .is_some();
            if gated {
                arrival.send(()).ok();
                release.recv_async().await.ok();
            }
            fs.stat(path).await
        })
    }
    fn write(
        &self,
        path: PathBuf,
        content: Vec<u8>,
    ) -> crate::api::fs::BoxFuture<'_, std::io::Result<()>> {
        let fs = &self.fs;
        let events = Arc::clone(&self.events);
        Box::pin(async move {
            events
                .lock()
                .expect("probe events poisoned")
                .push("write".into());
            fs.write(path, content).await
        })
    }
    fn atomic_write(
        &self,
        path: PathBuf,
        content: Vec<u8>,
    ) -> crate::api::fs::BoxFuture<'_, std::io::Result<()>> {
        let fs = &self.fs;
        let events = Arc::clone(&self.events);
        Box::pin(async move {
            events
                .lock()
                .expect("probe events poisoned")
                .push("write".into());
            fs.atomic_write(path, content).await
        })
    }
    fn rm(
        &self,
        path: PathBuf,
        recursive: bool,
        force: bool,
    ) -> crate::api::fs::BoxFuture<'_, std::io::Result<()>> {
        let fs = &self.fs;
        let events = Arc::clone(&self.events);
        Box::pin(async move {
            events
                .lock()
                .expect("probe events poisoned")
                .push("rm".into());
            fs.rm(path, recursive, force).await
        })
    }
    fn mkdir(
        &self,
        path: PathBuf,
        parents: bool,
    ) -> crate::api::fs::BoxFuture<'_, std::io::Result<()>> {
        let fs = &self.fs;
        let events = Arc::clone(&self.events);
        Box::pin(async move {
            events
                .lock()
                .expect("probe events poisoned")
                .push("mkdir".into());
            fs.mkdir(path, parents).await
        })
    }
    fn dir(
        &self,
        path: PathBuf,
        max_depth: u32,
    ) -> crate::api::fs::BoxFuture<'_, Result<Vec<(String, &'static str)>, crate::api::fs::FsError>>
    {
        self.fs.dir(path, max_depth)
    }
    fn glob(
        &self,
        patterns: Vec<String>,
        path: Option<String>,
        limit: Option<usize>,
        gitignore: bool,
        sort_mtime: bool,
    ) -> crate::api::fs::BoxFuture<'_, Result<Vec<String>, crate::api::fs::FsError>> {
        self.fs.glob(patterns, path, limit, gitignore, sort_mtime)
    }
    fn grep(
        &self,
        params: makima_agent::tools::grep::GrepParams,
    ) -> crate::api::fs::BoxFuture<
        '_,
        Result<(PathBuf, Vec<makima_agent::GrepFileEntry>), crate::api::fs::FsError>,
    > {
        self.fs.grep(params)
    }
}

/// Two real dispatches through the lock against a gated backend: while the
/// first handler is parked inside its read (holding the lock), the second
/// same-path dispatch must not reach its read, and the event log must show a
/// strict read/write alternation. Fails if lock acquisition is removed.
#[test]
fn dispatched_handlers_serialize_on_the_lock() {
    smol::block_on(async {
        let probe = ProbeFs::new();
        probe
            .fs
            .seed(&resolve(FILE), b"alpha\nbeta\ngamma\n".to_vec());
        let (registry, _host) = boot_with_backend(&["edit"], Arc::clone(&probe) as _, edit_opts());
        let ctx = shared_ctx(&registry);
        probe.arm_read_gate();

        let ctx_a = ctx.clone();
        let a = smol::spawn(async move {
            dispatch_async(
                &ctx_a,
                "a1",
                "edit",
                json!({"path": FILE, "old_string": "alpha", "new_string": "ALPHA"}),
            )
            .await
        });
        probe.wait_read().await;

        let (done_tx, done_rx) = flume::unbounded();
        let ctx_b = ctx.clone();
        let b = smol::spawn(async move {
            let done = dispatch_async(
                &ctx_b,
                "b1",
                "edit",
                json!({"path": FILE, "old_string": "gamma", "new_string": "GAMMA"}),
            )
            .await;
            let _ = done_tx.send(done);
        });
        for _ in 0..200 {
            smol::future::yield_now().await;
        }
        let events = probe.events();
        assert!(
            events.iter().filter(|e| *e == "read").count() == 1,
            "the second handler must not reach its read while the first holds the lock: {events:?}"
        );
        assert!(
            done_rx.is_empty(),
            "the second handler must not complete while the first holds the lock"
        );

        probe.release_read_gate();
        let _ = b.await;
        let done = done_rx
            .recv_async()
            .await
            .expect("second dispatch finished");
        let a_done = a.await;
        assert!(
            !a_done.is_error,
            "edit A failed: {}",
            a_done.output.as_text()
        );
        assert!(!done.is_error, "edit B failed: {}", done.output.as_text());
        assert_eq!(
            probe.events(),
            ["read", "write", "read", "write"],
            "handlers must run strictly non-overlapping"
        );
        assert_eq!(file_content(&probe.fs, FILE), "ALPHA\nbeta\nGAMMA\n");
    });
}

#[test_case::test_case(false; "cancelled_caller")]
#[test_case::test_case(true; "dropped_caller")]
fn parked_mutable_path_callback_does_not_block_runtime(abandon: bool) {
    const TOOL: &str = "parked_mutable";
    const PROBE: &str = "parked_mutable_probe";
    const CANCELLED: &str = "cancelled";
    let fs = ProbeFs::new();
    fs.fs.seed(&resolve(FILE), b"target".to_vec());
    let (registry, host) = boot_with_backend(&[], fs.clone(), HashMap::new());
    host.load_source(
        TOOL,
        &format!(
            r#"
local resumed, handlers = 0, 0
makima.api.register_tool({{
    name = "{TOOL}", description = "parked mutable callback", schema = {{ type = "object", properties = {{}} }},
    mutable_path = function()
        assert(makima.fs.read({FILE:?}))
        resumed += 1
        return {FILE:?}
    end,
    handler = function() handlers += 1; return "executed" end,
}})
makima.api.register_tool({{
    name = "{PROBE}", description = "callback status", schema = {{ type = "object", properties = {{}} }},
    handler = function() return makima.json.encode({{ resumed, handlers }}) end,
}})
"#
        ),
    )
    .unwrap();
    let mut ctx = shared_ctx(&registry);
    let (trigger, cancel) = makima_agent::cancel::CancelToken::new();
    ctx.cancel = cancel;
    fs.arm_read_gate();
    smol::block_on(async {
        let running = smol::spawn({
            let ctx = ctx.clone();
            async move {
                tool_dispatch::run(TOOL.into(), TOOL, &json!({}), &ctx, CallOrigin::Nested).await
            }
        });
        fs.wait_read().await;
        let probe =
            tool_dispatch::run(PROBE.into(), PROBE, &json!({}), &ctx, CallOrigin::Nested).await;
        assert!(!probe.is_error, "{}", probe.output.as_text());
        assert_eq!(probe.output.as_text(), "[0,0]");
        if abandon {
            let _ = running.cancel().await;
        } else {
            trigger.cancel();
            let result = running.await;
            assert!(result.is_error);
            assert!(result.output.as_text().contains(CANCELLED));
        }
        host.drain_tasks_for_test();
        fs.release_read_gate();
        let fresh = shared_ctx(&registry);
        let probe =
            tool_dispatch::run(PROBE.into(), PROBE, &json!({}), &fresh, CallOrigin::Nested).await;
        assert!(!probe.is_error, "{}", probe.output.as_text());
        assert_eq!(probe.output.as_text(), "[0,0]");
    });
}

#[test_case::test_case(false; "unload")]
#[test_case::test_case(true; "reload")]
fn plugin_replacement_cancels_parked_mutable_path_before_side_effects(reload: bool) {
    const TOOL: &str = "replaced_mutable";
    const REPLACED: &str = "callback escaped replacement";
    let fs = ProbeFs::new();
    fs.fs.seed(&resolve(FILE), b"original".to_vec());
    let (registry, host) = boot_with_backend(&[], fs.clone(), HashMap::new());
    let source = format!(
        r#"
makima.api.register_tool({{
    name = "{TOOL}", description = "replaced callback", schema = {{ type = "object", properties = {{}} }},
    mutable_path = function()
        assert(makima.fs.read({FILE:?}))
        assert(makima.fs.write({FILE:?}, {REPLACED:?}))
        return {FILE:?}
    end,
    handler = function() error("handler must not execute") end,
}})
"#
    );
    host.load_source(TOOL, &source).unwrap();
    let ctx = shared_ctx(&registry);
    fs.arm_read_gate();
    smol::block_on(async {
        let running = smol::spawn(async move {
            tool_dispatch::run(TOOL.into(), TOOL, &json!({}), &ctx, CallOrigin::Nested).await
        });
        fs.wait_read().await;
        if reload {
            host.load_source(TOOL, &source).unwrap();
        } else {
            host.unload(TOOL).unwrap();
        }
        host.drain_tasks_for_test();
        let result = running.await;
        assert!(result.is_error, "{}", result.output.as_text());
        assert!(!fs.events().iter().any(|event| event == "write"));
        fs.release_read_gate();
        host.drain_tasks_for_test();
        assert_eq!(file_content(&fs.fs, FILE), "original");
        assert!(!fs.events().iter().any(|event| event == "write"));
    });
}

/// memory write and delete share the lock namespace through the computed
/// `mutable_path` callback. With the delete's existence check parked, a
/// concurrent same-note write must stay blocked; release the delete and its
/// rm lands strictly before the write, so the fresh note survives. Without
/// the lock the write would land first and the rm would delete it.
#[test]
fn memory_write_and_delete_serialize_on_shared_lock() {
    smol::block_on(async {
        let probe = ProbeFs::new();
        let (registry, _host) =
            boot_with_backend(&["memory"], Arc::clone(&probe) as _, HashMap::new());
        let ctx = shared_ctx(&registry);

        let seed = dispatch(
            &ctx,
            "s1",
            "memory",
            json!({"command": "write", "path": "notes.md", "content": "seed", "tags": ["t"]}),
        );
        assert!(!seed.is_error, "seed failed: {}", seed.output.as_text());
        let note_path = probe
            .fs
            .files()
            .into_iter()
            .map(|(p, _)| p)
            .find(|p| p.ends_with("memories/notes.md"))
            .expect("seeded note exists")
            .to_path_buf();
        probe.clear_events();
        probe.arm_stat_gate(note_path.clone());

        let ctx_a = ctx.clone();
        let a = smol::spawn(async move {
            dispatch_async(
                &ctx_a,
                "a1",
                "memory",
                json!({"command": "delete", "path": "notes.md"}),
            )
            .await
        });
        probe.wait_stat().await;

        let (done_tx, done_rx) = flume::unbounded();
        let ctx_b = ctx.clone();
        let b = smol::spawn(async move {
            let done = dispatch_async(
                &ctx_b,
                "b1",
                "memory",
                json!({"command": "write", "path": "notes.md", "content": "body", "tags": ["t"]}),
            )
            .await;
            let _ = done_tx.send(done);
        });
        for _ in 0..200 {
            smol::future::yield_now().await;
        }
        let events = probe.events();
        assert!(
            !events.iter().any(|e| e == "write"),
            "the write must not run while the delete holds the lock: {events:?}"
        );
        assert!(
            done_rx.is_empty(),
            "the write must not complete while the delete holds the lock"
        );

        probe.release_stat_gate();
        let _ = b.await;
        let done = done_rx
            .recv_async()
            .await
            .expect("second dispatch finished");
        let a_done = a.await;
        assert!(
            !a_done.is_error,
            "delete failed: {}",
            a_done.output.as_text()
        );
        assert!(!done.is_error, "write failed: {}", done.output.as_text());
        let events = probe.events();
        let stat_at = events
            .iter()
            .position(|e| e == "stat")
            .expect("delete stat");
        let rm_at = events.iter().position(|e| e == "rm").expect("delete rm");
        let write_at = events
            .iter()
            .position(|e| e == "write")
            .expect("note write");
        assert!(
            stat_at < rm_at && rm_at < write_at,
            "delete must complete before the write starts: {events:?}"
        );
        assert!(
            probe.fs.files().iter().any(|(p, _)| p == &note_path),
            "the note must exist after a write that follows a completed delete"
        );
    });
}

/// The memory tool's computed `mutable_path` resolves to the note's real
/// location (state dir + project memory suffix + relative path) for mutating
/// commands only, so its lock key matches edit/write on the same file.
#[test]
fn memory_computed_mutable_path_locks_the_real_note() {
    let fs = Arc::new(InMemoryFs::new());
    let (registry, _host) = boot_with_backend(&["memory"], fs as _, HashMap::new());
    let entry = registry.get("memory").expect("memory tool registered");

    let parse_write = || {
        entry
            .tool
            .parse(&json!({"command": "write", "path": "notes.md", "content": "x"}))
            .expect("parse")
    };
    let mut first_ctx = shared_ctx(&registry);
    first_ctx.cwd = PathBuf::from("/projects/first");
    let first_target = smol::block_on(parse_write().mutable_path(&first_ctx))
        .expect("memory path callback succeeds")
        .expect("memory write declares a mutable path");
    let mut second_ctx = first_ctx.clone();
    second_ctx.cwd = PathBuf::from("/projects/second");
    let second_target = smol::block_on(parse_write().mutable_path(&second_ctx))
        .expect("memory path callback succeeds")
        .expect("memory write declares a mutable path");
    assert!(
        first_target.is_absolute(),
        "lock key must be absolute: {first_target:?}"
    );
    assert!(
        first_target.ends_with("memories/notes.md"),
        "lock key must be the note's real location: {first_target:?}"
    );
    assert_ne!(
        first_target, second_target,
        "lock key must use the invocation session cwd"
    );

    let read = entry
        .tool
        .parse(&json!({"command": "read", "path": "notes.md"}))
        .expect("parse");
    assert!(
        smol::block_on(read.mutable_path(&first_ctx))
            .unwrap()
            .is_none(),
        "memory read must not participate in write serialization"
    );
}

/// Real-disk read barrier: the first `read` takes its content, then parks
/// until released and hands back that content. The file tracker stats the
/// real disk, so a stat-versus-read race can only be staged on `RealFs`.
struct RealReadBarrierFs {
    fs: crate::api::fs::RealFs,
    armed: AtomicBool,
    parked_tx: flume::Sender<()>,
    parked_rx: flume::Receiver<()>,
    release_tx: flume::Sender<()>,
    release_rx: flume::Receiver<()>,
}

impl RealReadBarrierFs {
    fn new() -> Arc<Self> {
        let (parked_tx, parked_rx) = flume::unbounded();
        let (release_tx, release_rx) = flume::unbounded();
        Arc::new(Self {
            fs: crate::api::fs::RealFs,
            armed: AtomicBool::new(true),
            parked_tx,
            parked_rx,
            release_tx,
            release_rx,
        })
    }

    async fn wait_parked(&self) {
        let _ = self.parked_rx.recv_async().await;
    }

    fn release(&self) {
        self.release_tx.send(()).ok();
    }
}

impl FsBackend for RealReadBarrierFs {
    fn read(&self, path: PathBuf) -> crate::api::fs::BoxFuture<'_, std::io::Result<String>> {
        Box::pin(async move {
            let content = self.fs.read(path).await?;
            if self.armed.swap(false, Ordering::SeqCst) {
                self.parked_tx.send(()).ok();
                let _ = self.release_rx.recv_async().await;
            }
            Ok(content)
        })
    }
    fn read_bytes(&self, path: PathBuf) -> crate::api::fs::BoxFuture<'_, std::io::Result<Vec<u8>>> {
        self.fs.read_bytes(path)
    }
    fn stat(
        &self,
        path: PathBuf,
    ) -> crate::api::fs::BoxFuture<'_, std::io::Result<crate::api::fs::FsMeta>> {
        self.fs.stat(path)
    }
    fn write(
        &self,
        path: PathBuf,
        content: Vec<u8>,
    ) -> crate::api::fs::BoxFuture<'_, std::io::Result<()>> {
        self.fs.write(path, content)
    }
    fn atomic_write(
        &self,
        path: PathBuf,
        content: Vec<u8>,
    ) -> crate::api::fs::BoxFuture<'_, std::io::Result<()>> {
        self.fs.atomic_write(path, content)
    }
    fn rm(
        &self,
        path: PathBuf,
        recursive: bool,
        force: bool,
    ) -> crate::api::fs::BoxFuture<'_, std::io::Result<()>> {
        self.fs.rm(path, recursive, force)
    }
    fn mkdir(
        &self,
        path: PathBuf,
        parents: bool,
    ) -> crate::api::fs::BoxFuture<'_, std::io::Result<()>> {
        self.fs.mkdir(path, parents)
    }
    fn dir(
        &self,
        path: PathBuf,
        max_depth: u32,
    ) -> crate::api::fs::BoxFuture<'_, Result<Vec<(String, &'static str)>, crate::api::fs::FsError>>
    {
        self.fs.dir(path, max_depth)
    }
    fn glob(
        &self,
        patterns: Vec<String>,
        path: Option<String>,
        limit: Option<usize>,
        gitignore: bool,
        sort_mtime: bool,
    ) -> crate::api::fs::BoxFuture<'_, Result<Vec<String>, crate::api::fs::FsError>> {
        self.fs.glob(patterns, path, limit, gitignore, sort_mtime)
    }
    fn grep(
        &self,
        params: makima_agent::tools::grep::GrepParams,
    ) -> crate::api::fs::BoxFuture<
        '_,
        Result<(PathBuf, Vec<makima_agent::GrepFileEntry>), crate::api::fs::FsError>,
    > {
        self.fs.grep(params)
    }
}

#[test]
fn real_read_barrier_blocks_until_released() {
    smol::block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("f.txt");
        std::fs::write(&path, "before").unwrap();
        let barrier = RealReadBarrierFs::new();

        let reader = Arc::clone(&barrier);
        let read_path = path.clone();
        let read = smol::spawn(async move { reader.read(read_path).await });
        barrier.wait_parked().await;
        std::fs::write(&path, "after").unwrap();
        barrier.release();

        assert_eq!(
            read.await.unwrap(),
            "before",
            "content taken before parking"
        );
        assert_eq!(
            barrier.read(path).await.unwrap(),
            "after",
            "later reads pass through"
        );
    });
}

/// A file changed between `read`'s stat and its content read must leave the
/// tracker on the older mtime, so an edit built on the stale content fails.
#[test]
fn read_racing_modification_leaves_stale_mtime() {
    smol::block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("race.txt");
        std::fs::write(&path, "alpha\n").unwrap();
        let path_str = path.to_str().unwrap().to_owned();
        let barrier = RealReadBarrierFs::new();
        let (registry, _host) =
            boot_with_backend(&["read", "edit"], Arc::clone(&barrier) as _, HashMap::new());
        let ctx = shared_ctx(&registry);

        let ctx_read = ctx.clone();
        let read_input = json!({"path": path_str, "offset": 1, "limit": 0});
        let read =
            smol::spawn(async move { dispatch_async(&ctx_read, "r1", "read", read_input).await });
        barrier.wait_parked().await;
        std::fs::write(&path, "alpha\nbeta\n").unwrap();
        std::fs::File::options()
            .write(true)
            .open(&path)
            .unwrap()
            .set_modified(std::time::SystemTime::now() + std::time::Duration::from_secs(60))
            .unwrap();
        barrier.release();
        let read_done = read.await;
        assert!(
            !read_done.is_error,
            "read failed: {}",
            read_done.output.as_text()
        );

        let edit = dispatch(
            &ctx,
            "e1",
            "edit",
            json!({"path": path_str, "old_string": "alpha", "new_string": "ALPHA"}),
        );
        assert!(edit.is_error, "edit on stale content must be rejected");
        assert!(
            edit.output
                .as_text()
                .contains(makima_agent::tools::STALE_READ_MSG),
            "unexpected error: {}",
            edit.output.as_text()
        );
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "alpha\nbeta\n");
    });
}

#[test]
fn failed_reread_preserves_stale_write_protection() {
    use crate::api::fs::RealFs;
    use makima_agent::tools::STALE_READ_MSG;
    use std::fs::{File, read, write};
    use std::time::{Duration, SystemTime};

    const ORIGINAL: &str = "original\n";
    const REPLACEMENT: &[u8] = b"external\xff\n";

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("reread.txt");
    write(&path, ORIGINAL).unwrap();
    let (registry, _host) = boot_with_backend(&["read", "write"], Arc::new(RealFs), HashMap::new());
    let ctx = shared_ctx(&registry);
    let input = json!({"path": path, "offset": 1, "limit": 0});
    let initial = dispatch(&ctx, "r1", "read", input.clone());
    assert!(!initial.is_error, "{}", initial.output.as_text());
    assert!(initial.output.as_text().contains(ORIGINAL.trim_end()));

    write(&path, REPLACEMENT).unwrap();
    File::options()
        .write(true)
        .open(&path)
        .unwrap()
        .set_modified(SystemTime::now() + Duration::from_secs(60))
        .unwrap();
    let reread = dispatch(&ctx, "r2", "read", input);
    assert!(reread.is_error, "{}", reread.output.as_text());

    let result = dispatch(
        &ctx,
        "w1",
        "write",
        json!({"path": path, "content": ORIGINAL}),
    );
    assert!(result.is_error, "{}", result.output.as_text());
    assert!(result.output.as_text().contains(STALE_READ_MSG));
    assert_eq!(read(&path).unwrap(), REPLACEMENT);
}

fn guarded_content() -> Vec<u8> {
    format!("short\n{}\nend\n", "x".repeat(GUARDED_LONG_LINE_BYTES)).into_bytes()
}

/// The write guard holds through the real dispatcher with the freshness
/// check off and a tracker that never saw a read: it compares content, not
/// read history.
#[test]
fn guard_holds_through_dispatcher_with_stale_check_off() {
    let fs = Arc::new(InMemoryFs::new());
    fs.seed(&resolve(GUARDED_FILE), guarded_content());
    let (registry, _host) = boot(Arc::clone(&fs), &["write"]);
    let mut ctx = shared_ctx(&registry);
    ctx.config.stale_read_check = false;

    let done = dispatch(
        &ctx,
        "w1",
        "write",
        json!({"path": GUARDED_FILE, "content": "short\nend\n"}),
    );
    assert!(done.is_error, "lossy write must be rejected");
    assert!(
        done.output.as_text().contains(LONG_LINE_CHANGED_FRAGMENT),
        "{}",
        done.output.as_text()
    );
    assert_eq!(
        file_content(&fs, GUARDED_FILE).into_bytes(),
        guarded_content()
    );
}

/// In-memory backend whose `stat` or `read_bytes` fail with a non-NotFound
/// error, so the write guard's classification of the target can be probed.
struct FailingFs {
    fs: InMemoryFs,
    fail_stat: bool,
    fail_read_bytes: bool,
}

fn injected() -> std::io::Error {
    std::io::Error::other(INJECTED_FAILURE)
}

impl FsBackend for FailingFs {
    fn read(&self, path: PathBuf) -> crate::api::fs::BoxFuture<'_, std::io::Result<String>> {
        self.fs.read(path)
    }
    fn read_bytes(&self, path: PathBuf) -> crate::api::fs::BoxFuture<'_, std::io::Result<Vec<u8>>> {
        if self.fail_read_bytes {
            return Box::pin(async { Err(injected()) });
        }
        self.fs.read_bytes(path)
    }
    fn stat(
        &self,
        path: PathBuf,
    ) -> crate::api::fs::BoxFuture<'_, std::io::Result<crate::api::fs::FsMeta>> {
        if self.fail_stat {
            return Box::pin(async { Err(injected()) });
        }
        self.fs.stat(path)
    }
    fn write(
        &self,
        path: PathBuf,
        content: Vec<u8>,
    ) -> crate::api::fs::BoxFuture<'_, std::io::Result<()>> {
        self.fs.write(path, content)
    }
    fn atomic_write(
        &self,
        path: PathBuf,
        content: Vec<u8>,
    ) -> crate::api::fs::BoxFuture<'_, std::io::Result<()>> {
        self.fs.atomic_write(path, content)
    }
    fn rm(
        &self,
        path: PathBuf,
        recursive: bool,
        force: bool,
    ) -> crate::api::fs::BoxFuture<'_, std::io::Result<()>> {
        self.fs.rm(path, recursive, force)
    }
    fn mkdir(
        &self,
        path: PathBuf,
        parents: bool,
    ) -> crate::api::fs::BoxFuture<'_, std::io::Result<()>> {
        self.fs.mkdir(path, parents)
    }
    fn dir(
        &self,
        path: PathBuf,
        max_depth: u32,
    ) -> crate::api::fs::BoxFuture<'_, Result<Vec<(String, &'static str)>, crate::api::fs::FsError>>
    {
        self.fs.dir(path, max_depth)
    }
    fn glob(
        &self,
        patterns: Vec<String>,
        path: Option<String>,
        limit: Option<usize>,
        gitignore: bool,
        sort_mtime: bool,
    ) -> crate::api::fs::BoxFuture<'_, Result<Vec<String>, crate::api::fs::FsError>> {
        self.fs.glob(patterns, path, limit, gitignore, sort_mtime)
    }
    fn grep(
        &self,
        params: makima_agent::tools::grep::GrepParams,
    ) -> crate::api::fs::BoxFuture<
        '_,
        Result<(PathBuf, Vec<makima_agent::GrepFileEntry>), crate::api::fs::FsError>,
    > {
        self.fs.grep(params)
    }
}

#[test_case::test_case(true, false ; "write_metadata_error_leaves_target_unchanged")]
#[test_case::test_case(false, true ; "write_read_error_leaves_target_unchanged")]
fn write_target_errors_fail_closed(fail_stat: bool, fail_read_bytes: bool) {
    let failing = Arc::new(FailingFs {
        fs: InMemoryFs::new(),
        fail_stat,
        fail_read_bytes,
    });
    failing.fs.seed(&resolve(GUARDED_FILE), guarded_content());
    let (registry, _host) =
        boot_with_backend(&["write"], Arc::clone(&failing) as _, HashMap::new());
    let ctx = shared_ctx(&registry);

    let done = dispatch(
        &ctx,
        "w1",
        "write",
        json!({"path": GUARDED_FILE, "content": "anything\n"}),
    );
    assert!(
        done.is_error,
        "write must fail when the target can't be inspected"
    );
    assert!(
        done.output.as_text().contains(INJECTED_FAILURE),
        "{}",
        done.output.as_text()
    );
    assert_eq!(
        file_content(&failing.fs, GUARDED_FILE).into_bytes(),
        guarded_content()
    );
}

/// MCP output offloaded through the session's store can be opened by the Lua
/// `read` tool of the same host: both go through the host-chosen backend.
#[test]
fn mcp_offload_readable_by_lua_read() {
    const LINES: usize = 50;
    const SMALL_OUTPUT_LINES: usize = 5;
    const MCP_TOOL_WIRE: &str = "srv__probe";
    const MCP_TOOL_QUALIFIED: &str = "srv.probe";
    let text = (1..=LINES)
        .map(|i| format!("line {i}"))
        .collect::<Vec<_>>()
        .join("\n");
    let fs = Arc::new(InMemoryFs::new());
    let (registry, _host) = boot(Arc::clone(&fs), &["read"]);
    let mut ctx = shared_ctx(&registry);
    ctx.config.max_output_lines = SMALL_OUTPUT_LINES;
    ctx.offload = Some(Arc::new(OffloadStore::new(Box::new(
        InMemoryOffloadBackend::new(
            Arc::clone(&fs),
            resolve(STATE_DIR).join("sessions/offload/s"),
        ),
    ))));
    ctx.mcp = Some(stub_session_with_result(&[(MCP_TOOL_QUALIFIED, "")], &text));
    ctx.turn_bindings = Arc::new(TurnToolBindings::capture(
        &ctx.registry,
        &ctx.local_tools,
        ctx.mcp.as_ref(),
    ));

    let mcp = dispatch(&ctx, "m1", MCP_TOOL_WIRE, json!({}));
    let footer = mcp.output.as_text();
    let (_, rest) = footer.split_once("saved to ").expect("offload footer");
    let path = rest.split_once(';').unwrap().0;

    let read = dispatch(
        &ctx,
        "r1",
        "read",
        json!({"path": path, "offset": LINES - 2, "limit": 0}),
    );
    assert!(!read.is_error, "{}", read.output.as_text());
    assert!(
        read.output
            .as_text()
            .contains(&format!("{LINES}: line {LINES}")),
        "{}",
        read.output.as_text()
    );
}
