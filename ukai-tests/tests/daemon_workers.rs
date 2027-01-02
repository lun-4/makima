//! Daemons with real databases that run threads in real `makima worker`
//! processes, against a provider that the tests play.
//!
//! A daemon that has to die runs in a process of its own, which is this test
//! binary again (`daemon_process`). Time that decides anything is injected.
//!
//! Linux and macOS: the tests look into the workers (`support/processes.rs`).
#![cfg(any(target_os = "linux", target_os = "macos"))]

#[path = "support/browser.rs"]
mod browser;
#[path = "daemon_workers/fleet.rs"]
mod fleet;
#[path = "support/follower.rs"]
mod follower;
#[path = "daemon_workers/plugins.rs"]
mod plugins;
#[path = "support/processes.rs"]
mod processes;
#[path = "../../tests/support/programs.rs"]
mod programs;
#[path = "daemon_workers/rc.rs"]
mod rc;
#[path = "../../tests/support/terminal.rs"]
mod terminal;

use std::collections::BTreeMap;
use std::env;
use std::fs::{self, OpenOptions};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::mem;
use std::net::{Ipv4Addr, TcpListener, TcpStream, UdpSocket};
use std::os::fd::AsRawFd;
use std::path::{Path, PathBuf};
use std::process::{self, Child, Command, Stdio};
use std::sync::atomic::{AtomicU16, AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use event_listener::Listener;
use flume::RecvTimeoutError;
use makima_agent::RESTART_TOOL_INTERRUPTION;
#[cfg(target_os = "linux")]
use makima_cli::storage_setup;
use makima_domain::id::MakimaId;
use makima_protocol::hello::PROTOCOL_VERSION;
use makima_protocol::method::{JOURNAL, QUESTION, SUBSCRIBE};
use makima_storage::auth::AUTH_DIR;
use makima_storage::session_lock::{self, STALE_AFTER};
use makima_storage::store::sqlite::DB_FILE;
use makima_storage::store::{LeaseToken, SqliteStore, Store, StoreError};
use makima_storage::{StateDir, now_millis};
use makima_store_remote::protocol::STORE_PATH;
use makima_store_remote::{Endpoint, serve_blocking};
use serde_json::{Value, json};
use tempfile::TempDir;
use test_case::test_case;
use ukai_daemon::{
    Access, Attachment, Daemon, IDLE_LIMIT, IsThere, LaunchRequest, LaunchSpec, MODELS_LIFETIME,
    Mount, NO_PROVIDER, NativeSpawner, Network, NetworkAccess, NewThread, Options, PATIENCE,
    PluginLimits, PluginOptions, Relay, STUCK, Spawner, ThreadError, ThreadInfo, ThreadState,
    Threads, Web, WorkerOptions, is_there,
};
use ukai_store::UkaiStore;

use crate::processes::{is_paused, is_running};

static PROGRAM: LazyLock<String> = LazyLock::new(ukai_tests::program);
const APP_DIR: &str = makima_storage::paths::APP_NAME;
const API_KEY_ENV: &str = "MOCK_API_KEY";
const DEAD_PROXY: &str = "http://127.0.0.1:1";
const CATALOG_CACHE_FILE: &str = "models-dev-catalog.json";
const LOG_FILE: &str = "makima.log";
const YOLO: &str = "makima.setup({ always_yolo = true })";
const BROKEN_INIT: &str = "error('init is broken')";
/// A comment, in the format that answers are streamed in.
const NO_TEXT: &str = ": nothing new\n\n";
const PERMISSION: &str = "session/request_permission";
const PROMPT: &str = "a question for the model";
const ANSWER: &str = "the answer of the model";
const AGAIN: &str = "try it another way";
const REFUSED: &str = "the model is on holiday";
/// Says so once it runs, and ends when there is a file `go`.
const WAITS: &str =
    "touch started; for i in $(seq 6000); do [ -e go ] && break; sleep 0.01; done; echo went";
/// The end of a turn.
const DONE: &str = "data: [DONE]\n\n";
const PHONE: &str = "phone";
const HOME_ENV: &str = "MAKIMA_TEST_DAEMON_HOME";
const PORT_ENV: &str = "MAKIMA_TEST_DAEMON_PORT";
const STORE_TOKEN: &str = "the token of the store";
/// Below the ports that the system hands out.
const FIRST_PORT: u16 = 20_000;
const PORTS: u16 = 12_000;
const HOMES_PER_TEST: u16 = 8;
/// Homes are not below `TMPDIR`, whose path can be long: theirs is on screen, and wraps where a list expects
/// none.
const HOMES_IN: &str = "/tmp";
const STARTED: &str = "thread started: ";
const READY: &str = "the daemon is ready";
/// The capability of the kernel to look into any process.
#[cfg(target_os = "linux")]
const CAP_SYS_PTRACE: u32 = 19;
#[cfg(target_os = "linux")]
const HIDDEN_WORKERS: &str = "left out: the workers are in a PID namespace of their own, as in a container, and hide from a \
     test without CAP_SYS_PTRACE (docker run --cap-add SYS_PTRACE)";
/// Set where the tests that look into workers must run, as in CI: there, hidden workers fail them.
#[cfg(target_os = "linux")]
const REQUIRE_WORKER_INSPECTION_ENV: &str = "MAKIMA_TEST_REQUIRE_WORKER_INSPECTION";
/// nextest keeps what a test that passes writes, so a test that leaves itself out says so here.
#[cfg(target_os = "linux")]
const TERMINAL: &str = "/dev/tty";
const HANG_GUARD: Duration = Duration::from_secs(60);
const ATTEMPTS: usize = 5;
const POLL: Duration = Duration::from_millis(10);
/// How soon a daemon notices something. Each look reads files and its database.
const OFTEN: Duration = Duration::from_millis(50);
/// A dial to a node that is gone hangs for 15 seconds, so more of them would pile up.
const REDIAL: Duration = Duration::from_millis(100);
const NEVER: Duration = Duration::from_secs(3600);

fn chunk(delta: Value, finish: Option<&str>) -> String {
    let chunk = json!({
        "id": "c",
        "object": "chat.completion.chunk",
        "choices": [{ "index": 0, "delta": delta, "finish_reason": finish }],
        "usage": finish.map(|_| json!({ "prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2 })),
    });
    format!("data: {chunk}\n\n")
}

/// Starts to answer each request at once, and goes on when the test says so.
struct Provider {
    base_url: String,
    turns: flume::Receiver<Turn>,
    refusals: flume::Sender<u16>,
    /// What its list of models says, once it is asked and this says so.
    listings: Listings,
}

/// Without a channel the list is empty, and there at once.
type Listings = Arc<Mutex<Option<flume::Receiver<Value>>>>;

struct Turn {
    request: String,
    reply: flume::Sender<String>,
    /// Closes when the client hangs up.
    running: flume::Receiver<()>,
}

impl Turn {
    /// Goes on writing after that.
    fn say(&self, text: &str) {
        let text = chunk(json!({ "content": text }), None);
        self.reply.send(text).unwrap();
    }

    /// The model writes a call, and is not done with it.
    fn begin_call(&self, tool: &str, arguments: &str) {
        let function = json!({ "name": tool, "arguments": arguments });
        let id = format!("begun_{tool}");
        let call = json!({ "index": 0, "id": id, "type": "function", "function": function });
        let calls = chunk(json!({ "tool_calls": [call] }), None);
        self.reply.send(calls).unwrap();
    }

    fn finish(self, text: &str) {
        let text = chunk(json!({ "content": text }), None);
        self.end(&text, "stop");
    }

    fn call(self, tool: &str, arguments: &Value) {
        self.call_all(&[(tool, arguments)]);
    }

    fn call_all(self, calls: &[(&str, &Value)]) {
        static NEXT_CALL: AtomicU64 = AtomicU64::new(1);
        let calls: Vec<Value> = calls
            .iter()
            .enumerate()
            .map(|(index, (tool, arguments))| {
                json!({
                    "index": index,
                    "id": format!("call_{}", NEXT_CALL.fetch_add(1, Ordering::Relaxed)),
                    "type": "function",
                    "function": { "name": tool, "arguments": arguments.to_string() },
                })
            })
            .collect();
        let calls = json!({ "tool_calls": calls });
        self.end(&chunk(calls, None), "tool_calls");
    }

    fn end(self, body: &str, reason: &str) {
        let end = chunk(json!({}), Some(reason));
        self.reply.send(format!("{body}{end}{DONE}")).unwrap();
    }

    /// For a client that goes on after that. It hangs up when it hears more of
    /// what it does not want any more. That is no text: until the client heard of
    /// the stop, text would still be of the answer.
    fn assert_cut_off(&self) {
        poll_until("the client to hang up", || {
            self.reply.send(NO_TEXT.to_owned()).unwrap();
            self.running.is_disconnected()
        });
    }

    fn assert_cancelled(&self) {
        assert_eq!(
            self.running.recv_timeout(HANG_GUARD),
            Err(RecvTimeoutError::Disconnected),
            "the turn goes on"
        );
    }
}

impl Provider {
    fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let base_url = format!("http://{}/v1", listener.local_addr().unwrap());
        let (started, turns) = flume::unbounded();
        let (refusals, refused) = flume::unbounded();
        let listings = Listings::default();
        let listed = Arc::clone(&listings);
        thread::spawn(move || {
            for stream in listener.incoming() {
                let (started, refused) = (started.clone(), refused.clone());
                let listed = listed.lock().unwrap().clone();
                thread::spawn(move || serve(stream.unwrap(), &started, &refused, listed));
            }
        });
        Self {
            base_url,
            turns,
            refusals,
            listings,
        }
    }

    /// Answers the next request with this HTTP status. It shows up as no turn.
    fn refuse_next(&self, status: u16) {
        self.refusals.send(status).unwrap();
    }

    fn has_turn(&self) -> bool {
        !self.turns.is_empty()
    }

    fn next_turn(&self) -> Turn {
        self.turns
            .recv_timeout(HANG_GUARD)
            .expect("no turn reached the provider")
    }
}

fn serve(
    mut stream: TcpStream,
    started: &flume::Sender<Turn>,
    refused: &flume::Receiver<u16>,
    listed: Option<flume::Receiver<Value>>,
) {
    let mut reader = BufReader::new(stream.try_clone().unwrap());
    let mut head = String::new();
    while !head.ends_with("\r\n\r\n") {
        if reader.read_line(&mut head).unwrap_or(0) == 0 {
            return;
        }
    }
    if !head.starts_with("POST") {
        let models = listed.map_or(Ok(json!([])), |listed| listed.recv());
        let Ok(models) = models else {
            return;
        };
        let body = json!({ "data": models }).to_string();
        let head = format!("HTTP/1.1 200 OK\r\ncontent-length: {}\r\n\r\n", body.len());
        let _ = stream.write_all(format!("{head}{body}").as_bytes());
        return;
    }
    let length = head
        .to_ascii_lowercase()
        .lines()
        .find_map(|line| line.strip_prefix("content-length:")?.trim().parse().ok())
        .unwrap();
    let mut body = vec![0; length];
    reader.read_exact(&mut body).unwrap();
    if let Ok(status) = refused.try_recv() {
        let body = json!({ "error": { "message": REFUSED } }).to_string();
        let head = format!(
            "HTTP/1.1 {status} No\r\ncontent-type: application/json\r\nconnection: close\r\ncontent-length: {}\r\n\r\n",
            body.len()
        );
        let _ = stream.write_all(format!("{head}{body}").as_bytes());
        return;
    }
    let begin = chunk(json!({ "role": "assistant", "content": "" }), None);
    let head = "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\nconnection: close\r\n\r\n";
    let _ = stream.write_all(format!("{head}{begin}").as_bytes());
    let (run, running) = flume::bounded(0);
    let (reply, replies) = flume::bounded(1);
    let _ = started.send(Turn {
        request: String::from_utf8(body).unwrap(),
        reply,
        running,
    });
    thread::spawn(move || {
        let _ = reader.read(&mut [0]);
        drop(run);
    });
    for reply in replies {
        let _ = stream.write_all(reply.as_bytes());
        if reply.ends_with(DONE) {
            let _ = stream.shutdown(std::net::Shutdown::Both);
            return;
        }
    }
    // Nobody finishes the turn. It ends with the client.
    thread::park();
}

/// Keeps the TCP `port` from the tests of every user and run on this machine until this process ends, by
/// holding the UDP port of the same number, which they try first. The TCP port is free while a daemon
/// restarts, and even another test that only tries it would then be in the way.
fn reserve(port: u16) -> bool {
    let Ok(reservation) = UdpSocket::bind((Ipv4Addr::LOCALHOST, port)) else {
        return false;
    };
    if TcpListener::bind((Ipv4Addr::LOCALHOST, port)).is_err() {
        return false;
    }
    mem::forget(reservation);
    true
}

/// Where one makima keeps everything, and the ports of its store and its web client. A daemon that
/// comes back has the same ones, so an old worker or page could reach it.
#[derive(Clone)]
struct Place(PathBuf, u16, u16);

impl Place {
    fn new(root: PathBuf) -> Self {
        static HOMES: AtomicU16 = AtomicU16::new(0);
        // A test may have several homes, and tests that run beside it have the next process ids.
        let home = HOMES.fetch_add(1, Ordering::Relaxed);
        let first =
            (process::id() % u32::from(PORTS / HOMES_PER_TEST)) as u16 * HOMES_PER_TEST + home;
        let mut free = (0..PORTS)
            .map(|next| FIRST_PORT + (first + next) % PORTS)
            .filter(|port| reserve(*port));
        Self(root, free.next().unwrap(), free.next().unwrap())
    }

    /// That of the test which started this process.
    fn from_env() -> Self {
        let port = env::var(PORT_ENV).unwrap().parse().unwrap();
        Self(env::var_os(HOME_ENV).unwrap().into(), port, 0)
    }

    fn state(&self) -> StateDir {
        StateDir::from_path(self.0.join(".local/state").join(APP_DIR))
    }

    fn ukai(&self) -> PathBuf {
        self.0.join(".local/state/ukai")
    }

    fn project(&self) -> PathBuf {
        self.0.join("project")
    }

    fn config(&self) -> PathBuf {
        self.0.join(".config").join(APP_DIR)
    }

    fn ukai_config(&self) -> PathBuf {
        self.0.join(".config/ukai")
    }

    fn plugins(&self) -> PluginOptions {
        PluginOptions {
            poll: OFTEN,
            ..PluginOptions::new(self.ukai_config())
        }
    }

    fn env(&self) -> BTreeMap<String, String> {
        let at = |path: &str| self.0.join(path).to_str().unwrap().to_owned();
        let mut env: BTreeMap<String, String> = [
            ("HOME", at("")),
            ("XDG_CONFIG_HOME", at(".config")),
            ("XDG_STATE_HOME", at(".local/state")),
            ("XDG_DATA_HOME", at(".local/share")),
            ("XDG_CACHE_HOME", at(".cache")),
            ("PATH", programs::path().into_string().unwrap()),
            ("no_proxy", "127.0.0.1,localhost".to_owned()),
            (API_KEY_ENV, "test".to_owned()),
        ]
        .map(|(name, value)| (name.to_owned(), value))
        .into();
        for proxied in ["http_proxy", "https_proxy", "all_proxy", "OLLAMA_HOST"] {
            env.insert(proxied.to_owned(), DEAD_PROXY.to_owned());
        }
        env
    }

    fn command(&self) -> Command {
        let mut command = Command::new(&*PROGRAM);
        command
            .current_dir(self.project())
            .env_clear()
            .envs(self.env());
        command
    }

    fn lease(&self, session: &str) -> Option<LeaseToken> {
        let owned = UkaiStore::open(&self.ukai()).unwrap().owned_sessions();
        let mut owned = owned.unwrap().into_iter();
        owned.find(|owned| owned.session_id == session)?.lease
    }

    /// Whether another makima could open the session right now.
    fn is_free(&self, session: &str) -> bool {
        let id: MakimaId = session.parse().unwrap();
        !session_lock::open_elsewhere(&self.state(), &id).unwrap()
    }
}

struct Home {
    place: Place,
    provider: Provider,
    _root: TempDir,
}

/// Shell that waits for a file in its folder, but not forever, should nobody be left to write it.
fn until_there(file: &str) -> String {
    format!("for i in $(seq 6000); do [ -e {file} ] && break; sleep 0.01; done")
}

/// What runs in a folder, or with its home there, besides this process.
fn processes_in(folder: &Path) -> Vec<u32> {
    let home = format!("HOME={}", folder.display());
    let lives_in = |pid: &u32| {
        let env = processes::environment(*pid).unwrap_or_default();
        let lives_there = env
            .split(|byte| *byte == 0)
            .any(|variable| variable.strip_suffix(b"/").unwrap_or(variable) == home.as_bytes());
        let works_there = processes::folder(*pid).is_some_and(|cwd| cwd.starts_with(folder));
        *pid != process::id() && (lives_there || works_there)
    };
    processes::all().into_iter().filter(lives_in).collect()
}

fn end_processes_in(folder: &Path) {
    for pid in processes_in(folder) {
        // SAFETY: no memory is involved. It may be gone already.
        unsafe { libc::kill(pid as i32, libc::SIGKILL) };
    }
}

impl Drop for Home {
    fn drop(&mut self) {
        end_processes_in(&self.place.0);
        if thread::panicking() {
            eprintln!("the log has:\n{}", self.log());
        } else {
            programs::assert_no_provider_cli(&self.place.0);
        }
    }
}

impl Home {
    fn new() -> Self {
        let home = Self::without_provider();
        let provider = format!(
            "[mock]\nprotocol = \"openai\"\nbase_url = \"{}\"\napi_key_env = \"{API_KEY_ENV}\"\ndiscover_models = false\n\n[[mock.models]]\nid = \"slow\"\ntier = \"strong\"\ncontext_window = 128000\nmax_output_tokens = 16384\n",
            home.provider.base_url
        );
        fs::write(home.place.config().join("providers.toml"), provider).unwrap();
        home
    }

    fn without_provider() -> Self {
        let root = tempfile::tempdir_in(HOMES_IN).unwrap();
        let place = Place::new(fs::canonicalize(root.path()).unwrap());
        for dir in [place.config(), place.ukai_config(), place.project()] {
            fs::create_dir_all(dir).unwrap();
        }
        let state = place.state();
        fs::create_dir_all(state.path()).unwrap();
        fs::write(state.path().join(CATALOG_CACHE_FILE), "{}").unwrap();
        Self {
            place,
            provider: Provider::start(),
            _root: root,
        }
    }

    fn log(&self) -> String {
        let logs = self.place.0.join(".local/logs").join(APP_DIR);
        fs::read_to_string(logs.join(LOG_FILE)).unwrap_or_default()
    }

    /// The provider tells how large the model's context is, with [`Host::learn`].
    fn discover(&self) -> flume::Sender<Value> {
        let path = self.place.config().join("providers.toml");
        let providers = fs::read_to_string(&path).unwrap();
        let providers = providers
            .replace("discover_models = false", "discover_models = true")
            .replace("context_window = 128000\n", "");
        fs::write(path, providers).unwrap();
        let (tell, listed) = flume::unbounded();
        *self.provider.listings.lock().unwrap() = Some(listed);
        tell
    }

    /// The model takes pictures from now on.
    fn let_it_see(&self) {
        let providers = self.place.config().join("providers.toml");
        let mut providers = OpenOptions::new().append(true).open(providers).unwrap();
        writeln!(providers, "supports_vision = true").unwrap();
    }

    fn set_init(&self, init: &str) {
        fs::write(self.place.config().join("init.lua"), init).unwrap();
    }

    /// makima as a user of this home starts it.
    fn command(&self) -> Command {
        self.place.command()
    }
}

/// Starts workers that find everything in a [`Place`].
struct InPlace {
    env: BTreeMap<String, String>,
    network: NetworkAccess,
}

impl Spawner for InPlace {
    fn spec(&self, request: &LaunchRequest) -> Result<LaunchSpec, String> {
        Ok(LaunchSpec {
            env: self.env.clone(),
            network: self.network,
            ..NativeSpawner.spec(request)?
        })
    }
}

struct Pace {
    /// A worker that leaves a request unanswered for longer is taken for stuck.
    patience: Duration,
    /// How often the daemon looks after its workers.
    idle_poll: Duration,
    /// How it looks for folders.
    is_there: IsThere,
    /// How long it waits for a plugin to answer what a thread waits for.
    call: Duration,
}

impl Default for Pace {
    fn default() -> Self {
        Self {
            patience: PATIENCE,
            idle_poll: OFTEN,
            is_there: Arc::new(is_there),
            call: PluginLimits::default().call,
        }
    }
}

/// A daemon with the store that it serves.
struct Host {
    daemon: Arc<Daemon>,
    threads: Threads,
    clock: Arc<AtomicU64>,
    stop: flume::Sender<()>,
    running: JoinHandle<()>,
}

impl Host {
    fn start(place: &Place) -> Self {
        Self::start_with(place, NetworkAccess::Host)
    }

    fn start_with(place: &Place, network: NetworkAccess) -> Self {
        Self::start_behind(place, network, Relay::Off, None)
    }

    fn start_behind(
        place: &Place,
        network: NetworkAccess,
        relay: Relay,
        phone_page: Option<String>,
    ) -> Self {
        let store = Arc::new(SqliteStore::open(place.state().path()).unwrap());
        Self::start_on(store, place, network, relay, phone_page)
    }

    fn start_on(
        store: Arc<SqliteStore>,
        place: &Place,
        network: NetworkAccess,
        relay: Relay,
        phone_page: Option<String>,
    ) -> Self {
        Self::start_paced(store, place, network, relay, phone_page, Pace::default())
    }

    fn start_paced(
        store: Arc<SqliteStore>,
        place: &Place,
        network: NetworkAccess,
        relay: Relay,
        phone_page: Option<String>,
        pace: Pace,
    ) -> Self {
        let state = place.state();
        // Another daemon of this process may start a worker right now, and until that runs its program
        // it holds what the one before this had open.
        for port in [place.1, place.2] {
            poll_until("the port to be free", || {
                TcpListener::bind((Ipv4Addr::LOCALHOST, port)).is_ok()
            });
        }
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, place.1)).unwrap();
        let token = STORE_TOKEN.to_owned();
        let address = listener.local_addr().unwrap();
        let clock = Arc::new(AtomicU64::new(now_millis()));
        let now = Arc::clone(&clock);
        let daemon = Daemon::start(Options {
            ukai: place.ukai(),
            projects: place.0.join("projects"),
            scratch: place.0.join("scratch"),
            makima_version: "test".to_owned(),
            store: Arc::clone(&store) as Arc<dyn Store>,
            migration_poll: NEVER,
            network: Network {
                relay,
                discovery: false,
                local_discovery: false,
                bind: Some((Ipv4Addr::LOCALHOST, 0).into()),
                redial: REDIAL,
            },
            workers: WorkerOptions {
                program: (&*PROGRAM).into(),
                program_file: (&*PROGRAM).into(),
                store: Endpoint {
                    url: format!("ws://{address}{STORE_PATH}"),
                    token: token.clone(),
                },
                state: state.path().to_owned(),
                mounts: vec![
                    Mount::new(place.config(), Access::Read),
                    Mount::new(place.ukai_config(), Access::Read),
                ],
                env: place.env(),
                spawner: Arc::new(InPlace {
                    env: place.env(),
                    network,
                }),
                is_there: pace.is_there,
                idle_poll: pace.idle_poll,
                patience: pace.patience,
            },
            plugins: PluginOptions {
                limits: PluginLimits {
                    call: pace.call,
                    ..PluginLimits::default()
                },
                ..place.plugins()
            },
            web: Web {
                listen: Some((Ipv4Addr::LOCALHOST, place.2).into()),
                phone_page,
            },
            now: Arc::new(move || now.load(Ordering::Relaxed)),
        })
        .unwrap();
        let daemon = Arc::new(daemon);
        let threads = daemon.threads();
        let runs = Arc::clone(&daemon);
        let (stop, stopped) = flume::bounded(0);
        let running = thread::spawn(move || {
            thread::scope(|scope| {
                let (end, ended) = flume::bounded::<()>(0);
                scope.spawn(move || {
                    let ended = async move {
                        let _ = ended.recv_async().await;
                    };
                    serve_blocking(store, listener, token, ended).unwrap();
                });
                let stopped = async move {
                    let _ = stopped.recv_async().await;
                };
                runs.run(stopped).unwrap();
                drop(end);
            });
        });
        Self {
            daemon,
            threads,
            clock,
            stop,
            running,
        }
    }

    fn stop(self) {
        drop(self.stop);
        self.running.join().unwrap();
    }

    fn pass(&self, time: Duration) {
        let time = time.as_millis() as u64;
        self.clock.fetch_add(time, Ordering::Relaxed);
    }

    fn try_thread(&self, place: &Place) -> Result<String, ThreadError> {
        self.try_thread_of(None, place)
    }

    fn try_thread_of(&self, project: Option<&str>, place: &Place) -> Result<String, ThreadError> {
        smol::block_on(self.threads.start(NewThread {
            project: project.map(str::to_owned),
            cwd: place.project(),
            model: None,
        }))
    }

    fn thread(&self, home: &Home) -> String {
        self.try_thread(&home.place).unwrap()
    }

    fn prompt(&self, session: &str, text: &str) {
        smol::block_on(self.threads.prompt(session, text.to_owned())).unwrap();
    }

    /// A thread that asked the provider something.
    fn asking(&self, home: &Home) -> (String, Turn) {
        let session = self.thread(home);
        self.prompt(&session, PROMPT);
        (session, home.provider.next_turn())
    }

    /// A thread whose turn is over and that still runs a call, until there is a file `go`.
    fn with_a_job(&self, home: &Home) -> String {
        let (session, turn) = self.asking(home);
        turn.call("bash", &json!({ "command": WAITS, "background": true }));
        home.provider.next_turn().finish(ANSWER);
        self.wait_for(&session, "a job without a turn", |state| {
            matches!(
                state,
                ThreadState::Running {
                    working: false,
                    jobs: 1,
                    ..
                }
            )
        });
        session
    }

    fn jobs(&self, session: &str) -> usize {
        match self.info(session).state {
            ThreadState::Running { jobs, .. } => jobs,
            state => panic!("no worker: {state:?}"),
        }
    }

    fn info(&self, session: &str) -> ThreadInfo {
        let mut threads = self.threads.list().into_iter();
        threads.find(|info| info.session_id == session).unwrap()
    }

    fn pid(&self, session: &str) -> u32 {
        match self.info(session).state {
            ThreadState::Running { pid, .. } => pid,
            state => panic!("no worker: {state:?}"),
        }
    }

    /// Kills the thread's worker in the middle of a turn. Returns its process id.
    fn crash(&self, session: &str, turn: &Turn) -> u32 {
        let pid = self.pid(session);
        signal(pid, libc::SIGKILL);
        turn.assert_cancelled();
        pid
    }

    fn wait_for(&self, session: &str, what: &str, check: impl Fn(&ThreadState) -> bool) {
        let deadline = Instant::now() + HANG_GUARD;
        loop {
            let changed = self.threads.changed();
            let state = self.info(session).state;
            if check(&state) {
                return;
            }
            let changed = changed.wait_deadline(deadline);
            assert!(changed.is_some(), "waiting for {what}, it is {state:?}");
        }
    }

    /// After a restart nothing else tells that the daemon knows of the turn yet.
    fn wait_working(&self, session: &str) {
        self.wait_for(session, "the turn to go on", |state| {
            matches!(state, ThreadState::Running { working: true, .. })
        });
    }

    fn wait_idle(&self, session: &str) {
        self.wait_for(session, "the end of the turn", |state| {
            matches!(state, ThreadState::Running { working: false, .. })
        });
    }

    fn wait_resting(&self, session: &str) {
        self.wait_for(session, "the worker to leave", |state| {
            *state == ThreadState::Resting
        });
    }

    /// The thread's worker hears only now how large the context is, as it does shortly after its
    /// start, and has it once this returns.
    fn learn(&self, session: &str, discovery: &flume::Sender<Value>, window: u32) {
        let client = self.attach(session);
        client.answer_to(1);
        let model = json!({ "id": "slow", "context_length": window });
        discovery.send(json!([model])).unwrap();
        client.wait_for("the new facts", |message| {
            message.to_string().contains(&window.to_string())
        });
    }

    fn attach(&self, session: &str) -> Client {
        let attachment = smol::block_on(self.threads.attach(session, PHONE)).unwrap();
        let client = Client {
            to_worker: attachment.to_worker().clone(),
            from_worker: attachment.from_worker().clone(),
            _attachment: Some(attachment),
        };
        client.send(json!({ "id": 1, "method": SUBSCRIBE, "params": { "session_id": session } }));
        client
    }
}

/// A client on the worker protocol.
struct Client {
    to_worker: flume::Sender<String>,
    from_worker: flume::Receiver<String>,
    /// For one that the daemon lets through.
    _attachment: Option<Attachment>,
}

impl Client {
    fn send(&self, mut message: Value) {
        message["jsonrpc"] = "2.0".into();
        let line = format!("{message}\n");
        self.to_worker.send(line).unwrap();
    }

    fn wait_for(&self, what: &str, mut check: impl FnMut(&Value) -> bool) -> Value {
        let deadline = Instant::now() + HANG_GUARD;
        loop {
            let line = self.from_worker.recv_deadline(deadline);
            let line = line.unwrap_or_else(|error| panic!("waiting for {what}: {error}"));
            let message: Value = serde_json::from_str(&line).unwrap();
            if check(&message) {
                return message;
            }
        }
    }

    fn wait_for_request(&self, method: &str) -> Value {
        self.wait_for(method, |message| message["method"] == method)
    }

    fn answer(&self, request: &Value, result: Value) {
        self.send(json!({ "id": request["id"], "result": result }));
    }

    fn answer_to(&self, id: i64) -> Value {
        self.wait_for("an answer", |message| message["id"] == id)
    }

    /// Waits for a stored or live record that has `text`.
    fn wait_for_record(&self, text: &str) {
        self.wait_for(text, |message| {
            message["method"] == JOURNAL && message["params"]["record"].to_string().contains(text)
        });
    }
}

fn poll_until(what: &str, mut check: impl FnMut() -> bool) {
    let deadline = Instant::now() + HANG_GUARD;
    while !check() {
        assert!(Instant::now() < deadline, "still waiting for {what}");
        thread::sleep(POLL);
    }
}

fn signal(pid: u32, signal: i32) {
    // SAFETY: no memory is involved.
    let sent = unsafe { libc::kill(pid as i32, signal) };
    assert_eq!(sent, 0, "{}", std::io::Error::last_os_error());
}

/// A worker in a PID namespace of its own keeps the other processes of its user out
/// (`take_owned_token`). Only `CAP_SYS_PTRACE` lets a test look into it then.
#[cfg(target_os = "linux")]
fn can_look_into_workers() -> bool {
    let status = fs::read_to_string("/proc/self/status").unwrap();
    let effective = status.lines().find_map(|line| line.strip_prefix("CapEff:"));
    let effective = u64::from_str_radix(effective.unwrap().trim(), 16).unwrap();
    let can = !storage_setup::is_in_pid_namespace() || effective & 1 << CAP_SYS_PTRACE != 0;
    if !can {
        assert!(
            env::var_os(REQUIRE_WORKER_INSPECTION_ENV).is_none(),
            "{REQUIRE_WORKER_INSPECTION_ENV} is set, and the tests that look into workers cannot: {HIDDEN_WORKERS}"
        );
        let test = thread::current().name().unwrap_or_default().to_owned();
        eprintln!("{test} {HIDDEN_WORKERS}");
        if let Ok(mut terminal) = OpenOptions::new().write(true).open(TERMINAL) {
            let _ = writeln!(terminal, "{test} {HIDDEN_WORKERS}");
        }
    }
    can
}

#[cfg(not(target_os = "linux"))]
fn can_look_into_workers() -> bool {
    true
}

fn has_database_open(pid: u32) -> bool {
    processes::open_files(pid).iter().any(|file| {
        let name = file.file_name().unwrap_or_default().to_string_lossy();
        name.starts_with(DB_FILE)
    })
}

/// So its workers save what they have, as after Ctrl-C.
#[test]
fn a_daemon_whose_terminal_closes_ends_in_order() {
    let home = Home::new();
    let mut daemon = Command::new(&*PROGRAM)
        .args(["ukai", "daemon", "--listen", "127.0.0.1:0", "--web", "off"])
        .args(["--relay", "off", "--no-discovery", "--no-local-discovery"])
        .env_clear()
        .envs(home.place.env())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut said = BufReader::new(daemon.stderr.take().unwrap()).lines();
    let ready = said.find(|line| line.as_ref().unwrap().contains("ukai daemon ready"));
    assert!(ready.is_some());
    // As with a terminal, nobody reads what it says from here on.
    drop(said);
    signal(daemon.id(), libc::SIGHUP);
    assert!(daemon.wait().unwrap().success());
}

/// The shell passes the hangup on, and the kernel sends another one once the shell is gone.
#[test]
fn a_daemon_outlives_the_shell_of_a_closed_terminal_until_it_has_saved() {
    let home = Home::new();
    let (said, pid) = (home.place.0.join("said"), home.place.0.join("pid"));
    let script = format!(
        "sh -c 'echo $$ >{pid}; exec {program} ukai daemon --listen 127.0.0.1:0 --web off \
         --relay off --no-discovery --no-local-discovery 2>{said}'\n",
        program = *PROGRAM,
        pid = pid.display(),
        said = said.display(),
    );
    let mut shell = Command::new("bash");
    shell.args(["--norc", "--noprofile", "-i"]);
    shell.env_clear().envs(home.place.env());
    let (mut window, mut shell) = terminal::spawn_in_terminal(shell);
    window.write_all(script.as_bytes()).unwrap();
    // macOS keeps little of what a terminal shows, and the shell waits until that is read.
    // SAFETY: the descriptor is open.
    unsafe { libc::fcntl(window.as_raw_fd(), libc::F_SETFL, libc::O_NONBLOCK) };
    let says = |text| fs::read_to_string(&said).is_ok_and(|said| said.contains(text));
    poll_until("the daemon", || {
        let _ = io::copy(&mut window, &mut io::sink());
        says("ukai daemon ready")
    });
    let daemon = fs::read_to_string(&pid).unwrap().trim().parse().unwrap();

    drop(window);

    shell.wait().unwrap();
    poll_until("the daemon to end", || !is_running(daemon));
    assert!(says("ukai daemon stopped"), "it was cut short");
}

/// A folder on a network drive that does not answer holds up the only thread of the executor.
#[test]
fn a_daemon_ends_although_its_executor_stands_still() {
    let home = Home::new();
    let store = Arc::new(SqliteStore::open(home.place.state().path()).unwrap());
    let impatient = Pace {
        patience: Duration::from_secs(2),
        ..Pace::default()
    };
    let host = Host::start_paced(
        store,
        &home.place,
        NetworkAccess::Host,
        Relay::Off,
        None,
        impatient,
    );
    host.thread(&home);
    let (answer, folder) = flume::bounded::<()>(0);
    let (stand, stands) = flume::bounded(1);
    smol::spawn(async move {
        stand.send(()).unwrap();
        let _ = folder.recv();
    })
    .detach();
    stands.recv_timeout(HANG_GUARD).unwrap();
    let (over, ended) = flume::bounded(1);
    thread::spawn(move || {
        host.stop();
        over.send(()).unwrap();
    });
    assert_eq!(ended.recv_timeout(HANG_GUARD), Ok(()));
    drop(answer);
}

/// A daemon that can be killed, with one thread that has a prompt.
struct Doomed {
    process: Child,
    session: String,
    worker: u32,
}

impl Doomed {
    fn start(place: &Place) -> Self {
        let mut process = Command::new(env::current_exe().unwrap())
            .args(["--exact", "--ignored", "--nocapture", "daemon_process"])
            .env(HOME_ENV, &place.0)
            .env(PORT_ENV, place.1.to_string())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let lines = BufReader::new(process.stdout.take().unwrap()).lines();
        let started = lines
            .map_while(Result::ok)
            .find_map(|line| Some(line.split_once(STARTED)?.1.to_owned()))
            .expect("the daemon starts a thread");
        let (session, worker) = started.split_once(' ').unwrap();
        Self {
            process,
            session: session.to_owned(),
            worker: worker.parse().unwrap(),
        }
    }

    fn kill(mut self) {
        self.process.kill().unwrap();
        self.process.wait().unwrap();
    }
}

/// Runs in a process of its own. It starts no thread.
#[test]
#[ignore = "started by other tests"]
fn daemon_alone() {
    let _host = Host::start(&Place::from_env());
    println!("{READY}");
    std::io::stdin().read_to_end(&mut Vec::new()).unwrap();
}

/// Runs in a process of its own, for [`Doomed`].
#[test]
#[ignore = "started by other tests"]
fn daemon_process() {
    let place = Place::from_env();
    let host = Host::start(&place);
    let session = host.try_thread(&place).unwrap();
    host.prompt(&session, PROMPT);
    println!("{STARTED}{session} {}", host.pid(&session));
    // Killed meanwhile, unless the test failed: then its end of stdin closes.
    std::io::stdin().read_to_end(&mut Vec::new()).unwrap();
}

#[test]
fn db_modes() {
    if !can_look_into_workers() {
        return;
    }
    let home = Home::new();
    let host = Host::start(&home.place);
    let (session, turn) = host.asking(&home);
    let owned = host.pid(&session);
    assert!(!has_database_open(owned), "it asks the daemon");
    turn.finish(ANSWER);
    host.wait_idle(&session);
    assert!(!has_database_open(owned));
    host.stop();

    let serving = |arguments: &[&str]| {
        let mut command = home.command();
        command.args(arguments).stderr(Stdio::piped());
        command.spawn().unwrap()
    };
    let mut daemon = serving(&[
        "ukai",
        "daemon",
        "--listen=127.0.0.1:0",
        "--relay=off",
        "--no-discovery",
    ]);
    let mut said = BufReader::new(daemon.stderr.take().unwrap()).lines();
    assert!(said.any(|line| line.unwrap().contains("ready")));
    let second = serving(&["storage", "serve", "--listen=127.0.0.1:0"]);
    let refused = second.wait_with_output().unwrap();
    assert!(!refused.status.success());
    let reason = String::from_utf8(refused.stderr).unwrap();
    assert!(
        reason.contains("already runs on this state dir"),
        "{reason}"
    );
    signal(daemon.id(), libc::SIGTERM);
    assert!(daemon.wait().unwrap().success());

    let mut storage = serving(&["storage", "serve", "--listen=127.0.0.1:0"]);
    let mut said = BufReader::new(storage.stderr.take().unwrap()).lines();
    assert!(said.any(|line| line.unwrap().contains("ws://")));
    let second = serving(&["ukai", "daemon", "--listen=127.0.0.1:0", "--relay=off"]);
    let refused = second.wait_with_output().unwrap();
    assert!(!refused.status.success());
    let reason = String::from_utf8(refused.stderr).unwrap();
    assert!(
        reason.contains("already runs on this state dir"),
        "{reason}"
    );
    signal(storage.id(), libc::SIGTERM);
    storage.wait().unwrap();
}

#[test]
fn daemon_owned_no_client() {
    let home = Home::new();
    let host = Host::start(&home.place);
    let (session, turn) = host.asking(&home);
    assert!(turn.request.contains(PROMPT));
    assert_eq!(host.info(&session).attached, 0);
    turn.finish(ANSWER);
    host.wait_idle(&session);

    let late = host.attach(&session);
    late.wait_for_record(PROMPT);
    late.wait_for_record(ANSWER);
    assert_eq!(host.info(&session).attached, 1);
    drop(late);
    assert_eq!(host.info(&session).attached, 0);
    host.stop();
    assert!(home.place.is_free(&session));
}

#[test]
fn idle_exit() {
    let home = Home::new();
    let host = Host::start(&home.place);
    let answered = |session: &str| {
        home.provider.next_turn().finish(ANSWER);
        host.wait_idle(session);
    };
    let idle = host.thread(&home);
    host.prompt(&idle, PROMPT);
    answered(&idle);
    let first_worker = host.pid(&idle);
    let (busy, turn) = host.asking(&home);
    let (asking, wants) = host.asking(&home);
    wants.call("bash", &json!({ "command": "true" }));
    let phone = host.attach(&asking);
    phone.wait_for_request(PERMISSION);
    drop(phone);
    let (puzzled, wants) = host.asking(&home);
    wants.call("question", &fleet::a_question());
    let phone = host.attach(&puzzled);
    phone.wait_for_request(QUESTION);
    drop(phone);
    let watched = host.thread(&home);
    let watcher = host.attach(&watched);
    let needed = [&busy, &asking, &puzzled, &watched].map(|session| (session, host.pid(session)));

    host.pass(IDLE_LIMIT);
    host.wait_resting(&idle);
    assert!(!is_running(first_worker));
    assert!(home.place.is_free(&idle));
    assert_eq!(home.place.lease(&idle), None);

    host.prompt(&idle, "another one");
    let resumed = home.provider.next_turn();
    assert!(resumed.request.contains(PROMPT) && resumed.request.contains(ANSWER));
    resumed.finish("again");
    host.wait_idle(&idle);
    assert_ne!(host.pid(&idle), first_worker);

    // The others were looked at in between.
    host.pass(IDLE_LIMIT);
    host.wait_resting(&idle);
    for (session, pid) in needed {
        assert_eq!(host.pid(session), pid);
    }

    drop(watcher);
    turn.finish(ANSWER);
    host.wait_idle(&busy);
    let phone = host.attach(&asking);
    let request = phone.wait_for_request(PERMISSION);
    let allowed = &request["params"]["options"][0]["optionId"];
    phone.answer(
        &request,
        json!({ "outcome": { "outcome": "selected", "optionId": allowed } }),
    );
    answered(&asking);
    drop(phone);
    let phone = host.attach(&puzzled);
    let request = phone.wait_for_request(QUESTION);
    phone.answer(&request, json!({ "answer": { "dismissed": true } }));
    answered(&puzzled);
    drop(phone);
    host.pass(IDLE_LIMIT);
    for (session, _) in needed {
        host.wait_resting(session);
    }
    host.stop();
}

/// Nobody is there and no turn runs, but a dev server or a long build must not end for that.
#[test]
fn a_job_in_the_background_keeps_its_worker() {
    let home = Home::new();
    home.set_init(YOLO);
    let host = Host::start(&home.place);
    let session = host.with_a_job(&home);
    let worker = host.pid(&session);
    // By the end of the second one the thread with the job was looked at.
    for _ in 0..2 {
        let idle = host.thread(&home);
        host.pass(IDLE_LIMIT);
        host.wait_resting(&idle);
    }
    assert_eq!(host.jobs(&session), 1);
    let listed = home.command().args(["ukai", "thread", "list"]).output();
    let listed = String::from_utf8(listed.unwrap().stdout).unwrap();
    assert!(listed.contains("1 job running"), "{listed}");

    fs::write(home.place.project().join("go"), "").unwrap();
    let told = home.provider.next_turn();
    assert!(told.request.contains("went"), "{}", told.request);
    // The job is over a moment before its result starts a turn, and the daemon hears of both.
    host.wait_working(&session);
    told.finish(ANSWER);
    host.wait_for(&session, "the end of the job", |state| {
        matches!(
            state,
            ThreadState::Running {
                working: false,
                jobs: 0,
                ..
            }
        )
    });
    assert_eq!(host.pid(&session), worker);
    host.pass(IDLE_LIMIT);
    host.wait_resting(&session);
    host.stop();
}

/// Only a turn goes on by itself under the next daemon.
#[test_case(false ; "with its daemon")]
#[test_case(true ; "with its thread")]
fn a_job_in_the_background_ends(on_request: bool) {
    let home = Home::new();
    home.set_init(YOLO);
    let mut host = Host::start(&home.place);
    let session = host.with_a_job(&home);
    let worker = host.pid(&session);
    if on_request {
        let mut stop = home.command();
        stop.args(["ukai", "thread", "stop", &session]);
        let stopped = stop.output().unwrap();
        assert!(stopped.status.success(), "{stopped:?}");
    } else {
        host.stop();
        host = Host::start(&home.place);
    }
    assert!(!is_running(worker));
    assert_eq!(home.place.lease(&session), None);
    assert_eq!(host.info(&session).state, ThreadState::Resting);
    host.prompt(&session, "how is it?");
    let turn = home.provider.next_turn();
    assert!(
        turn.request.contains(RESTART_TOOL_INTERRUPTION),
        "{}",
        turn.request
    );
    turn.finish(ANSWER);
    host.wait_idle(&session);
    host.stop();
}

/// Without its daemon a worker stops at once, with everything that it runs.
#[test]
fn daemon_death() {
    // Before anybody may take the session over. A busy machine may be too slow to tell.
    let is_quick = (0..ATTEMPTS).any(|_| kill_a_daemon() < STALE_AFTER);
    assert!(is_quick, "every worker outlived its lease");
}

/// Answers how long its worker and the tool took to go.
fn kill_a_daemon() -> Duration {
    let home = Home::new();
    home.set_init(YOLO);
    let doomed = Doomed::start(&home.place);
    let pid_file = home.place.project().join("pid");
    let command = "echo $$ > pid.new && mv pid.new pid && exec sleep 1000";
    let turn = home.provider.next_turn();
    turn.call("bash", &json!({ "command": command }));
    poll_until("the tool to run", || pid_file.exists());
    let tool: u32 = fs::read_to_string(pid_file)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    let worker = doomed.worker;
    assert!(is_running(worker) && is_running(tool));

    let killed = Instant::now();
    doomed.kill();

    poll_until("the tool to end", || !is_running(tool));
    poll_until("the worker to exit", || !is_running(worker));
    killed.elapsed()
}

/// The daemon is back before the lease of the old worker looks stale, and
/// before that worker even noticed.
#[test]
fn daemon_recovery() {
    let home = Home::new();
    let doomed = Doomed::start(&home.place);
    let cut_off = home.provider.next_turn();
    let (session, old) = (doomed.session.clone(), doomed.worker);
    let lease = home
        .place
        .lease(&session)
        .expect("stored before the prompt");
    signal(old, libc::SIGSTOP);
    doomed.kill();

    let host = Host::start(&home.place);
    let again = home.provider.next_turn();
    assert!(again.request.contains(PROMPT));
    let taken_over = home.place.lease(&session).unwrap();
    assert_eq!(taken_over.token, lease.token);
    assert_ne!(taken_over.pid, lease.pid);
    host.wait_working(&session);
    again.finish(ANSWER);
    host.wait_idle(&session);
    // From here on only the old worker could write.
    host.pass(IDLE_LIMIT);
    host.wait_resting(&session);

    let store = SqliteStore::open(home.place.state().path()).unwrap();
    let written = store.journal_head(&session).unwrap();
    signal(old, libc::SIGCONT);
    cut_off.assert_cancelled();
    poll_until("the old worker to exit", || !is_running(old));
    assert_eq!(store.journal_head(&session).unwrap(), written);
    assert!(home.place.is_free(&session));
    host.prompt(&session, "and then?");
    assert!(home.provider.next_turn().request.contains(ANSWER));
    host.stop();
}

#[test]
fn daemon_recovery_asks_a_pending_question_again() {
    let home = Home::new();
    let doomed = Doomed::start(&home.place);
    let question = json!({ "questions": [{
        "question": "Which one?",
        "header": "Pick",
        "options": [
            { "label": "left", "description": "the left one" },
            { "label": "right", "description": "the right one" },
        ],
    }] });
    home.provider.next_turn().call("question", &question);
    let session = doomed.session.clone();
    let store = SqliteStore::open(home.place.state().path()).unwrap();
    poll_until("the question to be stored", || {
        let records = store.load_all(&session).unwrap();
        records
            .iter()
            .any(|record| record.payload.contains("Which one?"))
    });
    doomed.kill();

    let host = Host::start(&home.place);
    host.wait_working(&session);
    let phone = host.attach(&session);
    let asked = phone.wait_for_request(QUESTION);
    assert!(
        asked["params"]["questions"]
            .to_string()
            .contains("Which one?")
    );
    host.stop();
}

#[test]
fn daemon_recovery_tells_of_a_lost_tool_call() {
    let home = Home::new();
    home.set_init(YOLO);
    let doomed = Doomed::start(&home.place);
    let command = "touch running && exec sleep 1000";
    home.provider
        .next_turn()
        .call("bash", &json!({ "command": command }));
    let running = home.place.project().join("running");
    poll_until("the tool to run", || running.exists());
    doomed.kill();

    let host = Host::start(&home.place);
    let next = home.provider.next_turn();
    assert!(
        next.request.contains(RESTART_TOOL_INTERRUPTION),
        "{}",
        next.request
    );
    host.stop();
}

/// Stopping the daemon is no end for a turn either.
#[test]
fn a_turn_goes_on_after_an_orderly_restart() {
    let home = Home::new();
    let host = Host::start(&home.place);
    let (session, turn) = host.asking(&home);
    let resting = host.thread(&home);
    let workers = [&session, &resting].map(|session| host.pid(session));

    host.stop();

    turn.assert_cancelled();
    assert!(!workers.into_iter().any(is_running));
    assert!(home.place.is_free(&session));
    assert_eq!(home.place.lease(&resting), None);

    let host = Host::start(&home.place);
    let turn = home.provider.next_turn();
    host.wait_working(&session);
    turn.finish(ANSWER);
    host.wait_idle(&session);
    assert_eq!(host.info(&resting).state, ThreadState::Resting);
    host.stop();
}

/// A store that is out of order for a while says nothing about whose the session is.
#[test]
fn a_thread_that_could_not_be_continued_is_tried_again() {
    let home = Home::new();
    let host = Host::start(&home.place);
    let (session, turn) = host.asking(&home);
    host.stop();
    turn.assert_cancelled();
    let lease = home.place.lease(&session);
    assert!(lease.is_some());

    let failing = || {
        let store = Arc::new(SqliteStore::open(home.place.state().path()).unwrap());
        store.fail_claims(Some(StoreError::Io("the disk is out of order".to_owned())));
        let kept = Arc::clone(&store);
        let host = Host::start_on(kept, &home.place, NetworkAccess::Host, Relay::Off, None);
        host.wait_for(&session, "the refusal", |state| {
            // The worker runs and says no.
            matches!(state, ThreadState::Failed { reason } if reason.contains("out of order"))
        });
        (host, store)
    };
    let (host, _) = failing();
    host.stop();
    assert_eq!(home.place.lease(&session), lease);

    let (host, store) = failing();
    store.fail_claims(None);
    let turn = home.provider.next_turn();
    assert!(turn.request.contains(PROMPT), "{}", turn.request);
    turn.finish(ANSWER);
    host.wait_idle(&session);
    host.stop();
}

/// Stopping a thread also ends the wait for a worker that does not come.
#[test]
fn a_thread_that_is_not_continued_can_be_stopped() {
    let home = Home::new();
    let host = Host::start(&home.place);
    let (session, _turn) = host.asking(&home);
    host.stop();
    home.set_init(BROKEN_INIT);
    let host = Host::start(&home.place);
    host.wait_for(&session, "the failure", |state| {
        matches!(state, ThreadState::Failed { .. })
    });
    let mut stop = home.command();
    stop.args(["ukai", "thread", "stop", &session]);
    assert!(stop.output().unwrap().status.success());
    host.wait_resting(&session);
    assert_eq!(home.place.lease(&session), None);
    host.stop();
}

/// A worker that hangs is ended. Until then it holds up nobody but its own thread, and that not for
/// good.
#[test_case(false ; "that_nobody_needs")]
#[test_case(true ; "that_a_client_wants")]
fn a_stuck_worker_does_not_hold_up_the_others(is_used: bool) {
    let home = Home::new();
    let store = Arc::new(SqliteStore::open(home.place.state().path()).unwrap());
    let impatient = Pace {
        patience: Duration::from_secs(2),
        ..Pace::default()
    };
    let host = Host::start_paced(
        store,
        &home.place,
        NetworkAccess::Host,
        Relay::Off,
        None,
        impatient,
    );
    // The daemon goes through them in this order.
    let mut threads = [host.thread(&home), host.thread(&home)];
    threads.sort();
    let [stuck, other] = &threads;
    for session in &threads {
        host.wait_idle(session);
    }
    let pid = host.pid(stuck);
    signal(pid, libc::SIGSTOP);
    // Until then it may still take the prompt.
    poll_until("every thread of it to stop", || is_paused(pid));
    if is_used {
        let refused = smol::block_on(host.threads.prompt(stuck, PROMPT.to_owned())).unwrap_err();
        assert!(refused.to_string().contains(STUCK), "{refused}");
        let mut stop = home.command();
        stop.args(["ukai", "thread", "stop", stuck]);
        assert!(stop.output().unwrap().status.success());
    } else {
        host.pass(IDLE_LIMIT);
        host.wait_resting(other);
    }
    host.wait_resting(stuck);
    assert!(!is_running(pid));

    host.prompt(stuck, "and now?");
    home.provider.next_turn().finish(ANSWER);
    host.wait_idle(stuck);
    host.stop();
}

/// Its user never said yes to a turn on another one.
#[test]
fn a_thread_does_not_start_on_another_model_than_the_chosen_one() {
    let home = Home::new();
    let host = Host::start(&home.place);
    let mut start = home.command();
    start.args(["ukai", "thread", "start", "--model", "mokc/slow", PROMPT]);
    let started = start.output().unwrap();
    let told = String::from_utf8(started.stderr).unwrap();
    assert!(
        !started.status.success() && told.contains("mokc/slow"),
        "{told}"
    );
    assert!(host.threads.list().is_empty() && !home.provider.has_turn());
    host.stop();
}

/// Nobody could be asked, so whoever looks at the thread is told what it goes without.
#[test]
fn a_thread_says_that_its_folder_is_not_trusted() {
    const SAYS: &str = "makima trust add";
    let home = Home::new();
    let config = home.place.project().join(".makima");
    fs::create_dir(&config).unwrap();
    fs::write(config.join("mcp.toml"), "").unwrap();
    let host = Host::start(&home.place);
    let session = host.thread(&home);
    let told = |phone: &Client| {
        phone.wait_for("what it goes without", |message| {
            message.to_string().contains(SAYS)
        });
    };
    told(&host.attach(&session));
    host.pass(IDLE_LIMIT);
    host.wait_resting(&session);
    told(&host.attach(&session));
    host.stop();
}

/// It gets no chance to end them itself.
#[cfg(target_os = "linux")]
#[test]
fn a_killed_worker_leaves_no_tool_behind() {
    let home = Home::new();
    home.set_init(YOLO);
    let host = Host::start(&home.place);
    let (session, turn) = host.asking(&home);
    let command = "echo $$ > pid.new && mv pid.new pid && exec sleep 1000";
    turn.call("bash", &json!({ "command": command }));
    let pid_file = home.place.project().join("pid");
    poll_until("the tool to run", || pid_file.exists());
    let tool: u32 = fs::read_to_string(pid_file)
        .unwrap()
        .trim()
        .parse()
        .unwrap();

    signal(host.pid(&session), libc::SIGKILL);

    poll_until("the tool to end", || !is_running(tool));
    host.stop();
}

#[test]
fn a_crashed_worker_is_replaced_by_the_next_client() {
    let home = Home::new();
    let host = Host::start(&home.place);
    let (session, turn) = host.asking(&home);
    host.crash(&session, &turn);
    // The daemon makes up for one crash by itself, and not for a second one so soon.
    let turn = home.provider.next_turn();
    host.wait_working(&session);
    let crashed = host.crash(&session, &turn);
    host.wait_for(
        &session,
        "the crash",
        |state| matches!(state, ThreadState::Failed { reason } if reason.contains('9')),
    );
    let phone = host.attach(&session);
    host.prompt(&session, PROMPT);
    home.provider.next_turn().finish(ANSWER);
    phone.wait_for_record(ANSWER);
    assert_ne!(host.pid(&session), crashed);
    host.stop();
}

/// Nobody knows of the thread, so its worker has to go.
#[test]
fn a_thread_that_cannot_be_recorded_leaves_no_worker() {
    if !can_look_into_workers() {
        return;
    }
    let home = Home::new();
    let host = Host::start(&home.place);
    let store = UkaiStore::open(&home.place.ukai()).unwrap();
    store.fail_owning_sessions(true).unwrap();
    assert!(host.try_thread(&home.place).is_err());
    assert!(host.threads.list().is_empty());
    poll_until("the worker to leave", || {
        processes_in(&home.place.0).is_empty()
    });

    store.fail_owning_sessions(false).unwrap();
    host.thread(&home);
    host.stop();
}

#[test]
fn models() {
    let home = Home::new();
    let host = Host::start(&home.place);
    let list = |refresh| smol::block_on(host.threads.models(refresh));
    let listed = list(false).unwrap();
    let mock = listed
        .iter()
        .find(|entry| entry.model.to_string() == "mock/slow");
    assert!(mock.is_some(), "{listed:?}");

    // No worker starts from here on.
    home.set_init(BROKEN_INIT);
    assert_eq!(list(false).unwrap(), listed);
    let refused = list(true).unwrap_err().to_string();
    assert!(refused.contains("init is broken"), "{refused}");
    host.pass(MODELS_LIFETIME);
    assert_eq!(
        list(false).unwrap(),
        listed,
        "an old list is better than none"
    );

    let providers = home.place.config().join("providers.toml");
    let before = fs::read_to_string(&providers).unwrap();
    fs::write(&providers, before.replace("slow", "fast")).unwrap();
    home.set_init("");
    let listed = list(false).unwrap();
    assert!(
        listed
            .iter()
            .any(|entry| entry.model.to_string() == "mock/fast")
    );

    fs::write(&providers, &before).unwrap();
    assert_eq!(list(false).unwrap(), listed, "they were listed just now");
    let logins = home.place.state().path().join(AUTH_DIR);
    fs::create_dir_all(&logins).unwrap();
    fs::write(logins.join("mock.json"), "{}").unwrap();
    let listed = list(false).unwrap();
    assert!(
        listed
            .iter()
            .any(|entry| entry.model.to_string() == "mock/slow"),
        "somebody logged in: {listed:?}"
    );
    assert!(
        host.threads.list().is_empty(),
        "listing models is no thread"
    );
    host.stop();
}

#[test]
fn a_machine_without_a_provider_starts_no_thread() {
    let home = Home::without_provider();
    let host = Host::start(&home.place);
    let refused = host.try_thread(&home.place).unwrap_err().to_string();
    assert!(refused.starts_with(NO_PROVIDER), "{refused}");
    assert!(host.threads.list().is_empty());
    host.stop();
}

#[test]
fn a_thread_that_cannot_start_says_why() {
    let home = Home::new();
    let host = Host::start_with(&home.place, NetworkAccess::None);
    let refused = host.try_thread(&home.place).unwrap_err();
    assert!(matches!(refused, ThreadError::Spec { .. }), "{refused}");
    host.stop();

    let host = Host::start(&home.place);
    let session = host.thread(&home);
    host.pass(IDLE_LIMIT);
    host.wait_resting(&session);
    fs::remove_dir(home.place.project()).unwrap();
    let refused = smol::block_on(host.threads.prompt(&session, PROMPT.to_owned())).unwrap_err();
    let ThreadError::NotSent(missing) = refused else {
        panic!("{refused}");
    };
    assert!(matches!(*missing, ThreadError::MissingFolder(path) if path == home.place.project()));
    assert!(matches!(
        host.info(&session).state,
        ThreadState::Failed { .. }
    ));
    host.stop();
}
