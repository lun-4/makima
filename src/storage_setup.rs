//! Picks and opens the store a process runs on, once per entry point and
//! before anything reads the state dir, then installs it so every
//! `StateDir::store()` call in the process resolves to it.
//!
//! The choice is `--storage-server`, else `MAKIMA_STORAGE_SERVER`, else
//! `auto`: the local `makima.db`, unless the state dir is a shared mount or a
//! `storage-server.json` written on another machine points at the host's
//! `makima storage serve`.

use std::env;
use std::fmt;
use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};

use color_eyre::Result;
use color_eyre::eyre::{Context, bail, eyre};
use makima_storage::StateDir;
use makima_storage::lock::{Lock, LockError};
use makima_storage::sessions::SESSIONS_DIR;
use makima_storage::spending::{self, Spending};
use makima_storage::store::import::{ImportSummary, import_legacy, import_report_lines};
use makima_storage::store::import_state::StateImportOutcome;
use makima_storage::store::netfs::{UNKNOWN_MOUNT_WARNING, probe};
use makima_storage::store::{self, SqliteStore, Store, StoreError, StoreStatus, sqlite};
use makima_store_remote::discovery::{
    self, Discovery, DiscoveryFile, HostId, SERVER_LOCK_FILE, STORAGE_TOKEN_ENV, ServerLock,
    classify,
};
use makima_store_remote::protocol::STORE_PATH;
use makima_store_remote::{Endpoint, Rediscover, RemoteStore};
use tracing::{info, warn};

pub const STORAGE_SERVER_ENV: &str = "MAKIMA_STORAGE_SERVER";
static OWNED_TOKEN: OnceLock<String> = OnceLock::new();
const AUTO: &str = "auto";
const OFF: &str = "off";
const WS_SCHEME: &str = "ws://";
const LOG_EXTENSION: &str = "jsonl";
pub const INVALID_SELECTION_ERR: &str = "expected auto, off or a ws:// url";
pub const WRONG_STORE_PATH_ERR: &str = "a storage server only serves";
pub const PENDING_JSONL_WARNING: &str =
    "sessions are not migrated yet; they will be migrated when makima runs on the host";
const UNCOUNTED_JSONL_WARNING: &str =
    "sessions are not migrated yet and are not counted; the next start of makima migrates them";
const UNAVAILABLE_WARNING: &str =
    "sessions are being migrated by another makima and are not counted";
pub const SKIPPED_WARNING: &str = "sessions are still open in another makima and were not migrated yet; the next start retries them";
pub const STATE_IMPORT_WARNING: &str = "state file was not migrated";
pub const STATE_ARCHIVE_WARNING: &str =
    "state file was migrated but could not be archived; the next start moves it again";
pub const FAILED_WARNING: &str = "was not migrated and stays in sessions/";
pub const OFF_FOREIGN_ERR: &str =
    "--storage-server off, but a storage server on another machine shares this state dir";
pub const OFF_FOREIGN_HINT: &str =
    "if that server is gone for good, delete storage-server.json from the state dir";
pub const NO_TOKEN_ERR: &str = "no token for the storage server: set MAKIMA_STORAGE_TOKEN";
pub const OWNED_WITHOUT_URL_ERR: &str =
    "a worker of a daemon needs the url of its store in --storage-server";
pub const UNREADABLE_DISCOVERY_ERR: &str = "cannot read the storage server file";
pub const UNREADABLE_DISCOVERY_LOCAL: &str = "so this makima uses the local makima.db; if a storage server on another machine shares this state dir, make the file readable or pass --storage-server";
pub const UNREACHABLE_HINT: &str =
    "start `makima storage serve` on the host again, or choose a store with --storage-server";
pub const STALE_DISCOVERY_HINT: &str = "if no host serves this state dir anymore, delete";
const DISCONNECTED_LOG: &str = "storage disconnected";
const RECONNECTED_LOG: &str = "storage reconnected";

/// The `--storage-server` / `MAKIMA_STORAGE_SERVER` value.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum StorageServer {
    #[default]
    Auto,
    Off,
    Url(String),
}

impl fmt::Display for StorageServer {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Auto => AUTO,
            Self::Off => OFF,
            Self::Url(url) => url,
        })
    }
}

pub fn parse_storage_server(value: &str) -> Result<StorageServer, String> {
    match value {
        AUTO => Ok(StorageServer::Auto),
        OFF => Ok(StorageServer::Off),
        url => store_url(url).map(StorageServer::Url),
    }
}

/// A `ws://host:port` url, with the store path added when it has none: the
/// server answers no other path.
fn store_url(value: &str) -> Result<String, String> {
    let rest = value
        .strip_prefix(WS_SCHEME)
        .filter(|rest| !rest.is_empty())
        .ok_or_else(|| format!("{INVALID_SELECTION_ERR}, got '{value}'"))?;
    let (authority, path) = rest.split_at(rest.find('/').unwrap_or(rest.len()));
    match path {
        "" | "/" => Ok(format!("{WS_SCHEME}{authority}{STORE_PATH}")),
        STORE_PATH => Ok(value.to_owned()),
        _ => Err(format!(
            "{WRONG_STORE_PATH_ERR} {WS_SCHEME}{authority}{STORE_PATH}, got '{value}'"
        )),
    }
}

/// The flag wins over the environment, which wins over `auto`.
pub fn select(flag: Option<StorageServer>, env: Option<&str>) -> Result<StorageServer> {
    if let Some(flag) = flag {
        return Ok(flag);
    }
    match env.filter(|value| !value.is_empty()) {
        Some(value) => {
            parse_storage_server(value).map_err(|error| eyre!("{STORAGE_SERVER_ENV}: {error}"))
        }
        None => Ok(StorageServer::Auto),
    }
}

pub fn select_from_env(flag: Option<StorageServer>) -> Result<StorageServer> {
    select(flag, env::var(STORAGE_SERVER_ENV).ok().as_deref())
}

pub struct StoreSetup {
    /// Shown with the other startup warnings.
    pub warnings: Vec<String>,
    pub remote: bool,
}

/// What decides the store besides the selection.
struct Host {
    shared: Option<String>,
    /// Why the state dir's filesystem could not be told; it counts as local.
    unknown_mount: Option<String>,
    token: Option<String>,
    id: HostId,
}

impl Host {
    fn detect(dir: &StateDir) -> Result<Self> {
        let (shared, unknown_mount) = match probe(dir.path()) {
            Ok(shared) => (shared, None),
            Err(error) => (None, Some(error.to_string())),
        };
        Ok(Self {
            shared,
            unknown_mount,
            token: env::var(STORAGE_TOKEN_ENV)
                .ok()
                .filter(|token| !token.is_empty()),
            id: HostId::current().context("identify this host")?,
        })
    }
}

enum Found {
    File(DiscoveryFile, Discovery),
    Unreadable(io::Error),
}

/// What reading the store of another makima may do to its files.
#[derive(Clone, Copy, PartialEq)]
enum Access {
    ReadOnly,
    ReadWrite,
}

enum Mode {
    /// With the warning the choice leaves, if any.
    Local(Option<String>),
    Remote {
        url: String,
        token: String,
        from: Option<PathBuf>,
    },
}

/// Opens and installs the store for `state_dir`. Progress for the user goes
/// to `report`, never to stdout, which is a protocol stream in ACP and SDK
/// mode.
pub fn open_store(
    selection: &StorageServer,
    state_dir: &StateDir,
    report: &mut dyn Write,
) -> Result<StoreSetup> {
    fs::create_dir_all(state_dir.path())
        .with_context(|| format!("create {}", state_dir.path().display()))?;
    let host = Host::detect(state_dir)?;
    open_store_on(selection, state_dir, &host, report)
}

/// Takes the token of the daemon's store, which the daemon says first on stdin. In a sandbox no
/// command of an agent can look for it in this process.
pub fn take_owned_token() -> io::Result<()> {
    let mut line = String::new();
    io::stdin().read_line(&mut line)?;
    let token = line.trim_end();
    if !token.is_empty() {
        OWNED_TOKEN.get_or_init(|| token.to_owned());
    }
    #[cfg(target_os = "linux")]
    if is_in_pid_namespace() {
        // SAFETY: only sets a flag of this process
        if unsafe { libc::prctl(libc::PR_SET_DUMPABLE, 0, 0, 0, 0) } != 0 {
            return Err(io::Error::last_os_error());
        }
    }
    Ok(())
}

/// Without one of its own, a command could look into the daemon just as well, and whoever debugs
/// makima may want to look into its workers.
#[cfg(target_os = "linux")]
fn is_in_pid_namespace() -> bool {
    /// `PROC_PID_INIT_INO` of the kernel.
    const OF_THE_MACHINE: &str = "pid:[4026531836]";
    fs::read_link("/proc/self/ns/pid").is_ok_and(|it| it.as_os_str() != OF_THE_MACHINE)
}

/// The store that the daemon of a worker serves. It is not looked for again once
/// the connection is lost: a worker that got back to it would write to sessions
/// that other workers continue by then.
pub fn open_owned_store(selection: &StorageServer, state_dir: &StateDir) -> Result<Arc<dyn Store>> {
    let StorageServer::Url(url) = selection else {
        bail!(OWNED_WITHOUT_URL_ERR);
    };
    let token = OWNED_TOKEN.get().ok_or_else(|| eyre!(NO_TOKEN_ERR))?;
    let store: Arc<dyn Store> = Arc::new(RemoteStore::connect_once(url, token)?);
    store::install(state_dir, Arc::clone(&store));
    Ok(store)
}

/// What the sessions in the store of {state_dir} spent, and warnings to show.
/// Unlike [`open_store`] this neither opens the store for the process nor
/// changes or creates a file.
pub fn read_spending(
    selection: &StorageServer,
    state_dir: &StateDir,
) -> Result<(Spending, Vec<String>)> {
    if !state_dir.path().exists() && !matches!(selection, StorageServer::Url(_)) {
        return Ok(Default::default());
    }
    let host = Host::detect(state_dir)?;
    let found = discover(state_dir, &host, Access::ReadOnly);
    let mut warnings = Vec::new();
    let spending = match choose(selection, state_dir, &host, found)? {
        Mode::Local(warning) => {
            warnings.extend(warning);
            let pending = pending_logs(state_dir);
            if pending > 0 {
                warnings.push(format!("{pending} {UNCOUNTED_JSONL_WARNING}"));
            }
            sqlite::read_spending(state_dir.path())?
        }
        Mode::Remote { url, token, from } => {
            let remote = connect(&url, &token, from.as_deref(), Box::new(|| None))?;
            spending::read_store(&remote)?
        }
    };
    if spending.unavailable > 0 {
        warnings.push(format!("{} {UNAVAILABLE_WARNING}", spending.unavailable));
    }
    Ok((spending, warnings))
}

/// [`open_store`] for entry points without a startup warnings view: its
/// warnings go to stderr with its report.
pub fn open_store_or_warn(selection: &StorageServer, state_dir: &StateDir) -> Result<StoreSetup> {
    let mut stderr = io::stderr();
    let setup = open_store(selection, state_dir, &mut stderr)?;
    write_warnings(&setup.warnings, &mut stderr)?;
    Ok(setup)
}

/// Writes startup warnings to a report stream, for entry points without a
/// startup warnings view.
pub fn write_warnings(warnings: &[String], report: &mut dyn Write) -> io::Result<()> {
    for warning in warnings {
        writeln!(report, "warning: {warning}")?;
    }
    Ok(())
}

fn open_store_on(
    selection: &StorageServer,
    state_dir: &StateDir,
    host: &Host,
    report: &mut dyn Write,
) -> Result<StoreSetup> {
    let found = discover(state_dir, host, Access::ReadWrite);
    match choose(selection, state_dir, host, found)? {
        Mode::Local(warning) => {
            let local = store::local(state_dir)?;
            let mount = host
                .unknown_mount
                .as_ref()
                .map(|error| format!("{UNKNOWN_MOUNT_WARNING}: {error}"));
            let warnings = mount
                .into_iter()
                .chain(warning)
                .chain(import(&local, state_dir, report)?)
                .collect();
            Ok(StoreSetup {
                warnings,
                remote: false,
            })
        }
        Mode::Remote { url, token, from } => {
            let fixed = match selection {
                StorageServer::Url(url) => Some((url.clone(), host.token.clone())),
                _ => None,
            };
            let rediscover = rediscoverer(state_dir.clone(), fixed);
            open_remote(state_dir, &url, &token, from.as_deref(), rediscover)
        }
    }
}

/// Imports the legacy logs and state files, printing progress to `report`;
/// returns the startup warnings the import left.
pub fn import(store: &SqliteStore, dir: &StateDir, report: &mut dyn Write) -> Result<Vec<String>> {
    let summary = import_legacy(store, dir, &mut |event| {
        let _ = writeln!(report, "{}", event.line());
    })?;
    for line in import_report_lines(&summary) {
        writeln!(report, "{line}")?;
    }
    Ok(import_warnings(&summary))
}

fn import_warnings(summary: &ImportSummary) -> Vec<String> {
    let skipped = (!summary.skipped.is_empty()).then(|| {
        format!(
            "{} {SKIPPED_WARNING}: {}",
            summary.skipped.len(),
            summary.skipped.join(", ")
        )
    });
    let failed = summary.failed.iter().map(|failure| {
        format!(
            "session {} {FAILED_WARNING}: {}",
            failure.session_id, failure.error
        )
    });
    let state = summary.state.iter().filter_map(|outcome| match outcome {
        StateImportOutcome::Failed { file, error } => {
            Some(format!("{STATE_IMPORT_WARNING}: {file}: {error}"))
        }
        StateImportOutcome::NotArchived { file, error } => {
            Some(format!("{STATE_ARCHIVE_WARNING}: {file}: {error}"))
        }
        StateImportOutcome::Imported { .. } => None,
    });
    skipped.into_iter().chain(failed).chain(state).collect()
}

/// The server file, classified. The server lock is only probed on a local
/// filesystem, and a stale file is removed while that probe holds it, unless
/// {access} forbids to change files. A lock file that is not there is free.
fn discover(dir: &StateDir, host: &Host, access: Access) -> Option<Found> {
    let file = match discovery::read(dir) {
        Ok(None) => return None,
        Ok(Some(file)) => file,
        Err(error) => return Some(Found::Unreadable(error)),
    };
    if host.shared.is_some() {
        let kind = classify(&file, &host.id, ServerLock::Unknown);
        return Some(Found::File(file, kind));
    }
    let lock_file = dir.path().join(SERVER_LOCK_FILE);
    let probe = (access == Access::ReadWrite || lock_file.exists())
        .then(|| Lock::acquire(&lock_file))
        .transpose();
    let lock = match &probe {
        Ok(_) => ServerLock::Free,
        Err(LockError::Held { .. }) => ServerLock::Held,
        Err(_) => ServerLock::Unknown,
    };
    let kind = classify(&file, &host.id, lock);
    if kind == Discovery::Stale && access == Access::ReadWrite && probe.is_ok() {
        match discovery::remove(dir) {
            Ok(()) => info!(
                url = file.url,
                pid = file.pid,
                "removed a stale storage server file"
            ),
            Err(error) => warn!(%error, "stale storage server file not removed"),
        }
        return None;
    }
    Some(Found::File(file, kind))
}

fn choose(
    selection: &StorageServer,
    dir: &StateDir,
    host: &Host,
    found: Option<Found>,
) -> Result<Mode> {
    let path = discovery::path(dir);
    match selection {
        StorageServer::Url(url) => {
            let file_token = match found {
                Some(Found::File(file, _)) => Some(file.token),
                _ => None,
            };
            let token = host
                .token
                .clone()
                .or(file_token)
                .ok_or_else(|| eyre!("{NO_TOKEN_ERR} or make {} readable", path.display()))?;
            Ok(Mode::Remote {
                url: url.clone(),
                token,
                from: None,
            })
        }
        StorageServer::Off => {
            if let Some(fstype) = &host.shared {
                return Err(shared_mount_error(dir, fstype));
            }
            if let Some(Found::File(file, Discovery::Foreign)) = found {
                bail!(
                    "{OFF_FOREIGN_ERR}: {} names {}; {OFF_FOREIGN_HINT}",
                    path.display(),
                    file.url
                );
            }
            Ok(Mode::Local(None))
        }
        StorageServer::Auto => match (found, &host.shared) {
            (Some(Found::File(file, kind)), shared)
                if kind == Discovery::Foreign || shared.is_some() =>
            {
                Ok(Mode::Remote {
                    url: file.url,
                    token: file.token,
                    from: Some(path),
                })
            }
            (Some(Found::Unreadable(error)), Some(_)) => bail!(
                "{UNREADABLE_DISCOVERY_ERR} {}: {error}; pass --storage-server ws://<host>:<port>/v1/store and set {STORAGE_TOKEN_ENV}",
                path.display()
            ),
            (_, Some(fstype)) => Err(shared_mount_error(dir, fstype)),
            // A bind mount or a shared filesystem we cannot recognize looks
            // local, so an unreadable file is told, never skipped silently.
            (Some(Found::Unreadable(error)), None) => Ok(Mode::Local(Some(format!(
                "{UNREADABLE_DISCOVERY_ERR} {}: {error}, {UNREADABLE_DISCOVERY_LOCAL}",
                path.display()
            )))),
            _ => Ok(Mode::Local(None)),
        },
    }
}

fn shared_mount_error(dir: &StateDir, fstype: &str) -> color_eyre::Report {
    StoreError::NetworkFilesystem {
        path: dir.path().display().to_string(),
        fstype: fstype.to_owned(),
    }
    .into()
}

/// Before each reconnect the server file is read again, so a rotated token
/// or a moved server is picked up. An explicit url stays, and so does a
/// token from the environment that came with it.
fn rediscoverer(dir: StateDir, fixed: Option<(String, Option<String>)>) -> Rediscover {
    Box::new(move || {
        let file = discovery::read(&dir).ok().flatten();
        let (fixed_url, env_token) = fixed.clone().unzip();
        let token = env_token
            .flatten()
            .or_else(|| file.as_ref().map(|file| file.token.clone()))?;
        let url = fixed_url.or_else(|| file.map(|file| file.url))?;
        Some(Endpoint { url, token })
    })
}

/// Remote makimas never import: the host does that.
fn open_remote(
    dir: &StateDir,
    url: &str,
    token: &str,
    from: Option<&Path>,
    rediscover: Rediscover,
) -> Result<StoreSetup> {
    let remote = connect(url, token, from, rediscover)?;
    store::install(dir, Arc::new(remote));
    // Not the store itself, which `/rc` swaps for the daemon's.
    log_status_transitions(dir.store()?, url.to_owned());
    let pending = pending_logs(dir);
    Ok(StoreSetup {
        warnings: (pending > 0)
            .then(|| format!("{pending} {PENDING_JSONL_WARNING}"))
            .into_iter()
            .collect(),
        remote: true,
    })
}

fn connect(
    url: &str,
    token: &str,
    from: Option<&Path>,
    rediscover: Rediscover,
) -> Result<RemoteStore> {
    RemoteStore::connect_with(url, token, rediscover).map_err(|error| match from {
        Some(path) => eyre!(
            "{error} (named by {path}); {UNREACHABLE_HINT}; {STALE_DISCOVERY_HINT} {path}",
            path = path.display()
        ),
        None => eyre!(error),
    })
}

fn pending_logs(dir: &StateDir) -> usize {
    fs::read_dir(dir.path().join(SESSIONS_DIR)).map_or(0, |entries| {
        entries
            .filter_map(Result::ok)
            .filter(|entry| {
                entry.file_type().is_ok_and(|kind| kind.is_file())
                    && entry
                        .path()
                        .extension()
                        .is_some_and(|ext| ext == LOG_EXTENSION)
            })
            .count()
    })
}

/// Every mode logs the remote store going away and coming back; the TUI also
/// shows it in its bottom bar.
fn log_status_transitions(store: Arc<dyn Store>, url: String) {
    smol::spawn(async move {
        let mut last = StoreStatus::Connected;
        loop {
            let changed = store.subscribe_status();
            let status = store.status();
            if status != last {
                match status {
                    StoreStatus::Disconnected { since_ms } => {
                        warn!(url, since_ms, "{DISCONNECTED_LOG}")
                    }
                    StoreStatus::Connected => info!(url, "{RECONNECTED_LOG}"),
                }
                last = status;
            }
            changed.await;
        }
    })
    .detach();
}

#[cfg(test)]
pub(crate) mod tests {
    use std::net::TcpListener;
    use std::thread::{self, JoinHandle};
    use std::time::Duration;

    use clap::Parser;
    use makima_domain::id::MakimaId;
    use makima_lua::test_support::REFUSED_ADDR;
    use makima_storage::store::sqlite::DB_FILE;
    use makima_storage::store::{CwdKey, NewSession, RecordIn};
    use makima_store_remote::protocol::{PROTOCOL_VERSION, STORE_PATH, generate_token};
    use makima_store_remote::serve_blocking;
    use smol::channel::{self, Sender};
    use test_case::test_case;

    use super::*;
    use crate::cli::Cli;

    const HOSTNAME: &str = "host";
    const OTHER_HOSTNAME: &str = "vm";
    const BOOT: &str = "boot-1";
    const OTHER_BOOT: &str = "boot-0";
    const SHARED_FSTYPE: &str = "virtiofs";
    const STATE_FILE: &str = "theme";
    const STATE_ERROR: &str = "permission denied";
    const URL: &str = "ws://10.0.0.1:7744/v1/store";
    const ENV_URL: &str = "ws://10.0.0.2:7744/v1/store";
    const LEGACY_PID: &str = "4242";
    const STILL_OPEN: &str = "still open in another makima";
    const UNSUPPORTED_LOG_VERSION: u32 = 99;
    const PENDING_LOGS: usize = 2;
    const ROTATED_TOKEN: &str = "rotated";
    const MOUNT_ERROR: &str = "read /proc/self/mountinfo: permission denied";
    const ENV_TOKEN: &str = "from-env";
    const UNREADABLE_SERVER_FILE: &str = "not json";
    const BARE_URL: &str = "ws://10.0.0.1:7744";
    const SLASH_URL: &str = "ws://10.0.0.1:7744/";
    const SPENDING_CWD: &str = "/work/spending";
    const OTHER_PATH_URL: &str = "ws://10.0.0.1:7744/v2/store";

    pub(crate) fn state_dir(tmp: &tempfile::TempDir) -> StateDir {
        StateDir::from_path(tmp.path().to_path_buf())
    }

    fn host(shared: Option<&str>) -> Host {
        Host {
            shared: shared.map(str::to_owned),
            unknown_mount: None,
            token: None,
            id: HostId {
                hostname: HOSTNAME.to_owned(),
                boot_id: BOOT.to_owned(),
            },
        }
    }

    fn discovery_file(url: &str, token: &str, hostname: &str, boot_id: &str) -> DiscoveryFile {
        DiscoveryFile {
            url: url.to_owned(),
            token: token.to_owned(),
            protocol_version: PROTOCOL_VERSION,
            pid: 1,
            host_id: HostId {
                hostname: hostname.to_owned(),
                boot_id: boot_id.to_owned(),
            },
        }
    }

    /// A storage server on its own state dir, stopped on drop.
    struct TestServer {
        dir: tempfile::TempDir,
        url: String,
        token: String,
        stop: Sender<()>,
        thread: Option<JoinHandle<()>>,
    }

    impl TestServer {
        fn start() -> Self {
            let dir = tempfile::tempdir().unwrap();
            let store = Arc::new(SqliteStore::open(dir.path()).unwrap());
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let url = format!("ws://{}{STORE_PATH}", listener.local_addr().unwrap());
            let token = generate_token();
            let (stop, stopped) = channel::bounded::<()>(1);
            let thread = thread::spawn({
                let token = token.clone();
                move || {
                    serve_blocking(store, listener, token, async move {
                        let _ = stopped.recv().await;
                    })
                    .unwrap();
                }
            });
            Self {
                dir,
                url,
                token,
                stop,
                thread: Some(thread),
            }
        }
    }

    impl Drop for TestServer {
        fn drop(&mut self) {
            self.stop.close();
            if let Some(thread) = self.thread.take() {
                thread.join().unwrap();
            }
        }
    }

    /// Publishes one session with a `usage` record.
    fn spend_in(root: &Path) {
        let store = SqliteStore::open(root).unwrap();
        let id = MakimaId::generate().to_string();
        let lease = store.claim(&id, 1, None).unwrap().unwrap();
        let head = NewSession {
            id: id.clone(),
            cwd: CwdKey::new(SPENDING_CWD),
            parent_id: None,
            model: "{}".to_owned(),
            log_version: 4,
            created_at: 1,
        };
        let record = |kind: &str, payload: String| RecordIn {
            kind: kind.to_owned(),
            payload,
        };
        let records = vec![
            record("header", format!(r#"{{"t":"header","v":4,"id":"{id}","model":{{"provider":"p","id":"m"}},"cwd":"/w","created_at":1}}"#)),
            record("usage", r#"{"t":"usage","token_usage":{},"usage_by_model":[{"provider":"p","id":"m","input":5}]}"#.to_owned()),
        ];
        store.publish_session(&lease, head, 0, records).unwrap();
    }

    fn spending_cwds((spending, warnings): (Spending, Vec<String>)) -> Vec<String> {
        assert_eq!(warnings, Vec::<String>::new());
        let sessions = spending.sessions.into_iter();
        sessions
            .filter(|session| session.spends.len() == 1)
            .map(|session| session.cwd)
            .collect()
    }

    #[test_case(StorageServer::Auto ; "auto")]
    #[test_case(StorageServer::Off ; "off")]
    fn spending_of_an_unused_state_dir_creates_nothing(selection: StorageServer) {
        let tmp = tempfile::tempdir().unwrap();
        let dir = StateDir::from_path(tmp.path().join("makima"));

        let (spending, warnings) = read_spending(&selection, &dir).unwrap();

        assert_eq!((spending, warnings), Default::default());
        assert!(!dir.path().exists());
    }

    #[test]
    fn spending_is_read_from_the_selected_server() {
        let server = TestServer::start();
        spend_in(server.dir.path());
        let tmp = tempfile::tempdir().unwrap();
        let dir = state_dir(&tmp);
        let file = discovery_file(&server.url, &server.token, OTHER_HOSTNAME, BOOT);
        discovery::write(&dir, &file).unwrap();

        let spending = read_spending(&StorageServer::Auto, &dir).unwrap();

        assert_eq!(spending_cwds(spending), [SPENDING_CWD]);
        assert!(!dir.path().join(DB_FILE).exists());
    }

    /// A start of makima would remove the file a crashed server left, and
    /// create the lock file to find out.
    #[test]
    fn reading_spending_leaves_a_stale_server_file_alone() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = state_dir(&tmp);
        spend_in(dir.path());
        let host = HostId::current().unwrap();
        let file = discovery_file(URL, ENV_TOKEN, &host.hostname, &host.boot_id);
        discovery::write(&dir, &file).unwrap();

        let spending = read_spending(&StorageServer::Auto, &dir).unwrap();

        assert_eq!(spending_cwds(spending), [SPENDING_CWD]);
        assert!(discovery::read(&dir).unwrap().is_some());
        assert!(!dir.path().join(SERVER_LOCK_FILE).exists());
    }

    #[test]
    fn logs_that_wait_for_the_migration_are_told_not_migrated() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = state_dir(&tmp);
        let log = plant_log(&dir, &MakimaId::generate().to_string());

        let (spending, warnings) = read_spending(&StorageServer::Auto, &dir).unwrap();

        assert_eq!(spending, Spending::default());
        assert_eq!(warnings, [format!("1 {UNCOUNTED_JSONL_WARNING}")]);
        assert!(log.exists() && !dir.path().join(DB_FILE).exists());
    }

    fn plant_log(dir: &StateDir, id: &str) -> PathBuf {
        let sessions = dir.path().join(SESSIONS_DIR);
        fs::create_dir_all(&sessions).unwrap();
        let log = sessions.join(format!("{id}.{LOG_EXTENSION}"));
        fs::write(
            &log,
            format!(
                "{{\"t\":\"header\",\"v\":4,\"id\":\"{id}\",\"model\":\"m\",\"cwd\":\"/p\",\"created_at\":1}}\n"
            ),
        )
        .unwrap();
        log
    }

    #[test]
    fn open_store_installs_the_local_store() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = state_dir(&tmp);

        let setup =
            open_store_on(&StorageServer::Auto, &dir, &host(None), &mut Vec::new()).unwrap();

        assert!(setup.warnings.is_empty());
        assert!(!setup.remote);
        assert!(tmp.path().join(DB_FILE).exists());
        assert!(
            dir.store()
                .unwrap()
                .list(&Default::default())
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn local_store_opens_once_per_root() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = state_dir(&tmp);
        let lazy = dir.store().unwrap();

        for _ in 0..2 {
            open_store_on(&StorageServer::Auto, &dir, &host(None), &mut Vec::new()).unwrap();
        }

        assert!(Arc::ptr_eq(&lazy, &dir.store().unwrap()));
        let local: Arc<dyn Store> = store::local(&dir).unwrap();
        let swap = dir.swap_store().unwrap();
        let hold = swap.hold(Duration::ZERO).unwrap();
        assert!(Arc::ptr_eq(&hold.store(), &local));
    }

    #[test]
    fn open_store_reports_to_sink() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = state_dir(&tmp);
        let id = MakimaId::generate().to_string();
        plant_log(&dir, &id);
        let mut report = Vec::new();

        open_store_on(&StorageServer::Auto, &dir, &host(None), &mut report).unwrap();

        let summary = ImportSummary {
            imported: 1,
            ..ImportSummary::default()
        };
        let mut expected = vec![
            "migrating 1 sessions to makima.db...".to_owned(),
            format!("[1/1] {id}"),
        ];
        expected.extend(import_report_lines(&summary));
        assert_eq!(
            String::from_utf8(report)
                .unwrap()
                .lines()
                .collect::<Vec<_>>(),
            expected
        );
        assert!(dir.store().unwrap().journal_head(&id).unwrap().is_some());
    }

    #[test]
    fn tui_startup_warns_about_skipped_sessions() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = state_dir(&tmp);
        let id = MakimaId::generate().to_string();
        let log = plant_log(&dir, &id);
        let lock = log.with_extension("lock");
        fs::write(&lock, LEGACY_PID).unwrap();

        let setup =
            open_store_on(&StorageServer::Auto, &dir, &host(None), &mut Vec::new()).unwrap();

        assert_eq!(setup.warnings, [format!("1 {SKIPPED_WARNING}: {id}")]);
        assert!(log.exists());
    }

    #[test_case(StateImportOutcome::Failed { file: STATE_FILE, error: STATE_ERROR.to_owned() }, STATE_IMPORT_WARNING ; "not_imported")]
    #[test_case(StateImportOutcome::NotArchived { file: STATE_FILE, error: STATE_ERROR.to_owned() }, STATE_ARCHIVE_WARNING ; "imported_not_archived")]
    fn state_import_warning_names_what_failed(outcome: StateImportOutcome, warning: &str) {
        let summary = ImportSummary {
            state: vec![outcome],
            ..ImportSummary::default()
        };

        assert_eq!(
            import_warnings(&summary),
            [format!("{warning}: {STATE_FILE}: {STATE_ERROR}")]
        );
    }

    fn endpoint(url: &str, token: &str) -> Endpoint {
        Endpoint {
            url: url.into(),
            token: token.into(),
        }
    }

    #[test_case(true, None => Some(endpoint(URL, ROTATED_TOKEN)); "auto_takes_the_server_file")]
    #[test_case(true, Some((ENV_URL, None)) => Some(endpoint(ENV_URL, ROTATED_TOKEN)); "explicit_url_stays")]
    #[test_case(true, Some((ENV_URL, Some(ENV_TOKEN))) => Some(endpoint(ENV_URL, ENV_TOKEN)); "env_token_stays")]
    #[test_case(false, None => None; "no_server_file_keeps_the_endpoint")]
    fn rediscover_rereads_the_server_file(
        file: bool,
        fixed: Option<(&str, Option<&str>)>,
    ) -> Option<Endpoint> {
        let tmp = tempfile::tempdir().unwrap();
        let dir = state_dir(&tmp);
        let mut rediscover = rediscoverer(
            dir.clone(),
            fixed.map(|(url, token)| (url.to_owned(), token.map(str::to_owned))),
        );
        if file {
            discovery::write(
                &dir,
                &discovery_file(URL, ROTATED_TOKEN, OTHER_HOSTNAME, BOOT),
            )
            .unwrap();
        }

        rediscover()
    }

    #[test]
    fn startup_warns_when_the_mount_cannot_be_told() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = state_dir(&tmp);
        let host = Host {
            unknown_mount: Some(MOUNT_ERROR.to_owned()),
            ..host(None)
        };

        let setup = open_store_on(&StorageServer::Auto, &dir, &host, &mut Vec::new()).unwrap();

        assert_eq!(
            setup.warnings,
            [format!("{UNKNOWN_MOUNT_WARNING}: {MOUNT_ERROR}")]
        );
    }

    #[test]
    fn startup_warns_about_failed_sessions() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = state_dir(&tmp);
        let id = MakimaId::generate().to_string();
        let log = dir
            .path()
            .join(SESSIONS_DIR)
            .join(format!("{id}.{LOG_EXTENSION}"));
        fs::create_dir_all(log.parent().unwrap()).unwrap();
        fs::write(
            &log,
            format!("{{\"t\":\"header\",\"v\":{UNSUPPORTED_LOG_VERSION},\"id\":\"{id}\",\"model\":\"m\",\"cwd\":\"/p\",\"created_at\":1}}\n"),
        )
        .unwrap();

        let setup =
            open_store_on(&StorageServer::Auto, &dir, &host(None), &mut Vec::new()).unwrap();

        assert_eq!(
            setup.warnings,
            [format!(
                "session {id} {FAILED_WARNING}: log format v{UNSUPPORTED_LOG_VERSION} cannot be imported"
            )]
        );
        assert!(log.exists());
    }

    #[test]
    fn skipped_session_is_reported_once_on_stderr() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = state_dir(&tmp);
        let skipped = MakimaId::generate().to_string();
        let log = plant_log(&dir, &skipped);
        fs::write(log.with_extension("lock"), LEGACY_PID).unwrap();
        plant_log(&dir, &MakimaId::generate().to_string());
        let mut report = Vec::new();

        let setup = open_store_on(&StorageServer::Auto, &dir, &host(None), &mut report).unwrap();
        write_warnings(&setup.warnings, &mut report).unwrap();

        let report = String::from_utf8(report).unwrap();
        assert_eq!(report.matches(STILL_OPEN).count(), 1);
        assert!(report.contains(&format!("{SKIPPED_WARNING}: {skipped}")));
    }

    #[test_case(None, None => StorageServer::Auto; "nothing_is_auto")]
    #[test_case(None, Some("") => StorageServer::Auto; "empty_env_is_auto")]
    #[test_case(None, Some(OFF) => StorageServer::Off; "env_applies")]
    #[test_case(None, Some(ENV_URL) => StorageServer::Url(ENV_URL.to_owned()); "env_url")]
    #[test_case(Some(StorageServer::Auto), Some(OFF) => StorageServer::Auto; "flag_beats_env")]
    #[test_case(Some(StorageServer::Url(URL.to_owned())), Some(ENV_URL) => StorageServer::Url(URL.to_owned()); "flag_url_beats_env_url")]
    fn select_store_precedence(flag: Option<StorageServer>, env: Option<&str>) -> StorageServer {
        select(flag, env).unwrap()
    }

    #[test]
    fn invalid_env_selection_names_the_variable() {
        let error = select(None, Some("http://x")).unwrap_err().to_string();
        assert!(error.starts_with(STORAGE_SERVER_ENV), "{error}");
        assert!(error.contains(INVALID_SELECTION_ERR), "{error}");
    }

    #[test_case(&[] => Some(None); "absent")]
    #[test_case(&["--storage-server", AUTO] => Some(Some(StorageServer::Auto)); "auto")]
    #[test_case(&["--storage-server", OFF] => Some(Some(StorageServer::Off)); "off")]
    #[test_case(&["--storage-server", URL] => Some(Some(StorageServer::Url(URL.to_owned()))); "ws_url")]
    #[test_case(&["sessions", "--json", "--storage-server", OFF] => Some(Some(StorageServer::Off)); "global_after_subcommand")]
    #[test_case(&["--storage-server", "wss://x/v1/store"] => None; "tls_url_is_invalid")]
    #[test_case(&["--storage-server", "ws://"] => None; "bare_scheme_is_invalid")]
    #[test_case(&["--storage-server", "on"] => None; "unknown_word_is_invalid")]
    #[test_case(&["--storage-server", BARE_URL] => Some(Some(StorageServer::Url(URL.to_owned()))); "bare_host_gets_the_store_path")]
    #[test_case(&["--storage-server", SLASH_URL] => Some(Some(StorageServer::Url(URL.to_owned()))); "root_path_gets_the_store_path")]
    #[test_case(&["--storage-server", OTHER_PATH_URL] => None; "other_path_is_invalid")]
    fn storage_server_flag_parses(args: &[&str]) -> Option<Option<StorageServer>> {
        Cli::try_parse_from(std::iter::once("makima").chain(args.iter().copied()))
            .ok()
            .map(|cli| cli.storage_server)
    }

    #[test_case(StorageServer::Off; "off")]
    #[test_case(StorageServer::Auto; "auto_without_server_file")]
    fn shared_mount_without_server_is_refused(selection: StorageServer) {
        let tmp = tempfile::tempdir().unwrap();
        let dir = state_dir(&tmp);

        let error = open_store_on(
            &selection,
            &dir,
            &host(Some(SHARED_FSTYPE)),
            &mut Vec::new(),
        )
        .err()
        .unwrap();

        assert!(matches!(
            error.downcast_ref::<StoreError>(),
            Some(StoreError::NetworkFilesystem { fstype, .. }) if fstype == SHARED_FSTYPE
        ));
        assert!(!tmp.path().join(DB_FILE).exists());
    }

    #[test]
    fn off_on_shared_mount_is_refused() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = state_dir(&tmp);
        discovery::write(&dir, &discovery_file(URL, "token", HOSTNAME, BOOT)).unwrap();

        let error = open_store_on(
            &StorageServer::Off,
            &dir,
            &host(Some(SHARED_FSTYPE)),
            &mut Vec::new(),
        )
        .err()
        .unwrap();

        assert!(matches!(
            error.downcast_ref::<StoreError>(),
            Some(StoreError::NetworkFilesystem { .. })
        ));
    }

    #[test]
    fn off_with_foreign_server_is_refused() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = state_dir(&tmp);
        discovery::write(&dir, &discovery_file(URL, "token", OTHER_HOSTNAME, BOOT)).unwrap();

        let error = open_store_on(&StorageServer::Off, &dir, &host(None), &mut Vec::new())
            .err()
            .unwrap()
            .to_string();

        assert!(error.starts_with(OFF_FOREIGN_ERR), "{error}");
        assert!(error.ends_with(OFF_FOREIGN_HINT), "{error}");
        assert!(OFF_FOREIGN_HINT.contains(discovery::DISCOVERY_FILE));
        assert!(!tmp.path().join(DB_FILE).exists());
    }

    #[test_case(None; "local_filesystem")]
    #[test_case(Some(SHARED_FSTYPE); "shared_mount")]
    fn foreign_discovery_selects_remote(shared: Option<&str>) {
        let tmp = tempfile::tempdir().unwrap();
        let dir = state_dir(&tmp);
        let server = TestServer::start();
        discovery::write(
            &dir,
            &discovery_file(&server.url, &server.token, OTHER_HOSTNAME, BOOT),
        )
        .unwrap();

        let setup =
            open_store_on(&StorageServer::Auto, &dir, &host(shared), &mut Vec::new()).unwrap();

        assert!(setup.remote);
        assert!(!tmp.path().join(DB_FILE).exists());
        assert!(
            dir.store()
                .unwrap()
                .list(&Default::default())
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn explicit_url_uses_the_env_token() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = state_dir(&tmp);
        let server = TestServer::start();
        let mut host = host(None);
        host.token = Some(server.token.clone());

        let setup = open_store_on(
            &StorageServer::Url(server.url.clone()),
            &dir,
            &host,
            &mut Vec::new(),
        )
        .unwrap();

        assert!(setup.remote);
    }

    #[test]
    fn explicit_url_without_token_is_refused() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = state_dir(&tmp);

        let error = open_store_on(
            &StorageServer::Url(URL.to_owned()),
            &dir,
            &host(None),
            &mut Vec::new(),
        )
        .err()
        .unwrap()
        .to_string();

        assert!(error.starts_with(NO_TOKEN_ERR), "{error}");
    }

    #[test]
    fn remote_mode_warns_pending_jsonl() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = state_dir(&tmp);
        let server = TestServer::start();
        discovery::write(
            &dir,
            &discovery_file(&server.url, &server.token, OTHER_HOSTNAME, BOOT),
        )
        .unwrap();
        let logs: Vec<PathBuf> = (0..PENDING_LOGS)
            .map(|_| plant_log(&dir, &MakimaId::generate().to_string()))
            .collect();
        let mut report = Vec::new();

        let setup = open_store_on(&StorageServer::Auto, &dir, &host(None), &mut report).unwrap();

        assert_eq!(
            setup.warnings,
            [format!("{PENDING_LOGS} {PENDING_JSONL_WARNING}")]
        );
        assert!(report.is_empty());
        assert!(logs.iter().all(|log| log.exists()));
    }

    #[test_case(HOSTNAME, OTHER_BOOT; "previous_boot")]
    #[test_case(HOSTNAME, BOOT; "crashed_server")]
    fn stale_discovery_file_is_ignored_and_removed(hostname: &str, boot_id: &str) {
        let tmp = tempfile::tempdir().unwrap();
        let dir = state_dir(&tmp);
        discovery::write(&dir, &discovery_file(URL, "token", hostname, boot_id)).unwrap();

        let setup =
            open_store_on(&StorageServer::Auto, &dir, &host(None), &mut Vec::new()).unwrap();

        assert!(!setup.remote);
        assert!(tmp.path().join(DB_FILE).exists());
        assert_eq!(discovery::read(&dir).unwrap(), None);
    }

    #[test]
    fn unreadable_server_file_on_a_local_mount_warns() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = state_dir(&tmp);
        fs::write(discovery::path(&dir), UNREADABLE_SERVER_FILE).unwrap();

        let setup =
            open_store_on(&StorageServer::Auto, &dir, &host(None), &mut Vec::new()).unwrap();

        assert!(!setup.remote);
        let [warning] = setup.warnings.as_slice() else {
            panic!("expected one warning, got {:?}", setup.warnings);
        };
        assert!(warning.starts_with(UNREADABLE_DISCOVERY_ERR), "{warning}");
        assert!(warning.ends_with(UNREADABLE_DISCOVERY_LOCAL), "{warning}");
    }

    /// A held server lock means the server runs, even when the boot id it
    /// wrote no longer matches, as one derived from uptime can after sleep.
    #[test_case(BOOT; "same_boot")]
    #[test_case(OTHER_BOOT; "boot_id_drifted")]
    fn live_discovery_file_keeps_host_local(boot_id: &str) {
        let tmp = tempfile::tempdir().unwrap();
        let dir = state_dir(&tmp);
        let file = discovery_file(URL, "token", HOSTNAME, boot_id);
        discovery::write(&dir, &file).unwrap();
        let _server_lock = Lock::acquire(&tmp.path().join(SERVER_LOCK_FILE)).unwrap();

        let setup =
            open_store_on(&StorageServer::Auto, &dir, &host(None), &mut Vec::new()).unwrap();

        assert!(!setup.remote);
        assert!(tmp.path().join(DB_FILE).exists());
        assert_eq!(discovery::read(&dir).unwrap(), Some(file));
    }

    #[test]
    fn foreign_discovery_unreachable_is_hard_error() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = state_dir(&tmp);
        let url = format!("ws://{REFUSED_ADDR}{STORE_PATH}");
        discovery::write(&dir, &discovery_file(&url, "token", OTHER_HOSTNAME, BOOT)).unwrap();

        let error = open_store_on(&StorageServer::Auto, &dir, &host(None), &mut Vec::new())
            .err()
            .unwrap()
            .to_string();

        assert!(error.contains(&url), "{error}");
        assert!(
            error.contains(&discovery::path(&dir).display().to_string()),
            "{error}"
        );
        assert!(error.contains(UNREACHABLE_HINT), "{error}");
        assert!(
            error.ends_with(&format!(
                "{STALE_DISCOVERY_HINT} {}",
                discovery::path(&dir).display()
            )),
            "{error}"
        );
        assert!(!tmp.path().join(DB_FILE).exists());
    }
}
