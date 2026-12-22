//! `makima storage serve | export | prune-archive`.

use std::fs;
use std::future::Future;
use std::io::{self, BufRead, BufWriter, ErrorKind, Write};
use std::net::{Ipv4Addr, SocketAddr, TcpListener};
use std::path::Path;
use std::process;
use std::sync::Arc;
use std::time::Duration;

use async_signal::{Signal, Signals};
use color_eyre::Result;
use color_eyre::eyre::{Context, bail};
use futures_lite::StreamExt;
use makima_storage::StateDir;
use makima_storage::lock::{Lock, LockError};
use makima_storage::sessions::{ARCHIVE_DIR, SESSIONS_DIR};
use makima_storage::store::netfs::{UNKNOWN_MOUNT_WARNING, probe};
use makima_storage::store::{self, LOAD_PAGE_BYTES, SqliteStore, StoreError};
use makima_store_remote::discovery::{self, DiscoveryFile, HostId, SERVER_LOCK_FILE};
use makima_store_remote::protocol::{PROTOCOL_VERSION, STORE_PATH};
use makima_store_remote::{Endpoint, serve_blocking};
use tracing::warn;

use super::subcmd::print_lines;
use crate::storage_setup::{import, write_warnings};

pub const UNSPECIFIED_LISTEN_ERR: &str =
    "listening on every interface needs --advertise with the ws:// url clients connect to";
pub const ALREADY_SERVING_ERR: &str = "a storage server already runs on this state dir";
pub const REMOTE_PRUNE_ERR: &str =
    "this makima uses a storage server; run `makima storage prune-archive` on the host";
pub const SERVING_MSG: &str = "serving makima.db at";
pub const STOPPED_MSG: &str = "storage server stopped";
pub const NOTHING_TO_PRUNE_MSG: &str = "nothing to prune: there is no sessions/archive/";
pub const PRUNE_PROMPT: &str = "delete it? [y/N] ";
pub const PRUNE_DECLINED_MSG: &str = "kept the archive";
pub const PRUNED_MSG: &str = "deleted the archive, freed";
const YES_ANSWERS: [&str; 2] = ["y", "yes"];
/// A makima probing the server lock holds it for a moment; wait that out
/// instead of calling it a second server.
const SERVER_LOCK_WAIT: Duration = Duration::from_secs(1);
const SERVER_LOCK_POLL: Duration = Duration::from_millis(50);
const SIZE_UNITS: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
const SIZE_STEP: f64 = 1024.0;
#[cfg(unix)]
pub(super) const SHUTDOWN_SIGNALS: [Signal; 2] = [Signal::Int, Signal::Term];
#[cfg(windows)]
pub(super) const SHUTDOWN_SIGNALS: [Signal; 1] = [Signal::Int];

/// A server that imported, bound and announced itself; [`Serving::run`]
/// serves it. Holds the server lock until dropped, and removes the server
/// file before it lets the lock go.
pub struct Serving {
    store: Arc<SqliteStore>,
    listener: TcpListener,
    /// What processes on this machine reach it by, whatever others are told.
    local_url: String,
    token: String,
    _file: ServerFile,
    _lock: Lock,
}

/// `storage-server.json`, removed when dropped: a serve that fails or stops
/// leaves no file naming a server that is not running.
struct ServerFile(StateDir);

impl Drop for ServerFile {
    fn drop(&mut self) {
        if let Err(error) = discovery::remove(&self.0) {
            warn!(%error, "storage server file not removed");
        }
    }
}

/// `serve` with signals: runs until SIGINT or SIGTERM (Ctrl-C on Windows).
pub fn serve(dir: &StateDir, listen: SocketAddr, advertise: Option<String>) -> Result<()> {
    let serving = prepare_serve(dir, listen, advertise, &mut io::stderr())?;
    let mut signals = Signals::new(SHUTDOWN_SIGNALS).context("listen for shutdown signals")?;
    serving.run(async move {
        signals.next().await;
    })?;
    eprintln!("{STOPPED_MSG}");
    Ok(())
}

/// Takes the server lock, imports, binds and writes `storage-server.json`.
pub fn prepare_serve(
    dir: &StateDir,
    listen: SocketAddr,
    advertise: Option<String>,
    report: &mut dyn Write,
) -> Result<Serving> {
    if listen.ip().is_unspecified() && advertise.is_none() {
        bail!("{UNSPECIFIED_LISTEN_ERR} (--listen {listen})");
    }
    fs::create_dir_all(dir.path()).with_context(|| format!("create {}", dir.path().display()))?;
    match probe(dir.path()) {
        Ok(Some(fstype)) => {
            return Err(StoreError::NetworkFilesystem {
                path: dir.path().display().to_string(),
                fstype,
            }
            .into());
        }
        Ok(None) => {}
        Err(error) => write_warnings(&[format!("{UNKNOWN_MOUNT_WARNING}: {error}")], report)?,
    }
    let lock = match Lock::acquire_within(
        &dir.path().join(SERVER_LOCK_FILE),
        SERVER_LOCK_WAIT,
        SERVER_LOCK_POLL,
    ) {
        Ok(lock) => lock,
        Err(LockError::Held { .. }) => match discovery::read(dir).ok().flatten() {
            Some(running) => bail!(
                "{ALREADY_SERVING_ERR} (pid {}, {})",
                running.pid,
                running.url
            ),
            None => bail!(ALREADY_SERVING_ERR),
        },
        Err(error) => return Err(error.into()),
    };
    let store = store::local(dir)?;
    write_warnings(&import(&store, dir, report)?, report)?;
    let listener = TcpListener::bind(listen).with_context(|| format!("listen on {listen}"))?;
    let mut local = listener.local_addr()?;
    if local.ip().is_unspecified() {
        local.set_ip(Ipv4Addr::LOCALHOST.into());
    }
    let local_url = format!("ws://{local}{STORE_PATH}");
    let url = advertise.unwrap_or_else(|| local_url.clone());
    let token = discovery::server_token(dir)?;
    let file = ServerFile(dir.clone());
    discovery::write(
        dir,
        &DiscoveryFile {
            url: url.clone(),
            token: token.clone(),
            protocol_version: PROTOCOL_VERSION,
            pid: process::id(),
            host_id: HostId::current().context("identify this host")?,
        },
    )?;
    writeln!(report, "{SERVING_MSG} {url}")?;
    Ok(Serving {
        store,
        listener,
        local_url,
        token,
        _file: file,
        _lock: lock,
    })
}

impl Serving {
    pub fn store(&self) -> Arc<SqliteStore> {
        Arc::clone(&self.store)
    }

    pub fn endpoint(&self) -> Endpoint {
        Endpoint {
            url: self.local_url.clone(),
            token: self.token.clone(),
        }
    }

    /// Serves until `shutdown` resolves, then removes the server file.
    pub fn run(self, shutdown: impl Future<Output = ()>) -> Result<()> {
        Ok(serve_blocking(
            self.store,
            self.listener,
            self.token,
            shutdown,
        )?)
    }
}

/// Every record of the session, one JSON line each, header first: what
/// `load_jsonl` reads.
pub fn export(dir: &StateDir, session_id: &str, out: &mut dyn Write) -> Result<()> {
    let store = dir.store()?;
    let mut out = BufWriter::new(out);
    let mut after = None;
    loop {
        let page = store.records(session_id, after, LOAD_PAGE_BYTES)?;
        let payloads = page.records.iter().map(|record| &record.payload);
        if !print_lines(&mut out, payloads)? {
            return Ok(());
        }
        match page.next_after {
            Some(next) => after = Some(next),
            None => break,
        }
    }
    match out.flush() {
        Err(error) if error.kind() == ErrorKind::BrokenPipe => Ok(()),
        result => Ok(result?),
    }
}

/// Deletes `sessions/archive/`, the import's originals, after asking on
/// `input` unless `yes`.
pub fn prune_archive(
    dir: &StateDir,
    yes: bool,
    input: &mut dyn BufRead,
    out: &mut dyn Write,
) -> Result<()> {
    let archive = dir.path().join(SESSIONS_DIR).join(ARCHIVE_DIR);
    let size = match tree_size(&archive) {
        Ok(size) => size,
        Err(error) if error.kind() == ErrorKind::NotFound => {
            writeln!(out, "{NOTHING_TO_PRUNE_MSG}")?;
            return Ok(());
        }
        Err(error) => {
            return Err(error).with_context(|| format!("measure {}", archive.display()));
        }
    };
    writeln!(out, "{} holds {}", archive.display(), format_size(size))?;
    if !yes {
        write!(out, "{PRUNE_PROMPT}")?;
        out.flush()?;
        let mut answer = String::new();
        input.read_line(&mut answer)?;
        if !is_yes(&answer) {
            writeln!(out, "{PRUNE_DECLINED_MSG}")?;
            return Ok(());
        }
    }
    fs::remove_dir_all(&archive).with_context(|| format!("delete {}", archive.display()))?;
    writeln!(out, "{PRUNED_MSG} {}", format_size(size))?;
    Ok(())
}

pub(super) fn is_yes(answer: &str) -> bool {
    YES_ANSWERS.contains(&answer.trim().to_lowercase().as_str())
}

/// Bytes under `path`, without following symlinks.
fn tree_size(path: &Path) -> io::Result<u64> {
    let metadata = fs::symlink_metadata(path)?;
    if !metadata.is_dir() {
        return Ok(metadata.len());
    }
    fs::read_dir(path)?.try_fold(0, |total, entry| Ok(total + tree_size(&entry?.path())?))
}

pub(super) fn format_size(bytes: u64) -> String {
    let mut size = bytes as f64;
    let mut unit = 0;
    while size >= SIZE_STEP && unit + 1 < SIZE_UNITS.len() {
        size /= SIZE_STEP;
        unit += 1;
    }
    if unit == 0 {
        format!("{bytes} {}", SIZE_UNITS[0])
    } else {
        format!("{size:.1} {}", SIZE_UNITS[unit])
    }
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;
    use std::thread;

    use makima_domain::id::MakimaId;
    use makima_providers::{Message, ModelId};
    use makima_storage::sessions::load_jsonl;
    use makima_storage::store::Store;
    use makima_store_remote::RemoteStore;
    use makima_ui::AppSession;
    use smol::channel;
    use test_case::test_case;

    use super::*;
    use crate::storage_setup::tests::state_dir;

    const LOOPBACK: &str = "127.0.0.1:0";
    const UNSPECIFIED: &str = "0.0.0.0:7744";
    const ADVERTISED: &str = "ws://192.168.1.2:7744/v1/store";
    const MODEL: &str = "openai/gpt-4.1";
    const CWD: &str = "/work/project";
    const PROMPT: &str = "hello";
    const ARCHIVED: &[u8] = b"archived log";
    const NO: &str = "n\n";
    const YES: &str = "y\n";

    fn loopback() -> SocketAddr {
        LOOPBACK.parse().unwrap()
    }

    fn plant_log(dir: &StateDir, id: &str) -> std::path::PathBuf {
        let sessions = dir.path().join(SESSIONS_DIR);
        fs::create_dir_all(&sessions).unwrap();
        let log = sessions.join(format!("{id}.jsonl"));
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
    fn serve_imports_then_writes_discovery_file() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = state_dir(&tmp);
        let id = MakimaId::generate().to_string();
        let log = plant_log(&dir, &id);
        let mut report = Vec::new();

        let serving = prepare_serve(&dir, loopback(), None, &mut report).unwrap();

        assert!(!log.exists());
        let file = discovery::read(&dir).unwrap().unwrap();
        assert_eq!(file.pid, process::id());
        assert_eq!(file.protocol_version, PROTOCOL_VERSION);
        assert_eq!(file.host_id, HostId::current().unwrap());
        assert_eq!(
            file.url,
            format!(
                "ws://{}{STORE_PATH}",
                serving.listener.local_addr().unwrap()
            )
        );
        let report = String::from_utf8(report).unwrap();
        let lines: Vec<&str> = report.lines().collect();
        assert_eq!(lines.first(), Some(&"migrating 1 sessions to makima.db..."));
        assert_eq!(
            lines.last(),
            Some(&format!("{SERVING_MSG} {}", file.url).as_str())
        );

        let (stop, stopped) = channel::bounded::<()>(1);
        let server = thread::spawn(move || {
            serving.run(async move {
                let _ = stopped.recv().await;
            })
        });
        let client = RemoteStore::connect(&file.url, &file.token).unwrap();
        assert!(client.journal_head(&id).unwrap().is_some());
        drop(client);
        stop.close();
        server.join().unwrap().unwrap();
    }

    struct BrokenReport;

    impl Write for BrokenReport {
        fn write(&mut self, _: &[u8]) -> io::Result<usize> {
            Err(io::Error::from(ErrorKind::BrokenPipe))
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn serve_that_fails_after_announcing_itself_removes_the_server_file() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = state_dir(&tmp);

        assert!(prepare_serve(&dir, loopback(), None, &mut BrokenReport).is_err());

        assert_eq!(discovery::read(&dir).unwrap(), None);
    }

    #[test]
    fn serve_refuses_second_instance() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = state_dir(&tmp);
        let _first = prepare_serve(&dir, loopback(), None, &mut Vec::new()).unwrap();
        let running = discovery::read(&dir).unwrap().unwrap();

        let error = prepare_serve(&dir, loopback(), None, &mut Vec::new())
            .err()
            .unwrap()
            .to_string();

        assert_eq!(
            error,
            format!(
                "{ALREADY_SERVING_ERR} (pid {}, {})",
                running.pid, running.url
            )
        );
        assert_eq!(discovery::read(&dir).unwrap(), Some(running));
    }

    #[test_case(None => true; "without_advertise_is_refused")]
    #[test_case(Some(ADVERTISED) => false; "with_advertise_is_allowed")]
    fn serve_refuses_unspecified_listen_without_advertise(advertise: Option<&str>) -> bool {
        let tmp = tempfile::tempdir().unwrap();
        let dir = state_dir(&tmp);
        let listen: SocketAddr = UNSPECIFIED.parse().unwrap();
        // Validation happens before the bind, so a taken port does not matter
        // for the refusal; the allowed case only has to get past it.
        let result = prepare_serve(&dir, listen, advertise.map(str::to_owned), &mut Vec::new());
        match result {
            Err(error) if error.to_string().starts_with(UNSPECIFIED_LISTEN_ERR) => {
                assert!(discovery::read(&dir).unwrap().is_none());
                true
            }
            _ => false,
        }
    }

    #[test]
    fn serve_removes_discovery_file_on_shutdown() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = state_dir(&tmp);
        let serving = prepare_serve(&dir, loopback(), None, &mut Vec::new()).unwrap();
        assert!(discovery::read(&dir).unwrap().is_some());

        serving.run(async {}).unwrap();

        assert_eq!(discovery::read(&dir).unwrap(), None);
        prepare_serve(&dir, loopback(), None, &mut Vec::new()).unwrap();
    }

    #[test]
    fn serve_keeps_its_token_across_restarts() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = state_dir(&tmp);
        let first = prepare_serve(&dir, loopback(), None, &mut Vec::new()).unwrap();
        let token = discovery::read(&dir).unwrap().unwrap().token;
        first.run(async {}).unwrap();

        let _second = prepare_serve(&dir, loopback(), None, &mut Vec::new()).unwrap();

        assert_eq!(discovery::read(&dir).unwrap().unwrap().token, token);
    }

    #[test]
    fn export_round_trips_through_load_jsonl() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = state_dir(&tmp);
        let mut session = AppSession::new(ModelId::parse(MODEL).unwrap(), CWD);
        session.push_message(Message::user(PROMPT.to_owned()));
        session.save(&dir).unwrap();
        let mut out = Vec::new();

        export(&dir, &session.id.to_string(), &mut out).unwrap();

        let stored: String = dir
            .store()
            .unwrap()
            .load_all(&session.id.to_string())
            .unwrap()
            .into_iter()
            .map(|record| record.payload + "\n")
            .collect();
        assert_eq!(String::from_utf8(out.clone()).unwrap(), stored);
        let exported: AppSession = load_jsonl(&out, "export").unwrap();
        let loaded = AppSession::load(session.id, &dir).unwrap();
        assert_eq!(exported.id, loaded.id);
        assert_eq!(exported.title, loaded.title);
        assert_eq!(exported.cwd, loaded.cwd);
        assert_eq!(exported.created_at, loaded.created_at);
        assert_eq!(
            serde_json::to_value(exported.messages()).unwrap(),
            serde_json::to_value(loaded.messages()).unwrap()
        );
    }

    struct GoneReader;

    impl Write for GoneReader {
        fn write(&mut self, _: &[u8]) -> io::Result<usize> {
            Err(io::Error::from(ErrorKind::BrokenPipe))
        }

        fn flush(&mut self) -> io::Result<()> {
            Err(io::Error::from(ErrorKind::BrokenPipe))
        }
    }

    /// A reader that goes away, as `head` does, ends the export quietly.
    #[test]
    fn export_stops_quietly_when_the_reader_goes_away() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = state_dir(&tmp);
        let mut session = AppSession::new(ModelId::parse(MODEL).unwrap(), CWD);
        session.push_message(Message::user(PROMPT.to_owned()));
        session.save(&dir).unwrap();

        export(&dir, &session.id.to_string(), &mut GoneReader).unwrap();
    }

    #[test]
    fn export_of_unknown_session_fails() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = state_dir(&tmp);
        assert!(export(&dir, &MakimaId::generate().to_string(), &mut Vec::new()).is_err());
    }

    fn plant_archive(dir: &StateDir) -> std::path::PathBuf {
        let archive = dir.path().join(SESSIONS_DIR).join(ARCHIVE_DIR);
        for file in ["id/v3.jsonl", "state/model"] {
            let path = archive.join(file);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, ARCHIVED).unwrap();
        }
        archive
    }

    #[test_case(true, "" ; "yes_flag")]
    #[test_case(false, YES ; "confirmed")]
    fn prune_archive_with_yes_deletes(yes: bool, answer: &str) {
        let tmp = tempfile::tempdir().unwrap();
        let dir = state_dir(&tmp);
        let archive = plant_archive(&dir);
        let mut out = Vec::new();

        prune_archive(&dir, yes, &mut Cursor::new(answer), &mut out).unwrap();

        assert!(!archive.exists());
        let freed = format_size(2 * ARCHIVED.len() as u64);
        assert!(
            String::from_utf8(out)
                .unwrap()
                .ends_with(&format!("{PRUNED_MSG} {freed}\n"))
        );
    }

    #[test]
    fn prune_archive_declined_keeps_files() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = state_dir(&tmp);
        let archive = plant_archive(&dir);
        let mut out = Vec::new();

        prune_archive(&dir, false, &mut Cursor::new(NO), &mut out).unwrap();

        assert_eq!(fs::read(archive.join("state/model")).unwrap(), ARCHIVED);
        assert!(
            String::from_utf8(out)
                .unwrap()
                .ends_with(&format!("{PRUNE_DECLINED_MSG}\n"))
        );
    }

    #[test_case(0 => "0 B")]
    #[test_case(1023 => "1023 B")]
    #[test_case(1536 => "1.5 KiB")]
    #[test_case(5 << 30 => "5.0 GiB")]
    fn format_size_cases(bytes: u64) -> String {
        format_size(bytes)
    }
}
