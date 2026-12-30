//! Serves `makima.db` of this machine.

use std::fs;
use std::io::Write;
use std::net::{Ipv4Addr, SocketAddr, TcpListener};
use std::process;
use std::sync::Arc;

use color_eyre::Result;
use color_eyre::eyre::{Context, bail};
use makima_storage::StateDir;
use makima_storage::lock::LockError;
use makima_storage::store::netfs::{UNKNOWN_MOUNT_WARNING, probe};
use makima_storage::store::{self, SqliteStore, StoreError};
use makima_store_remote::announce::{Announcement, kept_token};
use makima_store_remote::discovery::{self, DiscoveryFile, HostId, SERVER_LOCK_FILE, TOKEN_FILE};
use makima_store_remote::protocol::{PROTOCOL_VERSION, STORE_PATH};
use makima_store_remote::{Endpoint, serve_blocking};

use crate::storage_setup::{import, write_warnings};

/// Where the store of a machine is served unless somebody says otherwise.
pub const DEFAULT_LISTEN: &str = "127.0.0.1:7744";
pub const UNSPECIFIED_LISTEN_ERR: &str =
    "listening on every interface needs --advertise with the ws:// url clients connect to";
pub const ALREADY_SERVING_ERR: &str = "a daemon or a storage server already runs on this state dir";
pub const SERVING_MSG: &str = "serving makima.db at";

/// A server that imported, bound and announced itself; [`Serving::run`]
/// serves it.
pub struct Serving {
    store: Arc<SqliteStore>,
    listener: TcpListener,
    /// What processes on this machine reach it by, whatever others are told.
    local_url: String,
    token: String,
    _announcement: Announcement,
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
    let mut announcement = match Announcement::lock(&dir.path().join(SERVER_LOCK_FILE)) {
        Ok(announcement) => announcement,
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
    let token = kept_token(&dir.path().join(TOKEN_FILE))?;
    announcement.publish(
        discovery::path(dir),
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
        _announcement: announcement,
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

#[cfg(test)]
mod tests {
    use std::io::{self, ErrorKind};
    use std::thread;

    use makima_domain::id::MakimaId;
    use makima_storage::sessions::SESSIONS_DIR;
    use makima_storage::store::Store;
    use makima_store_remote::RemoteStore;
    use smol::channel;
    use test_case::test_case;

    use super::*;

    const LOOPBACK: &str = "127.0.0.1:0";
    const UNSPECIFIED: &str = "0.0.0.0:7744";
    const ADVERTISED: &str = "ws://192.168.1.2:7744/v1/store";

    fn state_dir(tmp: &tempfile::TempDir) -> StateDir {
        StateDir::from_path(tmp.path().to_path_buf())
    }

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
}
