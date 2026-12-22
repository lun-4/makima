//! The worker's files, as a client picks them or names them in a prompt.

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::convert::Infallible;
use std::io;
use std::path::{MAIN_SEPARATOR, Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread;

use futures::future::LocalBoxFuture;
use ignore::overrides::{Override, OverrideBuilder};
use ignore::{DirEntry, WalkBuilder, WalkState};
use makima_protocol::files::{
    FilesCompleteParams, FilesCompletion, FilesExist, FilesExistParams, FilesList, FilesListParams,
    PathCandidate,
};
use makima_protocol::method::{FILES_COMPLETE, FILES_EXIST, FILES_LIST};
use makima_protocol::rpc::{CodecError, INTERNAL_ERROR, RequestId, RpcError};
use makima_storage::paths::home;
use serde_json::to_value;
#[cfg(debug_assertions)]
use serde_json::{Value, from_value};
use smol::future::{block_on, or};
use thiserror::Error;

#[cfg(debug_assertions)]
use super::host::HostReply;
use super::{LuaPort, encode_error, encode_result};
use crate::path_completion::{DIRECTORY_SUFFIX, FileCandidate, PathDiscovery};
use crate::session_host::Refusal;

const THREAD_NAME: &str = "file-walker";
const EXCLUDE_GIT_DIR: &str = "!.git";
/// How many paths a walk finds ahead of its client before it waits.
const WALK_BUFFER: usize = 8192;
/// How many paths a client takes at once.
const WALK_PAGE: usize = 4096;
const WALK_FAILED: &str = "the file walk ended early";
const WALK_CANCELLED: &str = "the file walk was cancelled";
const HOME: &str = "~";
const HOME_PREFIX: &str = "~/";

static NEXT_WALK: AtomicU64 = AtomicU64::new(1);

/// The walks of one client, by the number it gave them. A walk lasts until it
/// is cancelled or this is dropped, so that the client can ask again after the
/// last page.
pub(super) struct FileWalks {
    walks: HashMap<u64, Walk>,
    buffer: usize,
}

impl Default for FileWalks {
    fn default() -> Self {
        Self::with_buffer(WALK_BUFFER)
    }
}

impl FileWalks {
    fn with_buffer(buffer: usize) -> Self {
        Self {
            walks: HashMap::new(),
            buffer,
        }
    }

    /// The encoded answer to request {id}.
    pub(super) fn list(
        &mut self,
        id: RequestId,
        params: FilesListParams,
    ) -> LocalBoxFuture<'static, Result<String, CodecError>> {
        let page = self.page(params);
        Box::pin(async move {
            match page.await {
                Ok(page) => encode_result(id, &page),
                Err(error) => encode_error(id, error),
            }
        })
    }

    pub(super) fn cancel(&mut self, walk: u64) {
        self.walks.remove(&walk);
    }

    /// Performs a request of a client on the same thread.
    #[cfg(debug_assertions)]
    pub(super) fn answer(&mut self, params: Value, reply: HostReply) {
        let page = self.page(from_value(params).expect("a file walk passes the codec"));
        smol::spawn(async move {
            let answer = match page.await {
                Ok(page) => to_value(page).map_err(|error| error.to_string().into()),
                Err(error) => Err(error.into()),
            };
            let _ = reply.send(answer);
        })
        .detach();
    }

    fn page(
        &mut self,
        params: FilesListParams,
    ) -> impl Future<Output = Result<FilesList, RpcError>> + Send + 'static + use<> {
        let FilesListParams { walk, dir, limit } = params;
        let found = match self.walks.entry(walk) {
            Entry::Occupied(walk) => Ok(walk.get().found.clone()),
            Entry::Vacant(free) => Walk::start(PathBuf::from(dir), self.buffer)
                .map(|walk| free.insert(walk).found.clone()),
        };
        async move {
            let found = found.map_err(|error| RpcError::new(INTERNAL_ERROR, error.to_string()))?;
            found.page(limit.max(1)).await
        }
    }
}

#[derive(Debug, Error)]
enum WalkError {
    #[error("bad path override: {0}")]
    Override(#[from] ignore::Error),
    #[error("no thread for the file walk: {0}")]
    Thread(#[from] io::Error),
}

struct Walk {
    found: Found,
    /// Dropping it ends the requests that still wait for a page. With the last
    /// receiver of the paths gone, the walk itself stops.
    _reading: flume::Sender<Infallible>,
}

/// The reading end of a walk.
#[derive(Clone)]
struct Found {
    paths: flume::Receiver<String>,
    /// Set before the last sender of `paths` goes. A walk that ends without it
    /// did not see everything.
    finished: Arc<AtomicBool>,
    cancelled: flume::Receiver<Infallible>,
}

impl Walk {
    fn start(root: PathBuf, buffer: usize) -> Result<Self, WalkError> {
        let overrides = git_dir_excluded(&root)?;
        let (sender, paths) = flume::bounded(buffer);
        let (reading, cancelled) = flume::bounded(0);
        let finished = Arc::new(AtomicBool::new(false));
        let all_found = Arc::clone(&finished);
        thread::Builder::new()
            .name(THREAD_NAME.into())
            .spawn(move || {
                walk(&root, overrides, &sender);
                all_found.store(true, Ordering::Release);
                drop(sender);
            })?;
        Ok(Self {
            found: Found {
                paths,
                finished,
                cancelled,
            },
            _reading: reading,
        })
    }
}

impl Found {
    /// Waits until there is a path or the walk is over.
    async fn page(self, limit: usize) -> Result<FilesList, RpcError> {
        let Self {
            paths,
            finished,
            cancelled,
        } = self;
        let first = or(async { Some(paths.recv_async().await.ok()) }, async {
            let _ = cancelled.recv_async().await;
            None
        })
        .await
        .ok_or_else(|| RpcError::new(INTERNAL_ERROR, WALK_CANCELLED))?;
        let page: Vec<String> = first
            .into_iter()
            .chain(paths.try_iter())
            .take(limit)
            .collect();
        // In this order: nothing is added any more once the senders are gone.
        let over = paths.is_disconnected() && paths.is_empty();
        let done = over && finished.load(Ordering::Acquire);
        if over && !done && page.is_empty() {
            return Err(RpcError::new(INTERNAL_ERROR, WALK_FAILED));
        }
        Ok(FilesList { paths: page, done })
    }
}

/// Sends what is below {root} until that is all, or nobody takes it any more.
fn walk(root: &Path, overrides: Override, found: &flume::Sender<String>) {
    WalkBuilder::new(root)
        .hidden(false)
        .overrides(overrides)
        .build_parallel()
        .run(|| {
            Box::new(move |entry| {
                if found.is_disconnected() {
                    return WalkState::Quit;
                }
                let Some(name) = entry.ok().and_then(|entry| shown_name(root, &entry)) else {
                    return WalkState::Continue;
                };
                match found.send(name) {
                    Ok(()) => WalkState::Continue,
                    Err(_) => WalkState::Quit,
                }
            })
        });
}

/// {entry} relative to {root}, `None` for what is neither file nor directory.
fn shown_name(root: &Path, entry: &DirEntry) -> Option<String> {
    let file_type = entry.file_type()?;
    if !file_type.is_file() && !file_type.is_dir() && !file_type.is_symlink() {
        return None;
    }
    let path = entry.path().strip_prefix(root).unwrap_or(entry.path());
    // The path becomes prompt text: `/` on every platform. Windows names
    // cannot contain a backslash.
    let mut name = path.to_string_lossy().replace(MAIN_SEPARATOR, "/");
    // `file_type` is an lstat, so follow the symlink to learn whether it
    // points at a directory.
    let is_directory = file_type.is_dir()
        || file_type.is_symlink() && entry.path().metadata().is_ok_and(|m| m.is_dir());
    if is_directory {
        name.push(DIRECTORY_SUFFIX);
    }
    Some(name)
}

fn git_dir_excluded(root: &Path) -> Result<Override, ignore::Error> {
    OverrideBuilder::new(root).add(EXCLUDE_GIT_DIR)?.build()
}

/// Blocks on the disk.
pub(super) fn complete(params: FilesCompleteParams) -> FilesCompletion {
    let FilesCompleteParams { dir, query } = params;
    let found = PathDiscovery::new(home()).explicit_candidates(Path::new(&dir), &query);
    FilesCompletion {
        candidates: found.into_iter().map(PathCandidate::from).collect(),
    }
}

impl From<FileCandidate> for PathCandidate {
    fn from(candidate: FileCandidate) -> Self {
        let FileCandidate { path, is_directory } = candidate;
        Self {
            path,
            directory: is_directory,
        }
    }
}

/// Blocks on the disk.
pub(super) fn exist(params: FilesExistParams) -> FilesExist {
    let FilesExistParams { dir, paths } = params;
    let exist = paths
        .iter()
        .map(|path| referenced(Path::new(&dir), path))
        .map(|path| path.is_some_and(|path| path.is_file() || path.is_dir()))
        .collect();
    FilesExist { exist }
}

/// Where a file reference leads: relative to {dir}, absolute, or from home.
fn referenced(dir: &Path, reference: &str) -> Option<PathBuf> {
    if reference == HOME {
        return home();
    }
    match reference.strip_prefix(HOME_PREFIX) {
        Some(rest) => Some(home()?.join(rest)),
        None => Some(dir.join(reference)),
    }
}

/// How a walk goes, as the client has it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WalkStatus {
    Walking,
    Done,
    /// It ended without finishing, so the paths are incomplete.
    Crashed,
}

/// A walk of the worker's files. Dropping it stops the walk.
pub struct FileFeed {
    ended: flume::Receiver<()>,
    _walking: Option<flume::Sender<Infallible>>,
}

impl FileFeed {
    /// `Done` is told once.
    pub fn status(&self) -> WalkStatus {
        match self.ended.try_recv() {
            Ok(()) => WalkStatus::Done,
            Err(flume::TryRecvError::Empty) => WalkStatus::Walking,
            Err(flume::TryRecvError::Disconnected) => WalkStatus::Crashed,
        }
    }

    /// A feed that is done when {ended} hears of it, and crashed when that
    /// closes.
    #[cfg(debug_assertions)]
    pub fn for_test(ended: flume::Receiver<()>) -> Self {
        Self {
            ended,
            _walking: None,
        }
    }
}

impl LuaPort {
    /// Walks {dir} and hands {take} the paths while they are found, on another
    /// thread. They are relative and `/` separated, and directories end in
    /// `/`.
    pub fn walk_files(
        &self,
        dir: String,
        mut take: impl FnMut(Vec<String>) + Send + 'static,
    ) -> FileFeed {
        let walk = NEXT_WALK.fetch_add(1, Ordering::Relaxed);
        let (walking, stopped) = flume::bounded(0);
        let (done, ended) = flume::bounded(1);
        let port = self.clone();
        smol::spawn(async move {
            let fed = or(
                async { Some(port.feed(walk, dir, &mut take).await) },
                async {
                    let _: Result<Infallible, _> = stopped.recv_async().await;
                    None
                },
            )
            .await;
            match fed {
                Some(Ok(())) => {
                    let _ = done.send(());
                }
                Some(Err(refusal)) => {
                    tracing::warn!(error = refusal.message, "the files were not walked");
                }
                None => {}
            }
            // Sent from here, so that no request can follow it and start the
            // walk again.
            port.cancel_walk(walk);
        })
        .detach();
        FileFeed {
            ended,
            _walking: Some(walking),
        }
    }

    async fn feed(
        &self,
        walk: u64,
        dir: String,
        take: &mut (impl FnMut(Vec<String>) + Send),
    ) -> Result<(), Refusal> {
        loop {
            let params = FilesListParams {
                walk,
                dir: dir.clone(),
                limit: WALK_PAGE,
            };
            let page: FilesList = self.ask_host(FILES_LIST, to_value(params)).await?;
            take(page.paths);
            if page.done {
                return Ok(());
            }
        }
    }

    /// What the directory that the typed path {query} leads to has, seen from
    /// {dir}. Blocks until the worker answers or is gone.
    pub fn complete_path(&self, dir: &str, query: &str) -> Vec<PathCandidate> {
        let params = FilesCompleteParams {
            dir: dir.to_owned(),
            query: query.to_owned(),
        };
        match block_on(self.ask_host(FILES_COMPLETE, to_value(params))) {
            Ok(FilesCompletion { candidates }) => candidates,
            Err(refusal) => {
                tracing::warn!(error = refusal.message, "a path was not completed");
                Vec::new()
            }
        }
    }

    /// Whether each of {paths}, seen from {dir}, is a file or a directory; one
    /// that the worker does not answer for is not. Blocks until it answers or
    /// is gone.
    pub fn files_exist(&self, dir: &str, paths: Vec<String>) -> Vec<bool> {
        let asked = paths.len();
        let params = FilesExistParams {
            dir: dir.to_owned(),
            paths,
        };
        let mut exist = match block_on(self.ask_host(FILES_EXIST, to_value(params))) {
            Ok(FilesExist { exist }) => exist,
            Err(refusal) => {
                tracing::warn!(error = refusal.message, "files were not looked up");
                Vec::new()
            }
        };
        exist.resize(asked, false);
        exist
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::sync::Mutex;

    use makima_domain::LockExt;
    use makima_protocol::rpc::{Message, Response};
    use tempfile::TempDir;
    use test_case::test_case;

    use super::*;
    use crate::session_host::tests::Fixture;
    use crate::test_support::{block_on_bounded, poll_until};
    use crate::wire::{HostEnd, Loopback};

    const WALK: u64 = 7;
    const PAGE: usize = 2;
    const FILES: [&str; 5] = [".hidden", "a.txt", "b.txt", "c.txt", "src/main.rs"];
    /// What a walk of {FILES} finds, sorted. `/` is the root itself.
    const FOUND: [&str; 7] = [
        ".hidden",
        "/",
        "a.txt",
        "b.txt",
        "c.txt",
        "src/",
        "src/main.rs",
    ];
    const MISSING: &str = "gone";
    const NOT_A_RESPONSE: &str = "expected a response";

    fn project() -> TempDir {
        let dir = tempfile::tempdir().unwrap();
        fs::create_dir(dir.path().join("src")).unwrap();
        fs::create_dir(dir.path().join(".git")).unwrap();
        for file in FILES.iter().chain(&[".git/HEAD"]) {
            fs::write(dir.path().join(file), []).unwrap();
        }
        dir
    }

    fn params(dir: &Path, limit: usize) -> FilesListParams {
        FilesListParams {
            walk: WALK,
            dir: dir.to_str().unwrap().to_owned(),
            limit,
        }
    }

    fn listed(walks: &mut FileWalks, params: FilesListParams) -> Result<FilesList, RpcError> {
        let id = RequestId::Number(1);
        let line = block_on_bounded(walks.list(id.clone(), params)).unwrap();
        let Message::Response(response) = Message::decode(&line).unwrap() else {
            panic!("{NOT_A_RESPONSE}");
        };
        assert_eq!(response.id, Some(id));
        Response::into_result(response)
    }

    /// A walk that finds what the test sends it.
    fn scripted(walks: &mut FileWalks) -> (flume::Sender<String>, Arc<AtomicBool>) {
        let (sender, paths) = flume::unbounded();
        let (reading, cancelled) = flume::bounded(0);
        let finished = Arc::new(AtomicBool::new(false));
        let found = Found {
            paths,
            finished: Arc::clone(&finished),
            cancelled,
        };
        let walk = Walk {
            found,
            _reading: reading,
        };
        walks.walks.insert(WALK, walk);
        (sender, finished)
    }

    #[test]
    fn walk_is_answered_in_several_pages() {
        let project = project();
        let mut walks = FileWalks::default();
        let mut paths = Vec::new();
        loop {
            let page = listed(&mut walks, params(project.path(), PAGE)).unwrap();
            assert!(page.paths.len() <= PAGE);
            paths.extend(page.paths);
            if page.done {
                break;
            }
        }
        paths.sort();
        assert_eq!(paths, FOUND);
    }

    #[test]
    fn finished_walk_does_not_start_again() {
        let project = project();
        let mut walks = FileWalks::default();
        while !listed(&mut walks, params(project.path(), WALK_PAGE))
            .unwrap()
            .done
        {}

        let after = listed(&mut walks, params(project.path(), WALK_PAGE)).unwrap();

        assert_eq!(
            after,
            FilesList {
                paths: Vec::new(),
                done: true
            }
        );
    }

    #[test_case(false; "cancelled")]
    #[test_case(true; "client_gone")]
    fn walk_that_waits_for_its_client_stops(client_gone: bool) {
        let project = project();
        let mut walks = FileWalks::with_buffer(1);
        let page = listed(&mut walks, params(project.path(), 1)).unwrap();
        assert_eq!(page.paths.len(), 1);
        assert!(!page.done);
        let held_by_the_walk = Arc::clone(&walks.walks[&WALK].found.finished);

        if client_gone {
            drop(walks);
        } else {
            walks.cancel(WALK);
        }

        poll_until("the walk ends", || {
            (Arc::strong_count(&held_by_the_walk) == 1).then_some(())
        });
    }

    #[test]
    fn cancel_answers_a_request_that_waits() {
        let mut walks = FileWalks::default();
        let (_sender, _) = scripted(&mut walks);
        let waiting = walks.page(params(Path::new(MISSING), PAGE));

        walks.cancel(WALK);

        let error = block_on_bounded(waiting).unwrap_err();
        assert_eq!(error.message, WALK_CANCELLED);
    }

    #[test]
    fn crashed_walk_hands_out_what_it_found_and_then_fails() {
        let mut walks = FileWalks::default();
        let (sender, _) = scripted(&mut walks);
        sender.send(FILES[0].to_owned()).unwrap();
        drop(sender);

        let page = listed(&mut walks, params(Path::new(MISSING), PAGE)).unwrap();
        assert_eq!(page.paths, [FILES[0]]);
        assert!(!page.done);
        let error = listed(&mut walks, params(Path::new(MISSING), PAGE)).unwrap_err();
        assert_eq!(error.message, WALK_FAILED);
    }

    #[test]
    fn missing_directory_has_no_files() {
        let project = project();
        let mut walks = FileWalks::default();
        let page = listed(&mut walks, params(&project.path().join(MISSING), PAGE)).unwrap();
        assert!(page.paths.is_empty());
        assert!(page.done);
    }

    #[cfg(unix)]
    #[test]
    fn link_to_a_directory_is_named_like_one() {
        use std::os::unix::fs::symlink;

        let dir = tempfile::tempdir().unwrap();
        fs::create_dir(dir.path().join("real")).unwrap();
        symlink(dir.path().join("real"), dir.path().join("link")).unwrap();
        symlink(dir.path().join(MISSING), dir.path().join("dangling")).unwrap();
        let mut walks = FileWalks::default();
        let mut paths = Vec::new();
        loop {
            let page = listed(&mut walks, params(dir.path(), WALK_PAGE)).unwrap();
            paths.extend(page.paths);
            if page.done {
                break;
            }
        }
        paths.sort();
        assert_eq!(paths, ["/", "dangling", "link/", "real/"]);
    }

    /// Runs {test} with a client's port, over the wire or not.
    fn with_port(wire: bool, test: impl FnOnce(&LuaPort)) {
        let worker = Fixture::new();
        if wire {
            let end = HostEnd::from(&worker.plugins).with_sessions(worker.host.clone());
            let loopback = Loopback::spawn(end).unwrap();
            test(&loopback.port());
        } else {
            test(&LuaPort::direct_on(
                worker.plugins.event_handle(),
                worker.host.clone(),
            ));
        }
    }

    #[test_case(false; "direct")]
    #[test_case(true; "wire")]
    fn client_is_fed_every_path(wire: bool) {
        let project = project();
        with_port(wire, |port| {
            let fed = Arc::new(Mutex::new(Vec::new()));
            let taken = Arc::clone(&fed);
            let dir = project.path().to_str().unwrap().to_owned();
            let feed = port.walk_files(dir, move |paths| taken.lock_unpoisoned().extend(paths));

            let ended = poll_until("the walk ends", || {
                Some(feed.status()).filter(|status| *status != WalkStatus::Walking)
            });

            assert_eq!(ended, WalkStatus::Done);
            let mut paths = fed.lock_unpoisoned().clone();
            paths.sort();
            assert_eq!(paths, FOUND);
        });
    }

    #[test_case(false; "direct")]
    #[test_case(true; "wire")]
    fn explicit_path_is_completed_on_the_worker(wire: bool) {
        let project = project();
        let dir = project.path().to_str().unwrap();
        with_port(wire, |port| {
            assert_eq!(
                port.complete_path(dir, "./src/ma"),
                [PathCandidate {
                    path: "./src/main.rs".into(),
                    directory: false,
                }]
            );
            assert_eq!(
                port.complete_path(dir, "./sr"),
                [PathCandidate {
                    path: "./src".into(),
                    directory: true,
                }]
            );
            assert!(port.complete_path(dir, "./gone/").is_empty());
        });
    }

    #[test_case(false; "direct")]
    #[test_case(true; "wire")]
    fn references_are_looked_up_on_the_worker(wire: bool) {
        let project = project();
        let dir = project.path().to_str().unwrap();
        let absolute = project.path().join(FILES[1]);
        let known = [
            (FILES[1], true),
            ("src", true),
            (MISSING, false),
            (absolute.to_str().unwrap(), true),
            ("~/.", true),
            ("~/no-such-dir-xyz", false),
        ];
        with_port(wire, |port| {
            let paths = known.iter().map(|(path, _)| (*path).to_owned()).collect();
            let expected: Vec<bool> = known.iter().map(|(_, exists)| *exists).collect();
            assert_eq!(port.files_exist(dir, paths), expected);
        });
    }
}
