use std::borrow::Cow;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;

use ignore::overrides::{Override, OverrideBuilder};
use ignore::{WalkBuilder, WalkState};
use nucleo::{Config, Nucleo, Utf32String};
use tracing::warn;

pub(super) const WALKER_CRASHED_MSG: &str = "File scanner crashed";
const THREAD_NAME: &str = "file-walker";
const EXCLUDE_GIT_DIR: &str = "!.git";

/// Walks a project on its own thread, feeding every path (relative, `/`
/// separated, directories ending in `/`) into `nucleo`. Shared by the file
/// picker and the `@` completion menu. Dropping it stops the walk.
pub(super) struct FileWalker {
    pub(super) nucleo: Nucleo<()>,
    pub(super) done_rx: flume::Receiver<()>,
    pub(super) cancel: Arc<AtomicBool>,
}

pub(super) enum WalkStatus {
    Walking,
    Done,
    /// The thread ended without reporting, so the paths are incomplete.
    Crashed,
}

impl FileWalker {
    pub(super) fn new(nucleo: Nucleo<()>, done_rx: flume::Receiver<()>) -> Self {
        Self {
            nucleo,
            done_rx,
            cancel: Arc::new(AtomicBool::new(false)),
        }
    }

    pub(super) fn spawn(cwd: &str) -> Option<Self> {
        let root = PathBuf::from(cwd);
        let overrides = match git_dir_excluded(&root) {
            Ok(overrides) => overrides,
            Err(error) => {
                warn!(%error, root = %root.display(), "{WALKER_CRASHED_MSG}: bad path override");
                return None;
            }
        };
        let nucleo = Nucleo::new(Config::DEFAULT.match_paths(), Arc::new(|| {}), None, 1);
        let injector = nucleo.injector();
        let (done_tx, done_rx) = flume::bounded(1);
        let walker = Self::new(nucleo, done_rx);
        let cancel = Arc::clone(&walker.cancel);

        if let Err(error) = thread::Builder::new()
            .name(THREAD_NAME.into())
            .spawn(move || {
                WalkBuilder::new(&root)
                    .hidden(false)
                    .overrides(overrides)
                    .build_parallel()
                    .run(|| {
                        let injector = injector.clone();
                        let cancel = cancel.clone();
                        let root = root.clone();
                        Box::new(move |entry| {
                            if cancel.load(Ordering::Relaxed) {
                                return WalkState::Quit;
                            }
                            let Ok(entry) = entry else {
                                return WalkState::Continue;
                            };
                            if !entry
                                .file_type()
                                .is_some_and(|ft| ft.is_file() || ft.is_dir() || ft.is_symlink())
                            {
                                return WalkState::Continue;
                            }
                            let path = entry.path().strip_prefix(&root).unwrap_or(entry.path());
                            // A walker path becomes prompt text: `/` on every
                            // platform. Windows names cannot contain a backslash.
                            let mut name = path
                                .to_string_lossy()
                                .replace(std::path::MAIN_SEPARATOR, "/");
                            // `file_type` is an lstat, so follow the symlink to
                            // learn whether it points at a directory.
                            let is_directory = entry.file_type().is_some_and(|ft| ft.is_dir())
                                || entry.file_type().is_some_and(|ft| ft.is_symlink())
                                    && entry.path().metadata().is_ok_and(|m| m.is_dir());
                            if is_directory {
                                name.push('/');
                            }
                            injector.push((), |_, cols| {
                                cols[0] = Utf32String::from(name.as_str());
                            });
                            WalkState::Continue
                        })
                    });
                let _ = done_tx.send(());
            })
        {
            warn!(%error, "{WALKER_CRASHED_MSG}: failed to spawn thread");
            return None;
        }
        Some(walker)
    }

    pub(super) fn status(&self) -> WalkStatus {
        match self.done_rx.try_recv() {
            Ok(()) => WalkStatus::Done,
            Err(flume::TryRecvError::Empty) => WalkStatus::Walking,
            Err(flume::TryRecvError::Disconnected) => {
                warn!("{WALKER_CRASHED_MSG}: walker thread ended without finishing");
                WalkStatus::Crashed
            }
        }
    }
}

/// A query in the walker's `/` separators.
pub(super) fn normalize_file_query(query: &str) -> Cow<'_, str> {
    if cfg!(windows) && query.contains('\\') {
        Cow::Owned(query.replace('\\', "/"))
    } else {
        Cow::Borrowed(query)
    }
}

impl Drop for FileWalker {
    fn drop(&mut self) {
        self.cancel.store(true, Ordering::Relaxed);
    }
}

fn git_dir_excluded(root: &Path) -> Result<Override, ignore::Error> {
    OverrideBuilder::new(root).add(EXCLUDE_GIT_DIR)?.build()
}
