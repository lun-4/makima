//! The git branch of every directory that a shown session works in, watched
//! so that a checkout made elsewhere shows up.

use std::collections::{HashMap, HashSet};
use std::fs;
use std::future::pending;
use std::path::{Path, PathBuf};

use flume::Receiver;
use futures::stream::{FuturesUnordered, StreamExt};
use notify::{Event, RecommendedWatcher, RecursiveMode, Watcher};
use smol::Task;

const HEAD_FILE: &str = "HEAD";
const HEAD_REF_PREFIX: &str = "ref: refs/heads/";
const GITDIR_PREFIX: &str = "gitdir: ";
const SHORT_SHA_LEN: usize = 7;

/// By directory. The disk is read on the blocking pool: a filesystem that
/// hangs only keeps its own branch unknown.
#[derive(Default)]
pub(super) struct Branches(HashMap<String, Followed>);

/// Dropping one drops the answer of a read that still runs.
#[derive(Default)]
struct Followed {
    branch: Option<String>,
    watcher: Option<BranchWatcher>,
    reading: Option<Task<GitBranch>>,
}

struct GitBranch {
    watcher: Option<BranchWatcher>,
    branch: Option<String>,
}

struct BranchWatcher {
    /// Nothing reads this field. It is here so it dies with its owner, and
    /// dropping it stops notify's event thread and closes the inotify fd.
    _watcher: RecommendedWatcher,
    rx: Receiver<()>,
}

enum News {
    /// The watcher saw a write.
    Marked,
    Read(GitBranch),
}

impl Branches {
    /// Follows {dirs} and no others. The branch of a new one is unknown until
    /// [`Self::next`] brings it.
    pub(super) fn follow(&mut self, dirs: &HashSet<&str>) {
        self.0.retain(|dir, _| dirs.contains(dir.as_str()));
        for dir in dirs {
            if !self.0.contains_key(*dir) {
                let mut followed = Followed::default();
                followed.read(dir);
                self.0.insert((*dir).to_owned(), followed);
            }
        }
    }

    pub(super) fn of(&self, dir: &str) -> Option<&str> {
        self.0.get(dir)?.branch.as_deref()
    }

    /// Resolves once a branch was read, which [`Self::of`] answers from then
    /// on. Cancel-safe.
    pub(super) async fn next(&mut self) {
        loop {
            let mut waiting: FuturesUnordered<_> = self
                .0
                .iter_mut()
                .map(|(dir, followed)| async move { (dir.clone(), followed.news().await) })
                .collect();
            let Some((dir, news)) = waiting.next().await else {
                return pending().await;
            };
            drop(waiting);
            let Some(followed) = self.0.get_mut(&dir) else {
                continue;
            };
            match news {
                News::Marked => followed.read(&dir),
                News::Read(GitBranch { watcher, branch }) => {
                    *followed = Followed {
                        branch,
                        watcher,
                        reading: None,
                    };
                    return;
                }
            }
        }
    }

    /// Waits for every read that runs, for a port without a loop.
    #[cfg(debug_assertions)]
    pub(super) async fn settle(&mut self) {
        while self.0.values().any(|followed| followed.reading.is_some()) {
            self.next().await;
        }
    }
}

impl Followed {
    /// A write during the read leaves its mark on the watcher, which comes
    /// back with the answer.
    fn read(&mut self, dir: &str) {
        let dir = PathBuf::from(dir);
        let watcher = self.watcher.take();
        self.reading = Some(smol::unblock(move || GitBranch::read(&dir, watcher)));
    }

    async fn news(&mut self) -> News {
        if let Some(reading) = &mut self.reading {
            return News::Read(reading.await);
        }
        match &self.watcher {
            Some(watcher) if watcher.rx.recv_async().await.is_ok() => News::Marked,
            Some(_) | None => pending().await,
        }
    }
}

impl GitBranch {
    /// Watches first, so no checkout after the look is missed.
    fn read(dir: &Path, watcher: Option<BranchWatcher>) -> Self {
        Self {
            watcher: watcher.or_else(|| watch_branch(dir)),
            branch: detect_branch(dir),
        }
    }
}

fn detect_branch(cwd: &Path) -> Option<String> {
    let head = fs::read_to_string(find_git_dir(cwd)?.join(HEAD_FILE)).ok()?;
    let head = head.trim();
    head.strip_prefix(HEAD_REF_PREFIX)
        .map(str::to_string)
        .or_else(|| Some(head.get(..SHORT_SHA_LEN)?.to_string()))
}

fn find_git_dir(cwd: &Path) -> Option<PathBuf> {
    let mut dir = cwd;
    loop {
        let git = dir.join(".git");
        if git.is_dir() {
            return Some(git);
        }
        if git.is_file() {
            // Linked worktrees store a pointer here instead of a Git directory.
            let contents = fs::read_to_string(git).ok()?;
            let path = contents.trim().strip_prefix(GITDIR_PREFIX)?;
            let path = Path::new(path);
            return Some(if path.is_absolute() {
                path.to_path_buf()
            } else {
                dir.join(path)
            });
        }
        dir = dir.parent()?;
    }
}

/// Whoever only reads the file does not count. That is also this module, which would never stop
/// reading after its own reads.
fn moves_head(event: &Event) -> bool {
    !event.kind.is_access() && event.paths.iter().any(|path| path.ends_with(HEAD_FILE))
}

fn watch_branch(dir: &Path) -> Option<BranchWatcher> {
    let git_dir = find_git_dir(dir)?;
    let (tx, rx) = flume::bounded(1);
    let mut watcher = notify::recommended_watcher(move |res: Result<Event, _>| {
        if res.is_ok_and(|event| moves_head(&event)) {
            let _ = tx.try_send(());
        }
    })
    .ok()?;
    watcher.watch(&git_dir, RecursiveMode::NonRecursive).ok()?;
    Some(BranchWatcher {
        _watcher: watcher,
        rx,
    })
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use flume::RecvTimeoutError;
    use notify::EventKind;
    use notify::event::{AccessKind, AccessMode, ModifyKind, RenameMode};
    use tempfile::TempDir;
    use test_case::test_case;

    use super::*;
    use crate::test_support::block_on_bounded;

    const MAIN_HEAD: &str = "ref: refs/heads/main\n";
    const FEATURE_HEAD: &str = "ref: refs/heads/feature\n";
    const MAIN: &str = "main";
    const FEATURE: &str = "feature";
    /// Only guards against hangs; generous so a loaded runner cannot trip it.
    const WATCHER_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(30);

    fn tmp_with_head(content: Option<&str>) -> (TempDir, PathBuf) {
        let dir = TempDir::new().unwrap();
        if let Some(head) = content {
            let git = dir.path().join(".git");
            fs::create_dir(&git).unwrap();
            fs::write(git.join(HEAD_FILE), head).unwrap();
        }
        let path = dir.path().to_path_buf();
        (dir, path)
    }

    #[test_case(Some("ref: refs/heads/feature/foo\n"), Some("feature/foo") ; "regular_ref")]
    #[test_case(Some("abc1234deadbeef\n"),            Some("abc1234")      ; "detached_head")]
    #[test_case(None,                                 None                 ; "no_git_dir")]
    fn detect_branch_cases(head: Option<&str>, expected: Option<&str>) {
        let (_dir, path) = tmp_with_head(head);
        assert_eq!(detect_branch(&path), expected.map(String::from));
    }

    #[test]
    fn detect_branch_from_subdirectory() {
        let (_dir, path) = tmp_with_head(Some(MAIN_HEAD));
        let sub = path.join("sub");
        fs::create_dir(&sub).unwrap();
        assert_eq!(detect_branch(&sub), Some(MAIN.to_string()));
    }

    #[test]
    fn detect_branch_from_worktree_gitfile() {
        let (_main, main_path) = tmp_with_head(None);
        let worktree = TempDir::new().unwrap();
        let git_dir = main_path.join(".git");
        fs::create_dir(&git_dir).unwrap();
        let worktree_git = git_dir.join("worktrees/feature");
        fs::create_dir_all(&worktree_git).unwrap();
        fs::write(worktree_git.join(HEAD_FILE), "ref: refs/heads/feature\n").unwrap();
        fs::write(
            worktree.path().join(".git"),
            format!("{GITDIR_PREFIX}{}\n", worktree_git.display()),
        )
        .unwrap();

        assert_eq!(detect_branch(worktree.path()), Some("feature".to_string()));
    }

    #[test_case(EventKind::Access(AccessKind::Open(AccessMode::Read)), HEAD_FILE => false ; "opened")]
    #[test_case(EventKind::Access(AccessKind::Close(AccessMode::Read)), HEAD_FILE => false ; "read_to_the_end")]
    #[test_case(EventKind::Modify(ModifyKind::Any), HEAD_FILE => true ; "written")]
    #[test_case(EventKind::Modify(ModifyKind::Name(RenameMode::To)), HEAD_FILE => true ; "renamed_into_place")]
    #[test_case(EventKind::Modify(ModifyKind::Any), "index" => false ; "another_file")]
    fn only_a_change_of_the_head_is_a_reason_to_read_it(kind: EventKind, file: &str) -> bool {
        moves_head(&Event::new(kind).add_path(Path::new("/r/.git").join(file)))
    }

    fn follow(branches: &mut Branches, dirs: &[&Path]) {
        let dirs = dirs.iter().map(|dir| dir.to_str().unwrap()).collect();
        branches.follow(&dirs);
        block_on_bounded(branches.settle());
    }

    fn branch<'a>(branches: &'a Branches, dir: &Path) -> Option<&'a str> {
        branches.of(dir.to_str().unwrap())
    }

    fn watched(branches: &Branches, dir: &Path) -> Receiver<()> {
        let followed = &branches.0[dir.to_str().unwrap()];
        followed.watcher.as_ref().unwrap().rx.clone()
    }

    #[test]
    fn a_checkout_elsewhere_shows_up() {
        let (_dir, path) = tmp_with_head(Some(MAIN_HEAD));
        let mut branches = Branches::default();
        follow(&mut branches, &[&path]);
        assert_eq!(branch(&branches, &path), Some(MAIN));

        fs::write(path.join(".git").join(HEAD_FILE), FEATURE_HEAD).unwrap();
        block_on_bounded(async {
            while branch(&branches, &path) != Some(FEATURE) {
                branches.next().await;
            }
        });
    }

    /// The watcher only tries to send, so a mark left behind would make it
    /// drop the next real switch.
    #[test]
    fn a_look_at_a_change_takes_its_mark() {
        let (_dir, path) = tmp_with_head(Some(MAIN_HEAD));
        let (tx, rx) = flume::bounded(1);
        let mut branches = Branches::default();
        follow(&mut branches, &[&path]);
        let known = branches.0.get_mut(path.to_str().unwrap()).unwrap();
        known.watcher.as_mut().unwrap().rx = rx;
        tx.send(()).unwrap();

        block_on_bounded(branches.next());
        assert_eq!(branch(&branches, &path), Some(MAIN));
        assert!(tx.try_send(()).is_ok());
    }

    /// Dropping a watcher only asks notify's event thread to stop, and the
    /// sender dies on that thread, so wait for the channel to close instead of
    /// asserting on the spot.
    fn assert_watcher_dropped(rx: &Receiver<()>) {
        let deadline = Instant::now() + WATCHER_SHUTDOWN_TIMEOUT;
        loop {
            match rx.recv_deadline(deadline) {
                Err(RecvTimeoutError::Disconnected) => return,
                Ok(()) => {}
                Err(RecvTimeoutError::Timeout) => {
                    panic!("the replaced watcher kept its event thread alive")
                }
            }
        }
    }

    /// Every `/cd` brings another directory, so one that is no longer shown
    /// must not leave a thread and an inotify fd behind.
    #[test]
    fn a_directory_nobody_shows_is_let_go() {
        let (_first, first) = tmp_with_head(Some(MAIN_HEAD));
        let (_second, second) = tmp_with_head(Some(FEATURE_HEAD));
        let mut branches = Branches::default();
        follow(&mut branches, &[&first]);
        let gone = watched(&branches, &first);
        follow(&mut branches, &[&second]);
        follow(&mut branches, &[&second]);

        assert_watcher_dropped(&gone);
        assert_eq!(branch(&branches, &first), None);
        assert_eq!(branch(&branches, &second), Some(FEATURE));
        assert!(!watched(&branches, &second).is_disconnected());
    }
}
