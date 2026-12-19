//! The git branch of a session's working directory, watched so a checkout
//! made elsewhere shows up without reading the disk every frame.

use std::fs;
use std::path::{Path, PathBuf};

use flume::Receiver;
use makima_storage::paths;
use notify::{Event, RecommendedWatcher, RecursiveMode, Watcher};

use crate::repaint::Dirty;

const HEAD_FILE: &str = "HEAD";
const HEAD_REF_PREFIX: &str = "ref: refs/heads/";
const GITDIR_PREFIX: &str = "gitdir: ";
const SHORT_SHA_LEN: usize = 7;

pub(crate) struct GitBranch {
    cwd: PathBuf,
    branch: Option<String>,
    watcher: Option<BranchWatcher>,
}

struct BranchWatcher {
    /// Nothing reads this field. It is here so it dies with its owner, and
    /// dropping it stops notify's event thread and closes the inotify fd.
    _watcher: RecommendedWatcher,
    rx: Receiver<()>,
}

impl GitBranch {
    pub(crate) fn new(cwd: PathBuf) -> Self {
        Self {
            branch: detect_branch(&cwd),
            watcher: watch_branch(&cwd),
            cwd,
        }
    }

    /// Follows {cwd}, and answers whether it moved.
    pub(crate) fn set_cwd(&mut self, cwd: &Path) -> bool {
        if self.cwd == cwd {
            return false;
        }
        self.branch = detect_branch(cwd);
        drop(self.watcher.take());
        self.watcher = watch_branch(cwd);
        self.cwd = cwd.to_path_buf();
        true
    }

    pub(crate) fn cwd(&self) -> &Path {
        &self.cwd
    }

    pub(crate) fn branch(&self) -> Option<&str> {
        self.branch.as_deref()
    }

    /// `cwd:branch`, with the home directory as `~`.
    pub(crate) fn cwd_branch_label(&self) -> String {
        let label = collapse_home(&self.cwd.to_string_lossy());
        match &self.branch {
            Some(branch) => format!("{label}:{branch}"),
            None => label,
        }
    }

    pub(crate) fn poll(&mut self) -> Dirty {
        let Some(watcher) = &self.watcher else {
            return Dirty::NO;
        };
        if watcher.rx.try_iter().next().is_none() {
            return Dirty::NO;
        }
        let branch = detect_branch(&self.cwd);
        let changed = branch != self.branch;
        self.branch = branch;
        Dirty::from(changed)
    }
}

fn collapse_home(path: &str) -> String {
    let Some(home) = paths::home() else {
        return path.to_string();
    };
    collapse_home_with(path, &home.to_string_lossy())
}

fn collapse_home_with(path: &str, home: &str) -> String {
    path.strip_prefix(home)
        .map(|rest| format!("~{rest}"))
        .unwrap_or_else(|| path.to_string())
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

fn watch_branch(cwd: &Path) -> Option<BranchWatcher> {
    let git_dir = find_git_dir(cwd)?;
    let (tx, rx) = flume::bounded(1);
    let mut watcher = notify::recommended_watcher(move |res: Result<Event, _>| {
        if res.is_ok_and(|e| e.paths.iter().any(|p| p.ends_with(HEAD_FILE))) {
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

    use super::*;
    use tempfile::TempDir;
    use test_case::test_case;

    const STALE_BRANCH: &str = "gone";
    const MAIN_HEAD: &str = "ref: refs/heads/main\n";
    const MAIN: &str = "main";
    /// Only guards against hangs; generous so a loaded runner cannot trip it.
    const WATCHER_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(30);

    #[test_case("/home/user/projects/app", "/home/user", "~/projects/app" ; "inside_home")]
    #[test_case("/tmp/other", "/home/user", "/tmp/other"                  ; "outside_home")]
    #[test_case("/home/user", "/home/user", "~"                           ; "exact_home")]
    fn collapse_home_cases(path: &str, home: &str, expected: &str) {
        assert_eq!(collapse_home_with(path, home), expected);
    }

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

    #[test]
    fn branch_is_reported_apart_from_the_cwd() {
        let (_dir, path) = tmp_with_head(Some(MAIN_HEAD));
        let branch = GitBranch::new(path.clone());
        assert_eq!(branch.cwd(), path);
        assert_eq!(branch.branch(), Some(MAIN));
        assert!(branch.cwd_branch_label().ends_with(&format!(":{MAIN}")));
    }

    /// The watcher fires for any write near `.git/HEAD`, most of which leave
    /// the branch alone, so repainting on each one means a repaint per commit,
    /// stash and index refresh while a build touches the repo. Either way the
    /// poll has to leave the bounded channel empty, or the watcher's
    /// `try_send` drops the next real switch.
    #[test_case(false => Dirty::NO  ; "unchanged_branch")]
    #[test_case(true  => Dirty::YES ; "switched_branch")]
    fn poll_reports_only_real_changes(stale: bool) -> Dirty {
        let (_dir, path) = tmp_with_head(Some(MAIN_HEAD));
        let (tx, rx) = flume::bounded(1);
        let mut branch = GitBranch::new(path);
        if stale {
            branch.branch = Some(STALE_BRANCH.into());
        }
        branch.watcher.as_mut().unwrap().rx = rx;
        tx.send(()).unwrap();

        let dirty = branch.poll();
        assert_eq!(branch.branch(), Some(MAIN));
        assert!(
            tx.try_send(()).is_ok(),
            "a full channel makes the watcher drop the next switch"
        );
        dirty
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

    /// A session builds a watcher for its first cwd and another for every
    /// `/cd`, so a watcher that is only replaced leaves a thread and an
    /// inotify fd behind per directory the session ever visited.
    #[test]
    fn set_cwd_drops_the_previous_watcher() {
        let (_first, first) = tmp_with_head(Some(MAIN_HEAD));
        let (_second, second) = tmp_with_head(Some(MAIN_HEAD));
        let (_third, third) = tmp_with_head(Some(MAIN_HEAD));

        let mut branch = GitBranch::new(first);
        let first_rx = branch.watcher.as_ref().unwrap().rx.clone();
        assert!(branch.set_cwd(&second));
        let second_rx = branch.watcher.as_ref().unwrap().rx.clone();
        assert!(branch.set_cwd(&third));
        assert!(!branch.set_cwd(&third));

        assert_watcher_dropped(&first_rx);
        assert_watcher_dropped(&second_rx);
        assert!(
            !branch.watcher.as_ref().unwrap().rx.is_disconnected(),
            "the session must keep watching the cwd it moved to"
        );
    }
}
