//! Which files of a project are sent.

use std::{
    collections::BTreeMap,
    ffi::OsStr,
    fs, io,
    path::{Component, Path, PathBuf},
    process::{Command, Stdio},
    time::SystemTime,
};

use ignore::WalkBuilder;
use serde::{Deserialize, Serialize};

use crate::send::SendError;

const GIT_DIR: &str = ".git";
const GIT_HEAD: &str = "HEAD";
/// What a `.git` file starts with.
const GIT_POINTER: &str = "gitdir:";
/// In a git folder.
const OBJECTS: &str = "objects";
/// Other places with objects of the repository, one per line and relative to [`OBJECTS`].
const ALTERNATES: &str = "objects/info/alternates";
const JJ_DIR: &str = ".jj";
const JJ_REPO: &str = "repo";
/// Git allows no ref with this ending, so in history it is always a lock.
const LOCK_EXTENSION: &str = "lock";
/// The daemon may not start a program that the repository's own config names.
const NO_FSMONITOR: [&str; 2] = ["-c", "core.fsmonitor=false"];
const LIST_FILES: [&str; 5] = [
    "ls-files",
    "-z",
    "--cached",
    "--others",
    "--exclude-standard",
];
/// Set when the daemon was started from a git hook, and they would point git at that repository.
const INHERITED_GIT_ENV: [&str; 7] = [
    "GIT_DIR",
    "GIT_WORK_TREE",
    "GIT_INDEX_FILE",
    "GIT_COMMON_DIR",
    "GIT_OBJECT_DIRECTORY",
    "GIT_ALTERNATE_OBJECT_DIRECTORIES",
    "GIT_NAMESPACE",
];

pub const WORKTREE: &str = "primary is a worktree. Make the main checkout the primary";
pub const INSIDE_REPOSITORY: &str =
    "the project is inside a repository: make the repository root the project";
/// Said of a folder in the project. Its files are sent, and git finds no history for them there.
pub const CUT_OFF: &str = "is a linked worktree. Its history is not part of the project, so git does not work there in the copy";
/// As [`BORROWED`], of a repository further down. Said after its folder.
pub const BORROWS: &str = "borrows objects from another repository, which is not part of the project, so git does not work there in the copy";
pub const BORROWED: &str = "the repository borrows objects from another one, as after `git clone --shared` or `--reference`, and git would not work in a copy. Run `git repack -a -d` in it and delete .git/objects/info/alternates";
pub const NO_GIT: &str =
    "git is not installed, so tracked files that match an ignore pattern are not sent";

/// What a copy would send.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct Plan {
    pub files: u64,
    pub bytes: u64,
    pub warnings: Vec<String>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Kind {
    Dir,
    File,
    Symlink,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct Found {
    pub(crate) kind: Kind,
    size: u64,
    /// `None` for folders: what changes in them shows in their entries.
    modified: Option<SystemTime>,
}

/// Paths relative to the project, which is itself the empty path. Folders sort before their
/// contents.
type Listing = BTreeMap<PathBuf, Found>;

#[derive(Debug, Default)]
pub(crate) struct FileSet {
    pub(crate) tree: Listing,
    /// Everything in `.git` and `.jj`, which must not change while it is sent.
    pub(crate) history: Listing,
    history_roots: Vec<PathBuf>,
    /// Folders in the project whose history is somewhere that the copy does not have, and how.
    cut_off: BTreeMap<PathBuf, &'static str>,
    git_missing: bool,
}

impl FileSet {
    pub(crate) fn plan(&self) -> Plan {
        let files = || {
            self.tree
                .values()
                .chain(self.history.values())
                .filter(|found| found.kind != Kind::Dir)
        };
        Plan {
            files: files().count() as u64,
            bytes: files().map(|found| found.size).sum(),
            warnings: self
                .git_missing
                .then(|| NO_GIT.to_owned())
                .into_iter()
                .chain(
                    self.cut_off
                        .iter()
                        .map(|(folder, how)| format!("{} {how}", folder.display())),
                )
                .collect(),
        }
    }

    /// Whether `.git` and `.jj` are still as they were listed.
    pub(crate) fn history_held_still(&self, root: &Path) -> Result<bool, SendError> {
        let mut now = Listing::new();
        for path in &self.history_roots {
            list_whole(root, path, &mut now)?;
        }
        Ok(now == self.history)
    }
}

/// `None` for what is gone and for sockets and the like, which cannot be sent.
pub(crate) fn look(path: &Path) -> Result<Option<Found>, SendError> {
    let metadata = match fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if is_gone(&error) => return Ok(None),
        Err(error) => return Err(SendError::read(path, error)),
    };
    let kind = match metadata.file_type() {
        kind if kind.is_dir() => Kind::Dir,
        kind if kind.is_file() => Kind::File,
        kind if kind.is_symlink() => Kind::Symlink,
        _ => return Ok(None),
    };
    Ok(Some(Found {
        kind,
        size: if kind == Kind::File {
            metadata.len()
        } else {
            0
        },
        modified: if kind == Kind::Dir {
            None
        } else {
            metadata.modified().ok()
        },
    }))
}

pub(crate) fn is_gone(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
    )
}

fn exists(path: &Path) -> bool {
    fs::symlink_metadata(path).is_ok()
}

fn is_real_dir(path: &Path) -> bool {
    fs::symlink_metadata(path).is_ok_and(|metadata| metadata.is_dir())
}

/// Whether git takes `folder` for the root of a checkout. A submodule has a `.git` file.
fn is_git(folder: &Path) -> bool {
    let git = folder.join(GIT_DIR);
    git.is_file() || exists(&git.join(GIT_HEAD))
}

/// Whether a `.git` file names a place that is not there, as in the copy of a worktree. Git lists
/// nothing in such a folder.
fn is_dangling(folder: &Path) -> bool {
    named_in(&folder.join(GIT_DIR), Some(GIT_POINTER))
        .is_some_and(|path| !exists(&folder.join(path)))
}

fn is_repository(folder: &Path) -> bool {
    is_git(folder) || exists(&folder.join(JJ_DIR).join(JJ_REPO))
}

fn is_history(name: &OsStr) -> bool {
    name == GIT_DIR || name == JJ_DIR
}

/// Whether the history of a folder is somewhere else, so that its copy would have none.
#[must_use]
pub fn is_worktree(folder: &Path) -> bool {
    let elsewhere = |path: PathBuf| exists(&path) && !is_real_dir(&path);
    elsewhere(folder.join(GIT_DIR)) || elsewhere(folder.join(JJ_DIR).join(JJ_REPO))
}

/// Whether the `.git` or `.jj` in a folder of the project names a place that means nothing in a
/// copy: one outside, or an absolute one. That of a submodule leads to the project's own `.git`.
fn is_cut_off(root: &Path, dir: &Path) -> bool {
    let jj = dir.join(JJ_DIR);
    let git = named_in(&root.join(dir).join(GIT_DIR), Some(GIT_POINTER)).map(|path| dir.join(path));
    let repo = named_in(&root.join(&jj).join(JJ_REPO), None).map(|path| jj.join(path));
    [git, repo]
        .into_iter()
        .flatten()
        .any(|path| path.is_absolute() || leaves(&path))
}

/// The path that a pointer file has, after `label`. `None` for a folder.
fn named_in(pointer: &Path, label: Option<&str>) -> Option<PathBuf> {
    if is_real_dir(pointer) {
        return None;
    }
    let text = fs::read_to_string(pointer).ok()?;
    let path = match label {
        Some(label) => text.strip_prefix(label)?,
        None => &text,
    };
    Some(PathBuf::from(path.trim()))
}

/// Whether the git folder `git` in the project at `root` takes objects from a place that means
/// nothing in a copy.
fn borrows(root: &Path, git: &Path) -> bool {
    let objects = git.join(OBJECTS);
    let named = fs::read_to_string(root.join(git).join(ALTERNATES)).unwrap_or_default();
    let mut named = named
        .lines()
        .filter(|line| !line.is_empty() && !line.starts_with('#'));
    named.any(|line| {
        let path = objects.join(line);
        path.is_absolute() || leaves(&path)
    })
}

/// Whether the project's own repository does, so that git would not work in the copy.
pub(crate) fn is_borrowed(folder: &Path) -> bool {
    borrows(folder, Path::new(GIT_DIR))
}

/// Whether a relative path goes above where it starts.
fn leaves(path: &Path) -> bool {
    let mut depth = 0_i32;
    path.components().any(|component| {
        depth += match component {
            Component::ParentDir => -1,
            Component::Normal(_) => 1,
            _ => 0,
        };
        depth < 0
    })
}

/// Refuses a part of a repository, whose history is above it.
pub(crate) fn check_root(folder: &Path) -> Result<(), SendError> {
    if !is_repository(folder) && folder.ancestors().skip(1).any(is_repository) {
        return Err(SendError::InsideRepository);
    }
    Ok(())
}

pub(crate) fn is_installed(git: &OsStr) -> bool {
    Command::new(git)
        .arg("--version")
        .stdin(Stdio::null())
        .output()
        .is_ok_and(|output| output.status.success())
}

/// Lists the project at `root`. Without `git`, ignore files alone decide.
pub(crate) fn list(root: &Path, git: Option<&OsStr>) -> Result<FileSet, SendError> {
    let mut lister = Lister {
        root,
        git,
        set: FileSet::default(),
    };
    if !lister.add_dir(Path::new(""))? {
        return Err(SendError::Missing(root.to_owned()));
    }
    lister.add_contents(Path::new(""))?;
    lister.name_borrowers();
    Ok(lister.set)
}

struct Lister<'a> {
    root: &'a Path,
    git: Option<&'a OsStr>,
    set: FileSet,
}

impl Lister<'_> {
    /// Also submodules, whose objects are below the `.git` of the project.
    fn name_borrowers(&mut self) {
        for path in self.set.history.keys() {
            let Some(git) = path.to_str().and_then(|path| path.strip_suffix(ALTERNATES)) else {
                continue;
            };
            let git = Path::new(git);
            if borrows(self.root, git) {
                let folder = match git.file_name() {
                    Some(name) if name == GIT_DIR => git.parent().unwrap_or(git),
                    _ => git,
                };
                self.set.cut_off.insert(folder.to_owned(), BORROWS);
            }
        }
    }

    fn add_contents(&mut self, dir: &Path) -> Result<(), SendError> {
        let folder = self.root.join(dir);
        match self.git {
            Some(git) if is_git(&folder) && !is_dangling(&folder) => {
                for path in git_files(git, &folder)? {
                    self.add_listed(dir, &path)?;
                }
                Ok(())
            }
            _ => self.walk(&folder),
        }
    }

    /// Adds a folder, the folders above it and the history right inside it. `false` if it is not
    /// a folder, or is behind a symlink.
    fn add_dir(&mut self, dir: &Path) -> Result<bool, SendError> {
        if let Some(found) = self.set.tree.get(dir) {
            return Ok(found.kind == Kind::Dir);
        }
        if let Some(parent) = dir.parent()
            && !self.add_dir(parent)?
        {
            return Ok(false);
        }
        let folder = self.root.join(dir);
        let Some(found) = look(&folder)?.filter(|found| found.kind == Kind::Dir) else {
            return Ok(false);
        };
        self.set.tree.insert(dir.to_owned(), found);
        self.set.git_missing |= self.git.is_none() && is_git(&folder);
        if dir != Path::new("") && is_cut_off(self.root, dir) {
            self.set.cut_off.insert(dir.to_owned(), CUT_OFF);
        }
        for name in [GIT_DIR, JJ_DIR] {
            let path = dir.join(name);
            if exists(&self.root.join(&path)) {
                list_whole(self.root, &path, &mut self.set.history)?;
                self.set.history_roots.push(path);
            }
        }
        Ok(true)
    }

    /// Adds a path that git listed in the repository at `repository`.
    fn add_listed(&mut self, repository: &Path, listed: &Path) -> Result<(), SendError> {
        let outside_history: PathBuf = listed
            .components()
            .take_while(|component| !is_history(component.as_os_str()))
            .collect();
        let path = repository.join(&outside_history);
        if outside_history.components().count() < listed.components().count() {
            return self.add_dir(&path).map(drop);
        }
        if !self.add_dir(path.parent().unwrap_or(repository))? {
            return Ok(());
        }
        let Some(found) = look(&self.root.join(&path))? else {
            return Ok(());
        };
        if found.kind != Kind::Dir {
            self.set.tree.insert(path, found);
            return Ok(());
        }
        // A submodule, which has no `.git` until it is initialized, or a nested repository.
        self.add_dir(&path)?;
        if is_git(&self.root.join(&path)) {
            self.add_contents(&path)?;
        }
        Ok(())
    }

    fn walk(&mut self, folder: &Path) -> Result<(), SendError> {
        let git_lists = self.git.is_some();
        let walk = WalkBuilder::new(folder)
            .hidden(false)
            .ignore(false)
            .parents(false)
            .require_git(false)
            .git_ignore(true)
            .git_exclude(true)
            .git_global(true)
            .filter_entry(move |entry| {
                let in_repository = entry.depth() > 1 && entry.path().parent().is_some_and(is_git);
                !is_history(entry.file_name()) && !(git_lists && in_repository)
            })
            .build();
        for entry in walk {
            let entry = match entry {
                Ok(entry) => entry,
                Err(error) if error.io_error().is_some_and(is_gone) => continue,
                Err(error) => return Err(SendError::Walk(error.to_string())),
            };
            if entry.depth() == 0 {
                continue;
            }
            let path = entry
                .path()
                .strip_prefix(self.root)
                .map_err(|error| SendError::Walk(error.to_string()))?;
            match look(entry.path())? {
                Some(found) if found.kind != Kind::Dir => {
                    self.set.tree.insert(path.to_owned(), found);
                }
                Some(_) => {
                    self.add_dir(path)?;
                    if git_lists && is_git(entry.path()) {
                        self.add_contents(path)?;
                    }
                }
                None => {}
            }
        }
        Ok(())
    }
}

/// Adds the history at `path`, ignored or not. Locks stay behind: whoever holds
/// one releases it here and never in the copy, where git would wait for it.
fn list_whole(root: &Path, path: &Path, listing: &mut Listing) -> Result<(), SendError> {
    let full = root.join(path);
    let Some(found) = look(&full)? else {
        return Ok(());
    };
    let is_dir = found.kind == Kind::Dir;
    if !is_dir && path.extension().is_some_and(|end| end == LOCK_EXTENSION) {
        return Ok(());
    }
    listing.insert(path.to_owned(), found);
    if !is_dir {
        return Ok(());
    }
    let entries = match fs::read_dir(&full) {
        Ok(entries) => entries,
        Err(error) if is_gone(&error) => return Ok(()),
        Err(error) => return Err(SendError::read(&full, error)),
    };
    for entry in entries {
        let entry = entry.map_err(|error| SendError::read(&full, error))?;
        list_whole(root, &path.join(entry.file_name()), listing)?;
    }
    Ok(())
}

fn git_files(git: &OsStr, folder: &Path) -> Result<Vec<PathBuf>, SendError> {
    let mut command = Command::new(git);
    for name in INHERITED_GIT_ENV {
        command.env_remove(name);
    }
    if let Some(parent) = folder.parent() {
        command.env("GIT_CEILING_DIRECTORIES", parent);
    }
    let output = command
        .args(NO_FSMONITOR)
        .args(LIST_FILES)
        .env("GIT_OPTIONAL_LOCKS", "0")
        .current_dir(folder)
        .stdin(Stdio::null())
        .output()
        .map_err(|error| SendError::read(folder, error))?;
    if !output.status.success() {
        return Err(SendError::Git {
            folder: folder.to_owned(),
            message: String::from_utf8_lossy(&output.stderr).trim().to_owned(),
        });
    }
    Ok(output
        .stdout
        .split(|byte| *byte == 0)
        .filter(|name| !name.is_empty())
        .map(path_of)
        // git ends the names of nested repositories with a slash.
        .map(|path| {
            path.components()
                .filter(|component| matches!(component, Component::Normal(_)))
                .collect()
        })
        .collect())
}

#[cfg(unix)]
fn path_of(name: &[u8]) -> PathBuf {
    use std::os::unix::ffi::OsStrExt;
    PathBuf::from(OsStr::from_bytes(name))
}

#[cfg(not(unix))]
fn path_of(name: &[u8]) -> PathBuf {
    PathBuf::from(String::from_utf8_lossy(name).into_owned())
}
