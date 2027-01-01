//! What a copy has that may be nowhere else, as git tells it. The machine with the copy looks, and every
//! client shows the same words.
//!
//! The copy came from another machine with its `.git`, so its config is not the user's. Git looks with
//! the repository named outright, no system or global config, no hook and no fsmonitor. First git
//! lists the config as it resolves it for that repository (a common directory and includes too), and
//! looks only when every key is one that runs no program. The look reads that config again, which is
//! safe as long as nothing writes the copy, and removal waits for every thread in it to end. Each git
//! ends by the deadline, killed if need be. What is inside submodules is not looked at, as each has a
//! config of its own.

use std::{
    env,
    ffi::OsString,
    path::Path,
    process::Stdio,
    time::{Duration, Instant},
};

use futures_lite::{
    AsyncRead, AsyncReadExt, FutureExt,
    future::try_zip,
    io::{copy, sink},
};
use smol::{Timer, process::Command};
use ukai_client::work_not_known;

const GIT: &str = "git";
const GIT_DIR: &str = ".git";
/// Every variable of git, which could name another repository or more config.
const GIT_ENV_PREFIX: &[u8] = b"GIT_";
#[cfg(not(windows))]
const NOTHING: &str = "/dev/null";
#[cfg(not(windows))]
const NO_HOOKS: &str = "core.hooksPath=/dev/null";
#[cfg(windows)]
const NOTHING: &str = "NUL";
#[cfg(windows)]
const NO_HOOKS: &str = "core.hooksPath=NUL";
const QUIET_ENV: [(&str, &str); 5] = [
    ("GIT_OPTIONAL_LOCKS", "0"),
    ("GIT_NO_LAZY_FETCH", "1"),
    ("GIT_TERMINAL_PROMPT", "0"),
    ("GIT_CONFIG_NOSYSTEM", "1"),
    ("GIT_CONFIG_GLOBAL", NOTHING),
];
const NO_PROGRAMS: [&str; 5] = [
    "--no-optional-locks",
    "-c",
    "core.fsmonitor=false",
    "-c",
    NO_HOOKS,
];
const KEYS: [&str; 5] = ["config", "--list", "--show-scope", "--name-only", "-z"];
/// Of the keys that [`KEYS`] lists, those that the command line set.
const COMMAND_SCOPE: &str = "command";
/// Sections of the config whose every key git reads without running a program. Git never reads `lfs`:
/// git-lfs only runs as a filter or a hook, and neither is let through.
const HARMLESS_SECTIONS: [&str; 5] = ["advice", "color", "lfs", "status", "user"];
/// Keys as section and name, without a subsection, that git reads without running a program. Some
/// are only written by tools beside git (gh, glab, VS Code), and git never reads them.
const HARMLESS_KEYS: [(&str, &str); 51] = [
    ("core", "repositoryformatversion"),
    ("core", "filemode"),
    ("core", "bare"),
    ("core", "logallrefupdates"),
    ("core", "ignorecase"),
    ("core", "precomposeunicode"),
    ("core", "symlinks"),
    ("core", "autocrlf"),
    ("core", "eol"),
    ("core", "safecrlf"),
    ("core", "quotepath"),
    ("core", "sharedrepository"),
    ("core", "checkstat"),
    ("core", "trustctime"),
    ("core", "untrackedcache"),
    ("core", "longpaths"),
    ("core", "sparsecheckout"),
    ("core", "sparsecheckoutcone"),
    ("extensions", "objectformat"),
    ("extensions", "refstorage"),
    ("extensions", "worktreeconfig"),
    ("index", "version"),
    ("init", "defaultbranch"),
    ("remote", "url"),
    ("remote", "pushurl"),
    ("remote", "fetch"),
    ("remote", "push"),
    ("remote", "prune"),
    ("remote", "tagopt"),
    ("remote", "gh-resolved"),
    ("remote", "glab-resolved"),
    ("remote", "glab-resolved-base"),
    ("remote", "glab-resolved-head"),
    ("remote", "github-pr-remote"),
    ("branch", "remote"),
    ("branch", "merge"),
    ("branch", "rebase"),
    ("branch", "pushremote"),
    ("branch", "description"),
    ("branch", "vscode-merge-base"),
    ("branch", "github-pr-owner-number"),
    ("submodule", "url"),
    ("submodule", "active"),
    ("pull", "rebase"),
    ("pull", "ff"),
    ("maintenance", "auto"),
    ("maintenance", "strategy"),
    ("rerere", "enabled"),
    ("push", "default"),
    ("push", "autosetupremote"),
    ("fetch", "prune"),
];
const CHANGED_FILES: [&str; 6] = [
    "status",
    "--porcelain",
    "-z",
    "--untracked-files=all",
    "--no-renames",
    "--ignore-submodules=all",
];
/// Commits of local branches and of a detached HEAD that no remote-tracking branch has.
const LOCAL_COMMITS: [&str; 7] = [
    "rev-list",
    "--count",
    "--ignore-missing",
    "HEAD",
    "--branches",
    "--not",
    "--remotes",
];
const STASHES: [&str; 5] = [
    "rev-list",
    "--walk-reflogs",
    "--count",
    "--ignore-missing",
    "refs/stash",
];
const INDEX_ENTRIES: [&str; 3] = ["ls-files", "--stage", "-z"];
/// How an entry of [`INDEX_ENTRIES`] for a submodule begins.
const SUBMODULE_ENTRY: &[u8] = b"160000 ";
const SUBMODULES_NOT_COUNTED: &str = "Changes and commits inside its submodules are not counted.";
const ENTRY_END: u8 = 0;
const CHUNK_BYTES: usize = 8 * 1024;
/// Of a short answer of git, and of what it says when it fails.
const TEXT_BYTES: usize = 64 * 1024;
const TOO_MUCH: &str = "git said more than expected";
const TOO_LONG: &str = "git did not finish in time";

/// In words, before the copy in {folder} is removed. Git may take until {limit}.
pub(crate) fn unsaved_work(folder: &Path, limit: Duration) -> String {
    counted(folder, Instant::now() + limit).unwrap_or_else(work_not_known)
}

/// Of {files} with uncommitted changes and {commits} that no remote has.
pub fn in_words(files: usize, commits: usize) -> String {
    format!(
        "It has {} with uncommitted changes, and {} that no remote had when they were last fetched.",
        counts(files, "file"),
        counts(commits, "commit"),
    )
}

/// Files with changes that are not committed, and commits that no remote has, in words.
fn counted(folder: &Path, deadline: Instant) -> Result<String, String> {
    if let Some(key) = untrusted_key(folder, deadline)? {
        return Err(format!(
            "its git config has {key}, which ukai does not know to run no program"
        ));
    }
    let mut files = 0;
    git(
        folder,
        &CHANGED_FILES.map(OsString::from),
        deadline,
        |chunk| {
            files += chunk.iter().filter(|&&byte| byte == ENTRY_END).count();
            Ok(())
        },
    )?;
    let commits = count(folder, &LOCAL_COMMITS, deadline)?;
    let mut words = in_words(files, commits);
    let stashes = count(folder, &STASHES, deadline)?;
    if stashes > 0 {
        words = format!("{words} {}", stashed(stashes));
    }
    Ok(match has_submodules(folder, deadline)? {
        true => format!("{words} {SUBMODULES_NOT_COUNTED}"),
        false => words,
    })
}

/// The first key of the repository's config, as git resolves it, that is not known to be harmless.
fn untrusted_key(folder: &Path, deadline: Instant) -> Result<Option<String>, String> {
    let listed = text(folder, &KEYS.map(OsString::from), deadline)?;
    let mut entries = listed.split(char::from(ENTRY_END));
    while let (Some(scope), Some(key)) = (entries.next(), entries.next()) {
        if scope != COMMAND_SCOPE && !is_harmless(key) {
            return Ok(Some(key.to_owned()));
        }
    }
    Ok(None)
}

fn is_harmless(key: &str) -> bool {
    let key = key.to_lowercase();
    let (Some((section, _)), Some((_, name))) = (key.split_once('.'), key.rsplit_once('.')) else {
        return false;
    };
    HARMLESS_SECTIONS.contains(&section) || HARMLESS_KEYS.contains(&(section, name))
}

fn has_submodules(folder: &Path, deadline: Instant) -> Result<bool, String> {
    let mut entry = Vec::with_capacity(SUBMODULE_ENTRY.len());
    let mut found = false;
    git(
        folder,
        &INDEX_ENTRIES.map(OsString::from),
        deadline,
        |chunk| {
            for &byte in chunk {
                if byte == ENTRY_END {
                    entry.clear();
                } else if entry.len() < SUBMODULE_ENTRY.len() {
                    entry.push(byte);
                    found |= entry == SUBMODULE_ENTRY;
                }
            }
            Ok(())
        },
    )?;
    Ok(found)
}

fn text(folder: &Path, args: &[OsString], deadline: Instant) -> Result<String, String> {
    let mut said = Vec::new();
    git(folder, args, deadline, |chunk| {
        if said.len() + chunk.len() > TEXT_BYTES {
            return Err(TOO_MUCH.to_owned());
        }
        said.extend_from_slice(chunk);
        Ok(())
    })?;
    Ok(String::from_utf8_lossy(&said).into_owned())
}

/// Runs git on the repository in {folder} alone, and gives {read} what it writes as it comes.
fn git(
    folder: &Path,
    args: &[OsString],
    deadline: Instant,
    read: impl FnMut(&[u8]) -> Result<(), String>,
) -> Result<(), String> {
    let mut command = Command::new(GIT);
    for (name, _) in env::vars_os() {
        if name.as_encoded_bytes().starts_with(GIT_ENV_PREFIX) {
            command.env_remove(name);
        }
    }
    command
        .env("GIT_DIR", folder.join(GIT_DIR))
        .env("GIT_WORK_TREE", folder)
        .envs(QUIET_ENV)
        .args(NO_PROGRAMS)
        .args(args)
        .current_dir(folder)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    smol::block_on(run(command, deadline, read))
}

async fn run(
    mut command: Command,
    deadline: Instant,
    mut read: impl FnMut(&[u8]) -> Result<(), String>,
) -> Result<(), String> {
    let mut child = command
        .spawn()
        .map_err(|error| format!("git did not run: {error}"))?;
    let (Some(out), Some(err)) = (child.stdout.take(), child.stderr.take()) else {
        return Err("git has no output".to_owned());
    };
    let finished = async {
        let said = async { Ok(error_output(err).await) };
        let ((), said) = try_zip(read_all(out, &mut read), said).await?;
        let status = child.status().await.map_err(|error| error.to_string())?;
        Ok((status, said))
    };
    let late = async {
        Timer::at(deadline).await;
        Err(TOO_LONG.to_owned())
    };
    match finished.or(late).await {
        Ok((status, _)) if status.success() => Ok(()),
        Ok((status, said)) if said.is_empty() => Err(format!("git ended with {status}")),
        Ok((_, said)) => Err(said),
        Err(why) => {
            let _ = child.kill();
            // Reaped, so a folder that hangs holds up one git at a time.
            let _ = child.status().await;
            Err(why)
        }
    }
}

async fn read_all(
    mut out: impl AsyncRead + Unpin,
    read: &mut impl FnMut(&[u8]) -> Result<(), String>,
) -> Result<(), String> {
    let mut chunk = [0; CHUNK_BYTES];
    loop {
        let count = out
            .read(&mut chunk)
            .await
            .map_err(|error| error.to_string())?;
        if count == 0 {
            return Ok(());
        }
        read(&chunk[..count])?;
    }
}

/// The beginning of what git says on its error output, which is read to its end.
async fn error_output(mut err: impl AsyncRead + Unpin) -> String {
    let mut said = Vec::new();
    let _ = (&mut err)
        .take(TEXT_BYTES as u64)
        .read_to_end(&mut said)
        .await;
    let _ = copy(err, sink()).await;
    let said = String::from_utf8_lossy(&said);
    said.trim().trim_start_matches("fatal: ").to_owned()
}

fn count(folder: &Path, args: &[&str], deadline: Instant) -> Result<usize, String> {
    let counted = text(
        folder,
        &args.iter().map(OsString::from).collect::<Vec<_>>(),
        deadline,
    )?;
    counted
        .trim()
        .parse()
        .map_err(|_| format!("git counted {counted:?}"))
}

fn stashed(stashes: usize) -> String {
    format!(
        "It also has {} that removing deletes.",
        counts(stashes, "stashed change")
    )
}

fn counts(count: usize, thing: &str) -> String {
    match count {
        1 => format!("1 {thing}"),
        _ => format!("{count} {thing}s"),
    }
}

#[cfg(test)]
mod tests {
    use std::{fs, process::Command as Process};
    #[cfg(unix)]
    use std::{
        sync::{
            Arc, Mutex,
            atomic::{AtomicUsize, Ordering},
        },
        time::SystemTime,
    };

    #[cfg(unix)]
    use makima_domain::LockExt;
    use tempfile::TempDir;
    use test_case::test_case;
    use ukai_protocol::WORK_NOT_KNOWN;

    use super::*;
    #[cfg(unix)]
    use crate::folders::Looks;

    #[cfg(unix)]
    const CONFIG: &str = "config";
    const LIMIT: Duration = Duration::from_secs(60);
    #[cfg(unix)]
    const HOUR: Duration = Duration::from_secs(3600);
    /// What a program that git must not run leaves behind.
    #[cfg(unix)]
    const RAN: &str = "ran";

    fn run(folder: &Path, args: &[&str]) {
        let config = ["-c", "user.name=ukai", "-c", "user.email=ukai@example.com"];
        let mut git = Process::new(GIT);
        git.arg("-C").arg(folder).args(config).args(args);
        assert!(git.output().unwrap().status.success(), "git {args:?}");
    }

    /// With one commit of the file `a`.
    fn repository() -> TempDir {
        let folder = tempfile::tempdir().unwrap();
        let path = folder.path();
        fs::write(path.join("a"), "first").unwrap();
        run(path, &["init", "--quiet", "--initial-branch=main"]);
        run(path, &["add", "a"]);
        run(path, &["commit", "--quiet", "--message", "first"]);
        folder
    }

    fn commit(folder: &Path, file: &str) {
        fs::write(folder.join(file), file).unwrap();
        run(folder, &["add", file]);
        run(folder, &["commit", "--quiet", "--message", file]);
    }

    #[test]
    fn a_change_and_a_commit_that_are_nowhere_else_are_counted() {
        let folder = repository();
        fs::write(folder.path().join("a"), "second").unwrap();
        assert_eq!(unsaved_work(folder.path(), LIMIT), in_words(1, 1));
    }

    /// The work stays on its branch, and main is as the remote has it.
    #[test]
    fn commits_of_every_branch_and_of_a_detached_head_count_once() {
        let folder = repository();
        let path = folder.path();
        run(path, &["update-ref", "refs/remotes/origin/main", "HEAD"]);
        run(path, &["switch", "--quiet", "--create", "work"]);
        commit(path, "b");
        run(path, &["branch", "same", "work"]);
        run(path, &["switch", "--quiet", "--detach"]);
        commit(path, "c");
        assert_eq!(unsaved_work(path, LIMIT), in_words(0, 2));
        run(path, &["switch", "--quiet", "main"]);
        assert_eq!(unsaved_work(path, LIMIT), in_words(0, 1));
    }

    #[test]
    fn stashed_changes_are_counted() {
        let folder = repository();
        let path = folder.path();
        for text in ["second", "third"] {
            fs::write(path.join("a"), text).unwrap();
            run(path, &["stash", "--quiet"]);
        }
        assert_eq!(
            unsaved_work(path, LIMIT),
            format!("{} {}", in_words(0, 1), stashed(2))
        );
    }

    #[test]
    fn each_new_file_counts_though_the_config_hides_them() {
        let folder = repository();
        let path = folder.path();
        run(path, &["config", "status.showUntrackedFiles", "no"]);
        fs::create_dir(path.join("new")).unwrap();
        fs::write(path.join("new/one"), "1").unwrap();
        fs::write(path.join("new/two"), "2").unwrap();
        assert_eq!(unsaved_work(path, LIMIT), in_words(2, 1));
    }

    #[test_case("remote.upstream.gh-resolved", "base", true ; "gh picked the base repository")]
    #[test_case("remote.origin.glab-resolved-base", "base", true ; "glab picked the base repository")]
    #[test_case("remote.origin.github-pr-remote", "true", true ; "a remote of a pull request in vs code")]
    #[test_case("branch.main.vscode-merge-base", "origin/main", true ; "vs code kept a merge base")]
    #[test_case("branch.main.github-pr-owner-number", "a#b#1", true ; "vs code tied a branch to a pull request")]
    #[test_case("lfs.repositoryformatversion", "0", true ; "git lfs")]
    #[test_case("lfs.https://example.com/info/lfs.access", "basic", true ; "git lfs with a url")]
    #[test_case("core.sparsecheckout", "true", true ; "a sparse checkout")]
    #[test_case("core.sparsecheckoutcone", "true", true ; "a sparse checkout in cone mode")]
    #[test_case("extensions.worktreeconfig", "true", true ; "a config of each worktree")]
    #[test_case("maintenance.strategy", "incremental", true ; "git maintenance")]
    #[test_case("remote.origin.promisor", "true", false ; "a promisor remote")]
    #[test_case("remote.origin.partialclonefilter", "blob:none", false ; "a partial clone filter")]
    #[test_case("remote.origin.uploadpack", "true", false ; "a program for fetching")]
    fn a_key_that_tools_write_is_known_to_run_no_program(key: &str, value: &str, is_counted: bool) {
        let folder = repository();
        run(folder.path(), &["config", key, value]);
        let said = unsaved_work(folder.path(), LIMIT);
        assert_eq!(said == in_words(0, 1), is_counted, "{said}");
        assert!(is_counted || said.starts_with(WORK_NOT_KNOWN), "{said}");
    }

    #[test]
    fn a_folder_without_git_is_not_known() {
        let folder = tempfile::tempdir().unwrap();
        assert!(unsaved_work(folder.path(), LIMIT).starts_with(WORK_NOT_KNOWN));
    }

    #[test]
    fn a_folder_inside_a_repository_is_not_known() {
        let folder = repository();
        let inside = folder.path().join("inside");
        fs::create_dir(&inside).unwrap();
        fs::write(inside.join("b"), "new").unwrap();
        assert!(unsaved_work(&inside, LIMIT).starts_with(WORK_NOT_KNOWN));
    }

    /// Writes a program that leaves [`RAN`] in {folder} and passes on what it reads.
    #[cfg(unix)]
    fn spy(folder: &Path) -> String {
        use std::os::unix::fs::PermissionsExt;

        let spy = folder.join("spy");
        let ran = folder.join(RAN);
        fs::write(&spy, format!("#!/bin/sh\ntouch '{}'\ncat\n", ran.display())).unwrap();
        fs::set_permissions(&spy, fs::Permissions::from_mode(0o755)).unwrap();
        spy.display().to_string()
    }

    #[cfg(unix)]
    #[test_case("filter", false ; "a clean filter")]
    #[test_case("fsmonitor", false ; "an fsmonitor")]
    #[test_case("include", false ; "a filter in an included file")]
    #[test_case("common", false ; "a filter in the config of a common directory")]
    #[test_case("hook", true ; "a hook")]
    fn a_program_that_the_repository_names_never_runs(names: &str, is_counted: bool) {
        let folder = repository();
        let programs = tempfile::tempdir().unwrap();
        let spy = spy(programs.path());
        let linked = programs.path().join("linked");
        let path = match names {
            "common" => {
                let common = folder.path().join(GIT_DIR);
                run(
                    folder.path(),
                    &["worktree", "add", "--quiet", linked.to_str().unwrap()],
                );
                let own = common.join("worktrees").join("linked");
                let git_dir = linked.join(GIT_DIR);
                fs::remove_file(&git_dir).unwrap();
                fs::rename(&own, &git_dir).unwrap();
                fs::write(git_dir.join("commondir"), common.to_str().unwrap()).unwrap();
                fs::copy(common.join(CONFIG), git_dir.join(CONFIG)).unwrap();
                assert_eq!(unsaved_work(&linked, LIMIT), in_words(0, 1));
                run(folder.path(), &["config", "filter.spy.clean", &spy]);
                linked.as_path()
            }
            _ => folder.path(),
        };
        match names {
            "filter" => run(path, &["config", "filter.spy.clean", &spy]),
            "fsmonitor" => run(path, &["config", "core.fsmonitor", &spy]),
            "include" => {
                let included = programs.path().join("included");
                fs::write(&included, format!("[filter \"spy\"]\n\tclean = {spy}\n")).unwrap();
                run(
                    path,
                    &["config", "include.path", included.to_str().unwrap()],
                );
            }
            "hook" => {
                let hooks = path.join(GIT_DIR).join("hooks");
                fs::create_dir_all(&hooks).unwrap();
                fs::copy(&spy, hooks.join("post-index-change")).unwrap();
            }
            _ => {}
        }
        fs::write(path.join(".gitattributes"), "* filter=spy\n").unwrap();
        // Git looks again at a file whose time changed, and would write the index.
        let a = fs::File::options()
            .write(true)
            .open(path.join("a"))
            .unwrap();
        a.set_modified(SystemTime::now() + HOUR).unwrap();
        let said = unsaved_work(path, LIMIT);
        assert!(!programs.path().join(RAN).exists(), "{said}");
        assert_eq!(said == in_words(1, 1), is_counted, "{said}");
        assert!(is_counted || said.starts_with(WORK_NOT_KNOWN), "{said}");
    }

    /// The change inside the submodule is not counted, and the words say so.
    #[test]
    fn a_copy_with_a_submodule_says_that_it_is_not_counted() {
        let inner = repository();
        let folder = repository();
        let path = folder.path();
        run(
            path,
            &[
                "-c",
                "protocol.file.allow=always",
                "submodule",
                "add",
                "--quiet",
                inner.path().to_str().unwrap(),
                "inner",
            ],
        );
        run(path, &["commit", "--quiet", "--message", "inner"]);
        fs::write(path.join("inner").join("a"), "changed").unwrap();
        assert_eq!(
            unsaved_work(path, LIMIT),
            format!("{} {SUBMODULES_NOT_COUNTED}", in_words(0, 2))
        );
    }

    /// A config that is a pipe nobody writes to holds git up, as a drive that is away would.
    #[cfg(unix)]
    #[test]
    fn a_look_that_hangs_ends_and_another_begins() {
        const STALL: Duration = Duration::from_millis(200);
        let folder = repository();
        let path = folder.path().to_owned();
        let config = path.join(GIT_DIR).join(CONFIG);
        let saved = fs::read(&config).unwrap();
        fs::remove_file(&config).unwrap();
        let made = Process::new("mkfifo").arg(&config).status().unwrap();
        assert!(made.success());
        let begun = Arc::new(AtomicUsize::new(0));
        let limit = Arc::new(Mutex::new(STALL));
        let looks = {
            let (begun, limit) = (Arc::clone(&begun), Arc::clone(&limit));
            Looks::new(move |folder| {
                begun.fetch_add(1, Ordering::SeqCst);
                unsaved_work(folder, *limit.lock_unpoisoned())
            })
        };
        let at = |limit| looks.at([path.clone()].into(), limit);
        smol::block_on(async {
            assert!(at(Duration::ZERO).await.is_empty());
            let joined = at(LIMIT).await;
            assert_eq!(joined.get(&path), Some(&work_not_known(TOO_LONG)));
            assert_eq!(begun.load(Ordering::SeqCst), 1);

            fs::remove_file(&config).unwrap();
            fs::write(&config, saved).unwrap();
            *limit.lock_unpoisoned() = LIMIT;
            let retried = at(LIMIT).await;
            assert_eq!(retried.get(&path), Some(&in_words(0, 1)));
            assert_eq!(begun.load(Ordering::SeqCst), 2);
        });
    }
}
