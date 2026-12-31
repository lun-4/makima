//! What a copy has that may be nowhere else, as git tells it. The machine with the copy looks, and every
//! client shows the same words.

use std::path::Path;
use std::process::Command;

const GIT: &str = "git";
pub const NOT_KNOWN: &str = "Whether it has work that is nowhere else is not known";

/// In words, before the copy in {folder} is removed.
pub(crate) fn unsaved_work(folder: &Path) -> String {
    match counted(folder) {
        Ok((files, commits)) => in_words(files, commits),
        Err(why) => format!("{NOT_KNOWN}: {why}."),
    }
}

/// Of {files} with uncommitted changes and {commits} that no remote has.
pub fn in_words(files: usize, commits: usize) -> String {
    format!(
        "It has {} with uncommitted changes, and {} on no remote.",
        counts(files, "file"),
        counts(commits, "commit"),
    )
}

/// Files with changes that are not committed, and commits that no remote has.
fn counted(folder: &Path) -> Result<(usize, usize), String> {
    let files = git(folder, &["status", "--porcelain"])?.lines().count();
    let commits = git(
        folder,
        &["rev-list", "--count", "HEAD", "--not", "--remotes"],
    )?;
    let commits = commits
        .trim()
        .parse()
        .map_err(|_| format!("git counted {commits:?}"))?;
    Ok((files, commits))
}

fn git(folder: &Path, args: &[&str]) -> Result<String, String> {
    let ran = Command::new(GIT).arg("-C").arg(folder).args(args).output();
    let output = ran.map_err(|error| format!("git did not run: {error}"))?;
    if !output.status.success() {
        let said = String::from_utf8_lossy(&output.stderr);
        return Err(said.trim().trim_start_matches("fatal: ").to_owned());
    }
    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}

fn counts(count: usize, thing: &str) -> String {
    match count {
        1 => format!("1 {thing}"),
        _ => format!("{count} {thing}s"),
    }
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;

    fn run(folder: &Path, args: &[&str]) {
        let config = ["-c", "user.name=ukai", "-c", "user.email=ukai@example.com"];
        let mut git = Command::new(GIT);
        git.arg("-C").arg(folder).args(config).args(args);
        assert!(git.output().unwrap().status.success(), "git {args:?}");
    }

    #[test]
    fn a_change_and_a_commit_that_are_nowhere_else_are_counted() {
        let folder = tempfile::tempdir().unwrap();
        let path = folder.path();
        fs::write(path.join("a"), "first").unwrap();
        run(path, &["init", "--quiet"]);
        run(path, &["add", "a"]);
        run(path, &["commit", "--quiet", "--message", "first"]);
        fs::write(path.join("a"), "second").unwrap();
        assert_eq!(unsaved_work(path), in_words(1, 1));
    }

    #[test]
    fn a_folder_without_git_is_not_known() {
        let folder = tempfile::tempdir().unwrap();
        assert!(unsaved_work(folder.path()).starts_with(NOT_KNOWN));
    }
}
