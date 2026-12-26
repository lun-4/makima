//! Real folders and real repositories, sent through memory.
#![cfg(unix)]

use std::{
    collections::BTreeMap,
    ffi::OsStr,
    fs,
    io::{self, Write},
    os::unix::fs::{PermissionsExt, symlink},
    path::{Path, PathBuf},
    process::Command,
};

use tempfile::TempDir;
use test_case::test_case;
use ukai_transfer::{
    BORROWED, BORROWS, CUT_OFF, INSIDE_REPOSITORY, Incoming, KEPT_CHANGING, NO_GIT, ReceiveError,
    SendError, Source, WORKTREE, clean, incoming_folder, leaving_folder, remove,
};

const GIT: &str = "git";
const NO_SUCH_GIT: &str = "/nonexistent/git";
const ID: &str = "t1";
const NAME: &str = "app-1234";
const READ_ONLY_DIR: u32 = 0o555;

struct Desk {
    temp: TempDir,
}

impl Desk {
    fn new() -> Self {
        Self {
            temp: tempfile::tempdir().unwrap(),
        }
    }

    fn app(&self) -> PathBuf {
        self.temp.path().join("home/app")
    }

    fn root(&self) -> PathBuf {
        self.temp.path().join("projects")
    }

    /// Writes files into the app, making folders as needed.
    fn write(&self, files: &[(&str, &str)]) {
        for (path, contents) in files {
            let path = self.app().join(path);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, contents).unwrap();
        }
    }

    /// A repository with everything written so far committed.
    fn repository(&self, inside: &str) {
        let folder = self.app().join(inside);
        git(&folder, &["init", "-q"]);
        git(&folder, &["add", "-A"]);
        git(&folder, &["commit", "-qm", "first", "--allow-empty"]);
    }

    fn copy(&self) -> PathBuf {
        self.copy_with(GIT).unwrap()
    }

    fn copy_with(&self, program: &str) -> Result<PathBuf, ReceiveError> {
        let mut stream = Vec::new();
        let source = Source::open(&self.app(), OsStr::new(program)).unwrap();
        // The receiver hears of a failure too.
        let _ = source.send(&mut stream);
        self.receive(&stream)
    }

    fn receive(&self, stream: &[u8]) -> Result<PathBuf, ReceiveError> {
        Incoming::receive(&mut &*stream, &self.root(), ID, |_, _| {})?.place(NAME)
    }
}

fn git(folder: &Path, arguments: &[&str]) -> String {
    let output = Command::new(GIT)
        .args([
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@t",
            "-c",
            "commit.gpgsign=false",
            "-c",
            "protocol.file.allow=always",
            // It runs detached and changes the repository after the command.
            "-c",
            "maintenance.auto=false",
        ])
        .args(arguments)
        .current_dir(folder)
        .output()
        .unwrap();
    assert!(output.status.success(), "git {arguments:?}: {output:?}");
    String::from_utf8(output.stdout).unwrap()
}

/// Every path below `folder` with its mode and what it holds.
fn tree(folder: &Path) -> BTreeMap<String, (u32, String)> {
    fn add(folder: &Path, prefix: &str, into: &mut BTreeMap<String, (u32, String)>) {
        for entry in fs::read_dir(folder).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            let name = format!("{prefix}{}", entry.file_name().to_str().unwrap());
            let metadata = fs::symlink_metadata(&path).unwrap();
            let holds = if metadata.is_dir() {
                add(&path, &format!("{name}/"), into);
                "folder".to_owned()
            } else if metadata.is_symlink() {
                format!("-> {}", fs::read_link(&path).unwrap().display())
            } else {
                String::from_utf8_lossy(&fs::read(&path).unwrap()).into_owned()
            };
            into.insert(name, (metadata.permissions().mode(), holds));
        }
    }
    let mut found = BTreeMap::new();
    add(folder, "", &mut found);
    found
}

fn chmod(path: &Path, mode: u32) {
    fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
}

fn names(folder: &Path) -> Vec<String> {
    let mut names: Vec<String> = fs::read_dir(folder)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    names
}

#[test]
fn transfer_rules() {
    let desk = Desk::new();
    desk.write(&[
        ("tracked.pack", "matches a pattern"),
        ("src/main.rs", "fn main() {}"),
        ("deleted", "gone"),
        ("swapped/inner", "tracked"),
        ("linked/inner", "tracked"),
        ("deep/logs/keep", "tracked"),
    ]);
    desk.repository("");
    desk.write(&[
        (".gitignore", "logs/\n*.pack\nlinked\n"),
        (".ignore", "*\n"),
        ("sub/.gitignore", "local\n"),
        ("sub/local", "ignored"),
        ("sub/kept", "sent"),
        ("logs/today", "ignored"),
        ("deep/logs/new", "ignored"),
        ("big.pack", "ignored"),
        ("excluded", "ignored"),
        (".env", "SECRET=1"),
        (".git/info/exclude", "excluded\n"),
        (".git/objects/pack/own.pack", "history is sent whole"),
        (".jj/.gitignore", "/*\n"),
        (".jj/repo/store/type", "git"),
        (".jj/logs/op", "history is sent whole"),
    ]);
    let app = desk.app();
    fs::create_dir_all(app.join(".git/empty")).unwrap();
    fs::remove_file(app.join("deleted")).unwrap();
    // Tracked folders that are symlinks by now: git still lists what was in them.
    let outside = desk.temp.path().join("outside");
    fs::create_dir(&outside).unwrap();
    fs::write(outside.join("inner"), "not part of the project").unwrap();
    for folder in ["swapped", "linked"] {
        fs::remove_dir_all(app.join(folder)).unwrap();
        symlink(&outside, app.join(folder)).unwrap();
    }
    symlink("src//main.rs", app.join("short")).unwrap();
    symlink("x/".repeat(90), app.join("long")).unwrap();
    chmod(&app.join("src/main.rs"), 0o750);
    chmod(&app.join("src"), 0o711);
    chmod(&app, 0o700);

    let mut expected = tree(&app);
    for ignored in [
        "sub/local",
        "logs",
        "logs/today",
        "deep/logs/new",
        "big.pack",
        "excluded",
        "linked",
    ] {
        assert!(expected.remove(ignored).is_some(), "{ignored}");
    }
    let plan = Source::open(&app, OsStr::new(GIT)).unwrap().plan().unwrap();
    let copy = desk.copy();
    assert_eq!(tree(&copy), expected);
    assert_eq!(
        fs::metadata(&copy).unwrap().permissions().mode() & 0o777,
        0o700
    );
    assert_eq!(names(&desk.root()), [NAME]);
    assert_eq!(git(&copy, &["status", "-s"]), git(&app, &["status", "-s"]));

    let is_file = |held: &&(u32, String)| held.1 != "folder";
    assert_eq!(plan.files, expected.values().filter(is_file).count() as u64);
    assert!(plan.warnings.is_empty());
}

/// Other systems have no such names.
#[cfg(target_os = "linux")]
#[test]
fn a_long_path_that_starts_with_no_text_is_copied() {
    use std::os::unix::ffi::OsStrExt;
    let desk = Desk::new();
    let long = Path::new(OsStr::from_bytes(b"\xDCbung")).join("x".repeat(100));
    let folder = desk.app().join(&long);
    fs::create_dir_all(folder.join("inner")).unwrap();
    fs::write(folder.join("file"), "contents").unwrap();
    // Too large to be read as a whole first.
    fs::write(folder.join("large"), vec![b'x'; (16 << 20) + 1]).unwrap();
    symlink("file", folder.join("short")).unwrap();
    symlink("x/".repeat(90), folder.join("long")).unwrap();
    let copy = desk.copy();
    assert!(tree(&copy.join(&long)) == tree(&folder));
    assert_eq!(fs::read_dir(&copy).unwrap().count(), 1);
}

#[test]
fn the_plan_counts_only_what_is_sent() {
    let desk = Desk::new();
    desk.write(&[(".gitignore", "big\n"), ("big", "0123456789"), ("a", "123")]);
    let plan = Source::open(&desk.app(), OsStr::new(GIT))
        .unwrap()
        .plan()
        .unwrap();
    assert_eq!((plan.files, plan.bytes), (2, 7));
}

#[test]
fn submodules_and_nested_repositories_bring_their_own_history() {
    let desk = Desk::new();
    let library = desk.temp.path().join("library");
    fs::create_dir(&library).unwrap();
    git(&library, &["init", "-q"]);
    fs::write(library.join("lib.rs"), "lib").unwrap();
    git(&library, &["add", "-A"]);
    git(&library, &["commit", "-qm", "lib"]);
    desk.write(&[("a", "a"), ("nested/tracked.log", "forced")]);
    desk.repository("nested");
    desk.write(&[
        ("nested/.gitignore", "*.log\n"),
        ("nested/new.log", "ignored"),
        ("nested/new", "sent"),
    ]);
    git(&desk.app(), &["init", "-q"]);
    git(
        &desk.app(),
        &[
            "submodule",
            "add",
            "-q",
            library.to_str().unwrap(),
            "vendor/lib",
        ],
    );
    git(&desk.app(), &["commit", "-qm", "sub"]);
    desk.write(&[("vendor/lib/untracked", "sent")]);

    let mut expected = tree(&desk.app());
    assert!(expected.remove("nested/new.log").is_some());
    let copy = desk.copy();
    assert_eq!(tree(&copy), expected);
    for repository in ["", "nested", "vendor/lib"] {
        git(&copy.join(repository), &["fsck", "--strict"]);
        git(&copy.join(repository), &["log", "-1"]);
    }
}

#[test]
fn a_nested_worktree_of_another_repository_is_named() {
    let desk = Desk::new();
    let library = desk.temp.path().join("library");
    fs::create_dir(&library).unwrap();
    git(&library, &["init", "-q"]);
    git(&library, &["commit", "-qm", "lib", "--allow-empty"]);
    desk.write(&[("a", "a"), ("jj/.jj/repo", "../../../elsewhere/.jj/repo")]);
    desk.repository("");
    let library = library.to_str().unwrap();
    git(&desk.app(), &["submodule", "add", "-q", library, "sub"]);
    let warnings = || {
        let source = Source::open(&desk.app(), OsStr::new(GIT)).unwrap();
        source.plan().unwrap().warnings
    };
    let cut_off = |folder: &str| format!("{folder} {CUT_OFF}");
    assert_eq!(warnings(), [cut_off("jj")]);
    let tree = desk.app().join("tree");
    let tree = tree.to_str().unwrap();
    git(library.as_ref(), &["worktree", "add", "-q", tree]);
    assert_eq!(warnings(), [cut_off("jj"), cut_off("tree")]);
    assert!(desk.copy().join("tree/.git").is_file());
}

#[test]
fn locks_that_git_holds_are_not_copied() {
    const LOCKS: [&str; 2] = [".git/index.lock", ".git/objects/maintenance.lock"];
    let desk = Desk::new();
    desk.write(&[("Cargo.lock", "not a lock of git")]);
    desk.repository("");
    desk.write(&LOCKS.map(|lock| (lock, "")));
    let mut expected = tree(&desk.app());
    for lock in LOCKS {
        assert!(expected.remove(lock).is_some(), "{lock}");
    }
    let copy = desk.copy();
    assert_eq!(tree(&copy), expected);
    git(&copy, &["commit", "-qm", "second", "--allow-empty"]);
}

#[test]
fn outside_git_only_the_folders_own_ignore_files_count() {
    let desk = Desk::new();
    desk.write(&[
        ("../.gitignore", "*\n"),
        (".gitignore", "target/\n.jj/\n"),
        (".ignore", "*\n"),
        (".env", "SECRET=1"),
        ("target/out", "ignored"),
        ("src/a", "a"),
        ("src/.gitignore", "b\n"),
        ("src/b", "ignored"),
        ("nested/tracked.log", "tracked"),
    ]);
    desk.repository("nested");
    desk.write(&[
        ("nested/.gitignore", "*.log\n"),
        (".jj/repo/store/target/out", "history is sent whole"),
    ]);
    fs::create_dir(desk.app().join("empty")).unwrap();
    let mut expected = tree(&desk.app());
    for ignored in ["target", "target/out", "src/b"] {
        assert!(expected.remove(ignored).is_some(), "{ignored}");
    }
    assert_eq!(tree(&desk.copy()), expected);
}

#[test]
fn without_git_ignore_files_decide_and_the_user_is_warned() {
    let desk = Desk::new();
    desk.write(&[("tracked.log", "tracked"), ("a", "a")]);
    let warnings = |desk: &Desk| {
        let source = Source::open(&desk.app(), OsStr::new(NO_SUCH_GIT)).unwrap();
        source.plan().unwrap().warnings
    };
    assert!(warnings(&desk).is_empty(), "no repository, nothing to miss");
    desk.repository("");
    desk.write(&[(".gitignore", "*.log\n")]);
    assert_eq!(warnings(&desk), [NO_GIT]);
    let mut expected = tree(&desk.app());
    expected.remove("tracked.log").unwrap();
    assert_eq!(tree(&desk.copy_with(NO_SUCH_GIT).unwrap()), expected);
}

fn linked_worktree(desk: &Desk) -> PathBuf {
    desk.repository("");
    let worktree = desk.temp.path().join("worktree");
    let path = worktree.to_str().unwrap().to_owned();
    git(&desk.app(), &["worktree", "add", "-q", &path]);
    worktree
}

#[test]
fn a_worktree_whose_repository_is_elsewhere_is_copied() {
    let desk = Desk::new();
    desk.write(&[("a", "a"), ("src/b", "b"), (".gitignore", "target\n")]);
    let worktree = linked_worktree(&desk);
    let copy = |folder: &Path| {
        let mut stream = Vec::new();
        let source = Source::open_worktree(folder, OsStr::new(GIT)).unwrap();
        source.send(&mut stream).unwrap();
        desk.receive(&stream).unwrap()
    };
    let plain = desk.temp.path().join("plain");
    let nested = plain.join("tree");
    fs::create_dir(&plain).unwrap();
    fs::rename(copy(&worktree), &nested).unwrap();
    fs::rename(desk.app(), desk.temp.path().join("moved")).unwrap();
    let expected = tree(&plain);
    fs::write(nested.join("target"), "ignored").unwrap();

    let second = copy(&nested);
    assert_eq!(tree(&second), tree(&worktree));
    fs::remove_dir_all(second).unwrap();
    assert_eq!(tree(&copy(&plain)), expected);
}

fn clone_that_borrows(desk: &Desk) -> PathBuf {
    let clone = desk.temp.path().join("clone");
    fs::rename(shared_clone(desk), &clone).unwrap();
    clone
}

/// A clone in the app, without the objects that `library` has.
fn shared_clone(desk: &Desk) -> PathBuf {
    let library = desk.temp.path().join("library");
    fs::create_dir(&library).unwrap();
    git(&library, &["init", "-q"]);
    git(&library, &["commit", "-qm", "lib", "--allow-empty"]);
    let clone = desk.app().join("clone");
    let [from, to] = [&library, &clone].map(|path| path.to_str().unwrap());
    git(&library, &["clone", "-q", "--shared", from, to]);
    clone
}

#[test]
fn a_nested_repository_that_borrows_objects_is_named() {
    let desk = Desk::new();
    desk.write(&[("a", "a")]);
    desk.repository("");
    let alternates = shared_clone(&desk).join(".git/objects/info/alternates");
    let warnings = || {
        let source = Source::open(&desk.app(), OsStr::new(GIT)).unwrap();
        source.plan().unwrap().warnings
    };
    assert_eq!(warnings(), [format!("clone {BORROWS}")]);
    // Those are part of the project.
    fs::write(&alternates, "# ours\n../../../.git/objects\n").unwrap();
    assert!(warnings().is_empty());
    fs::write(&alternates, "../../../../elsewhere\n").unwrap();
    assert_eq!(warnings(), [format!("clone {BORROWS}")]);
}

fn second_jj_workspace(desk: &Desk) -> PathBuf {
    desk.write(&[(".jj/repo", "../../main/.jj/repo")]);
    desk.app()
}

fn subfolder(desk: &Desk) -> PathBuf {
    desk.repository("");
    desk.app().join("src")
}

fn jj_subfolder(desk: &Desk) -> PathBuf {
    desk.write(&[(".jj/repo/store/type", "git")]);
    desk.app().join("src")
}

#[test_case(linked_worktree, WORKTREE ; "git_worktree")]
#[test_case(second_jj_workspace, WORKTREE ; "jj_workspace")]
#[test_case(clone_that_borrows, BORROWED ; "shared_clone")]
#[test_case(subfolder, INSIDE_REPOSITORY ; "folder_in_a_repository")]
#[test_case(jj_subfolder, INSIDE_REPOSITORY ; "folder_in_a_jj_repository")]
fn a_folder_without_its_history_is_refused(folder: fn(&Desk) -> PathBuf, message: &str) {
    let desk = Desk::new();
    desk.write(&[("src/a", "a")]);
    let refused = Source::open(&folder(&desk), OsStr::new(GIT)).unwrap_err();
    assert_eq!(refused.to_string(), message);
}

#[test]
fn a_missing_folder_is_named() {
    let desk = Desk::new();
    let refused = Source::open(&desk.app(), OsStr::new(GIT)).unwrap_err();
    assert!(matches!(&refused, SendError::Missing(path) if *path == desk.app()));
    assert!(refused.to_string().contains(desk.app().to_str().unwrap()));
}

/// Runs something between the listing and the check at the end, for the first few archives.
struct Meddling<F> {
    stream: Vec<u8>,
    left: usize,
    meddle: F,
}

impl<F: FnMut(usize)> Write for Meddling<F> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        // Each archive starts with a message of its own.
        if self.left > 0 && bytes.windows(7).any(|window| window == b"\"start\"") {
            self.left -= 1;
            (self.meddle)(self.left);
        }
        self.stream.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn send_while(
    desk: &Desk,
    times: usize,
    meddle: impl FnMut(usize),
) -> (Vec<u8>, Result<(), SendError>) {
    let mut out = Meddling {
        stream: Vec::new(),
        left: times,
        meddle,
    };
    let source = Source::open(&desk.app(), OsStr::new(GIT)).unwrap();
    let sent = source.send(&mut out);
    (out.stream, sent)
}

#[test]
fn transfer_live_repo() {
    let desk = Desk::new();
    desk.write(&[("a", "old")]);
    desk.repository("");
    let (stream, sent) = send_while(&desk, 1, |_| {
        desk.write(&[("a", "new"), ("b", "b")]);
        git(&desk.app(), &["add", "-A"]);
        git(&desk.app(), &["commit", "-qm", "second"]);
    });
    sent.unwrap();
    let copy = desk.receive(&stream).unwrap();
    assert_eq!(tree(&copy), tree(&desk.app()));
    git(&copy, &["fsck", "--strict"]);
    assert_eq!(git(&copy, &["log", "-1", "--format=%s"]), "second\n");
}

fn add_object(app: &Path, round: usize) {
    fs::write(app.join(format!(".git/objects/new{round}")), "x").unwrap();
}

fn remove_object(app: &Path, round: usize) {
    fs::remove_file(app.join(format!(".git/objects/old{round}"))).unwrap();
}

fn grow_reference(app: &Path, round: usize) {
    fs::write(app.join(".jj/op"), "x".repeat(20 - round)).unwrap();
}

#[test_case(add_object ; "added")]
#[test_case(remove_object ; "removed")]
#[test_case(grow_reference ; "changed")]
fn a_repository_that_changes_four_times_is_given_up(change: fn(&Path, usize)) {
    let desk = Desk::new();
    desk.write(&[("a", "a"), (".jj/op", "")]);
    desk.repository("");
    for round in 0..4 {
        desk.write(&[(&format!(".git/objects/old{round}"), "x")]);
    }
    let app = desk.app();
    let (stream, sent) = send_while(&desk, 3, |round| change(&app, round));
    sent.unwrap();
    fs::remove_dir_all(desk.receive(&stream).unwrap()).unwrap();

    for round in 0..4 {
        desk.write(&[(&format!(".git/objects/old{round}"), "x")]);
        let _ = fs::remove_file(app.join(format!(".git/objects/new{round}")));
    }
    let (stream, sent) = send_while(&desk, 4, |round| change(&app, round));
    assert!(matches!(sent, Err(SendError::KeptChanging)), "{sent:?}");
    let refused = desk.receive(&stream).unwrap_err();
    assert_eq!(refused.to_string(), KEPT_CHANGING);
    assert!(names(&desk.root()).is_empty());
}

#[test]
fn a_file_deleted_during_the_copy_is_left_out() {
    let desk = Desk::new();
    desk.write(&[("a", "a"), ("b", "b")]);
    let (stream, sent) = send_while(&desk, 1, |_| {
        fs::remove_file(desk.app().join("a")).unwrap();
    });
    sent.unwrap();
    assert_eq!(names(&desk.receive(&stream).unwrap()), ["b"]);
}

/// Lists nothing in one of two repositories, and deletes the other.
const DELETING_GIT: &str = r#"#!/bin/sh
case "$PWD" in
*/one) rm -rf ../two ;;
*/two) rm -rf ../one ;;
esac
"#;

#[test]
fn a_folder_deleted_during_the_listing_is_left_out() {
    let desk = Desk::new();
    desk.write(&[("one/.git/HEAD", ""), ("two/.git/HEAD", "")]);
    let program = desk.temp.path().join("git");
    // Written by another process: a program that this one still has open does not start.
    let written = Command::new("sh")
        .args(["-c", r#"printf %s "$1" > "$0" && chmod +x "$0""#])
        .arg(&program)
        .arg(DELETING_GIT)
        .status()
        .unwrap();
    assert!(written.success());
    let source = Source::open(&desk.app(), program.as_os_str()).unwrap();
    assert_eq!(source.plan().unwrap().files, 1);
}

#[test]
fn folders_closed_to_writing_are_copied_and_can_be_deleted() {
    let desk = Desk::new();
    desk.write(&[("module/deep/file", "x")]);
    let module = desk.app().join("module");
    chmod(&module.join("deep"), READ_ONLY_DIR);
    chmod(&module, READ_ONLY_DIR);
    let copy = desk.copy();
    assert_eq!(tree(&copy), tree(&desk.app()));
    fs::rename(&copy, desk.root().join(".incoming-old")).unwrap();
    clean(&incoming_folder(&desk.root(), "old")).unwrap();
    assert!(names(&desk.root()).is_empty());
    remove(&desk.copy(), ID).unwrap();
    assert!(names(&desk.root()).is_empty());
    chmod(&module, 0o755);
    chmod(&module.join("deep"), 0o755);
}

#[test]
fn cleaning_and_removing_follow_no_symlink() {
    let desk = Desk::new();
    desk.write(&[("a", "a")]);
    let root = desk.root();
    let app = root.join("app-1");
    let (incoming, leaving) = (incoming_folder(&root, "1"), leaving_folder(&app, "1"));
    clean(&incoming).unwrap();
    for folder in [&incoming.join("x"), &leaving, &app] {
        fs::create_dir_all(folder).unwrap();
    }
    symlink(desk.app(), incoming.join("x/link")).unwrap();
    symlink(desk.app(), root.join("link")).unwrap();
    symlink(desk.app(), root.join(".incoming-link")).unwrap();
    for folder in ["app-1", "link", ".incoming-link"].map(|name| root.join(name)) {
        clean(&folder).unwrap();
    }
    clean(&incoming).unwrap();
    clean(&leaving).unwrap();
    assert_eq!(names(&root), [".incoming-link", "app-1", "link"]);
    assert!(remove(&root.join("link"), ID).is_err());
    assert_eq!(names(&desk.app()), ["a"]);
}
