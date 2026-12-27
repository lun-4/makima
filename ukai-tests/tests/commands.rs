//! What the command line of ukai does before there is a daemon.
#![cfg(unix)]

use std::fs;
use std::io::Write;
use std::os::unix::fs::symlink;
use std::path::Path;
use std::process::{Command, Output, Stdio};

use makima_protocol::launch::{STARTED_BY_FLAG, WORKER_COMMAND, program_version};
use tempfile::TempDir;
use test_case::test_case;
use ukai_tests::program;

const NO_DAEMON: &str = "no ukai daemon runs on this machine";
const MOVED: &str = "makima ukai daemon";
const COMPOSITION: &str = "return {}";

/// Runs {program} with everything it keeps below {home}. Its stdin stays open: a worker ends with it.
fn run(program: &Path, home: &Path, arguments: &[&str]) -> Output {
    let mut command = Command::new(program);
    command
        .args(arguments)
        .current_dir(home)
        .env_clear()
        .env("HOME", home)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = command.spawn().unwrap();
    let mut open = child.stdin.take().unwrap();
    // Only a worker reads it, and the others may have ended by now.
    let _ = writeln!(open, "the token of a store");
    child.wait_with_output().unwrap()
}

fn said(output: &Output) -> String {
    let texts = [&output.stdout, &output.stderr].map(|text| String::from_utf8_lossy(text));
    texts.concat()
}

#[test]
fn a_program_called_ukai_is_makima_ukai() {
    let home = TempDir::new().unwrap();
    let (makima, ukai) = (program(), home.path().join("ukai"));
    let makima = Path::new(&makima);
    symlink(makima, &ukai).unwrap();

    let help = said(&run(&ukai, home.path(), &["--help"]));
    assert!(help.contains("Usage: ukai "), "{help}");
    let help = said(&run(makima, home.path(), &["ukai", "--help"]));
    assert!(help.contains("Usage: makima ukai "), "{help}");
    for asked in [
        run(&ukai, home.path(), &["nodes"]),
        run(makima, home.path(), &["ukai", "nodes"]),
    ] {
        assert!(!asked.status.success());
        assert!(said(&asked).contains(NO_DAEMON), "{}", said(&asked));
    }
}

/// A daemon starts its workers with its own file, whatever that is called.
#[test]
fn a_worker_is_makimas_under_every_name() {
    let home = TempDir::new().unwrap();
    let copy = home.path().join("ukai");
    fs::copy(program(), &copy).unwrap();
    let started_by = format!("{STARTED_BY_FLAG}={}", program_version());
    let told = said(&run(
        &copy,
        home.path(),
        &["--no-jit", WORKER_COMMAND, &started_by],
    ));
    assert!(told.contains("--storage-server"), "{told}");
    assert!(!told.contains("Usage"), "{told}");
}

#[test]
fn the_old_command_says_in_a_line_what_to_run() {
    let home = TempDir::new().unwrap();
    let old = run(
        Path::new(&program()),
        home.path(),
        &["daemon", "enroll", "x"],
    );
    assert!(!old.status.success());
    let told = said(&old);
    assert_eq!(told.trim().lines().count(), 1, "{told}");
    assert!(told.contains(MOVED), "{told}");
}

/// Without `ukai.luau` it would run without the sandbox that the user counts on.
#[test_case(".config/makima/ukai.luau", ".config/ukai/ukai.luau" ; "the_composition")]
#[test_case(".config/makima/ukai/spawner.luau", ".config/ukai/plugins" ; "a_plugin")]
#[test_case(".local/state/makima/ukai-tui/drafts", ".local/state/ukai/tui" ; "what_was_typed")]
fn no_daemon_starts_before_the_old_files_were_moved(old: &str, new: &str) {
    let home = TempDir::new().unwrap();
    let path = home.path().join(old);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(&path, COMPOSITION).unwrap();

    let refused = run(
        Path::new(&program()),
        home.path(),
        &["ukai", "daemon", "--listen=127.0.0.1:0"],
    );

    assert!(!refused.status.success());
    let told = said(&refused);
    assert!(
        told.contains(home.path().join(new).to_str().unwrap()),
        "{told}"
    );
    assert!(path.exists(), "nothing is moved silently");
    assert!(
        !home.path().join(".local/state/ukai").exists(),
        "it did not start"
    );
}
