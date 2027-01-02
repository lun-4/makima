//! The process of the keep_awake plugin ends with makima, however makima ends.
//! The plugin runs on a stand-in `makima` that records the command it starts,
//! and the test starts that command under a parent of its own and kills the
//! parent with SIGKILL. Where the system does not let a test hold off sleep,
//! a stand-in for systemd-inhibit runs what it would hold for.
#![cfg(any(target_os = "linux", target_os = "macos"))]

use std::env;
use std::fs;
use std::io::{BufRead, BufReader, Read};
#[cfg(target_os = "linux")]
use std::os::unix::fs::PermissionsExt;
use std::os::unix::process::CommandExt;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use mlua::{Function, Lua};
use tempfile::TempDir;

const PLUGIN: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../plugins/keep_awake/init.lua"
);
#[cfg(target_os = "linux")]
const SYSNAME: &str = "Linux";
#[cfg(target_os = "macos")]
const SYSNAME: &str = "Darwin";
/// Runs the plugin until it starts its process, and returns that command.
const CAPTURE: &str = r#"
local sysname, plugin = ...
local handlers, deferred, command = {}, nil, nil
makima = {
  uv = { os_uname = function() return { sysname = sysname } end },
  api = {
    register_options = function() return { display = false } end,
    create_autocmd = function(events, spec)
      for _, event in ipairs(type(events) == "table" and events or { events }) do
        handlers[event] = spec.callback
      end
    end,
  },
  defer_fn = function(callback)
    deferred = callback
    return { stop = function() end }
  end,
  fn = {
    jobstart = function(argv)
      command = argv
      return 1
    end,
    jobstop = function() end,
  },
  log = { warn = error },
}
plugin()
handlers.TurnStart({ data = { agent_id = "a1", session_id = "s1" } })
deferred()
return command
"#;
/// Starts the command, says its pid, and waits. `$PPID` of the command is this
/// shell, which stands in for makima.
const PARENT: &str = r#""$@" & echo $!; wait"#;
const DEADLINE: Duration = Duration::from_secs(20);
const POLL: Duration = Duration::from_millis(10);
const ENDED: &str = "the process ended before its parent";
/// What `$PPID` is read in, until it becomes the program of the command.
const SHELL: &str = "sh";
#[cfg(target_os = "linux")]
const INHIBIT: &str = "systemd-inhibit";
/// Drops the options and becomes the command that follows them.
#[cfg(target_os = "linux")]
const INHIBIT_STAND_IN: &str =
    "#!/bin/sh\nwhile [ \"${1#--}\" != \"$1\" ]; do shift; done\nexec \"$@\"\n";

fn plugin_command() -> Vec<String> {
    let lua = Lua::new();
    let plugin: Function = lua
        .load(fs::read_to_string(PLUGIN).expect("read keep_awake"))
        .set_name("keep_awake")
        .into_function()
        .expect("compile keep_awake");
    lua.load(CAPTURE)
        .call((SYSNAME, plugin))
        .expect("run keep_awake")
}

fn running_program(pid: &str) -> Option<String> {
    let output = Command::new("ps")
        .args(["-o", "comm=", "-p", pid])
        .output()
        .expect("run ps");
    let name = String::from_utf8_lossy(&output.stdout);
    Path::new(name.trim())
        .file_name()
        .map(|file| file.to_string_lossy().into_owned())
}

/// Until the shell of the command has read `$PPID`, killing the parent would
/// hand the command to another one.
fn wait_for_exec(pid: &str) {
    let start = Instant::now();
    loop {
        match running_program(pid) {
            Some(name) if name != SHELL => return,
            Some(_) => {}
            None => panic!("{ENDED}"),
        }
        assert!(start.elapsed() < DEADLINE, "the command never started");
        thread::sleep(POLL);
    }
}

fn kill_group(parent: &Child) {
    let _ = Command::new("kill")
        .args(["-9", "--", &format!("-{}", parent.id())])
        .status();
}

/// A folder to put first on `PATH`, when the system needs a stand-in.
#[cfg(target_os = "linux")]
fn stand_ins() -> Option<TempDir> {
    let holds = Command::new(INHIBIT)
        .args(["--what=sleep", "--mode=block", "true"])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|status| status.success());
    if holds {
        return None;
    }
    let dir = tempfile::tempdir().expect("a folder for the stand-in");
    let path = dir.path().join(INHIBIT);
    fs::write(&path, INHIBIT_STAND_IN).expect("write the stand-in");
    fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).expect("make it runnable");
    Some(dir)
}

#[cfg(target_os = "macos")]
fn stand_ins() -> Option<TempDir> {
    None
}

#[test]
fn the_process_ends_when_makima_is_killed() {
    let command = plugin_command();
    let stand_ins = stand_ins();
    let mut parent = Command::new(SHELL);
    if let Some(dir) = &stand_ins {
        let path = env::var_os("PATH").unwrap_or_default();
        let paths = [dir.path().to_path_buf()]
            .into_iter()
            .chain(env::split_paths(&path));
        parent.env("PATH", env::join_paths(paths).expect("a PATH"));
    }
    let mut parent = parent
        .args(["-c", PARENT, SHELL])
        .args(&command)
        .process_group(0)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("start the parent");
    let mut stdout = BufReader::new(parent.stdout.take().expect("piped stdout"));
    let mut pid = String::new();
    stdout.read_line(&mut pid).expect("read the pid");
    wait_for_exec(pid.trim());

    parent.kill().expect("kill the parent");
    parent.wait().expect("reap the parent");
    let (ended_tx, ended) = mpsc::channel();
    thread::spawn(move || {
        let _ = stdout.read_to_end(&mut Vec::new());
        let _ = ended_tx.send(());
    });
    let outcome = ended.recv_timeout(DEADLINE);
    kill_group(&parent);
    assert!(outcome.is_ok(), "{command:?} outlived its parent");
}
