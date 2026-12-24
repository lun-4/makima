//! `makima.process`: a child process a plugin holds a conversation with, by
//! writing to its stdin and reading its stdout one line at a time.

use std::collections::VecDeque;
use std::io::Write;
use std::process::ChildStdin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use futures_lite::future;
use makima_domain::LockExt;
use makima_lua_macro::{lua_class, lua_fn, lua_table};
use mlua::{
    Lua, Result as LuaResult, String as LuaString, UserDataFields, UserDataRef, Value as LuaValue,
};
use serde::Deserialize;
use smol::Timer;

use crate::api::env::resolved_shell;
use crate::api::r#fn::{
    CheckedOutReceiver, JobCallbacks, JobCommand, JobEvent, JobSpawn, JobStartFields,
    kill_process_group,
};
use crate::api::util::convert::bytes_arg;
use crate::api::util::lua_serde::from_lua_serde;
use crate::api::util::pair::{Pair, err_pair, try_pair};
use crate::plugin_permissions::PluginPermissions;
use crate::runtime::{active_task_id, with_jobs};

const STDERR_TAIL_LINES: usize = 50;
const STDIN_CLOSED_ERR: &str = "stdin is closed";
const WRITE_FAILED_ERR: &str = "write failed";
pub(crate) const READ_TIMEOUT_ERR: &str = "timed out waiting for a line";
/// The exit code reported when the job's event channel closed without one.
const LOST_EXIT_CODE: i32 = -1;

pub(crate) struct LuaProcess {
    job_id: u32,
    pid: u32,
    /// Feeds the writer thread; dropping it closes the child's stdin once
    /// every queued write has gone out.
    stdin: Mutex<Option<flume::Sender<Vec<u8>>>>,
    write_error: Arc<Mutex<Option<String>>>,
    events: CheckedOutReceiver,
    stderr: Mutex<VecDeque<String>>,
    exit_code: Mutex<Option<i32>>,
    reaped: Arc<AtomicBool>,
}

/// Writes run on their own thread so a child that is slow to read never
/// blocks the Lua thread, and queued writes keep their order.
fn spawn_writer(
    mut stdin: ChildStdin,
    error: Arc<Mutex<Option<String>>>,
) -> Result<flume::Sender<Vec<u8>>, String> {
    let (tx, rx) = flume::unbounded::<Vec<u8>>();
    thread::Builder::new()
        .name("process-stdin".into())
        .spawn(move || {
            for data in rx.iter() {
                if let Err(e) = stdin.write_all(&data).and_then(|()| stdin.flush()) {
                    *error.lock_unpoisoned() = Some(format!("{WRITE_FAILED_ERR}: {e}"));
                    break;
                }
            }
        })
        .map_err(|e| e.to_string())?;
    Ok(tx)
}

impl LuaProcess {
    fn exited(&self) -> bool {
        self.exit_code.lock_unpoisoned().is_some()
    }

    /// Kills the process group, unless the process was already reaped and its
    /// pid may have been reused.
    fn kill_group(&self) {
        if !self.reaped.load(Ordering::Acquire) {
            kill_process_group(self.pid);
        }
    }

    fn note_stderr(&self, line: String) {
        let mut tail = self.stderr.lock_unpoisoned();
        if tail.len() == STDERR_TAIL_LINES {
            tail.pop_front();
        }
        tail.push_back(line);
    }

    fn note_exit(&self, lua: &Lua, code: i32) {
        *self.exit_code.lock_unpoisoned() = Some(code);
        with_jobs(lua, |store| store.finish(lua, self.job_id));
    }
}

/// An unreachable process can never be read again, so it is killed. Killing
/// touches no Lua state, which keeps this safe inside a GC sweep.
impl Drop for LuaProcess {
    fn drop(&mut self) {
        self.kill_group();
    }
}

#[derive(Default, Deserialize)]
struct SpawnOpts {
    #[serde(flatten)]
    fields: JobStartFields,
    #[serde(default)]
    clear_env: bool,
}

from_lua_serde!(SpawnOpts);

/// Start {argv} with piped stdin and stdout. `argv[1]` is the program, found
/// on `PATH` (the child's `PATH` when {opts} sets one), and no shell is
/// involved. Read its output with `:read_line()` and talk to it with
/// `:write()`.
///
/// @param argv string[] Program and arguments.
/// @param opts table? Optional settings:
///   `cwd` (string?) working directory (tilde is expanded).
///   `env` (table?) environment variables to set, `{ VAR = "value" }`.
///   `clear_env` (boolean?) start from an empty environment, so the child
///     sees only `env`. Defaults to false, inheriting makima's environment.
///   `owner` (string?) lifetime. `"task"` (default) kills the process when
///     the current call ends. `"plugin"` keeps it alive across calls until
///     the plugin unloads or reloads.
/// @return (makima.process.Process?, string?) The process, or nil and an error when it could not start.
/// @example
/// local proc, err = makima.process.spawn({ "cat" }, { owner = "plugin" })
/// assert(proc, err)
/// proc:write("hello\n")
/// print(proc:read_line()) -- hello
#[lua_fn(guard = Run)]
fn spawn(
    lua: &Lua,
    #[ctx] plugin: Arc<str>,
    argv: Vec<String>,
    opts: Option<SpawnOpts>,
) -> LuaResult<Pair<LuaProcess>> {
    if argv.is_empty() {
        return Err(mlua::Error::runtime("process.spawn: empty argv"));
    }
    let SpawnOpts { fields, clear_env } = opts.unwrap_or_default();
    let owner = fields.owner.resolve(lua, &plugin, "process.spawn")?;
    let spawn = JobSpawn {
        cwd: fields.cwd,
        env: fields.env.unwrap_or_default(),
        clear_env,
        pipe_stdin: true,
        ..JobSpawn::default()
    };
    let shell = resolved_shell(lua);
    let task_id = active_task_id(lua);
    let started = try_pair!(with_jobs(lua, |store| store.start(
        owner,
        JobCommand::Argv(argv),
        spawn,
        JobCallbacks::default(),
        shell,
    )));
    let events = with_jobs(lua, |store| {
        store.take_receiver(started.id, task_id, &plugin)
    })
    .ok_or_else(|| mlua::Error::runtime("process.spawn: job vanished after start"))?;
    let stdin = started
        .stdin
        .ok_or_else(|| mlua::Error::runtime("process.spawn: stdin was not piped"))?;
    let write_error = Arc::default();
    let process = LuaProcess {
        job_id: started.id,
        pid: started.pid,
        stdin: Mutex::new(None),
        write_error: Arc::clone(&write_error),
        events,
        stderr: Mutex::default(),
        exit_code: Mutex::default(),
        reaped: started.reaped,
    };
    // From here on, dropping `process` kills the child.
    *process.stdin.lock_unpoisoned() = Some(try_pair!(spawn_writer(stdin, write_error)));
    Ok((Some(process), None))
}

/// Queue {data} for the process's stdin. Writes go out in order on their own
/// thread, so this never waits for the process to read. A failed write shows
/// up as the error of the next call.
///
/// @param data string Bytes to write; add the newline yourself.
/// @return (boolean?, string?) true, or nil and an error after `:close_stdin()` or a failed write.
/// @example
/// proc:write(makima.json.encode(message) .. "\n")
#[lua_fn]
fn write(_lua: &Lua, this: &LuaProcess, data: LuaValue) -> LuaResult<Pair<bool>> {
    let data = bytes_arg(&data, "process write")?;
    if let Some(error) = this.write_error.lock_unpoisoned().clone() {
        return Ok(err_pair(error));
    }
    let sent = match this.stdin.lock_unpoisoned().as_ref() {
        Some(tx) => tx.send(data).is_ok(),
        None => return Ok(err_pair(STDIN_CLOSED_ERR)),
    };
    if sent {
        return Ok((Some(true), None));
    }
    let error = this.write_error.lock_unpoisoned().clone();
    Ok(err_pair(error.unwrap_or_else(|| WRITE_FAILED_ERR.into())))
}

/// Close the process's stdin once every queued write has gone out, so it
/// reads end of file. Safe to call more than once.
///
/// @example
/// proc:close_stdin()
#[lua_fn]
fn close_stdin(_lua: &Lua, this: &LuaProcess) -> LuaResult<()> {
    this.stdin.lock_unpoisoned().take();
    Ok(())
}

/// Wait for the next line of stdout, without its line ending. Returns nil
/// once the process has exited and every line was read; `exit_code` then
/// holds its code. Lines it writes to stderr are kept for `:stderr()`.
///
/// @param timeout number? Seconds to wait before giving up. Waits forever when omitted.
/// @return (string?, string?) The line, nil after exit, or nil and an error on timeout.
/// @example
/// while true do
///   local line, err = proc:read_line()
///   if not line then break end
///   handle(makima.json.decode(line))
/// end
#[lua_fn]
async fn read_line(
    lua: Lua,
    this: UserDataRef<LuaProcess>,
    timeout: Option<f64>,
) -> LuaResult<Pair<LuaString>> {
    let timeout = timeout
        .map(Duration::try_from_secs_f64)
        .transpose()
        .map_err(|e| mlua::Error::runtime(format!("process read_line timeout: {e}")))?;
    let deadline = async {
        match timeout {
            Some(timeout) => Timer::after(timeout).await,
            None => future::pending().await,
        };
    };
    futures_lite::pin!(deadline);
    loop {
        if this.exited() {
            return Ok((None, None));
        }
        let event = future::or(
            async { Some(this.events.get().recv_async().await) },
            async {
                (&mut deadline).await;
                None
            },
        )
        .await;
        match event {
            None => return Ok(err_pair(READ_TIMEOUT_ERR)),
            Some(Some(JobEvent::Stdout(line))) => {
                return Ok((Some(lua.create_string(line.text)?), None));
            }
            Some(Some(JobEvent::Stderr(line))) => this.note_stderr(line.text),
            Some(Some(JobEvent::Exit(code))) => this.note_exit(&lua, code),
            Some(None) => this.note_exit(&lua, LOST_EXIT_CODE),
        }
    }
}

/// The last lines the process wrote to stderr, joined by newlines. Use it
/// to explain why a process failed.
///
/// @return (string) Up to 50 recent stderr lines.
/// @example
/// if not proc:read_line() then error(proc:stderr()) end
#[lua_fn]
fn stderr(_lua: &Lua, this: &LuaProcess) -> LuaResult<String> {
    Ok(Vec::from(this.stderr.lock_unpoisoned().clone()).join("\n"))
}

/// Kill the process and its children (SIGKILL on Unix). `:read_line()` then
/// returns what was left and nil. Safe to call after it has exited.
///
/// @example
/// proc:kill()
#[lua_fn]
fn kill(_lua: &Lua, this: &LuaProcess) -> LuaResult<()> {
    this.kill_group();
    Ok(())
}

fn process_fields<F: UserDataFields<LuaProcess>>(fields: &mut F) {
    fields.add_field_method_get("pid", |_, this| Ok(this.pid));
    fields.add_field_method_get("exit_code", |_, this| Ok(*this.exit_code.lock_unpoisoned()));
}

lua_class! {
    /// A child process from `makima.process.spawn`.
    ///
    /// `pid` is its process id. `exit_code` is nil until `:read_line()` has
    /// seen it exit. Dropping the handle kills the process.
    "makima.process.Process" => LuaProcess, PROCESS_DOCS [write, close_stdin, read_line, stderr, kill] fields process_fields
}

lua_table! {
    /// Child processes a plugin talks to over stdin and stdout, such as a
    /// language server or another agent. For a command whose output you only
    /// collect, `makima.fn.jobstart` is simpler.
    ///
    /// ```lua
    /// local proc = assert(makima.process.spawn({ "cat" }))
    /// proc:write("ping\n")
    /// assert(proc:read_line() == "ping")
    /// ```
    "makima.process" => pub(crate) fn create_process_table(
        plugin: Arc<str>,
        perms: &PluginPermissions,
    ), DOCS [spawn(perms, plugin)]
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::bounded;

    const TEST_PLUGIN: &str = "test-plugin";

    fn lua() -> Lua {
        let lua = Lua::new();
        let table =
            create_process_table(&lua, Arc::from(TEST_PLUGIN), &PluginPermissions::trusted())
                .unwrap();
        lua.globals().set("process", table).unwrap();
        lua.globals().set("TIMEOUT_ERR", READ_TIMEOUT_ERR).unwrap();
        lua.globals().set("CLOSED_ERR", STDIN_CLOSED_ERR).unwrap();
        lua
    }

    fn run<T: mlua::FromLuaMulti>(lua: &Lua, script: &str) -> T {
        smol::block_on(bounded(lua.load(script).eval_async())).unwrap()
    }

    #[test]
    fn lines_round_trip_until_stdin_closes() {
        let lua = lua();
        let (first, second, after, code, closed): (String, String, bool, i32, String) = run(
            &lua,
            r#"
            local proc = assert(process.spawn({ "cat" }, { owner = "plugin" }))
            assert(proc:write("first\n"))
            assert(proc:write("second\n"))
            local first, second = proc:read_line(), proc:read_line()
            proc:close_stdin()
            local after = proc:read_line()
            local _, closed = proc:write("late\n")
            return first, second, after == nil, proc.exit_code, closed
            "#,
        );
        assert_eq!((first.as_str(), second.as_str()), ("first", "second"));
        assert!(after);
        assert_eq!(code, 0);
        assert_eq!(closed, STDIN_CLOSED_ERR);
    }

    #[cfg(unix)]
    #[test]
    fn stderr_is_kept_and_exit_code_reported() {
        let lua = lua();
        let (stdout, stderr, code): (String, String, i32) = run(
            &lua,
            r#"
            local proc = assert(process.spawn(
                { "sh", "-c", "echo out; echo one >&2; echo two >&2; exit 3" },
                { owner = "plugin" }
            ))
            local out = proc:read_line()
            assert(proc:read_line() == nil)
            return out, proc:stderr(), proc.exit_code
            "#,
        );
        assert_eq!(stdout, "out");
        assert_eq!(stderr, "one\ntwo");
        assert_eq!(code, 3);
    }

    #[cfg(unix)]
    #[test]
    fn clear_env_passes_only_the_given_variables() {
        let lua = lua();
        let output: String = run(
            &lua,
            r#"
            local proc = assert(process.spawn(
                { "/bin/sh", "-c", "echo \"$ONLY|$HOME\"" },
                { owner = "plugin", clear_env = true, env = { ONLY = "kept" } }
            ))
            return proc:read_line()
            "#,
        );
        assert_eq!(output, "kept|");
    }

    #[cfg(unix)]
    #[test]
    fn read_line_times_out_on_a_silent_process() {
        let lua = lua();
        let (line, err): (Option<String>, String) = run(
            &lua,
            r#"
            local proc = assert(process.spawn({ "cat" }, { owner = "plugin" }))
            local line, err = proc:read_line(0.01)
            proc:kill()
            return line, err
            "#,
        );
        assert_eq!(line, None);
        assert_eq!(err, READ_TIMEOUT_ERR);
    }

    #[test]
    fn spawn_failure_is_an_error_pair() {
        let lua = lua();
        let (ok, err): (bool, String) = run(
            &lua,
            r#"
            local proc, err = process.spawn({ "makima-no-such-program" }, { owner = "plugin" })
            return proc == nil, err
            "#,
        );
        assert!(ok);
        assert!(!err.is_empty());
    }

    #[test]
    fn a_reaped_process_is_never_signalled() {
        let lua = lua();
        let handle: mlua::AnyUserData = run(
            &lua,
            r#"
            local proc = assert(process.spawn({ "true" }, { owner = "plugin" }))
            assert(proc:read_line() == nil)
            return proc
            "#,
        );
        let process = handle.borrow::<LuaProcess>().unwrap();
        assert!(process.reaped.load(Ordering::Acquire));
    }

    #[cfg(unix)]
    #[test]
    fn dropping_the_handle_kills_the_process() {
        use crate::test_support::poll_until;
        use rustix::process::{Pid, test_kill_process_group};
        let lua = lua();
        let pid: u32 = run(
            &lua,
            r#"
            local proc = assert(process.spawn({ "sleep", "30" }, { owner = "plugin" }))
            return proc.pid
            "#,
        );
        lua.gc_collect().unwrap();
        lua.gc_collect().unwrap();
        let group = Pid::from_raw(i32::try_from(pid).unwrap()).unwrap();
        poll_until("process group exit", || {
            test_kill_process_group(group).is_err().then_some(())
        });
    }
}
