use super::*;
use crate::support::BUNDLE;
#[cfg(unix)]
use makima_agent::agent::tool_dispatch;
#[cfg(unix)]
use makima_agent::{CallGuard, CallScope};
#[cfg(unix)]
use rustix::process::{Signal, kill_process_group};

const JOB_BAD_CWD: &str = "~/definitely/not/a/dir";

const NIL_WITHOUT_JOBS_ERR: &str =
    "handler returned nil without calling ctx:finish() or starting jobs";

#[test]
fn handler_nil_without_jobs_is_error() {
    let reg = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
    let src = r#"makima.api.register_tool({
        name = "nil_no_jobs",
        description = "returns nil without starting jobs",
        schema = { type = "object", properties = {} },
        audiences = { "main" },
        handler = function() return nil end
    })"#;
    host.load_source("nil_no_jobs", src).unwrap();
    let err = exec_tool(&reg, "nil_no_jobs", serde_json::json!({})).unwrap_err();
    assert!(err.contains(NIL_WITHOUT_JOBS_ERR), "got: {err}");
}

#[test]
fn async_job_on_exit_receives_exit_code() {
    let reg = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
    let src = format!(
        r#"makima.api.register_tool({{
            name = "job_exit_code",
            description = "reports exit code",
            schema = {MINIMAL_SCHEMA},
            audiences = {{ "main" }},
            handler = function(input, ctx)
                assert(makima.fn.jobstart("exit 42", {{
                    on_exit = function(job_id, code)
                        ctx:finish("code=" .. tostring(code))
                    end
                }}))
            end
        }})"#,
    );
    host.load_source("job_exit_code", &src).unwrap();
    let out = exec_tool(&reg, "job_exit_code", serde_json::json!({})).unwrap();
    assert_eq!(out, "code=42");
}

#[test]
fn jobwait_fires_callbacks_while_waiting() {
    let reg = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
    let src = format!(
        r#"makima.api.register_tool({{
            name = "job_stream",
            description = "streams lines during jobwait",
            schema = {MINIMAL_SCHEMA},
            audiences = {{ "main" }},
            handler = function(input, ctx)
                local seen = {{}}
                local exit_code
                local id = assert(makima.fn.jobstart("echo a; echo b; exit 7", {{
                    on_stdout = function(_, line) seen[#seen + 1] = line end,
                    on_exit = function(_, code) exit_code = code end,
                }}))
                local res = assert(makima.fn.jobwait(id))
                return table.concat(seen, ",")
                    .. " exit=" .. tostring(exit_code)
                    .. " stdout=" .. (res.stdout:gsub("\n", ","))
            end
        }})"#,
    );
    host.load_source("job_stream", &src).unwrap();
    let out = exec_tool(&reg, "job_stream", serde_json::json!({})).unwrap();
    assert_eq!(out, "a,b exit=7 stdout=a,b");
}

/// Opening a FIFO blocks until its other end opens too, so the job stops
/// between its lines until the second job lets it go on.
#[cfg(unix)]
#[test]
fn jobwait_returns_output_read_before_earlier_timeouts() {
    let reg = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let gate = dir.path().join("gate").display().to_string();
    let src = format!(
        r#"makima.api.register_tool({{
            name = "job_timeouts",
            description = "times out twice before the job ends",
            schema = {MINIMAL_SCHEMA},
            audiences = {{ "main" }},
            handler = function(input, ctx)
                local seen = 0
                local function count() seen = seen + 1 end
                local id = assert(makima.fn.jobstart(
                    "mkfifo '{gate}'; echo a; echo b >&2; read _ < '{gate}'; echo c; echo d >&2",
                    {{ on_stdout = count, on_stderr = count }}
                ))
                local function time_out()
                    local result, err = makima.fn.jobwait(id, 1)
                    assert(result == nil and err == nil)
                end
                repeat time_out() until seen == 2
                time_out()
                assert(makima.fn.jobwait(assert(makima.fn.jobstart("echo > '{gate}'"))))
                local result = assert(makima.fn.jobwait(id))
                return (result.stdout .. "|" .. result.stderr):gsub("\n", ",")
            end
        }})"#,
    );
    host.load_source("job_timeouts", &src).unwrap();
    let out = exec_tool(&reg, "job_timeouts", serde_json::json!({})).unwrap();
    assert_eq!(out, "a,c|b,d");
}

#[test]
fn jobstart_invalid_cwd_errors_with_expanded_path() {
    let reg = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
    let src = format!(
        r#"makima.api.register_tool({{
            name = "job_bad_cwd",
            description = "jobstart with missing tilde cwd",
            schema = {MINIMAL_SCHEMA},
            audiences = {{ "main" }},
            handler = function(input, ctx)
                local id, err = makima.fn.jobstart("pwd", {{ cwd = "{JOB_BAD_CWD}" }})
                assert(id == nil)
                return err
            end
        }})"#,
    );
    host.load_source("job_bad_cwd", &src).unwrap();
    let out = exec_tool(&reg, "job_bad_cwd", serde_json::json!({})).unwrap();
    let expanded = makima_storage::paths::home()
        .expect("home dir")
        .join(JOB_BAD_CWD.strip_prefix("~/").unwrap());
    assert_eq!(
        out,
        format!("{JOB_BAD_CWD_ERR_PREFIX}{}", expanded.display())
    );
}

#[test]
fn async_job_exits_without_finish_is_error() {
    let reg = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
    let src = format!(
        r#"makima.api.register_tool({{
            name = "job_no_finish",
            description = "job exits but never calls finish",
            schema = {MINIMAL_SCHEMA},
            audiences = {{ "main" }},
            handler = function(input, ctx)
                assert(makima.fn.jobstart("echo oops", {{
                    on_exit = function(job_id, code) end
                }}))
            end
        }})"#,
    );
    host.load_source("job_no_finish", &src).unwrap();
    let err = exec_tool(&reg, "job_no_finish", serde_json::json!({})).unwrap_err();
    assert!(err.contains(NIL_WITHOUT_JOBS_ERR), "got: {err}");
}

#[test]
fn async_job_callback_error_surfaces() {
    let reg = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
    let src = format!(
        r#"makima.api.register_tool({{
            name = "job_cb_err",
            description = "callback throws",
            schema = {MINIMAL_SCHEMA},
            audiences = {{ "main" }},
            handler = function(input, ctx)
                assert(makima.fn.jobstart("echo trigger", {{
                    on_exit = function(job_id, code)
                        error("callback exploded")
                    end
                }}))
            end
        }})"#,
    );
    host.load_source("job_cb_err", &src).unwrap();
    let err = exec_tool(&reg, "job_cb_err", serde_json::json!({})).unwrap_err();
    assert!(err.contains("callback exploded"), "got: {err}");
}

#[test]
fn jobstop_kills_running_job() {
    let reg = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
    let src = format!(
        r#"makima.api.register_tool({{
            name = "job_stop",
            description = "starts and immediately stops a job",
            schema = {MINIMAL_SCHEMA},
            audiences = {{ "main" }},
            handler = function(input, ctx)
                local id = assert(makima.fn.jobstart("sleep 60", {{
                    on_exit = function(job_id, code)
                        ctx:finish("killed=" .. tostring(code ~= 0))
                    end
                }}))
                makima.fn.jobstop(id)
            end
        }})"#,
    );
    host.load_source("job_stop", &src).unwrap();
    let out = exec_tool(&reg, "job_stop", serde_json::json!({})).unwrap();
    assert_eq!(out, "killed=true");
}

#[test]
fn plugin_owned_job_outlives_its_starting_tool() {
    let reg = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
    let src = format!(
        r#"
local output = "pending"
local exit_code = "pending"
makima.api.register_tool({{
    name = "start_plugin_job",
    description = "starts a plugin-owned job",
    schema = {MINIMAL_SCHEMA},
    audiences = {{ "main" }},
    handler = function()
        local id = assert(makima.fn.jobstart("sleep 0.1; printf plugin-output; exit 7", {{
            owner = "plugin",
            on_stdout = function(_, line) output = line end,
            on_exit = function(_, code)
                exit_code = tostring(code)
                makima.notify(output .. "/" .. exit_code)
            end,
        }}))
        local result, err = makima.fn.jobwait(id, 1)
        return result == nil and err == nil and "started" or "did not time out"
    end,
}})
makima.api.register_tool({{
    name = "plugin_job_state",
    description = "reports plugin-owned job callbacks",
    schema = {MINIMAL_SCHEMA},
    audiences = {{ "main" }},
    handler = function()
        return output .. "/" .. exit_code
    end,
}})
"#
    );
    host.load_source("plugin_job", &src).unwrap();
    let actions = host.ui_action_rx();
    assert_eq!(
        exec_tool(&reg, "start_plugin_job", json!({})).unwrap(),
        "started"
    );

    assert!(matches!(
        actions.recv_timeout(HANG_GUARD).expect("plugin-owned job never exited"),
        UiAction::Notice { text: state, .. } if state == "plugin-output/7"
    ));
    assert_eq!(
        exec_tool(&reg, "plugin_job_state", json!({})).unwrap(),
        "plugin-output/7"
    );
}

#[cfg(unix)]
#[test]
fn unloading_plugin_kills_its_jobs() {
    let host = PluginHost::new(BUNDLE, fresh_registry()).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let pid_path = dir.path().join("job.pid");
    let src = format!(
        r#"assert(makima.fn.jobstart("printf %s $$ > '{}'; exec sleep 30", {{
            owner = "plugin",
        }}))"#,
        pid_path.display()
    );
    host.load_source("plugin_job", &src).unwrap();

    let pid = process_group_pid(&pid_path);
    assert!(test_kill_process_group(pid).is_ok());

    host.unload("plugin_job").unwrap();

    wait_for_process_group_exit(pid);
}

/// The job is another process: the shell creates the redirect target before
/// printf writes to it, and a killed group exits on the OS's schedule, so
/// these poll what only the OS can tell.
#[cfg(unix)]
fn process_group_pid(path: &Path) -> Pid {
    poll_until_within(
        CANCEL_TEST_TIMEOUT,
        "job did not publish its process id",
        || {
            std::fs::read_to_string(path)
                .ok()?
                .parse::<i32>()
                .ok()
                .and_then(Pid::from_raw)
        },
    )
}

#[cfg(unix)]
fn wait_for_process_group_exit(pid: Pid) {
    poll_until_within(
        CANCEL_TEST_TIMEOUT,
        "process group survived cleanup",
        || test_kill_process_group(pid).is_err().then_some(()),
    );
}

#[cfg(unix)]
#[test]
fn failed_plugin_reload_preserves_old_job_and_kills_candidate() {
    let host = PluginHost::new(BUNDLE, fresh_registry()).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let old_path = dir.path().join("old.pid");
    let candidate_path = dir.path().join("candidate.pid");

    host.load_source(
        "transactional_jobs",
        &format!(
            r#"assert(makima.fn.jobstart("printf %s $$ > '{}'; exec sleep 30", {{ owner = "plugin" }}))"#,
            old_path.display()
        ),
    )
    .unwrap();
    let old_pid = process_group_pid(&old_path);

    let result = host.load_source(
        "transactional_jobs",
        &format!(
            r#"
            assert(makima.async.await(1, function(ready)
                assert(makima.fn.jobstart("printf %s $$ > '{}' && printf 'ready\\n'; exec sleep 30", {{
                    owner = "plugin",
                    on_stdout = function(_, line) if line == "ready" then ready(true) end end,
                }}))
            end))
            error("reject candidate")
            "#,
            candidate_path.display()
        ),
    );
    assert!(result.is_err());

    let candidate_pid = process_group_pid(&candidate_path);
    wait_for_process_group_exit(candidate_pid);
    assert!(test_kill_process_group(old_pid).is_ok());

    host.unload("transactional_jobs").unwrap();
    wait_for_process_group_exit(old_pid);
}

#[cfg(unix)]
#[test]
fn successful_plugin_reload_kills_old_job_and_keeps_candidate() {
    let reg = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let old_path = dir.path().join("old.pid");
    let candidate_path = dir.path().join("candidate.pid");

    host.load_source(
        "transactional_jobs",
        &format!(
            r#"assert(makima.fn.jobstart("printf %s $$ > '{}'; exec sleep 30", {{ owner = "plugin" }}))"#,
            old_path.display()
        ),
    )
    .unwrap();
    let old_pid = process_group_pid(&old_path);

    host.load_source(
        "transactional_jobs",
        &format!(
            r#"
            local id = assert(makima.fn.jobstart("printf %s $$ > '{}'; exec sleep 30", {{ owner = "plugin" }}))
            makima.fn.jobwait(id, 100)
            makima.api.register_tool({{
                name = "stop_candidate_job",
                description = "stops the candidate job",
                schema = {MINIMAL_SCHEMA},
                audiences = {{ "main" }},
                handler = function()
                    makima.fn.jobstop(id)
                    return "stopped"
                end,
            }})
            "#,
            candidate_path.display()
        ),
    )
    .unwrap();

    let candidate_pid = process_group_pid(&candidate_path);
    wait_for_process_group_exit(old_pid);
    assert!(test_kill_process_group(candidate_pid).is_ok());
    assert_eq!(
        exec_tool(&reg, "stop_candidate_job", json!({})).unwrap(),
        "stopped"
    );
    wait_for_process_group_exit(candidate_pid);
}

#[cfg(unix)]
#[test]
fn unloading_promoted_plugin_job_kills_candidate() {
    let host = PluginHost::new(BUNDLE, fresh_registry()).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let old_path = dir.path().join("old.pid");
    let candidate_path = dir.path().join("candidate.pid");

    host.load_source(
        "transactional_jobs",
        &format!(
            r#"assert(makima.fn.jobstart("printf %s $$ > '{}'; exec sleep 30", {{ owner = "plugin" }}))"#,
            old_path.display()
        ),
    )
    .unwrap();

    host.load_source(
        "transactional_jobs",
        &format!(
            r#"
            local id = assert(makima.fn.jobstart("printf %s $$ > '{}'; exec sleep 30", {{ owner = "plugin" }}))
            makima.fn.jobwait(id, 100)
            "#,
            candidate_path.display()
        ),
    )
    .unwrap();
    let candidate_pid = process_group_pid(&candidate_path);

    host.unload("transactional_jobs").unwrap();
    wait_for_process_group_exit(candidate_pid);
}

#[test]
fn job_callback_finishes_after_handler_returns_nil() {
    let reg = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
    let src = format!(
        r#"makima.api.register_tool({{
            name = "job_after_return",
            description = "on_exit finishes after handler returns nil",
            schema = {MINIMAL_SCHEMA},
            audiences = {{ "main" }},
            handler = function(input, ctx)
                assert(makima.fn.jobstart("true", {{
                    on_exit = function(_, code)
                        ctx:finish("exit=" .. tostring(code))
                    end,
                }}))
                return nil
            end
        }})"#,
    );
    host.load_source("job_after_return", &src).unwrap();
    let out = exec_tool(&reg, "job_after_return", serde_json::json!({})).unwrap();
    assert_eq!(out, "exit=0");
}

/// The sessions picker parks its command handler in a `win:recv` loop while a
/// `makima.async.run` task fetches the stored-session list. Queued async tasks
/// must run while the spawning handler is still parked, not wait for the next
/// unrelated lua-thread event.
#[test]
fn async_run_from_parked_command_handler_runs_promptly() {
    let host = PluginHost::new(BUNDLE, fresh_registry()).unwrap();
    host.load_source(
        "p",
        r#"
        makima.api.register_command({
            name = "/park",
            description = "parks forever",
            tui_only = false,
            handler = function()
                makima.async.run(function()
                    makima.notify("task-ran")
                end)
                makima.async.await(1, function(_cb) end)
            end,
        })
        "#,
    )
    .unwrap();
    let rx = host.ui_action_rx();
    let _parked = run_command(&host.command_registry(), "/park", 0, None);

    let action = rx
        .recv_timeout(HANG_GUARD)
        .expect("async.run task starved while its command handler was parked");
    assert!(matches!(action, makima_lua::UiAction::Notice { text: msg, .. } if msg == "task-ran"));
}

/// Job callbacks must fire while a detached command handler is parked
/// (the homepage `/standup` example: jobstart, then a `win:recv` loop).
#[test]
fn job_callbacks_fire_while_command_handler_parked() {
    let host = PluginHost::new(BUNDLE, fresh_registry()).unwrap();
    host.load_source(
        "p",
        r#"
        makima.api.register_command({
            name = "/stream",
            description = "streams job output while parked",
            tui_only = false,
            handler = function()
                assert(makima.fn.jobstart("echo hi", {
                    on_stdout = function(_, line) makima.notify("job:" .. line) end,
                }))
                makima.async.await(1, function(_cb) end)
            end,
        })
        "#,
    )
    .unwrap();
    let rx = host.ui_action_rx();
    let _parked = run_command(&host.command_registry(), "/stream", 0, None);

    let action = rx
        .recv_timeout(HANG_GUARD)
        .expect("job callbacks starved while command handler was parked");
    assert!(matches!(action, makima_lua::UiAction::Notice { text: msg, .. } if msg == "job:hi"));
}

#[cfg(unix)]
const LINE_CAP_REPLY: &str = "abcd...|stdout|8 xy|stderr|2";

#[cfg(unix)]
#[test]
fn line_callbacks_get_the_stream_and_the_uncut_length() {
    let reg = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
    let src = format!(
        r#"makima.api.register_tool({{
            name = "job_line_cap",
            description = "cuts long lines",
            schema = {MINIMAL_SCHEMA},
            audiences = {{ "main" }},
            handler = function(input, ctx)
                local seen = {{}}
                local function note(_, line, stream, bytes)
                    seen[#seen + 1] = line .. "|" .. stream .. "|" .. bytes
                end
                local id = assert(makima.fn.jobstart("echo abcdefgh; echo xy >&2", {{
                    max_line_bytes = 4, on_stdout = note, on_stderr = note,
                }}))
                makima.fn.jobwait(id)
                table.sort(seen)
                return table.concat(seen, " ")
            end
        }})"#,
    );
    host.load_source("job_line_cap", &src).unwrap();
    let out = exec_tool(&reg, "job_line_cap", serde_json::json!({})).unwrap();
    assert_eq!(out, LINE_CAP_REPLY);
}

/// 4 KiB lines, so filling a job's 16 MiB queue takes few of them.
#[cfg(unix)]
const PADDED_LINE_BYTES: usize = 4096;

/// Twice what a job may queue, so `jobwait` only sees the end if the lines it
/// takes free the job's readers again.
#[cfg(unix)]
const PAST_BOUND_LINES: usize = 2 * 16 * 1024 * 1024 / PADDED_LINE_BYTES;

/// Never reached: a queue that never frees its readers hangs instead, for
/// nextest's slow-timeout to report. The largest integer a Luau number holds
/// exactly.
#[cfg(unix)]
const PAST_BOUND_WAIT_MS: u64 = 1 << 53;

#[cfg(unix)]
#[test]
fn jobwait_drains_a_job_past_its_queue_bound() {
    let reg = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
    let src = format!(
        r#"makima.api.register_tool({{
            name = "wait_past_bound",
            description = "t",
            schema = {MINIMAL_SCHEMA},
            audiences = {{ "main" }},
            handler = function()
                local id = assert(makima.fn.jobstart("seq -f %0{PADDED_LINE_BYTES}g 1 {PAST_BOUND_LINES}"))
                local result = makima.fn.jobwait(id, {PAST_BOUND_WAIT_MS})
                return tostring(#result.stdout)
            end,
        }})"#
    );
    host.load_source("past_bound_plugin", &src).unwrap();
    let out = exec_tool(&reg, "wait_past_bound", serde_json::json!({})).unwrap();
    let expected = PAST_BOUND_LINES * (PADDED_LINE_BYTES + 1) - 1;
    assert_eq!(out, expected.to_string());
}

#[cfg(unix)]
const FLOOD_STARTED: &str = "flooding";
#[cfg(unix)]
const PONG: &str = "pong";
#[cfg(unix)]
const CANCELLED: &str = "cancelled";

#[cfg(unix)]
const FLOOD_STOPPED: &str = "the flood was stopped";

/// Starts a tool whose job prints forever, in the background, and returns once
/// its lines arrive. After starting the job the tool runs {wait}, and
/// {on_answer} runs for a line that arrives after the `ping` tool answered.
/// The callback is slow on purpose: lines are always waiting for it.
#[cfg(unix)]
fn start_flood(
    wait: &str,
    on_answer: &str,
) -> (
    Arc<ToolRegistry>,
    PluginHost,
    makima_agent::CancelTrigger,
    std::thread::JoinHandle<Result<String, String>>,
) {
    let reg = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
    let src = format!(
        r#"
        local started, answered = false, false
        makima.api.register_tool({{
            name = "flood",
            description = "prints forever",
            schema = {MINIMAL_SCHEMA},
            audiences = {{ "main" }},
            handler = function(_, ctx)
                local id = assert(makima.fn.jobstart("yes", {{
                    on_exit = function() ctx:finish("the flood ended") end,
                    on_stdout = function()
                        if not started then
                            started = true
                            makima.notify("{FLOOD_STARTED}")
                        end
                        if answered then {on_answer} end
                        for _ = 1, 1000 do end
                    end,
                }}))
                {wait}
            end,
        }})
        makima.api.register_tool({{
            name = "ping",
            description = "answers at once",
            schema = {MINIMAL_SCHEMA},
            audiences = {{ "main" }},
            handler = function()
                answered = true
                return "{PONG}"
            end,
        }})"#
    );
    host.load_source("flood_plugin", &src).unwrap();
    let rx = host.ui_action_rx();
    let (trigger, cancel) = CancelToken::new();
    let flood = std::thread::spawn({
        let reg = Arc::clone(&reg);
        let mut ctx = makima_agent::tools::test_support::stub_ctx(&AgentMode::Build);
        ctx.cancel = cancel;
        move || exec_with_ctx(&reg, "flood", json!({}), &ctx)
    });
    let started = rx.recv().unwrap();
    assert!(matches!(started, makima_lua::UiAction::Notice { text, .. } if text == FLOOD_STARTED));
    (reg, host, trigger, flood)
}

/// The flood ends only after the other tool has answered, so a loop that
/// never pauses hangs here, for nextest's slow-timeout to report.
#[cfg(unix)]
#[test]
fn a_flooding_job_lets_other_tools_run_and_can_be_cancelled() {
    let (reg, _host, trigger, flood) = start_flood("", "");

    assert_eq!(exec_tool(&reg, "ping", json!({})).as_deref(), Ok(PONG));

    trigger.cancel();
    assert_eq!(flood.join().unwrap(), Err(CANCELLED.to_owned()));
}

/// Hangs like the test above when `jobwait` never pauses.
#[cfg(unix)]
#[test]
fn jobwait_on_a_flooding_job_lets_other_tools_run() {
    let (reg, _host, _trigger, flood) = start_flood(
        &format!("makima.fn.jobwait(id, {PAST_BOUND_WAIT_MS})"),
        &format!("error('{FLOOD_STOPPED}')"),
    );

    assert_eq!(exec_tool(&reg, "ping", json!({})).as_deref(), Ok(PONG));

    let err = flood.join().unwrap().unwrap_err();
    assert!(err.contains(FLOOD_STOPPED), "{err}");
}

/// The job of a call that ends well while it runs, and which goes on without it.
#[cfg(unix)]
const LEAVES_A_JOB: &str = r#"local left
    makima.async.run(function()
        left = job(SPARED)
        makima.fn.jobwait(left)
    end)
    while not left do makima.async.sleep(1) end"#;

/// The job that a call starts when it is cancelled, to clean up.
#[cfg(unix)]
const CLEANS_UP: &str = r#"makima.async.on_cancel(function()
        job(SPARED)
        hold = true
    end)
    makima.fn.jobwait(job(OTHER))"#;

/// One call runs a command, and another one loops and holds the Lua thread. The
/// command of a cancelled call ends all the same, but no other job does.
#[cfg(unix)]
#[test_case::test_case(LEAVES_A_JOB, false ; "a_job_of_a_call_that_ended_goes_on")]
#[test_case::test_case(CLEANS_UP, true ; "a_job_that_cleans_up_goes_on")]
fn only_cancelled_jobs_end_while_something_holds_the_lua_thread(spares: &str, cancelled: bool) {
    let reg = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = |name: &str| dir.path().join(name);
    let tools: String = [
        ("runs", "makima.fn.jobwait(job(RUNS))"),
        ("spares", spares),
        ("holds", "hold = true"),
        (
            "loops",
            "while not hold do makima.async.sleep(1) end job(LOOPS) while true do end",
        ),
    ]
    .map(|(name, handler)| {
        format!(
            r#"makima.api.register_tool({{
                name = "{name}", description = "{name}", schema = {MINIMAL_SCHEMA},
                audiences = {{ "main" }}, handler = function() {handler} return "ok" end,
            }})
            "#
        )
    })
    .concat();
    let source = format!(
        r#"local RUNS, SPARED, OTHER, LOOPS = "runs", "spared", "other", "loops"
        local hold = false
        local function job(name)
            local path = "{}/" .. name
            return assert(makima.fn.jobstart(
                "echo $$ > '" .. path .. "'; kill -STOP $$; echo > '" .. path .. "-goes-on'"
            ))
        end
        {tools}"#,
        dir.path().display()
    );
    host.load_source("holds_the_thread", &source).unwrap();
    let start = |name: &'static str| {
        let (trigger, token) = CancelToken::new();
        let mut ctx = makima_agent::tools::test_support::stub_ctx(&AgentMode::Build);
        ctx.registry = Arc::clone(&reg);
        ctx.turn_bindings = Arc::new(TurnToolBindings::capture(&reg, &ctx.local_tools, None));
        let scope = CallScope::stub(name, name, CallOrigin::Model, &ctx.event_tx, &token);
        let call = smol::spawn(async move {
            let _guard = CallGuard::new(Arc::clone(&scope));
            tool_dispatch::run(name, &json!({}), &ctx.for_child(scope)).await
        });
        (trigger, call)
    };
    let group = |name: &str| {
        poll_until_within(CANCEL_TEST_TIMEOUT, "the job must run", || {
            let pid = std::fs::read_to_string(path(name)).ok()?;
            Pid::from_raw(pid.trim().parse().ok()?)
        })
    };
    let (cancel_runs, runs) = start("runs");
    let running = group("runs");
    let (cancel_loops, loops) = start("loops");
    let (cancel_spares, spares) = start("spares");
    if cancelled {
        group("other");
        cancel_spares.cancel();
    } else {
        block_on(spares);
        block_on(start("holds").1);
    }
    let spared = group("spared");
    group("loops");

    cancel_runs.cancel();

    poll_until_within(HANG_GUARD, "the command must end", || {
        test_kill_process_group(running).is_err().then_some(())
    });
    // One that was just killed can still be there, but does nothing any more.
    poll_until_within(HANG_GUARD, "the other job must go on", || {
        // Fails when it has ended, after it went on.
        kill_process_group(spared, Signal::CONT).ok();
        path("spared-goes-on").exists().then_some(())
    });
    assert!(!loops.is_finished(), "the thread is still held");
    cancel_loops.cancel();
    block_on(loops);
    block_on(runs);
}
