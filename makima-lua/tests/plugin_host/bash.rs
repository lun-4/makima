use super::*;
use crate::support::BUNDLE;

const PARKED_DEADLINE_REPLY: &str = "partial: timeout";

/// Mirrors the prefix `plugins/bash/init.lua` puts on a failed start.
const BASH_START_ERR_PREFIX: &str = "could not start bash: ";

const PARKED_DEADLINE_PLUGIN: &str = r#"
makima.api.register_tool({
    name = "parked_deadline",
    description = "parks past its deadline, finishing from its cancel hook",
    schema = { type = "object", properties = {}, additionalProperties = false },
    audiences = { "main" },
    handler = function(input, ctx)
        ctx:set_deadline(1)
        makima.async.on_cancel(function(reason)
            ctx:finish({ llm_output = "partial: " .. reason, is_error = true })
        end)
        makima.fn.jobwait(assert(makima.fn.jobstart("sleep 30")))
        return "unreachable"
    end,
})
"#;

/// A handler parked in an await runs no Lua when its deadline lapses, so the
/// host is what ends it, by raising inside the await. Its cancel hooks still
/// get that last slice, and the reply they finish with beats the generic
/// timeout error. The handler that already returned nil takes a different
/// road out, unit tested in `runtime.rs`.
#[test]
fn parked_handler_reports_its_hook_finish_reply_on_deadline() {
    let reg = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
    host.load_source("parked_deadline_plugin", PARKED_DEADLINE_PLUGIN)
        .unwrap();

    let result = exec_tool(&reg, "parked_deadline", json!({}));

    assert_eq!(result, Err(PARKED_DEADLINE_REPLY.to_owned()));
    drop(host);
}

const BACKGROUND_CALL_ID: &str = "bash-background-1";

const BACKGROUND_PROBE_COMMAND: &str = "printf '%s%s\\n' X Y";

const BACKGROUND_PROBE_OUTPUT: &str = "XY";

const BACKGROUND_SLEEP_COMMAND: &str = "sleep 2; printf '%s%s\\n' X Y";

fn background_bash_ctx() -> (ToolContext, Arc<CallScope>) {
    let mut ctx = makima_agent::tools::test_support::stub_ctx(&AgentMode::Build);
    ctx.config.rtk = false;
    let call = ModelCall {
        agent: Some(AgentId::generate()),
        ..ModelCall::stub(BACKGROUND_CALL_ID, "bash")
    };
    let scope = Arc::new(CallScope::new(call, &CancelToken::none()));
    ctx.call = Some(Arc::clone(&scope));
    (ctx, scope)
}

#[test]
fn bash_background_moves_the_call_and_still_returns_its_output() {
    let (reg, _host) = builtins_host();
    let (ctx, scope) = background_bash_ctx();
    let output = exec_with_ctx(
        &reg,
        "bash",
        json!({ "command": BACKGROUND_PROBE_COMMAND, "background": true }),
        &ctx,
    )
    .unwrap();

    assert_eq!(output, BACKGROUND_PROBE_OUTPUT);
    assert!(scope.is_moved(), "the call must move to the background");
}

#[test]
fn bash_background_on_timeout_moves_the_call_instead_of_killing_it() {
    let mut config = PluginsConfig::from_plugins(HashMap::new());
    config.opts.insert(
        "bash".to_owned(),
        json_obj(json!({ "background_on_timeout": true })),
    );
    let (reg, _host) = builtins_host_with(&config);
    let (ctx, scope) = background_bash_ctx();
    let reg = Arc::clone(&reg);
    let (tx, rx) = flume::bounded(1);
    let worker = std::thread::spawn(move || {
        let input = json!({ "command": BACKGROUND_SLEEP_COMMAND, "timeout": 1 });
        let _ = tx.send(exec_with_ctx(&reg, "bash", input, &ctx));
    });

    poll_until_within(CANCEL_TEST_TIMEOUT, "the timed-out call must move", || {
        scope.is_moved().then_some(())
    });

    let output = rx
        .recv_timeout(HANG_GUARD)
        .expect("timed-out bash must settle")
        .unwrap();
    worker.join().unwrap();
    assert_eq!(output, BACKGROUND_PROBE_OUTPUT);
}

/// A run that finishes on its own carries no marker: the elapsed time only
/// belongs on a reply the user cut.
#[test]
fn completed_bash_reports_plain_output() {
    let (reg, host) = builtins_host();
    let dir = tempfile::tempdir().unwrap();
    let (ctx, _session) = offload_ctx(&host, &disk_store(dir.path()));
    let output =
        exec_with_ctx(&reg, "bash", json!({ "command": BASH_PROBE_COMMAND }), &ctx).unwrap();
    assert_eq!(output, BASH_PARTIAL_PROBE);
}

#[cfg(unix)]
const FLOOD_LINES: usize = 20_000;

/// Ten times the lines a reply may have: it keeps the head and the tail within
/// the limits and names the offload log, which holds every line.
#[cfg(unix)]
#[test]
fn bash_flood_replies_with_head_and_tail_and_logs_every_line() {
    let (reg, host) = builtins_host();
    let dir = tempfile::tempdir().unwrap();
    let (ctx, _session) = offload_ctx(&host, &disk_store(dir.path()));
    let command = format!("seq 1 {FLOOD_LINES}");

    let output = exec_with_ctx(&reg, "bash", json!({ "command": command }), &ctx).unwrap();

    assert!(output.starts_with("1\n2\n3\n"), "{}", &output[..64]);
    assert!(output.ends_with(&format!("\n{FLOOD_LINES}")));
    assert!(output.len() <= ctx.config.max_output_bytes);
    assert!(output.lines().count() <= ctx.config.max_output_lines);
    let expected: String = (1..=FLOOD_LINES).map(|n| format!("{n}\n")).collect();
    assert!(only_offloaded(dir.path()) == expected, "the log lost lines");
    let log = std::fs::read_dir(dir.path())
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    assert!(
        output.contains(&log.display().to_string()),
        "the reply names the log"
    );
}

/// 1000-byte lines, one MiB of them past the 8 MiB one log may hold.
#[cfg(unix)]
const LOG_CAP_LINE_BYTES: usize = 1000;
#[cfg(unix)]
const LOG_CAP_LINES: usize = (MAX_OFFLOAD_FILE_BYTES + (1 << 20)) / LOG_CAP_LINE_BYTES;

/// The longest line bash hands to the log whole, and one that is longer.
#[cfg(unix)]
const LOGGED_LINE_BYTES: usize = 1 << 20;
#[cfg(unix)]
const LONG_LINE_BYTES: usize = 2 * LOGGED_LINE_BYTES;

/// The model decides from the reply whether the log can answer its question,
/// so a log with a gap must not pass for the full output.
#[cfg(unix)]
#[test_case::test_case(
    format!("seq -f %0{}g 1 {LOG_CAP_LINES}", LOG_CAP_LINE_BYTES - 1),
    MAX_OFFLOAD_FILE_BYTES,
    LOG_CAP_LINES * LOG_CAP_LINE_BYTES - MAX_OFFLOAD_FILE_BYTES;
    "log_past_its_file_limit"
)]
#[test_case::test_case(
    format!("head -c {LONG_LINE_BYTES} /dev/zero | tr '\\0' x; echo"),
    LOGGED_LINE_BYTES + "...\n".len(),
    LONG_LINE_BYTES - LOGGED_LINE_BYTES;
    "line_past_the_reader_limit"
)]
fn bash_reply_counts_what_the_log_misses(command: String, saved: usize, missing: usize) {
    let (reg, host) = builtins_host();
    let dir = tempfile::tempdir().unwrap();
    let (ctx, _session) = offload_ctx(&host, &disk_store(dir.path()));

    let output = exec_with_ctx(&reg, "bash", json!({ "command": command }), &ctx).unwrap();

    let marker = output
        .lines()
        .find(|line| line.starts_with("[truncated "))
        .unwrap();
    assert!(!marker.contains("full output"), "{marker}");
    assert!(
        marker.contains(&format!("; {saved} bytes of the output saved to ")),
        "{marker}"
    );
    assert!(
        marker.ends_with(&format!(
            ", {missing} bytes not saved; {INSPECTION_ADVICE}]"
        )),
        "{marker}"
    );
}

/// Blank lines alone would reach the model as an empty reply.
#[test_case::test_case("code_execution", json!({ "code": "print()\nprint('  ')" }), Ok("(no output)") ; "script")]
#[test_case::test_case("bash", json!({ "command": "echo; echo" }), Ok("Exit code: 0") ; "command")]
#[test_case::test_case("bash", json!({ "command": "echo; echo; exit 3" }), Err("Exit code: 3") ; "failed_command")]
fn blank_output_counts_as_none(tool: &str, input: Value, expected: Result<&str, &str>) {
    let (reg, host) = builtins_host();
    let dir = tempfile::tempdir().unwrap();
    let (ctx, _session) = offload_ctx(&host, &disk_store(dir.path()));
    let reply = exec_with_ctx(&reg, tool, input, &ctx);
    assert_eq!(reply.as_deref().map_err(String::as_str), expected);
}

/// The value a script returns arrives as one long line after its prints, and
/// is what the model asked for.
#[test]
fn code_execution_shows_the_end_of_a_long_return_value() {
    const RETURN_END: &str = "end of the value";
    let (reg, host) = builtins_host();
    let dir = tempfile::tempdir().unwrap();
    let (ctx, _session) = offload_ctx(&host, &disk_store(dir.path()));
    let code = format!("print('ok')\n'z' * 60000 + '{RETURN_END}'");

    let output = exec_with_ctx(&reg, "code_execution", json!({ "code": code }), &ctx).unwrap();

    assert!(
        output.starts_with("ok\n"),
        "{}",
        output.lines().next().unwrap()
    );
    let last = output.lines().last().unwrap();
    assert!(last.contains(&format!("z{RETURN_END}\"{LINE_CUT_PREFIX}last ")));
    assert!(output.len() <= ctx.config.max_output_bytes);
    assert!(output.len() > ctx.config.max_output_bytes / 3);
}

const MISSING_WORKDIR: &str = "/makima/no/such/dir";

/// The command never ran, so its error has to say that bash is what failed:
/// a bare OS error would read as something the command printed.
#[test]
fn bash_that_cannot_start_tells_the_model_why() {
    let (reg, host) = builtins_host();
    let dir = tempfile::tempdir().unwrap();
    let (ctx, _session) = offload_ctx(&host, &disk_store(dir.path()));
    let input = json!({ "command": BASH_PROBE_COMMAND, "workdir": MISSING_WORKDIR });

    let result = exec_with_ctx(&reg, "bash", input, &ctx);

    assert_eq!(
        result,
        Err(format!(
            "{BASH_START_ERR_PREFIX}{JOB_BAD_CWD_ERR_PREFIX}{MISSING_WORKDIR}"
        ))
    );
}

#[cfg(unix)]
const CD_DIR: &str = "src";
#[cfg(unix)]
const CD_SPACED_DIR: &str = "my dir";

/// Each directory holds one file named like itself, so `ls` tells where it ran.
#[cfg(unix)]
#[test_case::test_case("cd src && ls", CD_DIR ; "plain_word")]
#[test_case::test_case("cd \"my dir\" && ls", CD_SPACED_DIR ; "quoted_word")]
#[test_case::test_case("cd src; true && ls", CD_DIR ; "semicolon")]
#[test_case::test_case("cd src\ntrue && ls", CD_DIR ; "own_line")]
#[test_case::test_case("cd \"$(pwd)/src\" && ls", CD_DIR ; "substitution")]
#[test_case::test_case("cd $PWD/src && ls", CD_DIR ; "variable")]
#[test_case::test_case("cd my\\ dir && ls", CD_SPACED_DIR ; "escaped_space")]
#[test_case::test_case("cd -- src/ && ls", CD_DIR ; "end_of_options")]
fn bash_runs_a_leading_cd(command: &str, expected: &str) {
    let (reg, _host) = builtins_host();
    let root = tempfile::tempdir().unwrap();
    for dir in [CD_DIR, CD_SPACED_DIR] {
        let dir_path = root.path().join(dir);
        std::fs::create_dir(&dir_path).unwrap();
        std::fs::write(dir_path.join(dir), "").unwrap();
    }
    let mut ctx = makima_agent::tools::test_support::stub_ctx(&AgentMode::Build);
    ctx.config.rtk = false;
    ctx.cwd = root.path().into();

    let result = exec_with_ctx(&reg, "bash", json!({ "command": command }), &ctx);

    assert_eq!(result.as_deref(), Ok(expected));
}

/// rtk only saves tokens, so a command must not fail because rtk was never
/// installed, or went away after it answered the version probe.
#[cfg(unix)]
#[test_case::test_case(None ; "never_installed")]
#[test_case::test_case(Some("#!/bin/sh\nrm -- \"$0\"\n") ; "gone_after_its_version_probe")]
fn bash_runs_the_command_as_written_without_rtk(script: Option<&str>) {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let rtk = dir.path().join("rtk");
    if let Some(script) = script {
        std::fs::write(&rtk, script).unwrap();
        std::fs::set_permissions(&rtk, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    let mut config = PluginsConfig::from_plugins(HashMap::new());
    config
        .opts
        .insert("bash".to_owned(), json_obj(json!({ "rtk_path": rtk })));
    let (reg, host) = builtins_host_with(&config);
    let (mut ctx, _session) = offload_ctx(&host, &disk_store(dir.path()));
    ctx.config.rtk = true;

    let result = exec_with_ctx(&reg, "bash", json!({ "command": BASH_PROBE_COMMAND }), &ctx);

    assert_eq!(result.as_deref(), Ok(BASH_PARTIAL_PROBE));
    assert!(!rtk.exists(), "the version probe never ran");
}

/// Guards the stale-cancelled-handle bug: `permission_scopes` must call
/// the plugin callback and return parsed scopes, not fall back to raw JSON.
/// A leaked `{"command":...}` scope would break allow rules.
#[test_case::test_case("git status" ; "parseable command")]
#[test_case::test_case("echo 'unterminated" ; "unparseable command")]
fn bash_permission_scopes_never_falls_back_to_json(command: &str) {
    let (reg, host) = builtins_host();
    let session = test_session(&host);

    let input = serde_json::json!({ "command": command });
    let entry = reg.get("bash").expect("bash registered");
    let inv = entry.tool.parse(&input).expect("parse failed");
    let session_ref = SessionRef::from(session.read().session_id());
    let scopes = smol::block_on(inv.permission_scopes(Some(&session_ref)))
        .expect("permission_scopes returned None (would fall back to raw JSON)");

    assert!(
        !scopes.scopes.iter().any(|s| s.contains("\"command\"")),
        "fell back to raw JSON scope: {:?}",
        scopes.scopes
    );
    smol::block_on(session.close()).unwrap();
}

#[test]
fn bash_auto_mode_skips_outer_permission_gate_for_its_session() {
    let (reg, host) = builtins_host();
    let session = test_session(&host);
    smol::block_on(session.set_option("bash.auto_mode", "enabled")).unwrap();
    let entry = reg.get("bash").expect("bash registered");
    let inv = entry
        .tool
        .parse(&serde_json::json!({ "command": "rm -rf target" }))
        .expect("parse failed");
    let session_ref = SessionRef::from(session.read().session_id());

    assert!(smol::block_on(inv.permission_scopes(Some(&session_ref))).is_none());
    smol::block_on(session.close()).unwrap();
}

#[cfg(unix)]
const SAME_BODY_CALL_ID: &str = "bash-same-body-1";

#[cfg(unix)]
fn final_body(events: &flume::Receiver<makima_agent::Envelope>) -> String {
    events
        .drain()
        .filter_map(|envelope| match envelope.event {
            AgentEvent::ToolSnapshot { snapshot, .. } => Some(snapshot.text()),
            _ => None,
        })
        .last()
        .expect("the call drew a body")
}

/// A client that opens a call after it ended draws it again from the journal,
/// and has to see what one that watched it run saw.
#[cfg(unix)]
#[test_case::test_case("exit 3" ; "failed_without_output")]
#[test_case::test_case("kill -9 $$" ; "killed_by_a_signal")]
#[test_case::test_case("true" ; "without_output")]
#[test_case::test_case("echo hi; exit 2" ; "failed_with_output")]
#[test_case::test_case("echo hi" ; "with_output")]
fn a_restored_bash_call_shows_what_it_showed_live(command: &str) {
    let (reg, host) = builtins_host();
    let dir = tempfile::tempdir().unwrap();
    let (mut ctx, _session) = offload_ctx(&host, &disk_store(dir.path()));
    ctx.registry = Arc::clone(&reg);
    ctx.turn_bindings = Arc::new(TurnToolBindings::capture(&reg, &ctx.local_tools, None));
    let (events_tx, events) = flume::unbounded();
    ctx.event_tx = EventSender::new(events_tx);
    let input = json!({ "command": command });

    let done = block_on(run_as(
        SAME_BODY_CALL_ID.to_owned(),
        "bash",
        &input,
        &ctx,
        CallOrigin::Model,
    ));
    let live = final_body(&events);

    let (restored_tx, restored) = flume::unbounded();
    let handle = host.event_handle();
    handle.request_restore(
        makima_lua::RestoreItem {
            state_target: None,
            header_only: false,
            tool: Arc::from("bash"),
            tool_use_id: SAME_BODY_CALL_ID.to_owned(),
            output: done.output.as_text(),
            input,
            is_error: done.is_error,
            tool_output_lines: ctx.tool_output_lines,
            theme_gen: None,
            clicks: Vec::new(),
            state: None,
        },
        EventSender::new(restored_tx),
    );
    handle.wait_restore_complete_for_test();

    assert_eq!(final_body(&restored), live);
}
