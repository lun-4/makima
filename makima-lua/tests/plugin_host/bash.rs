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

fn background_bash_ctx(command: &str) -> (ToolContext, Arc<CallScope>) {
    let mut ctx = makima_agent::tools::test_support::stub_ctx(&AgentMode::Build);
    ctx.config.rtk = false;
    let scope = Arc::new(CallScope::new(
        BACKGROUND_CALL_ID.into(),
        Arc::from("bash"),
        command.into(),
        Some(AgentId::generate()),
        &CancelToken::none(),
        None,
    ));
    ctx.call = Some(Arc::clone(&scope));
    (ctx, scope)
}

#[test]
fn bash_background_moves_the_call_and_still_returns_its_output() {
    let (reg, _host) = builtins_host();
    let (ctx, scope) = background_bash_ctx(BACKGROUND_PROBE_COMMAND);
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
    let (ctx, scope) = background_bash_ctx(BACKGROUND_SLEEP_COMMAND);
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
