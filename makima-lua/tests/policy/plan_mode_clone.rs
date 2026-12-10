use crate::support::BUNDLE;
use makima_agent::{ModeId, tools::ToolRegistry};
use makima_lua::{PluginHost, test_support::run_command};
use std::{path::Path, sync::Arc};
use test_case::test_case;

const MODE_OVERRIDE_SRC: &str = include_str!("../../../plugins/mode_plan_override/init.lua");
const MODE_OVERRIDE_PLUGIN: &str = "mode_plan_override";
const MODE_SWITCH_FAILED: &str = "cannot switch to";
/// Only guards against hangs; generous so a loaded runner cannot trip it.
const COMMAND_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

#[test]
fn plan_mode_inherits_tools_and_keeps_write_restriction() {
    let host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
    host.load_source(MODE_OVERRIDE_PLUGIN, MODE_OVERRIDE_SRC)
        .unwrap();
    let mode = host.mode_registry().get(&ModeId::Plan).unwrap();
    assert!(mode.tools.is_none());
    assert_eq!(
        mode.restrict_write_to.as_deref(),
        Some(Path::new("plan.md"))
    );
    let prompt = mode.system_prompt.unwrap();
    for required in [
        "Command execution through `bash`, `code_execution`",
        "allowed for read-only investigation",
        "MCP tools may also be used for read-only investigation",
        "normal permission flow",
        "Tool availability or permission approval does not authorize side effects",
        "ask the user for confirmation with `question`",
        "Everything above applies to delegated work too",
    ] {
        assert!(prompt.contains(required), "missing instruction: {required}");
    }
    assert!(!prompt.contains("There is no shell in plan mode"));
}

/// Without an agent to switch, `/plan` and `/build` fail with the reason
/// instead of reporting success and only logging it.
#[test_case("/plan" ; "plan")]
#[test_case("/build" ; "build")]
fn mode_command_failure_reaches_the_caller(command: &str) {
    let host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
    host.load_source(MODE_OVERRIDE_PLUGIN, MODE_OVERRIDE_SRC)
        .unwrap();
    let result = run_command(&host.command_registry(), command, 0, None)
        .recv_timeout(COMMAND_TIMEOUT)
        .unwrap();
    let error = result.unwrap_err();
    assert!(error.contains(MODE_SWITCH_FAILED), "{error}");
}
