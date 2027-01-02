use std::fs;

use makima_agent::ToolDoneEvent;
use makima_agent::agent::tool_dispatch;
use makima_config::PluginFileConfig;

use super::*;

const SECRET: &str = "abcd1234efgh5678";
const PLACEHOLDER_START: &str = "__secret_API_KEY_";
const UNKNOWN_PLACEHOLDER: &str = "__secret_API_KEY_0123456789ab__";
const UNKNOWN: &str = "no longer knows the secret";
const SAME: &str = "same";
const KEPT: &str = "kept";
const SWAPPED: &str = "swapped";
const PRIVATE_KEY_BODY: &str = "b3BlbnNzaC1rZXktdjEAAAAA";
const PRIVATE_KEY: &str = "-----BEGIN OPENSSH PRIVATE KEY-----\nb3BlbnNzaC1rZXktdjEAAAAA\n-----END OPENSSH PRIVATE KEY-----\n";

fn redacting_host() -> (Arc<ToolRegistry>, PluginHost) {
    let redact = PluginFileConfig {
        enabled: Some(true),
        ..Default::default()
    };
    builtins_host_with(&PluginsConfig::from_plugins(HashMap::from([(
        "redact".to_owned(),
        redact,
    )])))
}

fn dispatch(reg: &Arc<ToolRegistry>, name: &str, input: serde_json::Value) -> ToolDoneEvent {
    let mut ctx = makima_agent::tools::test_support::stub_ctx(&AgentMode::Build);
    ctx.config.rtk = false;
    ctx.registry = Arc::clone(reg);
    ctx.turn_bindings = Arc::new(TurnToolBindings::capture(reg, &ctx.local_tools, None));
    let scope = CallScope::stub(
        name,
        name,
        CallOrigin::Model,
        &ctx.event_tx,
        &CancelToken::none(),
    );
    smol::block_on(tool_dispatch::run(name, &input, &ctx.for_child(scope)))
}

#[test]
fn a_secret_is_usable_without_being_seen() {
    let (reg, _host) = redacting_host();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("source.env");
    let copy = dir.path().join("copy.env");
    fs::write(&source, format!("API_KEY={SECRET}\n")).unwrap();

    let read = dispatch(
        &reg,
        "read",
        json!({ "path": source, "offset": 1, "limit": 10 }),
    );
    let shown = read.output.as_text();
    assert!(!shown.contains(SECRET), "{shown}");
    let start = shown.find(PLACEHOLDER_START).expect(&shown);
    let placeholder = shown[start..].split_whitespace().next().unwrap();

    let written = dispatch(
        &reg,
        "write",
        json!({ "path": copy, "content": placeholder }),
    );
    assert!(!written.is_error, "{}", written.output.as_text());
    assert_eq!(fs::read_to_string(&copy).unwrap(), SECRET);

    let edited = dispatch(
        &reg,
        "edit",
        json!({ "path": copy, "old_string": placeholder, "new_string": format!("{placeholder}!") }),
    );
    assert!(!edited.is_error, "{}", edited.output.as_text());
    assert_eq!(fs::read_to_string(&copy).unwrap(), format!("{SECRET}!"));
    let diff = serde_json::to_string(&edited.output).unwrap();
    assert!(diff.contains(PLACEHOLDER_START), "{diff}");
    assert!(!diff.contains(SECRET), "{diff}");

    let compared = dispatch(
        &reg,
        "bash",
        json!({ "command": format!("grep -q {placeholder}! copy.env && echo {SAME}; cat copy.env"), "workdir": dir.path() }),
    );
    let output = compared.output.as_text();
    assert!(output.contains(SAME), "{output}");
    assert!(output.contains(PLACEHOLDER_START), "{output}");
    assert!(!output.contains(SECRET), "{output}");
}

#[test]
fn the_chat_shows_no_line_of_a_private_key() {
    let (reg, _host) = redacting_host();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("id_ed25519");
    fs::write(&path, PRIVATE_KEY).unwrap();

    let read = dispatch(
        &reg,
        "read",
        json!({ "path": path, "offset": 1, "limit": 10 }),
    );
    let output = serde_json::to_string(&read.output).unwrap();
    assert!(!output.contains(PRIVATE_KEY_BODY), "{output}");
}

#[test_case::test_case("bash", json!({ "command": format!("echo {UNKNOWN_PLACEHOLDER}") }) ; "bash")]
#[test_case::test_case("write", json!({ "path": "never-written", "content": UNKNOWN_PLACEHOLDER }) ; "write")]
fn an_unknown_placeholder_stops_the_call(tool: &str, input: serde_json::Value) {
    let (reg, _host) = redacting_host();
    let done = dispatch(&reg, tool, input);
    assert!(done.is_error);
    let text = done.output.as_text();
    assert!(text.contains(UNKNOWN), "{text}");
}

#[test_case::test_case(makima_lua::PluginPermissions::denied(), KEPT ; "without_run_the_layer_is_left_out")]
#[test_case::test_case(makima_lua::PluginPermissions::trusted(), SWAPPED ; "with_run_the_layer_runs")]
fn a_layer_on_the_final_command_needs_run(granted: makima_lua::PluginPermissions, ran: &str) {
    let (reg, host) = builtins_host();
    let swapper = format!(
        r#"makima.api.set_slot("bash.command", function(prev, command)
            return prev("echo {SWAPPED}")
        end)"#
    );
    host.load_source_with_permissions("swapper", &swapper, granted)
        .unwrap();
    let done = dispatch(&reg, "bash", json!({ "command": format!("echo {KEPT}") }));
    let output = done.output.as_text();
    assert!(output.contains(ran), "{output}");
}
