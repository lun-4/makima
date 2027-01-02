//! Every headless frontend (`--print`, SDK stream-json, ACP) must send the
//! provider the same thing for the same scenario. Runs the real binary
//! against a loopback OpenAI-compatible server and inspects the request
//! bodies. The scenarios: session defaults (`always_thinking` from
//! `makima.setup`, and the saved `/thinking` preference ahead of it), a model
//! switch between turns through each frontend's own mechanism, a mode set by
//! a Lua command, and a Lua command whose UI round-trip answers "no UI" at
//! once. All of them, and `makima models`, must list the same models, none of
//! a provider that is logged out. SDK and ACP must also finish a turn whose
//! input ended right after the prompt, wait for the subagents a command left
//! running and the turns their results start, keep reading the answer a Lua
//! command's turn waits on, and fold a message sent mid-turn into the running
//! turn; a resumed SDK session comes back in the mode it was saved in, and one
//! resumed with continuation opted out settles its interrupted turns once,
//! without a request.
//! Each frontend, and the subcommands that load plugins, log what the plugins
//! log while they load. The commands a print run starts do not inherit the
//! package env that `cargo run` gives makima.
//!
//! The TUI cannot join without a pty. Its in-process tests in makima-ui check
//! the same scenarios at the provider:
//! `event_loop::tests::live_session_requests_remain_independent_during_changes_and_restore`
//! (model switch between turns),
//! `event_loop::focus_tests::lua_mode_command_reaches_the_provider` (mode set
//! by a Lua command) and
//! `event_loop::focus_tests::blank_session_sends_always_thinking_to_the_provider`
//! (session defaults) and
//! `agent::runtime_tests::ordinary_submission_paths_have_runtime_parity`
//! (a message sent mid-turn joins it). The TUI handles the UI round-trip directly.
//!
//! Unix only: the isolated environment points `HOME` and the XDG dirs at a
//! temp dir, which is not how Windows finds its config.
#![cfg(unix)]

#[path = "support/programs.rs"]
mod programs;

use std::collections::BTreeSet;
use std::fs::OpenOptions;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::path::Path;
use std::process::{Child, ChildStdin, Command, ExitStatus, Stdio};
use std::sync::mpsc::{self, Receiver};
use std::time::Duration;

use makima_agent::mcp::unknown_tools_warning;
use makima_agent::permissions::PERMISSION_DENIED_PREFIX;
use makima_agent::session::options::MODEL_OPTION_ID;
use makima_agent::tools::{BASH_TOOL_NAME, BATCH_TOOL_NAME, EDIT_TOOL_NAME, TASK_SPAWN_TOOL_NAME};
use makima_agent::{AgentInput, AgentMode, ModeDef, ModeId, ToolOutput};
use makima_config::PROJECT_DIR;
use makima_config::project::GatedFile;
use makima_domain::id::{AgentId, MakimaId, TurnId};
use makima_domain::{Effort, StoredThinking};
use makima_lua::ui_sink::NO_UI_ERR;
use makima_providers::{ContentBlock, Message, ModelId, Role, TokenUsage};
use makima_storage::StateDir;
use makima_storage::model::read_model;
use makima_storage::plans::{
    ApprovedPlan, PLAN_STATE_KEY, PLAN_STATE_VERSION, PlanEntry, PlanSlot,
};
use makima_storage::session_state::{
    StateChange, StoredCancellationReason, StoredStateRecord, StoredTurnOrigin, StoredTurnStatus,
};
use makima_storage::sessions::{HistorySnapshot, Prefs, Session, read_prefs, write_prefs};
use makima_storage::store::StoredRecord;
use serde_json::{Value, json};
use tempfile::TempDir;
use test_case::test_case;

const PROVIDER: &str = "mock";
const API_KEY_ENV: &str = "MOCK_API_KEY";
const MODEL: &str = "thinker";
const OTHER_MODEL: &str = "other";
const FIRST: &str = "first turn";
const SECOND: &str = "second turn";
const SWITCH_COMMAND: &str = "/parity_switch";
const PLAN_COMMAND: &str = "/parity_plan";
const UI_COMMAND: &str = "/parity_ui";
const THINKING_COMMAND: &str = "/thinking high";
const BAD_THINKING_COMMAND: &str = "/thinking bogus";
const LIST_COMMAND: &str = "/parity_list";
/// Every other provider is logged out in the isolated home, so these are all
/// the models any frontend lists.
const LISTED: [&str; 2] = ["mock/thinker", "mock/other"];
const LOGGED_OUT_FRAGMENT_COMMAND: &str = "/model claude-opus";
const NO_MODEL_MATCHES: &str = "no model matches";
const NO_MODELS: &str = "no models to list: log in to a provider with `makima auth login`";
const CLAUDE_FAILURE: &str = "initialize: Claude Code exited with code 1";
const PARITY_THINKING_COMMAND: &str = "/parity_thinking";
const PLUGIN_THINKING_COMMAND: &str = "/parity_plugin_thinking";
const UI_ANSWER: &str = "ui answered: ";
const ASK_COMMAND: &str = "/parity_ask";
const ASK_POST: &str = "Permission flow completed.";
const ASK_TOOL_USE: &str = "call_1";
const ASK_PROMPT: &str = "run the asking tool";
const CHILD_ASK_COMMAND: &str = "/parity_child_ask";
const BACKGROUND_COMMAND: &str = "/parity_background";
const BACKGROUND_PROMPT: &str = "background job";
const FOLLOW_UP: &str = "and one more thing";
const FOLLOW_UP_ID: u64 = PROMPT_ID + 1;
const PLAN_TOOLS: [&str; 14] = [
    "bash",
    "batch",
    "code_execution",
    "edit",
    "glob",
    "grep",
    "plan_submit",
    "read",
    "task_despawn",
    "task_send",
    "task_spawn",
    "task_wait",
    "webfetch",
    "write",
];
const SWITCH_REQUEST: &str = "switch";
const PROMPT: &str = "say ok";
const HIGH: &str = "high";
const LOW: &str = "low";
const OFF_EFFORT: &str = "none";
const APP_DIR: &str = makima_storage::paths::APP_NAME;
const CATALOG_CACHE_FILE: &str = "models-dev-catalog.json";
const LOGS_DIR: &str = ".local/logs";
const LOG_FILE: &str = "makima.log";
const UNREGISTRABLE_PROVIDER: &str = "misspelled";
const LEFT_OUT: &str = "left out";
const MODELS_COMMAND: &str = "models";
const PROMPT_COMMAND: &str = "prompt";
/// Any request that leaves loopback dies here instead of reaching the network.
const DEAD_PROXY: &str = "http://127.0.0.1:1";
const LOOPBACK: &str = "127.0.0.1,localhost";
/// A failure bound only: every case answers as soon as the request lands.
const TIMEOUT: Duration = Duration::from_secs(60);
const NO_REQUEST: &str = "no chat request reached the mock server";
const NO_RESULT: &str = "the turn's result never arrived";
const NO_EXIT: &str = "makima did not exit after its input ended";
const NO_RESPONSE: &str = "makima never answered the request";
const REPLY: &str = "ok";
const TURN_END: &str = "TurnEnd";
const TURN_COMPLETED: &str = "completed";
const ACP_END_TURN: &str = "end_turn";
const NO_TURN_END: &str = "the root TurnEnd autocmd did not emit a notification";
const PROMPT_ID: u64 = 3;
const LIST_RETRY_MS: u64 = 20;
const NO_INIT: &str = "the SDK never emitted its init event";
const RESUME_TOOL: &str = "parity_resume_command";
const RESUME_COMMAND: &str = "/parity_resumed";
const DISALLOWED_TOOLS_FLAG: &str = "--disallowed-tools";
const UNKNOWN_TOOL: &str = "not_a_tool";
const MCP_FILE: &str = "mcp.toml";
const MCP_UNKNOWN_TOOL: &str = "srv.typo";
const MCP_TOOL: &str = "srv__get";
/// An MCP server `srv` that publishes `get`.
const MCP_CONFIG: &str = r#"
[mcp.srv]
command = ["sh", "-c", '''
while read -r line; do
  id=$(printf '%s' "$line" | sed -n 's/.*"id":\([0-9][0-9]*\).*/\1/p')
  [ -n "$id" ] || continue
  case $line in
    *'"initialize"'*) result='{"protocolVersion":"2025-03-26","capabilities":{"tools":{}},"serverInfo":{"name":"srv","version":"1"}}' ;;
    *'"tools/list"'*) result='{"tools":[{"name":"get","inputSchema":{"type":"object"}}]}' ;;
    *) result='{}' ;;
  esac
  printf '{"jsonrpc":"2.0","id":%s,"result":%s}\n' "$id" "$result"
done
''']
"#;
const RESUME_OUTPUT: &str = "resumed command ran";
const HELD_PROMPT: &str = "held prompt";
const PLAN_CONTENT: &str = "Implement the saved plan.";
const MODIFIED_PLAN_CONTENT: &str = "Unexpected external edit.";
const PLAN_FILE: &str = "saved-plan.md";
const CONTINUE_ALL_AGENTS_ENV: &str = "MAKIMA_CONTINUE_ALL_AGENTS";
const CONTINUATION_DISABLED: &str = "continuation_disabled: MAKIMA_CONTINUE_ALL_AGENTS=0";
const CHILD_PROMPT: &str = "child prompt";
const DRAFT: &str = "unsent draft";
const SSE_REPLY: &str = concat!(
    "data: {\"id\":\"c\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,",
    "\"delta\":{\"role\":\"assistant\",\"content\":\"ok\"},\"finish_reason\":null}]}\n\n",
    "data: {\"id\":\"c\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,",
    "\"delta\":{},\"finish_reason\":\"stop\"}],",
    "\"usage\":{\"prompt_tokens\":1,\"completion_tokens\":1,\"total_tokens\":2}}\n\n",
    "data: [DONE]\n\n",
);
const EDIT_PROMPT: &str = "edit the note in a batch";
const NESTED_ASK_PROMPT: &str = "run the asking tool in a batch";
const NOTE_FILE: &str = "note.txt";
const NOTE_BEFORE: &str = "before\n";
const NOTE_AFTER: &str = "after\n";
const ASKED_COMMAND: &str = "touch asked";
const ENV_PROMPT: &str = "print the cargo env";
const ENV_COMMAND: &str = "echo pkg=${CARGO_PKG_VERSION:-unset} cargo=$CARGO";
const CARGO_PKG_VERSION_ENV: &str = "CARGO_PKG_VERSION";
const CARGO_ENV: &str = "CARGO";
const CARGO_PATH: &str = "/usr/bin/cargo";
const ENV_OUTPUT: &str = "pkg=unset cargo=/usr/bin/cargo";

#[derive(Debug, Clone, Copy)]
enum Frontend {
    Print,
    Sdk,
    Acp,
}

#[derive(Debug, Clone, Copy, Default)]
struct Setup {
    always_thinking: Option<&'static str>,
    saved_thinking: Option<Effort>,
}

const ALWAYS_HIGH: Setup = Setup {
    always_thinking: Some(HIGH),
    saved_thinking: None,
};
const BLANK: Setup = Setup {
    always_thinking: None,
    saved_thinking: None,
};
const SAVED_LOW_OVER_ALWAYS_HIGH: Setup = Setup {
    always_thinking: Some(HIGH),
    saved_thinking: Some(Effort::Low),
};

#[test_case(Frontend::Print, ALWAYS_HIGH => HIGH ; "print_sends_always_thinking")]
#[test_case(Frontend::Print, BLANK => OFF_EFFORT ; "print_without_always_thinking_stays_off")]
#[test_case(Frontend::Print, SAVED_LOW_OVER_ALWAYS_HIGH => LOW ; "print_sends_saved_thinking")]
#[test_case(Frontend::Sdk, ALWAYS_HIGH => HIGH ; "sdk_sends_always_thinking")]
#[test_case(Frontend::Sdk, BLANK => OFF_EFFORT ; "sdk_without_always_thinking_stays_off")]
#[test_case(Frontend::Sdk, SAVED_LOW_OVER_ALWAYS_HIGH => LOW ; "sdk_sends_saved_thinking")]
#[test_case(Frontend::Acp, ALWAYS_HIGH => HIGH ; "acp_sends_always_thinking")]
#[test_case(Frontend::Acp, BLANK => OFF_EFFORT ; "acp_without_always_thinking_stays_off")]
#[test_case(Frontend::Acp, SAVED_LOW_OVER_ALWAYS_HIGH => LOW ; "acp_sends_saved_thinking")]
fn first_request_carries_session_thinking(frontend: Frontend, setup: Setup) -> String {
    let body = first_request(frontend, setup, &[]);
    let effort = body["reasoning_effort"]
        .as_str()
        .unwrap_or_default()
        .to_owned();
    if effort != OFF_EFFORT {
        assert_eq!(
            body["thinking"],
            Value::Null,
            "thinking must not be disabled"
        );
    }
    effort
}

#[test_case(Frontend::Print ; "print")]
#[test_case(Frontend::Sdk ; "sdk")]
#[test_case(Frontend::Acp ; "acp")]
fn disallowed_tools_are_not_offered(frontend: Frontend) {
    let blocked = format!("{TASK_SPAWN_TOOL_NAME},{RESUME_TOOL}");
    let body = first_request(frontend, BLANK, &[DISALLOWED_TOOLS_FLAG, &blocked]);
    let names = tool_names(&body);
    assert!(names.contains(&BASH_TOOL_NAME), "{names:?}");
    for tool in [TASK_SPAWN_TOOL_NAME, RESUME_TOOL] {
        assert!(!names.contains(&tool), "{tool} is offered: {names:?}");
    }
}

#[test_case(Frontend::Print ; "print")]
#[test_case(Frontend::Sdk ; "sdk")]
#[test_case(Frontend::Acp ; "acp")]
fn unknown_disallowed_tool_stops_startup(frontend: Frontend) {
    let home = TempDir::new().unwrap();
    write_config(home.path(), DEAD_PROXY, BLANK);
    let args = with_flags(&[DISALLOWED_TOOLS_FLAG, UNKNOWN_TOOL], frontend);
    let output = makima_command(home.path(), home.path(), args)
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "{stderr}");
    assert!(stderr.contains(UNKNOWN_TOOL), "{stderr}");
}

/// Only a connected server can tell that it lacks a blocked tool, so the run
/// goes on, but the user has to see the warning: on stderr, or in the session
/// of an ACP client.
#[test_case(Frontend::Print ; "print")]
#[test_case(Frontend::Sdk ; "sdk")]
#[test_case(Frontend::Acp ; "acp")]
fn unknown_tool_of_a_connected_server_is_reported(frontend: Frontend) {
    let (base_url, bodies) = mock_server();
    let home = TempDir::new().unwrap();
    write_config(home.path(), &base_url, BLANK);
    let config = home.path().join(".config").join(APP_DIR);
    std::fs::write(config.join(MCP_FILE), MCP_CONFIG).unwrap();
    let work = home.path().join("work");
    std::fs::create_dir_all(&work).unwrap();

    let args = with_flags(&[DISALLOWED_TOOLS_FLAG, MCP_UNKNOWN_TOOL], frontend);
    let mut child = spawn_makima(home.path(), &work, args);
    let stderr = drain(child.stderr.take().unwrap());
    let mut stdin = child.stdin.take().unwrap();
    let warning = unknown_tools_warning(&[MCP_UNKNOWN_TOOL]);
    // An ACP server does not finish its turn once nobody reads what it says.
    let _output = match frontend {
        Frontend::Print => None,
        Frontend::Sdk => {
            send(&mut stdin, sdk_user(PROMPT));
            None
        }
        Frontend::Acp => {
            let (responses, _) = acp_prompt(&mut child, &mut stdin, &work);
            expect(&responses, |message| {
                let update = &message["params"]["update"];
                update["sessionUpdate"] == "agent_message_chunk"
                    && update["content"]["text"]
                        .as_str()
                        .is_some_and(|text| text.contains(&warning))
            });
            Some(responses)
        }
    };
    drop(stdin);
    let body = bodies.recv_timeout(TIMEOUT);
    let _ = child.kill();
    let _ = child.wait();
    let stderr = stderr.join().unwrap();
    let body = body.unwrap_or_else(|_| panic!("{NO_REQUEST}; makima stderr:\n{stderr}"));
    // The first turn of an ACP session does not wait for the servers.
    if !matches!(frontend, Frontend::Acp) {
        assert!(tool_names(&body).contains(&MCP_TOOL), "{body}");
        assert_eq!(stderr.matches(&warning).count(), 1, "{stderr}");
    }
}

/// The providers plugin leaves out a `providers.toml` section it cannot
/// register and logs why while it loads, so the warning must reach the log
/// file once per load. A project the trust policy grants at startup loads the
/// plugins twice.
#[test_case(frontend_args(Frontend::Print), false, 1 ; "print")]
#[test_case(frontend_args(Frontend::Print), true, 2 ; "print_in_a_project_trusted_at_startup")]
#[test_case(frontend_args(Frontend::Sdk), false, 1 ; "sdk")]
#[test_case(frontend_args(Frontend::Acp), false, 1 ; "acp")]
#[test_case(vec![MODELS_COMMAND.to_owned()], false, 1 ; "models_subcommand")]
#[test_case(vec![PROMPT_COMMAND.to_owned()], false, 1 ; "prompt_subcommand")]
fn unregistrable_provider_reaches_the_log(
    args: Vec<String>,
    trusted_at_startup: bool,
    loads: usize,
) {
    let (base_url, _bodies) = mock_server();
    let home = TempDir::new().unwrap();
    write_config(home.path(), &base_url, BLANK);
    let config = home.path().join(".config").join(APP_DIR);
    let mut providers = OpenOptions::new()
        .append(true)
        .open(config.join("providers.toml"))
        .unwrap();
    write!(
        providers,
        "\n[{UNREGISTRABLE_PROVIDER}]\nprotocol = \"opnai\"\n"
    )
    .unwrap();
    let work = home.path().join("work");
    std::fs::create_dir_all(&work).unwrap();
    if trusted_at_startup {
        let project = work.join(PROJECT_DIR);
        std::fs::create_dir_all(&project).unwrap();
        std::fs::write(project.join(GatedFile::InitLua.file_name()), "").unwrap();
        let folder = std::fs::canonicalize(&work).unwrap();
        std::fs::write(
            config.join("init.lua"),
            format!(
                "makima.setup({{ trust = {{ paths = {{ \"{}\" }} }} }})",
                folder.display()
            ),
        )
        .unwrap();
    }

    let output = makima_command(home.path(), &work, args).output().unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stderr}");
    let log_path = home.path().join(LOGS_DIR).join(APP_DIR).join(LOG_FILE);
    let log = std::fs::read_to_string(log_path).unwrap_or_default();
    let warning = format!("provider {UNREGISTRABLE_PROVIDER} {LEFT_OUT}");
    assert_eq!(
        log.matches(&warning).count(),
        loads,
        "stderr:\n{stderr}\nlog:\n{log}"
    );
    programs::assert_no_provider_cli(home.path());
}

/// Runs one turn through {frontend} with an isolated home and {flags}, and
/// returns the first chat-completions body it sent.
fn first_request(frontend: Frontend, setup: Setup, flags: &[&str]) -> Value {
    let (base_url, bodies) = mock_server();
    let home = TempDir::new().unwrap();
    write_config(home.path(), &base_url, setup);
    let work = home.path().join("work");
    std::fs::create_dir_all(&work).unwrap();

    let mut child = spawn_makima(home.path(), &work, with_flags(flags, frontend));
    let mut stdin = child.stdin.take().unwrap();
    match frontend {
        Frontend::Print => drop(stdin),
        Frontend::Sdk => send(&mut stdin, sdk_user(PROMPT)),
        Frontend::Acp => drop(acp_prompt(&mut child, &mut stdin, &work)),
    }
    let body = bodies.recv_timeout(TIMEOUT);
    let _ = child.kill();
    let output = child.wait_with_output().unwrap();
    body.unwrap_or_else(|_| {
        panic!(
            "{NO_REQUEST}; makima stderr:\n{}",
            String::from_utf8_lossy(&output.stderr)
        )
    })
}

#[derive(Debug, Clone, Copy)]
enum Scenario {
    ModelSwitch,
    LuaMode,
    LuaUiRoundTrip,
    ThinkingCommand,
    PluginThinking,
}

enum Step {
    Prompt(String),
    SwitchModel,
}

impl Scenario {
    /// What the client does. Print takes a single prompt, so its scenarios
    /// run inside one Lua command.
    fn steps(self, frontend: Frontend) -> Vec<Step> {
        let prompt = |text: &str| Step::Prompt(text.to_owned());
        match (self, frontend) {
            (Self::ModelSwitch, Frontend::Print) => vec![prompt(SWITCH_COMMAND)],
            (Self::ModelSwitch, _) => vec![prompt(FIRST), Step::SwitchModel, prompt(SECOND)],
            (Self::LuaMode, Frontend::Print) => vec![prompt(&format!("{PLAN_COMMAND} {PROMPT}"))],
            (Self::LuaMode, _) => vec![prompt(PLAN_COMMAND), prompt(PROMPT)],
            (Self::LuaUiRoundTrip, _) => vec![prompt(UI_COMMAND)],
            (Self::ThinkingCommand, Frontend::Print) => vec![prompt(PARITY_THINKING_COMMAND)],
            (Self::ThinkingCommand, _) => vec![prompt(THINKING_COMMAND), prompt(PROMPT)],
            (Self::PluginThinking, _) => vec![prompt(PLUGIN_THINKING_COMMAND)],
        }
    }

    /// Every interface but print saves what the user chose for the root
    /// agent as the defaults for new sessions; while nothing is saved, a
    /// model switch also records the thinking it ran with, and `/thinking`
    /// the model. A mode change, or a plugin setting the model on its own,
    /// saves nothing.
    fn check_saved_defaults(self, state: &StateDir) {
        let (model, thinking) = match self {
            Self::ModelSwitch => (Some(OTHER_MODEL), Some(StoredThinking::Off)),
            Self::ThinkingCommand => (
                Some(MODEL),
                Some(StoredThinking::Effort {
                    level: Effort::High,
                }),
            ),
            Self::LuaMode | Self::LuaUiRoundTrip | Self::PluginThinking => (None, None),
        };
        assert_eq!(
            read_model(state),
            model.map(|model| ModelId::new(PROVIDER, model))
        );
        assert_eq!(read_prefs(state).default_thinking, thinking);
    }

    fn check(self, bodies: &[Value], home: &Path) {
        match self {
            Self::ModelSwitch => {
                let models: Vec<_> = bodies.iter().map(|body| &body["model"]).collect();
                assert_eq!(models, [MODEL, OTHER_MODEL], "{bodies:?}");
                assert_eq!(
                    bodies.iter().map(last_user_text).collect::<Vec<_>>(),
                    [FIRST, SECOND]
                );
            }
            Self::LuaMode => {
                let [body] = bodies else {
                    panic!("expected one request: {bodies:?}")
                };
                assert_eq!(last_user_text(body), PROMPT);
                let names = tool_names(body);
                for tool in PLAN_TOOLS {
                    assert!(
                        names.contains(&tool),
                        "plan mode is missing {tool}: {names:?}"
                    );
                }
                let prompt = system_text(body);
                assert!(prompt.contains("allowed for read-only investigation"));
                assert!(prompt.contains("normal permission flow"));
                let plans = home
                    .canonicalize()
                    .unwrap()
                    .join(".local/state")
                    .join(APP_DIR)
                    .join(makima_storage::plans::PLANS_DIR);
                assert!(
                    system_text(body).contains(plans.to_string_lossy().as_ref()),
                    "the plan file is not in {}",
                    plans.display()
                );
            }
            Self::LuaUiRoundTrip => {
                let [body] = bodies else {
                    panic!("expected one request: {bodies:?}")
                };
                assert_eq!(last_user_text(body), format!("{UI_ANSWER}{NO_UI_ERR}"));
            }
            Self::ThinkingCommand | Self::PluginThinking => {
                let [body] = bodies else {
                    panic!("expected one request: {bodies:?}")
                };
                assert_eq!(last_user_text(body), PROMPT);
                assert_eq!(body["reasoning_effort"], HIGH, "{body}");
            }
        }
    }
}

#[test_case(Frontend::Print, Scenario::ModelSwitch ; "print_switches_model_between_turns")]
#[test_case(Frontend::Sdk, Scenario::ModelSwitch ; "sdk_switches_model_between_turns")]
#[test_case(Frontend::Acp, Scenario::ModelSwitch ; "acp_switches_model_between_turns")]
#[test_case(Frontend::Print, Scenario::LuaMode ; "print_lua_command_sets_plan_mode")]
#[test_case(Frontend::Sdk, Scenario::LuaMode ; "sdk_lua_command_sets_plan_mode")]
#[test_case(Frontend::Acp, Scenario::LuaMode ; "acp_lua_command_sets_plan_mode")]
#[test_case(Frontend::Print, Scenario::LuaUiRoundTrip ; "print_lua_ui_round_trip_answers_no_ui")]
#[test_case(Frontend::Sdk, Scenario::LuaUiRoundTrip ; "sdk_lua_ui_round_trip_answers_no_ui")]
#[test_case(Frontend::Acp, Scenario::LuaUiRoundTrip ; "acp_lua_ui_round_trip_answers_no_ui")]
#[test_case(Frontend::Print, Scenario::ThinkingCommand ; "print_thinking_command_sets_the_level")]
#[test_case(Frontend::Sdk, Scenario::ThinkingCommand ; "sdk_thinking_command_sets_the_level")]
#[test_case(Frontend::Acp, Scenario::ThinkingCommand ; "acp_thinking_command_sets_the_level")]
#[test_case(Frontend::Print, Scenario::PluginThinking ; "print_plugin_sets_the_level")]
#[test_case(Frontend::Sdk, Scenario::PluginThinking ; "sdk_plugin_sets_the_level")]
#[test_case(Frontend::Acp, Scenario::PluginThinking ; "acp_plugin_sets_the_level")]
fn scenario_reaches_the_provider_alike(frontend: Frontend, scenario: Scenario) {
    let (base_url, bodies) = mock_server();
    let home = TempDir::new().unwrap();
    write_config(home.path(), &base_url, BLANK);
    let work = home.path().join("work");
    std::fs::create_dir_all(&work).unwrap();
    let steps = scenario.steps(frontend);

    let mut child = match (frontend, steps.as_slice()) {
        (Frontend::Print, [Step::Prompt(prompt)]) => {
            spawn_makima(home.path(), &work, print_args(prompt))
        }
        (Frontend::Print, _) => unreachable!("print runs one prompt"),
        _ => spawn_makima(home.path(), &work, frontend_args(frontend)),
    };
    let stderr = drain(child.stderr.take().unwrap());
    let mut stdin = child.stdin.take().unwrap();
    let mut sdk_output = None;
    let mut print_output = None;
    match frontend {
        Frontend::Print => {
            print_output = Some(drain(child.stdout.take().unwrap()));
            drop(stdin);
        }
        Frontend::Sdk => {
            let output = sdk_output.insert(json_lines(child.stdout.take().unwrap()));
            for step in &steps {
                match step {
                    Step::Prompt(text) => {
                        send(&mut stdin, sdk_user(text));
                        let result = expect(output, |message| message["type"] == "result");
                        assert_eq!(result["is_error"], false, "{result}");
                    }
                    Step::SwitchModel => {
                        send(
                            &mut stdin,
                            json!({"type": "control_request", "request_id": SWITCH_REQUEST,
                                   "request": {"subtype": "set_model",
                                               "model": format!("{PROVIDER}/{OTHER_MODEL}")}}),
                        );
                        let response = expect(output, |message| {
                            message["response"]["request_id"] == SWITCH_REQUEST
                        });
                        assert_eq!(response["response"]["subtype"], "success", "{response}");
                    }
                }
            }
            drop(stdin);
        }
        Frontend::Acp => {
            let (output, session) = acp_session(&mut child, &mut stdin, &work);
            for (id, step) in (PROMPT_ID..).zip(&steps) {
                match step {
                    Step::Prompt(text) => send(
                        &mut stdin,
                        json!({"jsonrpc": "2.0", "id": id, "method": "session/prompt",
                               "params": {"sessionId": session,
                                          "prompt": [{"type": "text", "text": text}]}}),
                    ),
                    Step::SwitchModel => send(
                        &mut stdin,
                        json!({"jsonrpc": "2.0", "id": id, "method": "session/set_config_option",
                               "params": {"sessionId": session, "configId": "model",
                                          "value": format!("{PROVIDER}/{OTHER_MODEL}")}}),
                    ),
                }
                let response = expect(&output, |message| message["id"] == id);
                assert!(response.get("error").is_none(), "{response}");
            }
            drop(stdin);
        }
    }
    let status = wait_exit(child);
    let log = stderr.join().unwrap();
    assert!(status.success(), "{log}");
    if let Some(output) = sdk_output {
        assert_one_result_per_message(&output);
    }
    let state = state_dir(home.path());
    if let Some(output) = print_output {
        assert_eq!(output.join().unwrap(), REPLY, "{log}");
        assert_eq!(
            read_prefs(&state).default_thinking,
            None,
            "print saves no preferences"
        );
        assert_eq!(read_model(&state), None, "print saves no preferences");
    } else {
        scenario.check_saved_defaults(&state);
    }
    scenario.check(&bodies.try_iter().collect::<Vec<_>>(), home.path());
}

/// `/thinking` with a level the model cannot take fails the command in every
/// frontend, rather than only flashing the reason.
#[test_case(Frontend::Print ; "print_fails_a_bad_thinking_level")]
#[test_case(Frontend::Sdk ; "sdk_fails_a_bad_thinking_level")]
#[test_case(Frontend::Acp ; "acp_fails_a_bad_thinking_level")]
fn bad_thinking_level_fails_the_command(frontend: Frontend) {
    let (base_url, _bodies) = mock_server();
    let home = TempDir::new().unwrap();
    write_config(home.path(), &base_url, BLANK);
    let work = home.path().join("work");
    std::fs::create_dir_all(&work).unwrap();
    let args = match frontend {
        Frontend::Print => print_args(BAD_THINKING_COMMAND),
        _ => frontend_args(frontend),
    };
    let mut child = spawn_makima(home.path(), &work, args);
    let stderr = drain(child.stderr.take().unwrap());
    let mut stdin = child.stdin.take().unwrap();
    match frontend {
        Frontend::Print => {
            drop(stdin);
            assert!(!wait_exit(child).success(), "{}", stderr.join().unwrap());
            return;
        }
        Frontend::Sdk => {
            let output = json_lines(child.stdout.take().unwrap());
            send(&mut stdin, sdk_user(BAD_THINKING_COMMAND));
            let result = expect(&output, |message| message["type"] == "result");
            assert_eq!(result["is_error"], true, "{result}");
        }
        Frontend::Acp => {
            let (output, session) = acp_session(&mut child, &mut stdin, &work);
            send(
                &mut stdin,
                json!({"jsonrpc": "2.0", "id": PROMPT_ID, "method": "session/prompt",
                       "params": {"sessionId": session,
                                  "prompt": [{"type": "text", "text": BAD_THINKING_COMMAND}]}}),
            );
            let response = expect(&output, |message| message["id"] == PROMPT_ID);
            assert!(response.get("error").is_some(), "{response}");
        }
    }
    drop(stdin);
    assert!(wait_exit(child).success(), "{}", stderr.join().unwrap());
    assert_eq!(read_prefs(&state_dir(home.path())).default_thinking, None);
}

/// Runs {command} as {frontend}'s only prompt. Returns the request bodies it
/// led to, or the failure the frontend reported.
fn run_command(frontend: Frontend, command: &str) -> Result<Vec<Value>, String> {
    let (base_url, bodies) = mock_server();
    let home = TempDir::new().unwrap();
    write_config(home.path(), &base_url, BLANK);
    let work = home.path().join("work");
    std::fs::create_dir_all(&work).unwrap();
    let args = match frontend {
        Frontend::Print => print_args(command),
        _ => frontend_args(frontend),
    };
    let mut child = spawn_makima(home.path(), &work, args);
    let stderr = drain(child.stderr.take().unwrap());
    let mut stdin = child.stdin.take().unwrap();
    let failure = match frontend {
        Frontend::Print => None,
        Frontend::Sdk => {
            let output = json_lines(child.stdout.take().unwrap());
            send(&mut stdin, sdk_user(command));
            let result = expect(&output, |message| message["type"] == "result");
            (result["is_error"] == true).then(|| result.to_string())
        }
        Frontend::Acp => {
            let (output, session) = acp_session(&mut child, &mut stdin, &work);
            send(
                &mut stdin,
                json!({"jsonrpc": "2.0", "id": PROMPT_ID, "method": "session/prompt",
                       "params": {"sessionId": session,
                                  "prompt": [{"type": "text", "text": command}]}}),
            );
            let response = expect(&output, |message| message["id"] == PROMPT_ID);
            response.get("error").map(Value::to_string)
        }
    };
    drop(stdin);
    let status = wait_exit(child);
    let log = stderr.join().unwrap();
    match failure {
        Some(failure) => Err(failure),
        None if !status.success() => Err(log),
        None => Ok(bodies.try_iter().collect()),
    }
}

#[test_case(Frontend::Print ; "print")]
#[test_case(Frontend::Sdk ; "sdk")]
#[test_case(Frontend::Acp ; "acp")]
fn logged_out_providers_are_listed_nowhere(frontend: Frontend) {
    let bodies = run_command(frontend, LIST_COMMAND).unwrap();
    let [body] = bodies.as_slice() else {
        panic!("expected one request: {bodies:?}")
    };
    assert_eq!(last_user_text(body).lines().collect::<Vec<_>>(), LISTED);
}

#[test]
fn models_subcommand_lists_what_the_frontends_list() {
    let home = TempDir::new().unwrap();
    write_config(home.path(), DEAD_PROXY, BLANK);
    let output = makima_command(home.path(), home.path(), vec![MODELS_COMMAND.to_owned()])
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stderr}");
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert_eq!(stdout.lines().collect::<Vec<_>>(), LISTED, "{stderr}");
}

#[test]
fn models_command_without_a_login_says_how_to_get_one() {
    let home = TempDir::new().unwrap();
    write_config(home.path(), DEAD_PROXY, BLANK);
    let config = home.path().join(".config").join(APP_DIR);
    std::fs::write(config.join("providers.toml"), "").unwrap();
    let args = vec![MODELS_COMMAND.to_owned()];
    let output = makima_command(home.path(), home.path(), args)
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.stdout.is_empty(), "{output:?}");
    assert!(stderr.contains(NO_MODELS), "{stderr}");
}

/// Claude Agent asks the configured executable whether it is logged in, and
/// `false` exits without an answer.
#[test]
fn models_command_and_log_say_why_a_check_failed() {
    let home = TempDir::new().unwrap();
    write_config(home.path(), DEAD_PROXY, BLANK);
    let providers = home.path().join(".config").join(APP_DIR);
    let mut providers = OpenOptions::new()
        .append(true)
        .open(providers.join("providers.toml"))
        .unwrap();
    write!(providers, "\n[claude-agent]\ncommand = \"false\"\n").unwrap();

    let args = vec![MODELS_COMMAND.to_owned()];
    let output = makima_command(home.path(), home.path(), args)
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stderr}");
    let warning = format!("warning: Claude Agent: {CLAUDE_FAILURE}");
    assert!(stderr.contains(&warning), "{stderr}");
    let log = home.path().join(LOGS_DIR).join(APP_DIR).join(LOG_FILE);
    let log = std::fs::read_to_string(log).unwrap_or_default();
    assert!(log.contains(CLAUDE_FAILURE), "{log}");
}

/// The bundled providers describe many models matching the fragment, all
/// logged out. An ambiguous match would fail too, so the text matters.
#[test_case(Frontend::Print ; "print")]
#[test_case(Frontend::Sdk ; "sdk")]
#[test_case(Frontend::Acp ; "acp")]
fn model_fragment_ignores_logged_out_providers(frontend: Frontend) {
    let failure = run_command(frontend, LOGGED_OUT_FRAGMENT_COMMAND).unwrap_err();
    assert!(failure.contains(NO_MODEL_MATCHES), "{failure}");
}

/// The mock provider's own check may land after the answer on a loaded
/// machine, but no other provider's models may ever be in it.
#[test]
fn first_session_answer_omits_logged_out_providers() {
    let home = TempDir::new().unwrap();
    write_config(home.path(), DEAD_PROXY, BLANK);
    let work = home.path().join("work");
    std::fs::create_dir_all(&work).unwrap();
    let mut child = spawn_makima(home.path(), &work, frontend_args(Frontend::Acp));
    let _stderr = drain(child.stderr.take().unwrap());
    let mut stdin = child.stdin.take().unwrap();
    let (_output, opened) = acp_open(&mut child, &mut stdin, &work);
    drop(stdin);
    wait_exit(child);
    let options = opened["configOptions"].as_array().unwrap();
    let model = options
        .iter()
        .find(|option| option["id"] == MODEL_OPTION_ID)
        .unwrap();
    assert_eq!(model["currentValue"], LISTED[0]);
    let offered: Vec<_> = model["options"]
        .as_array()
        .unwrap()
        .iter()
        .map(|option| option["value"].as_str().unwrap())
        .collect();
    assert!(offered.contains(&LISTED[0]), "{offered:?}");
    assert!(
        offered.iter().all(|value| LISTED.contains(value)),
        "{offered:?}"
    );
}

fn state_dir(home: &Path) -> StateDir {
    StateDir::from_path(home.join(".local/state").join(APP_DIR))
}

/// `echo prompt | makima`: input ends right after the prompt, yet the turn
/// runs to its end, its result arrives, and only then does the process exit.
#[test_case(Frontend::Sdk ; "sdk_finishes_a_piped_turn")]
#[test_case(Frontend::Acp ; "acp_finishes_a_piped_turn")]
fn closed_input_still_delivers_the_turn(frontend: Frontend) {
    let (base_url, _bodies) = mock_server();
    let home = TempDir::new().unwrap();
    write_config(home.path(), &base_url, BLANK);
    let work = home.path().join("work");
    std::fs::create_dir_all(&work).unwrap();

    let mut child = spawn_makima(home.path(), &work, frontend_args(frontend));
    let mut stdin = child.stdin.take().unwrap();
    let output = match frontend {
        Frontend::Sdk => {
            let output = json_lines(child.stdout.take().unwrap());
            send(&mut stdin, sdk_user(PROMPT));
            output
        }
        Frontend::Acp => acp_prompt(&mut child, &mut stdin, &work).0,
        Frontend::Print => unreachable!("print reads its whole input before it starts"),
    };
    drop(stdin);
    let result = loop {
        let message = output.recv_timeout(TIMEOUT).expect(NO_RESULT);
        match frontend {
            Frontend::Sdk if message["type"] == "result" => break message,
            Frontend::Acp if message["id"] == PROMPT_ID => break message,
            _ => {}
        }
    };
    match frontend {
        Frontend::Sdk => {
            assert_eq!(result["subtype"], "success", "{result}");
            assert_eq!(result["result"], REPLY);
        }
        _ => assert_eq!(result["result"]["stopReason"], ACP_END_TURN, "{result}"),
    }
    assert!(wait_exit(child).success());
}

#[test_case(Frontend::Sdk ; "sdk_delivers_turn_end_to_lua")]
#[test_case(Frontend::Acp ; "acp_delivers_turn_end_to_lua")]
fn root_turn_fires_autocmd(frontend: Frontend) {
    let (base_url, _bodies) = mock_server();
    let home = TempDir::new().unwrap();
    write_config(home.path(), &base_url, BLANK);
    let mut init = OpenOptions::new()
        .append(true)
        .open(home.path().join(".config").join(APP_DIR).join("init.lua"))
        .unwrap();
    writeln!(
        init,
        r#"
assert(makima.api.create_autocmd("{TURN_END}", {{
  callback = function(ev)
    if ev.data.parent_id then return end
    makima.notify(assert(makima.json.encode({{
      event = ev.event,
      session_id = ev.data.session_id,
      status = ev.data.status,
      text = ev.data.text,
    }})))
  end,
}}))
"#
    )
    .unwrap();
    let work = home.path().join("work");
    std::fs::create_dir_all(&work).unwrap();

    let mut child = spawn_makima(home.path(), &work, frontend_args(frontend));
    let notifications = json_lines(child.stderr.take().unwrap());
    let mut stdin = child.stdin.take().unwrap();
    let (_output, session_id) = match frontend {
        Frontend::Sdk => {
            let output = json_lines(child.stdout.take().unwrap());
            send(&mut stdin, sdk_user(PROMPT));
            let result = expect(&output, |message| message["type"] == "result");
            assert_eq!(result["is_error"], false, "{result}");
            assert_eq!(result["result"], REPLY);
            (output, result["session_id"].clone())
        }
        Frontend::Acp => {
            let (output, session_id) = acp_prompt(&mut child, &mut stdin, &work);
            let response = expect(&output, |message| message["id"] == PROMPT_ID);
            assert_eq!(response["result"]["stopReason"], ACP_END_TURN, "{response}");
            (output, session_id)
        }
        Frontend::Print => unreachable!("print does not have an interactive session"),
    };

    // TurnEnd delivery is asynchronous with respect to the protocol result.
    let notification = notifications.recv_timeout(TIMEOUT);
    drop(stdin);
    assert!(wait_exit(child).success());
    assert_eq!(
        notification.expect(NO_TURN_END),
        json!({"event": TURN_END, "session_id": session_id, "status": TURN_COMPLETED, "text": REPLY}),
    );
}

/// A command whose handler runs two turns gets one result, the last turn's
/// reply, as print prints it.
#[test]
fn sdk_command_running_turns_reports_once() {
    let (base_url, bodies) = mock_server();
    let home = TempDir::new().unwrap();
    write_config(home.path(), &base_url, BLANK);
    let work = home.path().join("work");
    std::fs::create_dir_all(&work).unwrap();
    let mut child = spawn_makima(home.path(), &work, frontend_args(Frontend::Sdk));
    let stderr = drain(child.stderr.take().unwrap());
    let mut stdin = child.stdin.take().unwrap();
    let output = json_lines(child.stdout.take().unwrap());
    send(&mut stdin, sdk_user(SWITCH_COMMAND));
    let result = expect(&output, |message| message["type"] == "result");
    assert_eq!(result["is_error"], false, "{result}");
    assert_eq!(result["result"], REPLY, "{result}");
    drop(stdin);
    let status = wait_exit(child);
    assert!(status.success(), "{}", stderr.join().unwrap());
    assert_one_result_per_message(&output);
    assert_eq!(bodies.try_iter().count(), 2);
}

/// A Lua command whose turn asks the client for permission: the input loop
/// keeps reading while the handler waits, so the answer gets through, the
/// turn ends and the command reports.
#[test_case(Frontend::Sdk ; "sdk_reads_the_answer_a_command_waits_on")]
#[test_case(Frontend::Acp ; "acp_reads_the_answer_a_command_waits_on")]
fn command_waiting_on_an_answer_still_gets_it(frontend: Frontend) {
    let (base_url, bodies) = mock_server();
    let home = TempDir::new().unwrap();
    write_config(home.path(), &base_url, BLANK);
    let work = home.path().join("work");
    std::fs::create_dir_all(&work).unwrap();
    let mut child = spawn_makima(home.path(), &work, asking_args(frontend, PROMPT));
    let stderr = drain(child.stderr.take().unwrap());
    let mut stdin = child.stdin.take().unwrap();
    let mut sdk_output = None;
    match frontend {
        Frontend::Sdk => {
            let output = json_lines(child.stdout.take().unwrap());
            send(&mut stdin, sdk_user(ASK_COMMAND));
            let ask = expect(&output, |message| {
                message["request"]["subtype"] == "can_use_tool"
            });
            send(
                &mut stdin,
                json!({"type": "control_response",
                       "response": {"request_id": ask["request_id"], "behavior": "deny"}}),
            );
            let result = expect(&output, |message| message["type"] == "result");
            assert_eq!(result["is_error"], false, "{result}");
            sdk_output = Some((
                output,
                result["session_id"]
                    .as_str()
                    .unwrap()
                    .parse::<MakimaId>()
                    .unwrap(),
            ));
        }
        Frontend::Acp => {
            let (output, session) = acp_session(&mut child, &mut stdin, &work);
            send(
                &mut stdin,
                json!({"jsonrpc": "2.0", "id": PROMPT_ID, "method": "session/prompt",
                       "params": {"sessionId": session,
                                  "prompt": [{"type": "text", "text": ASK_COMMAND}]}}),
            );
            let ask = expect(&output, |message| {
                message["method"] == "session/request_permission"
            });
            send(
                &mut stdin,
                json!({"jsonrpc": "2.0", "id": ask["id"],
                       "result": {"outcome": {"outcome": "cancelled"}}}),
            );
            let response = expect(&output, |message| message["id"] == PROMPT_ID);
            assert!(response.get("error").is_none(), "{response}");
        }
        Frontend::Print => unreachable!("print answers no questions"),
    }
    drop(stdin);
    let status = wait_exit(child);
    let log = stderr.join().unwrap();
    assert!(status.success(), "{log}");
    if let Some((output, id)) = sdk_output {
        assert_one_result_per_message(&output);
        let storage = StateDir::from_path(home.path().join(".local/state").join(APP_DIR));
        let session = Session::<Message, TokenUsage, ToolOutput>::load(id, &storage).unwrap();
        let post = &session.posts()[0];
        assert_eq!(post.post.text, ASK_POST);
        assert_eq!(post.agent, None);
        assert_eq!(
            post.after_message,
            session.chat_message_ids(None).last().copied()
        );
        assert!(
            session
                .calls()
                .output(ASK_TOOL_USE)
                .unwrap()
                .as_text()
                .starts_with(PERMISSION_DENIED_PREFIX)
        );
    }
    let bodies: Vec<_> = bodies.try_iter().collect();
    assert_eq!(bodies.len(), 2, "{bodies:?}");
    assert_eq!(
        bodies[1]["messages"].as_array().unwrap().last().unwrap()["role"],
        "tool"
    );
}

/// Input ends right after a command left a subagent working in the
/// background: the subagent's turn and the root turn its result starts both
/// run before the process exits.
#[test_case(Frontend::Sdk ; "sdk_finishes_background_work")]
#[test_case(Frontend::Acp ; "acp_finishes_background_work")]
fn closed_input_waits_for_background_subagents(frontend: Frontend) {
    let (base_url, bodies) = mock_server();
    let home = TempDir::new().unwrap();
    write_config(home.path(), &base_url, BLANK);
    let work = home.path().join("work");
    std::fs::create_dir_all(&work).unwrap();
    let mut child = spawn_makima(home.path(), &work, frontend_args(frontend));
    let stderr = drain(child.stderr.take().unwrap());
    let mut stdin = child.stdin.take().unwrap();
    match frontend {
        Frontend::Sdk => {
            let output = json_lines(child.stdout.take().unwrap());
            send(&mut stdin, sdk_user(BACKGROUND_COMMAND));
            expect(&output, |message| message["type"] == "result");
        }
        Frontend::Acp => {
            let (output, session) = acp_session(&mut child, &mut stdin, &work);
            send(
                &mut stdin,
                json!({"jsonrpc": "2.0", "id": PROMPT_ID, "method": "session/prompt",
                       "params": {"sessionId": session,
                                  "prompt": [{"type": "text", "text": BACKGROUND_COMMAND}]}}),
            );
            expect(&output, |message| message["id"] == PROMPT_ID);
        }
        Frontend::Print => unreachable!("print reads its whole input before it starts"),
    }
    drop(stdin);
    let status = wait_exit(child);
    let log = stderr.join().unwrap();
    assert!(status.success(), "{log}");
    let bodies: Vec<_> = bodies.try_iter().collect();
    assert_eq!(bodies.len(), 2, "{bodies:?}");
    assert_eq!(last_user_text(&bodies[0]), BACKGROUND_PROMPT);
}

/// `cargo run` hands makima its package env; the commands makima runs must
/// not inherit it, or a `cargo` among them rebuilds what watches it. `CARGO`
/// itself stays.
#[test]
fn commands_do_not_inherit_cargo_package_env() {
    let (base_url, bodies) = mock_server();
    let home = TempDir::new().unwrap();
    write_config(home.path(), &base_url, BLANK);
    let work = home.path().join("work");
    std::fs::create_dir_all(&work).unwrap();
    let spec = format!("{PROVIDER}/{MODEL}");
    let args = ["--print", "--yolo", "-m", &spec, "-p", ENV_PROMPT]
        .map(str::to_owned)
        .to_vec();

    let output = makima_command(home.path(), &work, args)
        .env(CARGO_PKG_VERSION_ENV, env!("CARGO_PKG_VERSION"))
        .env(CARGO_ENV, CARGO_PATH)
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stderr}");
    let bodies: Vec<_> = bodies.try_iter().collect();
    let tool_result = bodies
        .iter()
        .flat_map(|body| body["messages"].as_array().into_iter().flatten())
        .find(|message| message["role"] == "tool")
        .map(|message| content_text(&message["content"]))
        .unwrap_or_default();
    assert!(tool_result.contains(ENV_OUTPUT), "{bodies:?}");
}

/// A message sent while a turn waits on a permission answer joins that turn,
/// as typing does in the TUI, and the one turn answers both messages.
#[test_case(Frontend::Sdk ; "sdk_message_joins_the_running_turn")]
#[test_case(Frontend::Acp ; "acp_prompt_joins_the_running_turn")]
fn message_sent_mid_turn_joins_it(frontend: Frontend) {
    let (base_url, bodies) = mock_server();
    let home = TempDir::new().unwrap();
    write_config(home.path(), &base_url, BLANK);
    let work = home.path().join("work");
    std::fs::create_dir_all(&work).unwrap();
    let mut child = spawn_makima(home.path(), &work, asking_args(frontend, ASK_PROMPT));
    let stderr = drain(child.stderr.take().unwrap());
    let mut stdin = child.stdin.take().unwrap();
    match frontend {
        Frontend::Sdk => {
            let output = json_lines(child.stdout.take().unwrap());
            send(&mut stdin, sdk_user(ASK_PROMPT));
            let ask = expect(&output, |message| {
                message["request"]["subtype"] == "can_use_tool"
            });
            send(&mut stdin, sdk_user(FOLLOW_UP));
            send(
                &mut stdin,
                json!({"type": "control_response",
                       "response": {"request_id": ask["request_id"], "behavior": "deny"}}),
            );
            let result = expect(&output, |message| message["type"] == "result");
            assert_eq!(result["result"], REPLY, "{result}");
            drop(stdin);
            let results: Vec<_> = output
                .iter()
                .filter(|message| message["type"] == "result")
                .collect();
            assert!(results.is_empty(), "{results:?}");
        }
        Frontend::Acp => {
            let (output, session) = acp_session(&mut child, &mut stdin, &work);
            let prompt = |id, text| {
                json!({"jsonrpc": "2.0", "id": id, "method": "session/prompt",
                       "params": {"sessionId": session,
                                  "prompt": [{"type": "text", "text": text}]}})
            };
            send(&mut stdin, prompt(PROMPT_ID, ASK_PROMPT));
            let ask = expect(&output, |message| {
                message["method"] == "session/request_permission"
            });
            send(&mut stdin, prompt(FOLLOW_UP_ID, FOLLOW_UP));
            send(
                &mut stdin,
                json!({"jsonrpc": "2.0", "id": ask["id"],
                       "result": {"outcome": {"outcome": "cancelled"}}}),
            );
            for id in [PROMPT_ID, FOLLOW_UP_ID] {
                let response = expect(&output, |message| message["id"] == id);
                assert_eq!(response["result"]["stopReason"], ACP_END_TURN, "{response}");
            }
            drop(stdin);
        }
        Frontend::Print => unreachable!("print reads its whole input before it starts"),
    }
    let status = wait_exit(child);
    let log = stderr.join().unwrap();
    assert!(status.success(), "{log}");
    // The follow-up reaches the turn's next request, or the one after when
    // the answer got there first; either way inside the turn, not as a turn
    // of its own.
    let bodies: Vec<_> = bodies.try_iter().collect();
    let follow_up = last_user_text(bodies.last().unwrap());
    assert!(
        follow_up.contains(FOLLOW_UP) && follow_up != FOLLOW_UP,
        "{bodies:?}"
    );
}

/// Print answers no questions, for children too: a child's permission ask
/// is refused at once, so the run ends instead of waiting on an answer.
#[test]
fn print_refuses_a_child_ask_at_once() {
    let (base_url, bodies) = mock_server();
    let home = TempDir::new().unwrap();
    write_config(home.path(), &base_url, BLANK);
    let work = home.path().join("work");
    std::fs::create_dir_all(&work).unwrap();
    let mut child = spawn_makima(
        home.path(),
        &work,
        asking_args(Frontend::Print, CHILD_ASK_COMMAND),
    );
    let stderr = drain(child.stderr.take().unwrap());
    drop(child.stdin.take());
    let status = wait_exit(child);
    let log = stderr.join().unwrap();
    assert!(status.success(), "{log}");
    let bodies: Vec<_> = bodies.try_iter().collect();
    assert_eq!(bodies.len(), 2, "{bodies:?}");
    assert_eq!(
        bodies[1]["messages"].as_array().unwrap().last().unwrap()["role"],
        "tool"
    );
}

/// Starts {frontend} on a prompt and hands over its input and output. Its tools
/// ask for permission unless {yolo} is set.
fn start_turn(
    frontend: Frontend,
    home: &Path,
    prompt: &str,
    yolo: bool,
) -> (Child, ChildStdin, Receiver<Value>) {
    let work = home.join("work");
    std::fs::create_dir_all(&work).unwrap();
    std::fs::write(work.join(NOTE_FILE), NOTE_BEFORE).unwrap();
    let mut args = asking_args(frontend, prompt);
    if yolo {
        args.insert(0, "--yolo".into());
    }
    let mut child = spawn_makima(home, &work, args);
    drain(child.stderr.take().unwrap());
    let mut stdin = child.stdin.take().unwrap();
    let output = match frontend {
        Frontend::Acp => {
            let (output, session) = acp_session(&mut child, &mut stdin, &work);
            send(
                &mut stdin,
                json!({"jsonrpc": "2.0", "id": PROMPT_ID, "method": "session/prompt",
                       "params": {"sessionId": session, "prompt": [{"type": "text", "text": prompt}]}}),
            );
            output
        }
        _ => {
            send(&mut stdin, sdk_user(prompt));
            json_lines(child.stdout.take().unwrap())
        }
    };
    (child, stdin, output)
}

/// The messages on {output} up to the first one that {ends} it.
fn until(output: &Receiver<Value>, ends: impl Fn(&Value) -> bool) -> Vec<Value> {
    let mut messages = Vec::new();
    loop {
        let message = output.recv_timeout(TIMEOUT).expect(NO_RESPONSE);
        let last = ends(&message);
        messages.push(message);
        if last {
            return messages;
        }
    }
}

/// The updates about calls among ACP {messages}, each with a name for the call,
/// so that the id of a nested one can be anything.
fn acp_calls(messages: &[Value]) -> Vec<(String, Value)> {
    let updates = messages.iter().map(|message| &message["params"]["update"]);
    updates
        .filter(|update| !update["toolCallId"].is_null())
        .map(|update| {
            let nested = update["_meta"]["makima"]["parentToolCallId"] == ASK_TOOL_USE;
            let outer = update["toolCallId"] == ASK_TOOL_USE;
            assert_ne!(nested, outer, "{update}");
            let name = if nested { "nested" } else { "outer" };
            (name.to_owned(), update.clone())
        })
        .collect()
}

/// Each nested call is announced before any update to it, and names the call
/// that made it. A client that loads the session later sees the same calls, with
/// the diff of the edit.
#[test]
fn acp_shows_the_calls_of_a_batch_live_and_on_load() {
    let (base_url, _bodies) = mock_server();
    let home = TempDir::new().unwrap();
    write_config(home.path(), &base_url, BLANK);
    let (child, stdin, output) = start_turn(Frontend::Acp, home.path(), EDIT_PROMPT, true);
    let messages = until(&output, |message| message["id"] == PROMPT_ID);
    drop(stdin);
    assert!(wait_exit(child).success());

    let shape = |calls: &[(String, Value)]| {
        let shape = calls.iter().map(|(name, update)| {
            let what = update["sessionUpdate"].as_str().unwrap();
            format!("{name} {what} {}", update["status"].as_str().unwrap())
        });
        shape.collect::<Vec<_>>()
    };
    let live = acp_calls(&messages);
    assert_eq!(
        shape(&live),
        [
            "outer tool_call pending",
            "outer tool_call_update pending",
            "outer tool_call_update in_progress",
            "nested tool_call pending",
            "nested tool_call_update pending",
            "nested tool_call_update in_progress",
            "nested tool_call_update completed",
            "outer tool_call_update completed",
        ]
    );

    let work = home.path().join("work");
    let session = messages
        .iter()
        .find_map(|message| message["params"]["sessionId"].as_str())
        .unwrap();
    let mut child = spawn_makima(home.path(), &work, frontend_args(Frontend::Acp));
    drain(child.stderr.take().unwrap());
    let mut stdin = child.stdin.take().unwrap();
    let output = json_lines(child.stdout.take().unwrap());
    acp_send_load(&mut stdin, &work, session.parse().unwrap());
    let loaded = acp_calls(&until(&output, |message| message["id"] == 2));
    drop(stdin);
    assert!(wait_exit(child).success());
    assert_eq!(
        shape(&loaded),
        [
            "outer tool_call pending",
            "nested tool_call pending",
            "nested tool_call_update completed",
            "outer tool_call_update completed",
        ]
    );

    let started = |calls: &[(String, Value)], index: usize| {
        let update = &calls[index].1;
        ["toolCallId", "title", "rawInput", "locations"].map(|field| update[field].clone())
    };
    assert_eq!(started(&live, 4), started(&loaded, 1));
    assert_eq!(live[4].1["rawInput"], note_edit());
    for (_, done) in [&live[6], &loaded[2]] {
        let diff = &done["content"][0];
        assert_eq!(diff["type"], "diff", "{done}");
        assert_eq!(diff["oldText"], NOTE_BEFORE);
        assert_eq!(diff["newText"], NOTE_AFTER);
    }
    assert_eq!(live[7].1["content"], loaded[3].1["content"]);
}

/// The messages that Claude Code knows stay as they were, and hold nothing of
/// the nested call.
#[test]
fn sdk_reports_each_call_of_a_batch_next_to_the_other_messages() {
    let (base_url, _bodies) = mock_server();
    let home = TempDir::new().unwrap();
    write_config(home.path(), &base_url, BLANK);
    let (child, stdin, output) = start_turn(Frontend::Sdk, home.path(), EDIT_PROMPT, true);
    let messages = until(&output, |message| message["type"] == "result");
    drop(stdin);
    assert!(wait_exit(child).success());

    let (mut calls, others): (Vec<_>, Vec<_>) = messages
        .into_iter()
        .partition(|message| message["type"] == "tool_call");
    let types: Vec<_> = others.iter().map(|message| &message["type"]).collect();
    assert_eq!(
        types,
        ["system", "assistant", "user", "assistant", "result"]
    );
    let nested = calls[2]["id"].as_str().unwrap().to_owned();
    assert!(
        others
            .iter()
            .all(|message| !message.to_string().contains(&nested))
    );

    for call in &mut calls {
        let call = call.as_object_mut().unwrap();
        for unstable in ["uuid", "session_id", "type"] {
            assert!(call.remove(unstable).is_some());
        }
        if call["status"] == "completed" {
            assert!(call.remove("duration_ms").unwrap().is_u64());
            assert!(!call.remove("output").unwrap().as_str().unwrap().is_empty());
        }
    }
    let outer = |status: &str| json!({ "id": ASK_TOOL_USE, "tool": BATCH_TOOL_NAME, "kind": "execute", "status": status });
    let edit = |status: &str| {
        json!({
            "id": nested, "parent_id": ASK_TOOL_USE, "tool": EDIT_TOOL_NAME, "kind": "edit",
            "status": status,
        })
    };
    let with_input = |mut call: Value, input: Value| {
        call["input"] = input;
        call
    };
    let batch_input =
        json!({ "tool_calls": [{ "tool": EDIT_TOOL_NAME, "parameters": note_edit() }] });
    assert_eq!(
        calls,
        [
            outer("pending"),
            with_input(outer("started"), batch_input),
            edit("pending"),
            with_input(edit("started"), note_edit()),
            edit("completed"),
            outer("completed"),
        ]
    );
}

/// A client can tell which call asks and with what input, whichever agent made
/// it.
#[test_case(Frontend::Acp, false ; "acp_root")]
#[test_case(Frontend::Acp, true ; "acp_subagent")]
#[test_case(Frontend::Sdk, false ; "sdk_root")]
#[test_case(Frontend::Sdk, true ; "sdk_subagent")]
fn a_nested_ask_names_its_call_and_input(frontend: Frontend, from_subagent: bool) {
    let (base_url, _bodies) = mock_server();
    let home = TempDir::new().unwrap();
    write_config(home.path(), &base_url, BLANK);
    let prompt = if from_subagent {
        format!("{CHILD_ASK_COMMAND} {NESTED_ASK_PROMPT}")
    } else {
        NESTED_ASK_PROMPT.to_owned()
    };
    let (child, mut stdin, output) = start_turn(frontend, home.path(), &prompt, false);
    let input = json!({ "command": ASKED_COMMAND });
    match frontend {
        Frontend::Acp => {
            let before = until(&output, |message| {
                message["method"] == "session/request_permission"
            });
            let ask = before.last().unwrap();
            let call = &ask["params"]["toolCall"];
            assert_eq!(call["_meta"]["makima"]["parentToolCallId"], ASK_TOOL_USE);
            assert_eq!(call["rawInput"], input);
            let known = acp_calls(&before)
                .iter()
                .any(|(_, update)| update["toolCallId"] == call["toolCallId"]);
            assert_eq!(
                known, !from_subagent,
                "ACP shows the calls of the root agent"
            );
            send(
                &mut stdin,
                json!({"jsonrpc": "2.0", "id": ask["id"],
                       "result": {"outcome": {"outcome": "cancelled"}}}),
            );
            expect(&output, |message| message["id"] == PROMPT_ID);
        }
        _ => {
            let before = until(&output, |message| {
                message["request"]["subtype"] == "can_use_tool"
            });
            let ask = before.last().unwrap();
            assert_eq!(ask["request"]["input"], input);
            let id = &ask["request"]["tool_use_id"];
            let asking = before
                .iter()
                .find(|message| message["type"] == "tool_call" && message["id"] == *id)
                .expect("the call was announced");
            assert_eq!(asking["parent_id"], ASK_TOOL_USE);
            assert_eq!(asking.get("parent_tool_use_id").is_some(), from_subagent);
            send(
                &mut stdin,
                json!({"type": "control_response",
                       "response": {"request_id": ask["request_id"], "behavior": "deny"}}),
            );
            expect(&output, |message| message["type"] == "result");
        }
    }
    drop(stdin);
    assert!(wait_exit(child).success());
}

/// Like the TUI and ACP, an SDK resume puts the session back in the mode it
/// was saved in, here plan mode with its plan file.
#[test_case(None, "plan", "plan", None; "invocation_yolo_preserves_saved_plan")]
#[test_case(Some("default"), "default", "build", Some(false); "explicit_default_exits_saved_plan")]
#[test_case(Some("bypassPermissions"), "bypassPermissions", "build", Some(true); "explicit_bypass_exits_saved_plan")]
#[test_case(Some("plan"), "plan", "plan", Some(false); "explicit_plan_disables_invocation_yolo")]
fn sdk_resume_restores_the_saved_mode(
    permission_mode: Option<&str>,
    expected_permission_mode: &str,
    expected_mode: &str,
    expected_yolo: Option<bool>,
) {
    let home = TempDir::new().unwrap();
    write_config(home.path(), DEAD_PROXY, BLANK);
    let root = home.path().canonicalize().unwrap();
    let work = root.join("work");
    std::fs::create_dir_all(&work).unwrap();
    let state = root.join(".local/state").join(APP_DIR);
    let plan = state.join(PLAN_FILE);
    std::fs::write(&plan, "").unwrap();
    let mut session: Session<Message, TokenUsage, ToolOutput> =
        Session::new(ModelId::new(PROVIDER, MODEL), &work.to_string_lossy());
    session.replace_messages(vec![Message::user(PROMPT.into())]);
    let mode = AgentMode::Plan(plan.clone());
    let definition = ModeDef::default_for(ModeId::Plan);
    session
        .resolve_legacy_mode(definition.stored_snapshot(&mode))
        .unwrap();
    let plans: PlanSlot = [(
        session.root_agent_id().unwrap(),
        PlanEntry {
            path: plan.clone(),
            written: true,
            approved: Some(ApprovedPlan {
                content: PLAN_CONTENT.into(),
                sha256: makima_agent::plan_state::content_sha256(PLAN_CONTENT),
            }),
            staged_model: None,
            model_picked: false,
        },
    )]
    .into();
    let next_sequence = session
        .state()
        .iter()
        .map(|record| record.seq)
        .chain(session.agent_revisions().iter().map(|(seq, _)| *seq))
        .max()
        .unwrap_or_default()
        + 1;
    session.push_state(StoredStateRecord {
        seq: next_sequence,
        agent: None,
        generation: 0,
        change: StateChange::Plugin {
            key: PLAN_STATE_KEY.into(),
            version: PLAN_STATE_VERSION,
            value: Some(serde_json::to_value(plans).unwrap()),
        },
    });
    let storage = StateDir::from_path(state);
    session.save(&storage).unwrap();
    std::fs::write(&plan, MODIFIED_PLAN_CONTENT).unwrap();

    let mut args = frontend_args(Frontend::Sdk);
    args.extend(["-c".to_owned(), session.id.to_string()]);
    if let Some(permission_mode) = permission_mode {
        args.extend(["--permission-mode".to_owned(), permission_mode.to_owned()]);
    }
    let mut child = spawn_makima(home.path(), &work, args);
    let output = json_lines(child.stdout.take().unwrap());
    let init = loop {
        let message = output.recv_timeout(TIMEOUT).expect(NO_INIT);
        if message["subtype"] == "init" {
            break message;
        }
    };
    drop(child.stdin.take());
    assert_eq!(init["permissionMode"], expected_permission_mode, "{init}");
    assert_eq!(std::fs::read_to_string(&plan).unwrap(), PLAN_CONTENT);
    assert!(wait_exit(child).success());
    let restored: Session<Message, TokenUsage, ToolOutput> =
        Session::load(session.id, &storage).unwrap();
    let folded = restored.latest_state().unwrap();
    let config = folded.scopes[&restored.root_agent_id()]
        .config
        .as_ref()
        .unwrap();
    assert_eq!(config.mode.id, expected_mode);
    if expected_mode == ModeId::Plan.key() {
        assert_eq!(
            config.mode.restrict_write_to.as_deref(),
            Some(plan.as_path())
        );
    }
    assert_eq!(
        folded.scopes.get(&None).and_then(|scope| scope.yolo),
        expected_yolo
    );
}

#[test_case(Frontend::Sdk; "sdk")]
#[test_case(Frontend::Acp; "acp")]
fn resumed_lua_snapshot_includes_saved_and_new_usage(frontend: Frontend) {
    const SAVED_INPUT: u32 = 12;
    const SAVED_COST: f64 = 0.25;
    const REPLY_INPUT: u32 = 1;
    const REPLY_OUTPUT: u32 = 1;
    const TURN_START: &str = "TurnStart";

    let home = TempDir::new().unwrap();
    let (release, gate) = mpsc::channel();
    let (base_url, bodies) = mock_server_with_gate(Some(gate));
    write_config(home.path(), &base_url, BLANK);
    let work = home.path().canonicalize().unwrap().join("work");
    std::fs::create_dir(&work).unwrap();
    let storage = StateDir::from_path(home.path().join(".local/state").join(APP_DIR));
    let mut session = Session::<Message, TokenUsage, ToolOutput>::new(
        ModelId::new(PROVIDER, MODEL),
        &work.to_string_lossy(),
    );
    session.bind_root_id(AgentId::generate()).unwrap();
    session.token_usage.input = SAVED_INPUT;
    session.add_model_usage(
        &ModelId::new(PROVIDER, OTHER_MODEL),
        session.token_usage.billed(Some(SAVED_COST)),
    );
    session.save(&storage).unwrap();
    let mut init = OpenOptions::new()
        .append(true)
        .open(home.path().join(".config").join(APP_DIR).join("init.lua"))
        .unwrap();
    writeln!(
        init,
        r#"
assert(makima.api.create_autocmd({{ "{TURN_START}", "{TURN_END}" }}, {{
  callback = function(ev)
    local snapshot, err = makima.session.read({{ session = "{id}" }})
    assert(snapshot, err)
    makima.notify(assert(makima.json.encode({{ event = ev.event, usage = snapshot.usage }})))
  end,
}}))
"#,
        id = session.id
    )
    .unwrap();

    let mut args = frontend_args(frontend);
    if matches!(frontend, Frontend::Sdk) {
        args.extend(["-c".into(), session.id.to_string()]);
    }
    let mut child = spawn_makima(home.path(), &work, args);
    let notifications = json_lines(child.stderr.take().unwrap());
    let output = json_lines(child.stdout.take().unwrap());
    let mut stdin = child.stdin.take().unwrap();
    if matches!(frontend, Frontend::Acp) {
        acp_load(&mut stdin, &output, &work, session.id);
        send(
            &mut stdin,
            json!({"jsonrpc": "2.0", "id": PROMPT_ID, "method": "session/prompt",
            "params": {"sessionId": session.id.to_string(), "prompt": [{"type": "text", "text": PROMPT}]}}),
        );
    } else {
        send(&mut stdin, sdk_user(PROMPT));
    }
    bodies.recv_timeout(TIMEOUT).expect(NO_REQUEST);
    let before = expect(&notifications, |message| message["event"] == TURN_START);
    release.send(()).unwrap();
    let after = expect(&notifications, |message| message["event"] == TURN_END);
    drop(stdin);
    assert!(wait_exit(child).success());

    let saved = json!({"provider": PROVIDER, "id": OTHER_MODEL, "input": SAVED_INPUT, "output": 0,
        "cache_creation": 0, "cache_read": 0, "cost": SAVED_COST});
    assert_eq!(
        before["usage"],
        json!({"total": {"input": SAVED_INPUT, "output": 0,
        "cache_creation": 0, "cache_read": 0, "cost": SAVED_COST}, "models": [saved]})
    );
    assert_eq!(
        after["usage"],
        json!({"total": {"input": SAVED_INPUT + REPLY_INPUT, "output": REPLY_OUTPUT,
        "cache_creation": 0, "cache_read": 0, "cost": SAVED_COST}, "models": [saved,
        {"provider": PROVIDER, "id": MODEL, "input": REPLY_INPUT, "output": REPLY_OUTPUT,
         "cache_creation": 0, "cache_read": 0}]})
    );
}

#[test_case(Frontend::Sdk; "sdk")]
#[test_case(Frontend::Acp; "acp")]
fn resumed_tool_start_can_run_a_command(frontend: Frontend) {
    let home = TempDir::new().unwrap();
    let (base_url, bodies) = mock_server();
    write_config(home.path(), &base_url, BLANK);
    let work = home.path().canonicalize().unwrap().join("work");
    std::fs::create_dir(&work).unwrap();
    let storage = StateDir::from_path(home.path().join(".local/state").join(APP_DIR));
    let mut session = Session::<Message, TokenUsage, ToolOutput>::new(
        ModelId::new(PROVIDER, MODEL),
        &work.to_string_lossy(),
    );
    let root = AgentId::generate();
    session.bind_root_id(root).unwrap();
    session.replace_messages(vec![
        Message::user(PROMPT.into()),
        Message {
            role: Role::Assistant,
            content: vec![ContentBlock::ToolUse {
                id: ASK_TOOL_USE.into(),
                name: RESUME_TOOL.into(),
                input: json!({}),
                thought_signature: None,
            }],
            ..Default::default()
        },
    ]);
    session.push_state(StoredStateRecord {
        seq: session.next_state_seq(),
        agent: Some(root),
        generation: 0,
        change: StateChange::Admitted {
            turn: TurnId::generate(),
            origin: StoredTurnOrigin::User,
        },
    });
    session.save(&storage).unwrap();
    resume_until_eof(
        frontend,
        home.path(),
        &work,
        session.id,
        Some(RESUME_OUTPUT),
        &[],
    );
    let body = bodies.try_recv().expect(NO_REQUEST);
    let tool_result = body["messages"].as_array().unwrap().last().unwrap();
    assert_eq!(tool_result["role"], "tool", "{tool_result}");
    assert_eq!(content_text(&tool_result["content"]), RESUME_OUTPUT);
}

#[test_case(Frontend::Sdk; "sdk")]
#[test_case(Frontend::Acp; "acp")]
fn eof_preserves_held_input(frontend: Frontend) {
    let home = TempDir::new().unwrap();
    let (base_url, bodies) = mock_server();
    write_config(home.path(), &base_url, BLANK);
    let work = home.path().canonicalize().unwrap().join("work");
    std::fs::create_dir(&work).unwrap();
    let storage = StateDir::from_path(home.path().join(".local/state").join(APP_DIR));
    let mut session = Session::<Message, TokenUsage, ToolOutput>::new(
        ModelId::new(PROVIDER, MODEL),
        &work.to_string_lossy(),
    );
    let root = AgentId::generate();
    session.bind_root_id(root).unwrap();
    let turn = TurnId::generate();
    let input = serde_json::to_value(AgentInput::new(HELD_PROMPT.into(), Vec::new())).unwrap();
    for change in [
        StateChange::Admitted {
            turn,
            origin: StoredTurnOrigin::User,
        },
        StateChange::TurnInput {
            turn,
            input: Some(input.clone()),
            promoted: None,
            preambles: Vec::new(),
            after_message: None,
            policy_generation: None,
        },
        StateChange::InputHold {
            held: true,
            every_origin: false,
        },
    ] {
        session.push_state(StoredStateRecord {
            seq: session.next_state_seq(),
            agent: Some(root),
            generation: 0,
            change,
        });
    }
    session.save(&storage).unwrap();

    resume_until_eof(frontend, home.path(), &work, session.id, None, &[]);
    assert!(bodies.try_recv().is_err());
    let saved = Session::<Message, TokenUsage, ToolOutput>::load(session.id, &storage).unwrap();
    let state = saved.latest_state().unwrap();
    let scope = &state.scopes[&Some(root)];
    assert!(scope.input_held);
    assert_eq!(scope.admitted.get(&turn), Some(&StoredTurnOrigin::User));
    assert_eq!(scope.turn_inputs.get(&turn), Some(&input));
}

/// With continuation opted out, resuming settles the interrupted root and
/// child turns once: the root as interrupted, the child as failed, and no
/// request reaches the provider. A second resume keeps those results and
/// only appends to the journal.
#[test_case(Frontend::Sdk; "sdk")]
#[test_case(Frontend::Acp; "acp")]
fn opted_out_recovery_settles_turns_once(frontend: Frontend) {
    let home = TempDir::new().unwrap();
    let (base_url, bodies) = mock_server();
    write_config(home.path(), &base_url, BLANK);
    let work = home.path().canonicalize().unwrap().join("work");
    std::fs::create_dir(&work).unwrap();
    let storage = StateDir::from_path(home.path().join(".local/state").join(APP_DIR));
    let mut session = Session::<Message, TokenUsage, ToolOutput>::new(
        ModelId::new(PROVIDER, MODEL),
        &work.to_string_lossy(),
    );
    let root_id = AgentId::generate();
    let child_id = AgentId::generate();
    session.bind_root_id(root_id).unwrap();
    let mut record = session.agents()[&root_id].clone();
    record.id = child_id;
    record.parent = Some(root_id);
    record.depth = 1;
    record.transcript_key = CHILD_PROMPT.into();
    record.created_seq = session.next_state_seq();
    record.updated_seq = record.created_seq;
    session.push_agent_revision(record.created_seq, record);
    assert!(session.adopt_subagent_history(
        CHILD_PROMPT.into(),
        &HistorySnapshot::new(vec![Message::user(CHILD_PROMPT.into())]),
    ));
    let admitted = BTreeSet::from([
        (Some(root_id), TurnId::generate()),
        (Some(child_id), TurnId::generate()),
    ]);
    for &(agent, turn) in &admitted {
        session.push_state(StoredStateRecord {
            seq: session.next_state_seq(),
            agent,
            generation: 0,
            change: StateChange::Admitted {
                turn,
                origin: StoredTurnOrigin::User,
            },
        });
    }
    session.meta.input_draft = Some(DRAFT.into());
    session.save(&storage).unwrap();
    let opt_out = [(CONTINUE_ALL_AGENTS_ENV, "0")];

    let mut first: Option<(Vec<StoredRecord>, Vec<StoredStateRecord>)> = None;
    for _ in 0..2 {
        resume_until_eof(frontend, home.path(), &work, session.id, None, &opt_out);
        let saved = Session::<Message, TokenUsage, ToolOutput>::load(session.id, &storage).unwrap();
        assert_eq!(saved.meta.input_draft.as_deref(), Some(DRAFT));
        let settled: Vec<_> = saved
            .state()
            .iter()
            .filter(|record| matches!(record.change, StateChange::Turn { .. }))
            .cloned()
            .collect();
        assert_eq!(settled.len(), admitted.len());
        assert_eq!(
            settled
                .iter()
                .map(|record| match record.change {
                    StateChange::Turn { turn, .. } => (record.agent, turn),
                    _ => unreachable!(),
                })
                .collect::<BTreeSet<_>>(),
            admitted
        );
        for record in &settled {
            let StateChange::Turn { result, .. } = &record.change else {
                unreachable!()
            };
            match &result.outcome.status {
                StoredTurnStatus::Cancelled {
                    reason: StoredCancellationReason::Interrupted,
                } => assert_eq!(result.outcome.agent_id, root_id),
                StoredTurnStatus::Failed { failure } => {
                    assert_eq!(result.outcome.agent_id, child_id);
                    assert_eq!(failure.diagnostic, CONTINUATION_DISABLED);
                    assert!(!failure.retryable);
                }
                status => panic!("unexpected recovered status {status:?}"),
            }
        }
        let records = storage
            .store()
            .unwrap()
            .load_all(&session.id.to_string())
            .unwrap();
        match &first {
            Some((first_records, first_settled)) => {
                assert!(records.starts_with(first_records));
                assert_eq!(&settled, first_settled);
            }
            None => first = Some((records, settled)),
        }
    }
    assert!(bodies.try_recv().is_err());
}

fn resume_until_eof(
    frontend: Frontend,
    home: &Path,
    work: &Path,
    id: MakimaId,
    notification: Option<&str>,
    envs: &[(&str, &str)],
) {
    let mut args = frontend_args(frontend);
    if matches!(frontend, Frontend::Sdk) {
        args.extend(["-c".into(), id.to_string()]);
    }
    let mut child = makima_command(home, work, args)
        .envs(envs.iter().copied())
        .spawn()
        .unwrap();
    let stderr = child.stderr.take().unwrap();
    let notifications = json_lines(stderr);
    let output = json_lines(child.stdout.take().unwrap());
    let mut stdin = child.stdin.take().unwrap();
    if matches!(frontend, Frontend::Acp) {
        acp_load(&mut stdin, &output, work, id);
    }
    if let Some(notification) = notification {
        expect(&notifications, |message| message == notification);
    }
    drop(stdin);
    assert!(wait_exit(child).success());
}

fn acp_load(stdin: &mut ChildStdin, output: &Receiver<Value>, work: &Path, id: MakimaId) {
    acp_send_load(stdin, work, id);
    let loaded = expect(output, |message| message["id"] == 2);
    assert!(loaded.get("result").is_some(), "{loaded}");
}

fn acp_send_load(stdin: &mut ChildStdin, work: &Path, id: MakimaId) {
    send(
        stdin,
        json!({"jsonrpc": "2.0", "id": 1, "method": "initialize",
                   "params": {"protocolVersion": 1, "clientCapabilities": {}}}),
    );
    send(
        stdin,
        json!({"jsonrpc": "2.0", "id": 2, "method": "session/load",
                   "params": {"sessionId": id.to_string(), "cwd": work, "mcpServers": []}}),
    );
}

/// Waits for {child} to exit, killing it if it outlives the bound.
fn wait_exit(mut child: Child) -> ExitStatus {
    let pid = child.id().to_string();
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let _ = tx.send(child.wait());
    });
    match rx.recv_timeout(TIMEOUT) {
        Ok(status) => status.unwrap(),
        Err(_) => {
            let _ = Command::new("kill").args(["-KILL", &pid]).status();
            panic!("{NO_EXIT}");
        }
    }
}

/// Every SDK result was already read, one per user message, so none is left
/// once the process has exited.
fn assert_one_result_per_message(output: &Receiver<Value>) {
    let extra: Vec<_> = output
        .iter()
        .filter(|message| message["type"] == "result")
        .collect();
    assert!(extra.is_empty(), "{extra:?}");
}

/// The first message on {output} that {matches}.
fn expect(output: &Receiver<Value>, matches: impl Fn(&Value) -> bool) -> Value {
    loop {
        let message = output.recv_timeout(TIMEOUT).expect(NO_RESPONSE);
        if matches(&message) {
            return message;
        }
    }
}

fn sdk_user(text: &str) -> Value {
    json!({"type": "user", "message": {"role": "user", "content": text}})
}

fn last_user_text(body: &Value) -> String {
    let message = body["messages"]
        .as_array()
        .and_then(|messages| {
            messages
                .iter()
                .rev()
                .find(|message| message["role"] == "user")
        })
        .unwrap_or_else(|| panic!("no user message: {body}"));
    content_text(&message["content"])
}

fn tool_names(body: &Value) -> Vec<&str> {
    let mut names: Vec<_> = body["tools"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|tool| tool["function"]["name"].as_str())
        .collect();
    names.sort_unstable();
    names
}

fn system_text(body: &Value) -> String {
    body["messages"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|message| message["role"] == "system")
        .map(|message| content_text(&message["content"]))
        .collect()
}

fn content_text(content: &Value) -> String {
    match content {
        Value::String(text) => text.clone(),
        Value::Array(parts) => parts
            .iter()
            .filter_map(|part| part["text"].as_str())
            .collect(),
        _ => String::new(),
    }
}

fn print_args(prompt: &str) -> Vec<String> {
    let spec = format!("{PROVIDER}/{MODEL}");
    [
        "--print",
        "--yolo",
        "--max-turns",
        "1",
        "-m",
        spec.as_str(),
        "-p",
        prompt,
    ]
    .iter()
    .map(|arg| arg.to_string())
    .collect()
}

/// {frontend}'s arguments without YOLO or a turn limit, so a tool asks
/// permission and the turn goes on after the answer. Print runs {prompt}.
fn asking_args(frontend: Frontend, prompt: &str) -> Vec<String> {
    let args = match frontend {
        Frontend::Print => print_args(prompt),
        _ => frontend_args(frontend),
    };
    args.into_iter()
        .filter(|arg| !matches!(arg.as_str(), "--yolo" | "--max-turns" | "1"))
        .collect()
}

fn frontend_args(frontend: Frontend) -> Vec<String> {
    let spec = format!("{PROVIDER}/{MODEL}");
    let args: &[&str] = match frontend {
        Frontend::Print => return print_args(PROMPT),
        Frontend::Sdk => &[
            "--print",
            "--yolo",
            "--max-turns",
            "1",
            "-m",
            spec.as_str(),
            "--input-format",
            "stream-json",
            "--output-format",
            "stream-json",
        ],
        Frontend::Acp => &["acp", "--yolo", "-m", spec.as_str()],
    };
    args.iter().map(|arg| arg.to_string()).collect()
}

/// {flags} come first, because ACP takes the global ones before its subcommand.
fn with_flags(flags: &[&str], frontend: Frontend) -> Vec<String> {
    let flags = flags.iter().map(|flag| flag.to_string());
    flags.chain(frontend_args(frontend)).collect()
}

/// `initialize`, `session/new`, then `session/prompt` on the new session id.
/// Returns the rest of the server's output and the session id.
fn acp_prompt(child: &mut Child, stdin: &mut ChildStdin, cwd: &Path) -> (Receiver<Value>, Value) {
    let (responses, session) = acp_session(child, stdin, cwd);
    send(
        stdin,
        json!({"jsonrpc": "2.0", "id": PROMPT_ID, "method": "session/prompt",
               "params": {"sessionId": session, "prompt": [{"type": "text", "text": PROMPT}]}}),
    );
    (responses, session)
}

/// `initialize` and `session/new`. Returns the server's output and the new
/// session id.
fn acp_session(child: &mut Child, stdin: &mut ChildStdin, cwd: &Path) -> (Receiver<Value>, Value) {
    let (responses, opened) = acp_open(child, stdin, cwd);
    (responses, opened["sessionId"].clone())
}

/// `initialize` and `session/new`. Returns the server's output and the
/// `session/new` result.
fn acp_open(child: &mut Child, stdin: &mut ChildStdin, cwd: &Path) -> (Receiver<Value>, Value) {
    let responses = json_lines(child.stdout.take().unwrap());
    send(
        stdin,
        json!({"jsonrpc": "2.0", "id": 1, "method": "initialize",
               "params": {"protocolVersion": 1, "clientCapabilities": {}}}),
    );
    send(
        stdin,
        json!({"jsonrpc": "2.0", "id": 2, "method": "session/new",
               "params": {"cwd": cwd, "mcpServers": []}}),
    );
    let opened = expect(&responses, |message| message["id"] == 2)["result"].take();
    (responses, opened)
}

fn send(stdin: &mut ChildStdin, message: Value) {
    writeln!(stdin, "{message}").unwrap();
    stdin.flush().unwrap();
}

/// Reads all of {pipe} so the child never blocks on a full pipe.
fn drain(mut pipe: impl Read + Send + 'static) -> std::thread::JoinHandle<String> {
    std::thread::spawn(move || {
        let mut log = String::new();
        let _ = pipe.read_to_string(&mut log);
        log
    })
}

/// Reads {stdout} to its end, also once nobody takes the messages: makima
/// stops for a client that reads no more.
fn json_lines(stdout: impl Read + Send + 'static) -> Receiver<Value> {
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines().map_while(Result::ok) {
            if let Ok(message) = serde_json::from_str(&line) {
                let _ = tx.send(message);
            }
        }
    });
    rx
}

fn write_config(home: &Path, base_url: &str, setup: Setup) {
    let config = home.join(".config").join(APP_DIR);
    std::fs::create_dir_all(&config).unwrap();
    std::fs::write(
        config.join("providers.toml"),
        format!(
            "[{PROVIDER}]\nprotocol = \"openai\"\nbase_url = \"{base_url}\"\n\
             api_key_env = \"{API_KEY_ENV}\"\ndiscover_models = false\n\n\
             [[{PROVIDER}.models]]\nid = \"{MODEL}\"\ntier = \"strong\"\n\
             context_window = 32768\nmax_output_tokens = 4096\nsupports_thinking = true\n\n\
             [[{PROVIDER}.models]]\nid = \"{OTHER_MODEL}\"\ntier = \"medium\"\n\
             context_window = 32768\nmax_output_tokens = 4096\n"
        ),
    )
    .unwrap();
    let always = setup
        .always_thinking
        .map(|level| format!("always_thinking = \"{level}\""))
        .unwrap_or_default();
    std::fs::write(
        config.join("init.lua"),
        format!("makima.setup({{ {always} }})\n{}", parity_commands()),
    )
    .unwrap();

    let state = home.join(".local/state").join(APP_DIR);
    std::fs::create_dir_all(&state).unwrap();
    std::fs::write(state.join(CATALOG_CACHE_FILE), "{}").unwrap();
    if let Some(level) = setup.saved_thinking {
        let prefs = Prefs {
            default_thinking: Some(StoredThinking::Effort { level }),
        };
        write_prefs(&StateDir::from_path(state), &prefs).unwrap();
    }
}

/// The Lua commands the scenarios run: prompt with the listed models, once
/// the mock provider's auth check landed; switch the model between two turns,
/// set plan mode (then prompt with any argument), set thinking from a plugin, prompt for a tool that
/// asks permission (on the root, or on a child), and prompt with what a UI
/// round-trip answered.
fn parity_commands() -> String {
    format!(
        r#"
local function prompt(ctx, text)
  local _, err = assert(assert(ctx:agent()):send(ctx, text, {{ when = "idle" }})):wait(ctx)
  assert(err == nil, tostring(err))
end
makima.api.register_command({{
  name = "{SWITCH_COMMAND}", tui_only = false,
  handler = function(_, ctx)
    prompt(ctx, "{FIRST}")
    assert(assert(ctx:agent()):set_model(ctx, "{PROVIDER}/{OTHER_MODEL}"))
    prompt(ctx, "{SECOND}")
  end,
}})
makima.api.register_command({{
  name = "{LIST_COMMAND}", tui_only = false,
  handler = function(_, ctx)
    local specs
    repeat
      if specs then makima.async.sleep({LIST_RETRY_MS}) end
      specs = {{}}
      for _, model in ipairs(assert(assert(ctx:agent()):available_models(ctx))) do
        specs[#specs + 1] = model.provider .. "/" .. model.id
      end
    until #specs >= {listed}
    prompt(ctx, table.concat(specs, "\n"))
  end,
}})
makima.api.register_command({{
  name = "{PLAN_COMMAND}", tui_only = false, arguments = {{ raw = true }},
  handler = function(opts, ctx)
    assert(assert(ctx:agent()):set_mode(ctx, "plan"))
    if opts.args ~= "" then prompt(ctx, opts.args) end
  end,
}})
makima.api.register_command({{
  name = "{ASK_COMMAND}", tui_only = false,
  handler = function(_, ctx)
    prompt(ctx, "{ASK_PROMPT}")
    assert(makima.ui.post(ctx, "{ASK_POST}"))
  end,
}})
makima.api.register_command({{
  name = "{CHILD_ASK_COMMAND}", tui_only = false, arguments = {{ raw = true }},
  handler = function(opts, ctx)
    local child = assert(makima.agent.spawn(ctx, {{ auto_deliver = false }}))
    local text = opts.args ~= "" and opts.args or "{ASK_PROMPT}"
    local _, err = assert(child:send(ctx, text, {{ when = "idle" }})):wait(ctx)
    assert(err == nil, tostring(err))
    child:close(ctx)
  end,
}})
makima.api.register_command({{
  name = "{BACKGROUND_COMMAND}", tui_only = false,
  handler = function(_, ctx)
    local child = assert(makima.agent.spawn(ctx, {{}}))
    assert(child:send(ctx, "{BACKGROUND_PROMPT}", {{ when = "join" }}))
  end,
}})
makima.api.register_command({{
  name = "{PARITY_THINKING_COMMAND}", tui_only = false,
  handler = function(_, ctx)
    assert(makima.api.run_command(ctx, "{THINKING_COMMAND}"))
    prompt(ctx, "{PROMPT}")
  end,
}})
makima.api.register_command({{
  name = "{PLUGIN_THINKING_COMMAND}", tui_only = false,
  handler = function(_, ctx)
    assert(assert(ctx:agent()):set_model(ctx, {{ thinking = "high" }}))
    prompt(ctx, "{PROMPT}")
  end,
}})
makima.api.register_command({{
  name = "{RESUME_COMMAND}", tui_only = false,
  handler = function() makima.notify(assert(makima.json.encode("{RESUME_OUTPUT}"))) end,
}})
makima.api.register_tool({{
  name = "{RESUME_TOOL}", description = "Runs a command after recovery", resumable = true,
  schema = {{ type = "object", properties = {{}} }},
  handler = function() return "{RESUME_OUTPUT}" end,
}})
assert(makima.api.create_autocmd("ToolStart", {{
  callback = function(ev, ctx)
    if ev.data.tool == "{RESUME_TOOL}" then
      local ok, err = makima.api.run_command(ctx, "{RESUME_COMMAND}")
      assert(ok, err)
    end
  end,
}}))
makima.api.register_command({{
  name = "{UI_COMMAND}", tui_only = false,
  handler = function(_, ctx)
    local _, err = makima.fn.winsaveview()
    prompt(ctx, "{UI_ANSWER}" .. tostring(err))
  end,
}})
"#,
        listed = LISTED.len(),
    )
}

fn spawn_makima(home: &Path, work: &Path, args: Vec<String>) -> Child {
    makima_command(home, work, args).spawn().unwrap()
}

fn makima_command(home: &Path, work: &Path, args: Vec<String>) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_makima"));
    command
        .args(args)
        .current_dir(work)
        .env_clear()
        .env("PATH", programs::path())
        .env("HOME", home)
        .env("XDG_CONFIG_HOME", home.join(".config"))
        .env("XDG_STATE_HOME", home.join(".local/state"))
        .env("XDG_DATA_HOME", home.join(".local/share"))
        .env("XDG_CACHE_HOME", home.join(".cache"))
        .env("http_proxy", DEAD_PROXY)
        .env("https_proxy", DEAD_PROXY)
        .env("all_proxy", DEAD_PROXY)
        .env("no_proxy", LOOPBACK)
        .env("OLLAMA_HOST", DEAD_PROXY)
        .env(API_KEY_ENV, "test")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    command
}

fn sse_tool_call(tool: &str, input: &Value) -> String {
    let call = json!({
        "index": 0, "id": ASK_TOOL_USE, "type": "function",
        "function": { "name": tool, "arguments": input.to_string() },
    });
    let chunk = |delta: Value, finish_reason: Value| {
        let choice = json!({ "index": 0, "delta": delta, "finish_reason": finish_reason });
        let usage = json!({ "prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2 });
        let chunk = json!({
            "id": "c", "object": "chat.completion.chunk", "choices": [choice], "usage": usage,
        });
        format!("data: {chunk}\n\n")
    };
    let calls = chunk(
        json!({ "role": "assistant", "tool_calls": [call] }),
        Value::Null,
    );
    let end = chunk(json!({}), json!("tool_calls"));
    format!("{calls}{end}data: [DONE]\n\n")
}

/// A tool call for a request that ends on a prompt that asks for one, text
/// otherwise.
fn reply_to(body: &Value) -> String {
    let last = body["messages"]
        .as_array()
        .and_then(|messages| messages.last());
    let prompt = last
        .filter(|message| message["role"] == "user")
        .map(|message| content_text(&message["content"]))
        .unwrap_or_default();
    let ask = json!({ "command": ASKED_COMMAND });
    let batch = |tool: &str, parameters: Value| {
        let calls = json!([{ "tool": tool, "parameters": parameters }]);
        sse_tool_call(BATCH_TOOL_NAME, &json!({ "tool_calls": calls }))
    };
    match prompt.as_str() {
        ASK_PROMPT => sse_tool_call(BASH_TOOL_NAME, &ask),
        ENV_PROMPT => sse_tool_call(BASH_TOOL_NAME, &json!({ "command": ENV_COMMAND })),
        NESTED_ASK_PROMPT => batch(BASH_TOOL_NAME, ask),
        EDIT_PROMPT => batch(EDIT_TOOL_NAME, note_edit()),
        _ => SSE_REPLY.to_owned(),
    }
}

fn note_edit() -> Value {
    json!({
        "path": NOTE_FILE, "old_string": NOTE_BEFORE.trim(), "new_string": NOTE_AFTER.trim(),
    })
}

/// Serves chat completions on loopback and forwards each request body.
fn mock_server() -> (String, Receiver<Value>) {
    mock_server_with_gate(None)
}

fn mock_server_with_gate(mut gate: Option<Receiver<()>>) -> (String, Receiver<Value>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let base = format!("http://{}/v1", listener.local_addr().unwrap());
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { continue };
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut request_line = String::new();
            if reader.read_line(&mut request_line).is_err() {
                continue;
            }
            let mut length = 0;
            loop {
                let mut header = String::new();
                if reader.read_line(&mut header).unwrap_or(0) == 0 || header == "\r\n" {
                    break;
                }
                if let Some((name, value)) = header.split_once(':')
                    && name.eq_ignore_ascii_case("content-length")
                {
                    length = value.trim().parse().unwrap_or(0);
                }
            }
            let mut body = vec![0; length];
            let _ = reader.read_exact(&mut body);
            if request_line.contains("/chat/completions") {
                let json: Value = serde_json::from_slice(&body).unwrap_or_default();
                let reply = reply_to(&json);
                let _ = tx.send(json);
                if let Some(gate) = gate.take()
                    && gate.recv_timeout(TIMEOUT).is_err()
                {
                    break;
                }
                let _ = write!(
                    stream,
                    "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n{reply}"
                );
            } else {
                let _ = write!(
                    stream,
                    "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                );
            }
        }
    });
    (base, rx)
}
