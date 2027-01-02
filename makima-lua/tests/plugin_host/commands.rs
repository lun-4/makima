use super::*;
use crate::support::BUNDLE;
use crate::support::{ctx_with_canned_provider, effective_config, idle_root};
use makima_agent::{ActorBackend, AgentLimits, AgentManagerHandle};
use makima_lua::orchestration::{AgentOrchestration, CommandRunner, TrustedTarget};
use makima_lua::test_support::PluginHostTestExt;

/// Only a makima that knows ukai has it.
const HANDS_OVER: &str = "/rc";

const PICKER_TITLE: &str = " Sessions ";

const TYPO_FIELD_UNKNOWN: &str = "unknown field `typo`";

const PICKER_COMMAND: &str = "/sessions";

const PICKER_MATCH_TITLE: &str = "Orchid";

const PICKER_OTHER_TITLE: &str = "Birch";

const PICKER_QUERY: &str = "orch";

const PICKER_FILTER_PREFIX: &str = "❯";

const PICKER_LOADING_HINT: &str = "Loading sessions…";

const PICKER_ACTION_TIMEOUT: &str = "sessions picker did not send the expected UI action";

const PICKER_RENDER_TIMEOUT: &str = "sessions picker did not render the expected content";

const PICKER_CLOSE_TIMEOUT: &str = "sessions picker did not close";

fn command_snapshot(host: &PluginHost) -> makima_commands::RegistrySnapshot {
    let registry = host.command_registry();
    let target = registry.bind_target(
        makima_commands::TargetCapabilities::ALL,
        Arc::new(FakeCommandHost),
    );
    registry.snapshot_for(&target).unwrap()
}

fn exec_tool_in_session(
    reg: &ToolRegistry,
    name: &str,
    input: serde_json::Value,
    session: MakimaId,
) -> String {
    match exec_output_in(reg, name, input, None, Some(session)).unwrap() {
        makima_agent::ToolOutput::Plain(s) => s.text,
        other => panic!("unexpected output: {other:?}"),
    }
}

#[test]
fn failed_load_leaves_no_tools_or_commands() {
    let reg = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();

    let src = format!(
        r#"
makima.api.register_tool({{
    name = "doomed",
    description = "never registered",
    schema = {MINIMAL_SCHEMA},
    audiences = {{ "main" }},
    handler = function() return "" end
}})
makima.api.register_command({{
    name = "/doomed",
    tui_only = false,
    handler = function() end,
}})
error("plugin blew up after register")
"#,
    );
    let err = host
        .load_source("broken", &src)
        .expect_err("expected lua error");
    assert!(matches!(err, PluginError::Lua { .. }));
    assert!(!reg.has("doomed"));
    assert!(command_snapshot(&host).commands().is_empty());

    host.load_source("broken", ECHO_PLUGIN)
        .expect("retry with good source should succeed");
    assert!(reg.has("echo_"));
}

#[test_case::test_case(true; "default")]
#[test_case::test_case(false; "disabled")]
fn goal_bundled_command_metadata_and_disable(enabled: bool) {
    let mut plugins = HashMap::new();
    if !enabled {
        plugins.insert(
            "goal".into(),
            makima_config::PluginFileConfig {
                enabled: Some(false),
                ..Default::default()
            },
        );
    }
    let (registry, host) = builtins_host_with(&PluginsConfig::from_plugins(plugins));
    let entry = registry.get("goal");
    assert_eq!(entry.is_some(), enabled);
    if let Some(entry) = entry {
        assert!(!entry.tool.enabled_by_default());
        assert!(entry.tool.has_lifecycle_controller());
    }
    let snapshot = command_snapshot(&host);
    let goal = snapshot
        .commands()
        .iter()
        .find(|command| command.spec().name.as_ref() == "/goal");
    assert_eq!(goal.is_some(), enabled);
    if let Some(goal) = goal {
        assert_eq!(
            goal.spec().arguments,
            makima_commands::CommandArguments::named_raw(false, "objective")
        );
        assert!(
            goal.spec()
                .required_capabilities
                .contains(makima_commands::TargetCapability::InteractiveUi)
        );
    }
}

#[test]
fn bundled_commands_project_complete_metadata() {
    let (_reg, host) = builtins_host();
    let snapshot = command_snapshot(&host);
    let mut commands: Vec<_> = snapshot
        .commands()
        .iter()
        .map(|command| {
            (
                command.spec().name.to_string(),
                command.spec().docs.summary.to_string(),
                command.spec().argument_hint().map(|hint| hint.to_string()),
                command
                    .spec()
                    .required_capabilities
                    .contains(makima_commands::TargetCapability::InteractiveUi),
            )
        })
        .collect();
    commands.sort_by(|left, right| left.0.cmp(&right.0));

    let mut expected: Vec<(String, String, Option<String>, bool)> = vec![
        (
            "/automode".into(),
            "Toggle bash auto mode (classifier gates every bash command)".into(),
            None,
            false,
        ),
        (
            "/btw".into(),
            "Ask a quick question (tools are never run, no history pollution)".into(),
            Some("<question>".into()),
            false,
        ),
        (
            "/build".into(),
            "Switch to build mode (full tool access)".into(),
            None,
            false,
        ),
        (
            "/context".into(),
            "Show what fills the context window".into(),
            None,
            true,
        ),
        (
            "/diagram".into(),
            "Draw the Mermaid diagrams of the latest reply that has some".into(),
            None,
            true,
        ),
        (
            "/goal".into(),
            "Show, set, pause, resume, or clear the root session goal".into(),
            Some("[objective]".into()),
            true,
        ),
        (
            "/history".into(),
            "Browse and reuse earlier prompts".into(),
            None,
            true,
        ),
        (
            "/inherit".into(),
            "Import rules, skills, MCP servers, memories and conversations left by other coding harnesses".into(),
            Some("[subcommand]".into()),
            true,
        ),
        (
            "/memory".into(),
            "View, edit, and delete memory files".into(),
            None,
            true,
        ),
        (
            "/options".into(),
            "Browse and change session options".into(),
            None,
            true,
        ),
        (
            "/plan".into(),
            "Switch to plan mode (analyse and write only the plan file)".into(),
            None,
            false,
        ),
        (
            HANDS_OVER.into(),
            "Hand this session to the ukai daemon, or call that off while it waits".into(),
            Some("[stop]".into()),
            true,
        ),
        (
            "/rename".into(),
            "Rename the current session".into(),
            None,
            true,
        ),
        (
            "/resend".into(),
            "Send the last request again with the current model and options".into(),
            None,
            true,
        ),
        (
            "/sessions".into(),
            "Browse and switch sessions".into(),
            Some("[query]".into()),
            true,
        ),
        (
            "/splash".into(),
            "Preview and select a splash renderer".into(),
            Some("[splash]".into()),
            true,
        ),
        (
            "/splash-fps".into(),
            "Toggle the splash fps overlay: live fps and per-frame render time.".into(),
            None,
            true,
        ),
        (
            "/task-retire".into(),
            "Retire an accessible quiescent leaf agent, preserving its history and results.".into(),
            Some("<task_or_agent_id>".into()),
            false,
        ),
        (
            "/thinking".into(),
            "Set thinking effort (bare opens a selector)".into(),
            Some("[effort]".into()),
            false,
        ),
        (
            "/usage".into(),
            "Show provider quota and focused-session token usage".into(),
            None,
            true,
        ),
    ];
    expected.retain(|(name, ..)| cfg!(feature = "ukai") || name != HANDS_OVER);
    assert_eq!(commands, expected);
}

#[test]
fn register_command_happy_path() {
    let reg = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
    host.load_source(
        "cmd_plugin",
        r#"
        makima.api.register_command({
            name = "/hello",
            description = "says hello",
            arguments = { raw = true, name = "name" },
            tui_only = true,
            handler = function(opts) end,

        })
        "#,
    )
    .unwrap();

    let snapshot = command_snapshot(&host);
    assert_eq!(snapshot.commands().len(), 1);
    assert_eq!(snapshot.commands()[0].spec().name.as_ref(), "/hello");
    assert_eq!(
        snapshot.commands()[0].spec().docs.summary.as_ref(),
        "says hello"
    );
    assert_eq!(
        snapshot.commands()[0].spec().argument_hint().as_deref(),
        Some("[name]")
    );
    assert!(
        snapshot.commands()[0]
            .spec()
            .required_capabilities
            .contains(makima_commands::TargetCapability::InteractiveUi)
    );
}

#[test]
fn register_command_typed_arguments_projects_schema() {
    let host = PluginHost::new(BUNDLE, fresh_registry()).unwrap();
    host.load_source(
        "typed_commands",
        r#"
        makima.api.register_command({
            name = "/typed",
            tui_only = false,
            arguments = {
                { name = "mode", type = "enum", choices = { "fast", "safe" } },
                { name = "count", type = "integer", optional = true },
                { name = "paths", type = "directory", optional = true, variadic = true },
            },
            handler = function() end,
        })
        "#,
    )
    .unwrap();

    let snapshot = command_snapshot(&host);
    let arguments = &snapshot.commands()[0].spec().arguments;
    let makima_commands::CommandArguments::Positional(arguments) = arguments else {
        panic!("expected positional arguments");
    };
    assert_eq!(arguments.len(), 3);
    assert_eq!(arguments[0].name.as_ref(), "mode");
    assert_eq!(
        arguments[0].kind,
        makima_commands::ArgumentKind::Enum(Arc::from([Arc::from("fast"), Arc::from("safe"),]))
    );
    assert!(arguments[1].optional);
    assert!(arguments[2].variadic);
}

#[test]
fn register_command_model_argument_kind() {
    let host = PluginHost::new(BUNDLE, fresh_registry()).unwrap();
    host.load_source(
        "model_cmd",
        r#"
        makima.api.register_command({
            name = "/usemodel",
            tui_only = false,
            arguments = {
                { name = "model", type = "model", variadic = true },
            },
            handler = function(opts)
                local shown = {}
                for i, value in ipairs(opts.values.model) do
                    shown[i] = value.provider .. "/" .. value.id .. ":" .. tostring(value.thinking)
                end
                makima.notify(table.concat(opts.fargs, ",") .. "|" .. table.concat(shown, "|"))
            end,
        })
        "#,
    )
    .unwrap();
    let snapshot = command_snapshot(&host);
    let makima_commands::CommandArguments::Positional(arguments) =
        &snapshot.commands()[0].spec().arguments
    else {
        panic!("expected positional arguments");
    };
    assert_eq!(arguments[0].kind, makima_commands::ArgumentKind::Model);
    assert!(arguments[0].variadic);
    let rx = host.ui_action_rx();
    let echoed = run_command(
        &host.command_registry(),
        "/usemodel openai/gpt-5 thinking=high zai/glm-5",
        0,
        None,
    );
    let action = rx
        .recv_timeout(HANG_GUARD)
        .expect("model command handler did not run");
    assert!(
        matches!(action, makima_lua::UiAction::Notice { text: msg, .. } if msg == "openai/gpt-5,thinking=high,zai/glm-5|openai/gpt-5:high|zai/glm-5:nil")
    );
    assert_eq!(echoed.recv_timeout(HANG_GUARD).unwrap(), Ok(()));
}

#[test]
fn model_kind_without_frontend_default_completes_empty() {
    let host = PluginHost::new(BUNDLE, fresh_registry()).unwrap();
    host.load_source(
        "model_cmd",
        r#"
        makima.api.register_command({
            name = "/usemodel",
            tui_only = false,
            arguments = {
                { name = "model", type = "model", variadic = true },
            },
            handler = function() end,
        })
        "#,
    )
    .unwrap();
    let registry = host.command_registry();
    let target = registry.bind_target(
        makima_commands::TargetCapabilities::ALL,
        Arc::new(FakeCommandHost),
    );
    let command = registry.resolve_for(&target, "/usemodel").unwrap();
    let session = registry
        .open_completion_with_defaults(
            command,
            target.id(),
            makima_commands::CompletionProviders::default(),
            Arc::from(""),
        )
        .unwrap();
    let result = smol::block_on(session.complete(
        Arc::from("openai/gpt-5 "),
        Arc::from(""),
        1,
        Arc::from("insert"),
    ));
    assert!(
        matches!(result, makima_commands::CompletionResult::Items(ref items) if items.is_empty()),
        "{result:?}"
    );
}

#[test]
fn register_command_typed_arguments_registers_descriptor_completion_and_context() {
    let host = PluginHost::new(BUNDLE, fresh_registry()).unwrap();
    host.load_source(
        "typed_completion",
        r#"
        makima.api.register_command({
            name = "/typed",
            tui_only = false,
            arguments = {
                { name = "mode", type = "enum", choices = { "fast", "safe" }, completion = {
                    mode = "replace",
                    items = {{ label = "fast", insertion = "fast" }, { label = "safe", insertion = "safe" }},
                } },
                { name = "count", type = "integer", optional = true, completion = {
                    get_items = function(ctx)
                        return {{ label = ctx.argument .. ":" .. ctx.type .. ":" .. ctx.values.mode, insertion = "2" }}
                    end,
                    on_cancel = function(ctx) makima.notify("cancel:" .. ctx.argument) end,
                } },
            },
            handler = function() end,
        })
        "#,
    )
    .unwrap();
    let snapshot = command_snapshot(&host);
    let makima_commands::CommandArguments::Positional(arguments) =
        &snapshot.commands()[0].spec().arguments
    else {
        panic!("expected positional arguments");
    };
    assert_eq!(
        arguments[0].completion,
        makima_commands::CompletionPolicy::Replace
    );
    assert_eq!(
        arguments[1].completion,
        makima_commands::CompletionPolicy::Replace
    );

    let handle = host.event_handle();
    let items = handle
        .collect_command_argument_items(
            makima_lua::CommandArgumentContext {
                command: Arc::from("/typed"),
                plugin: Arc::from("typed_completion"),
                args: "fast ".into(),
                arg: "".into(),
                index: 1,
                mode: "build".into(),
                session: 1,
                generation: 1,
                command_generation: host
                    .event_handle()
                    .command_generation_for_test("typed_completion", "/typed"),
                argument_name: Some(Arc::from("count")),
                argument_kind: Some("integer".into()),
                preceding_arguments: Arc::from([makima_commands::ParsedArgument {
                    name: Arc::from("mode"),
                    values: Arc::from([makima_commands::ArgumentValue::Enum(Arc::from("fast"))]),
                    variadic: false,
                }]),
            },
            makima_agent::CancelToken::none(),
        )
        .unwrap()
        .recv_timeout(HANG_GUARD)
        .unwrap();
    assert_eq!(items[0].label, "count:integer:fast");

    let notices = host.ui_action_rx();
    handle.command_argument_lifecycle(
        makima_lua::CommandArgumentContext {
            command: Arc::from("/typed"),
            plugin: Arc::from("typed_completion"),
            args: "fast ".into(),
            arg: "".into(),
            index: 1,
            mode: "build".into(),
            session: 1,
            generation: 1,
            command_generation: host
                .event_handle()
                .command_generation_for_test("typed_completion", "/typed"),
            argument_name: Some(Arc::from("count")),
            argument_kind: Some("integer".into()),
            preceding_arguments: Arc::from([makima_commands::ParsedArgument {
                name: Arc::from("mode"),
                values: Arc::from([makima_commands::ArgumentValue::Enum(Arc::from("fast"))]),
                variadic: false,
            }]),
        },
        makima_lua::CommandArgumentLifecycle::Cancel,
        None,
        makima_agent::CancelToken::none(),
    );
    assert!(matches!(
        notices.recv_timeout(HANG_GUARD).unwrap(),
        makima_lua::UiAction::Notice { text: message, .. } if message == "cancel:count"
    ));
}

#[test_case::test_case("nargs = 1", "use typed descriptors in 'arguments'"; "nargs")]
#[test_case::test_case("completion = function() end", "set 'completion' on each typed descriptor in 'arguments'"; "completion")]
#[test_case::test_case("argument_completion = function() end", "set 'completion' on each typed descriptor in 'arguments'"; "argument_completion")]
#[test_case::test_case("completions = {}", "set 'completion' on each typed descriptor in 'arguments'"; "completions")]
fn register_command_removed_fields_include_migration_hint(field: &str, expected: &str) {
    let host = PluginHost::new(BUNDLE, fresh_registry()).unwrap();
    let error = host
        .load_source(
            "typed_commands",
            &format!(
                r#"makima.api.register_command({{
                    name = "/typed", tui_only = false, {field},
                    arguments = {{{{ name = "value", type = "string" }}}},
                    handler = function() end,
                }})"#
            ),
        )
        .expect_err("expected removed field rejection");
    let error = error.to_string();
    assert!(error.contains("unsupported field"), "{error}");
    assert!(error.contains(expected), "{error}");
}

#[test_case::test_case("{ name = 'value', type = 'string', typo = true }", TYPO_FIELD_UNKNOWN; "unknown_scalar_field")]
#[test_case::test_case("{ name = 'value', type = 'model', choices = { 'x' } }", "unknown argument field 'choices'"; "choices_on_model")]
#[test_case::test_case("{ name = 'value', type = 'bogus' }", "argument 'type' must be string, integer, enum, file, directory, or model"; "unknown_type")]
#[test_case::test_case("{ name = 'value', type = 'string', choices = { 'x' } }", "unknown argument field 'choices'"; "choices_on_scalar")]
#[test_case::test_case("{ name = 'value', type = 'enum', choices = { 'x' }, typo = true }", TYPO_FIELD_UNKNOWN; "unknown_enum_field")]
#[test_case::test_case("{ name = 'value', type = 'enum', choices = { 'x', 'x' } }", "non-empty array of strings"; "duplicate_enum_choice")]
#[test_case::test_case("{ name = 'value', type = 'string', completion = { items = {}, typo = true } }", TYPO_FIELD_UNKNOWN; "unknown_completion_field")]
fn register_command_rejects_unknown_typed_argument_fields(descriptor: &str, expected: &str) {
    let host = PluginHost::new(BUNDLE, fresh_registry()).unwrap();
    let error = host
        .load_source(
            "typed_commands",
            &format!(
                r#"makima.api.register_command({{
                    name = "/typed", tui_only = false,
                    arguments = {{ {descriptor} }},
                    handler = function() end,
                }})"#
            ),
        )
        .expect_err("expected unknown field rejection");
    assert!(error.to_string().contains(expected), "{error}");
}

#[test]
fn command_completion_static_dynamic_and_lifecycle_hooks() {
    let host = PluginHost::new(BUNDLE, fresh_registry()).unwrap();
    host.load_source(
        "completion_plugin",
        r#"
        makima.api.register_command({
            name = "/deploy",
            tui_only = false,
            arguments = {
                {
                    name = "value",
                    type = "string",
                    completion = {
                        get_items = function(ctx)
                            return { { label = ctx.arg .. ":dynamic", insertion = "staging" } }
                        end,
                        on_highlight = function(ctx, item)
                            makima.notify("highlight:" .. ctx.session .. ":" .. ctx.generation .. ":" .. item.insertion)
                        end,
                        on_accept = function(_, item) makima.notify("accept:" .. item.insertion) end,
                        on_cancel = function(ctx) makima.notify("cancel:" .. ctx.command) end,
                    },
                },
            },
            handler = function() end,
        })
        makima.api.register_command({
            name = "/static",
            tui_only = false,
            arguments = {
                {
                    name = "value",
                    type = "string",
                    completion = { items = { { label = "prod", insertion = "production" } } },
                },
            },
            handler = function() end,
        })
        "#,
    )
    .unwrap();
    let handle = host.event_handle();
    let context = makima_lua::CommandArgumentContext {
        command: Arc::from("/deploy"),
        plugin: Arc::from("completion_plugin"),
        args: "sta".into(),
        arg: "sta".into(),
        index: 0,
        mode: "build".into(),
        session: 4,
        generation: 6,
        command_generation: host
            .event_handle()
            .command_generation_for_test("completion_plugin", "/deploy"),
        argument_name: None,
        argument_kind: None,
        preceding_arguments: Arc::from([]),
    };
    let items = handle
        .collect_command_argument_items(context.clone(), makima_agent::CancelToken::none())
        .unwrap()
        .recv_timeout(HANG_GUARD)
        .unwrap();
    assert_eq!(items[0].insertion, "staging");

    let item = items[0].clone();
    let notices = host.ui_action_rx();
    let mut messages = Vec::new();
    for (event, item) in [
        (
            makima_lua::CommandArgumentLifecycle::Highlight,
            Some(item.clone()),
        ),
        (makima_lua::CommandArgumentLifecycle::Accept, Some(item)),
        (makima_lua::CommandArgumentLifecycle::Cancel, None),
    ] {
        handle.command_argument_lifecycle(
            context.clone(),
            event,
            item,
            makima_agent::CancelToken::none(),
        );
        match notices.recv_timeout(HANG_GUARD).unwrap() {
            makima_lua::UiAction::Notice { text: message, .. } => messages.push(message),
            _ => panic!("expected a notice"),
        }
    }
    assert_eq!(
        messages,
        ["highlight:4:6:staging", "accept:staging", "cancel:/deploy"]
    );

    let static_items = handle
        .collect_command_argument_items(
            makima_lua::CommandArgumentContext {
                command: Arc::from("/static"),
                plugin: Arc::from("completion_plugin"),
                args: String::new(),
                arg: String::new(),
                index: 0,
                mode: "build".into(),
                session: 8,
                generation: 1,
                command_generation: host
                    .event_handle()
                    .command_generation_for_test("completion_plugin", "/static"),
                argument_name: None,
                argument_kind: None,
                preceding_arguments: Arc::from([]),
            },
            makima_agent::CancelToken::none(),
        )
        .unwrap()
        .recv_timeout(HANG_GUARD)
        .unwrap();
    assert_eq!(static_items[0].insertion, "production");
}

#[test]
fn dropping_command_completion_session_runs_lua_cancel_hook() {
    const CANCEL_FLASH: &str = "cancelled:/deploy";
    let host = PluginHost::new(BUNDLE, fresh_registry()).unwrap();
    host.load_source(
        "completion_drop_plugin",
        r#"
        makima.api.register_command({
            name = "/deploy",
            tui_only = false,
            arguments = { { name = "value", type = "string", completion = {
                get_items = function() return {{ label = "stage", insertion = "staging" }} end,
                on_cancel = function(ctx) makima.notify("cancelled:" .. ctx.command) end,
            } } },
            handler = function() end,
        })
        "#,
    )
    .unwrap();
    let registry = host.command_registry();
    let target = registry.bind_target(
        makima_commands::TargetCapabilities::ALL,
        Arc::new(FakeCommandHost),
    );
    let command = registry.resolve_for(&target, "/deploy").unwrap();
    let session = registry.open_completion(command, target.id()).unwrap();
    let result =
        smol::block_on(session.complete(Arc::from("sta"), Arc::from("sta"), 0, Arc::from("build")));
    assert!(matches!(
        result,
        makima_commands::CompletionResult::Items(_)
    ));
    let notices = host.ui_action_rx();

    drop(session);

    assert!(matches!(
        notices.recv_timeout(HANG_GUARD).unwrap(),
        makima_lua::UiAction::Notice { text: message, .. } if message == CANCEL_FLASH
    ));
}

#[test]
fn reloaded_command_does_not_receive_old_completion_cancel() {
    let host = PluginHost::new(BUNDLE, fresh_registry()).unwrap();
    host.load_source(
        "completion_reload_plugin",
        r#"
        makima.api.register_command({
            name = "/deploy",
            tui_only = false,
            arguments = {{ name = "value", type = "string", completion = { items = {{ label = "stage", insertion = "staging" }} } }},
            handler = function() end,
        })
        "#,
    )
    .unwrap();

    let registry = host.command_registry();
    let target = registry.bind_target(
        makima_commands::TargetCapabilities::ALL,
        Arc::new(FakeCommandHost),
    );
    let command = registry.resolve_for(&target, "/deploy").unwrap();
    let session = registry.open_completion(command, target.id()).unwrap();
    assert!(matches!(
        smol::block_on(
            session.complete(Arc::from("sta"), Arc::from("sta"), 0, Arc::from("build"),)
        ),
        makima_commands::CompletionResult::Items(_)
    ));
    let notices = host.ui_action_rx();

    host.load_source(
        "completion_reload_plugin",
        r#"
        makima.api.register_command({
            name = "/deploy",
            tui_only = false,
            arguments = {{ name = "value", type = "string", completion = {
                items = {{ label = "stage", insertion = "staging" }},
                on_cancel = function() makima.notify("new-generation") end,
            }}},
            handler = function() end,
        })
        "#,
    )
    .unwrap();

    drop(session);
    assert!(notices.try_recv().is_err());
}

#[test]
fn command_completion_timeout_returns_empty_and_keeps_host_live() {
    let host = PluginHost::new(BUNDLE, fresh_registry()).unwrap();
    host.load_source(
        "slow_completion",
        r#"
        makima.api.register_command({
            name = "/slow",
            tui_only = false,
            arguments = { { name = "value", type = "string", optional = true, completion = {
                get_items = function()
                    while true do end
                end,
            } } },
            handler = function() makima.notify("recovered") end,
        })
        "#,
    )
    .unwrap();
    let handle = host.event_handle();
    let items = handle
        .collect_command_argument_items(
            makima_lua::CommandArgumentContext {
                command: Arc::from("/slow"),
                plugin: Arc::from("slow_completion"),
                args: String::new(),
                arg: String::new(),
                index: 0,
                mode: "build".into(),
                session: 1,
                generation: 1,
                command_generation: host
                    .event_handle()
                    .command_generation_for_test("slow_completion", "/slow"),
                argument_name: None,
                argument_kind: None,
                preceding_arguments: Arc::from([]),
            },
            makima_agent::CancelToken::none(),
        )
        .unwrap()
        .recv_timeout(HANG_GUARD)
        .expect("completion timeout did not reply");
    assert!(items.is_empty());

    let notices = host.ui_action_rx();
    run_command(&host.command_registry(), "/slow", 0, None)
        .recv_timeout(HANG_GUARD)
        .expect("timed-out completion stopped the Lua host")
        .expect("command handler should succeed");
    assert!(matches!(
        notices.recv_timeout(HANG_GUARD),
        Ok(makima_lua::UiAction::Notice { text: message, .. }) if message == "recovered"
    ));
}

#[test]
fn omitted_arguments_publish_empty_typed_schema() {
    let host = PluginHost::new(BUNDLE, fresh_registry()).unwrap();
    host.load_source(
        "empty_arguments",
        r#"makima.api.register_command({ name = "/test", tui_only = false, handler = function() end })"#,
    )
    .unwrap();

    assert!(matches!(
        &command_snapshot(&host).commands()[0].spec().arguments,
        makima_commands::CommandArguments::Positional(arguments) if arguments.is_empty()
    ));
}

#[test_case::test_case("a  b c", "a  b c|nil|nil" ; "raw_text_preserves_whitespace")]
#[test_case::test_case("", "|nil|nil" ; "empty_args")]
fn command_handler_receives_raw_args_without_typed_fields(args: &str, expected_notice: &str) {
    let host = PluginHost::new(BUNDLE, fresh_registry()).unwrap();
    host.load_source(
        "p",
        r#"
        makima.api.register_command({
            name = "/echo",
            tui_only = false,
            arguments = { raw = true },
            handler = function(opts)
                makima.notify(opts.args .. "|" .. tostring(opts.fargs) .. "|" .. tostring(opts.values))
            end,
        })
        "#,
    )
    .unwrap();
    let rx = host.ui_action_rx();
    let echoed = run_command(&host.command_registry(), &format!("/echo {args}"), 0, None);

    let action = rx
        .recv_timeout(HANG_GUARD)
        .expect("command handler did not run");
    assert!(
        matches!(action, makima_lua::UiAction::Notice { text: msg, .. } if msg == expected_notice)
    );
    assert_eq!(echoed.recv_timeout(HANG_GUARD).unwrap(), Ok(()));
}

const COPY_COMMAND_PLUGIN: &str = r#"
    makima.api.register_command({
        name = "/copy",
        tui_only = false,
        arguments = {
            { name = "source", type = "file" },
            { name = "destination", type = "directory" },
            { name = "policy", type = "enum", choices = { "overwrite", "skip" }, optional = true },
        },
        handler = function(opts)
            local policy = opts.values.policy
            if type(policy) == "table" then
                policy = table.concat(policy, ",")
            end
            makima.notify(opts.values.source .. "|" .. opts.values.destination .. "|" .. (policy or ""))
        end,
    })
    "#;

#[test]
fn typed_copy_command_dispatches_through_registry_and_decodes_values() {
    let tool_registry = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&tool_registry)).unwrap();
    host.load_source("copy", COPY_COMMAND_PLUGIN).unwrap();
    let command_registry = host.command_registry();
    let target = command_registry.bind_target(
        makima_commands::TargetCapabilities::ALL,
        Arc::new(FakeCommandHost),
    );
    let actions = host.ui_action_rx();

    let outcome = smol::block_on(
        command_registry.dispatch_input(&target, "/copy src/main.rs build overwrite".into()),
    );

    assert!(matches!(
        outcome,
        makima_commands::InputDispatch::Dispatched(makima_commands::CommandOutcome::Completed)
    ));
    assert!(matches!(
        actions
            .recv_timeout(HANG_GUARD)
            .expect("copy command handler did not run"),
        makima_lua::UiAction::Notice { text: message, .. }
            if message == "src/main.rs|build|overwrite"
    ));
}

const COPY_DESTINATION_PLUGIN: &str = r#"
    makima.api.register_command({
        name = "/copy",
        tui_only = false,
        arguments = {
            { name = "source", type = "file" },
            { name = "destination", type = "directory", completion = {
                mode = "replace",
                get_items = function(ctx)
                    return { { label = ctx.values.source .. ":override", insertion = "override" } }
                end,
            } },
            { name = "policy", type = "enum", choices = { "overwrite", "skip" }, optional = true },
        },
        handler = function(opts)
            makima.notify("ran")
        end,
    })
    "#;

#[test]
fn copy_destination_override_provider_sees_preceding_value() {
    let tool_registry = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&tool_registry)).unwrap();
    host.load_source("copy", COPY_DESTINATION_PLUGIN).unwrap();
    let command_registry = host.command_registry();
    let target = command_registry.bind_target(
        makima_commands::TargetCapabilities::ALL,
        Arc::new(FakeCommandHost),
    );

    let command = command_registry
        .resolve_for(&target, "/copy")
        .expect("copy command registered");
    let session = command_registry
        .open_completion_with_defaults(
            command,
            target.id(),
            makima_commands::CompletionProviders::default(),
            Arc::from("/tmp"),
        )
        .unwrap();
    let result = smol::block_on(session.complete_input(makima_commands::CompletionInput {
        arguments: Arc::from("src/main.rs dest"),
        argument: Arc::from("dest"),
        argument_index: 1,
        argument_range: Some(14..18),
        mode: Arc::from("default"),
    }));
    let makima_commands::CompletionResult::Items(items) = result else {
        panic!("expected completion items");
    };
    let items: Vec<_> = items
        .into_iter()
        .map(|candidate| candidate.item().insertion.to_string())
        .collect();
    assert!(
        items.iter().any(|insertion| insertion == "override"),
        "destination override provider must expose items; got {items:?}"
    );
    assert!(
        items.iter().all(|insertion| !insertion.starts_with('/')),
        "replace policy must not extend with directory defaults; got {items:?}"
    );
}

#[test_case::test_case("/copy src/main.rs build reject" ; "invalid_enum")]
#[test_case::test_case("/copy src/main.rs" ; "missing_destination")]
fn invalid_typed_copy_input_does_not_execute(input: &str) {
    let tool_registry = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&tool_registry)).unwrap();
    host.load_source("copy", COPY_COMMAND_PLUGIN).unwrap();
    let command_registry = host.command_registry();
    let target = command_registry.bind_target(
        makima_commands::TargetCapabilities::ALL,
        Arc::new(FakeCommandHost),
    );
    let actions = host.ui_action_rx();

    let outcome = smol::block_on(command_registry.dispatch_input(&target, input.into()));

    assert!(matches!(
        outcome,
        makima_commands::InputDispatch::Dispatched(makima_commands::CommandOutcome::Failed(
            makima_commands::CommandError::TypedArguments { .. }
        ))
    ));
    assert!(matches!(
        actions.try_recv(),
        Err(flume::TryRecvError::Empty)
    ));
}

const RUN_COMMAND_NO_ACTION: &str = "run_command did not reach the frontend runner";

const RUN_COMMAND_EVENT: &str = "RunCommandProbe";

/// An autocmd asks for `/cd ~/src` and shows the `ok, err` pair the
/// frontend's runner gives back. A callback outside any command runs at depth
/// 0 and asks for depth 1, so a chain of aliases keeps counting toward the cap.
#[test_case::test_case(Ok(()), "true|nil" ; "dispatched")]
#[test_case::test_case(Err("unknown command".into()), "nil|unknown command" ; "rejected")]
fn run_command_goes_to_the_frontend_runner(reply: Result<(), String>, expected_notice: &str) {
    let host = PluginHost::new(BUNDLE, fresh_registry()).unwrap();
    let (runs_tx, runs) = flume::unbounded();
    let manager = install_command_root(
        &host,
        Arc::new(move |cmdline, depth, _| {
            runs_tx.send((cmdline, depth)).unwrap();
            let reply = reply.clone();
            Box::pin(async move { reply })
        }),
    );
    host.load_source(
        "p",
        &format!(
            r#"
            makima.api.create_autocmd("{RUN_COMMAND_EVENT}", {{ callback = function(_, ctx)
                local ok, err = makima.api.run_command(ctx, "  //cd ~/src  ")
                makima.notify(tostring(ok) .. "|" .. tostring(err))
            end }})
            "#
        ),
    )
    .unwrap();
    let rx = host.ui_action_rx();
    host.event_handle()
        .fire_agent_autocmd(RUN_COMMAND_EVENT, manager.root().unwrap(), json!({}));

    let (cmdline, depth) = runs.recv_timeout(HANG_GUARD).expect(RUN_COMMAND_NO_ACTION);
    assert_eq!((cmdline.as_str(), depth), ("/cd ~/src", 1));
    let action = rx.recv_timeout(HANG_GUARD).expect(RUN_COMMAND_NO_ACTION);
    assert!(
        matches!(action, makima_lua::UiAction::Notice { text: msg, .. } if msg == expected_notice)
    );
}

/// `/go` nests `makima.api.run_command(ctx, "/bogus")` from inside a real command
/// invocation (dispatched through the registry, so the handler runs with an
/// invocation context): the nested dispatch rejects the unknown command
/// without touching the UI.
#[test]
fn nested_run_command_strips_extra_leading_slashes() {
    let host = PluginHost::new(BUNDLE, fresh_registry()).unwrap();
    host.load_source(
        "p",
        r#"
        makima.api.register_command({
            name = "/target",
            tui_only = false,
            arguments = { raw = true, required = true },
            handler = function(opts)
                makima.notify("target|" .. opts.args)
            end,
        })
        makima.api.register_command({
            name = "/go",
            tui_only = false,
            handler = function(_, ctx)
                local ok, err = makima.api.run_command(ctx, "  //target value  ")
                makima.notify(tostring(ok) .. "|" .. tostring(err))
            end,
        })
        "#,
    )
    .unwrap();
    let registry = host.command_registry();
    let target = registry.bind_target(
        makima_commands::TargetCapabilities::ALL,
        Arc::new(FakeCommandHost),
    );
    let rx = host.ui_action_rx();

    smol::block_on(registry.dispatch_input(&target, "/go".into()));

    let messages: Vec<String> = (0..2)
        .map(|_| {
            let action = rx
                .recv_timeout(HANG_GUARD)
                .expect("nested run_command did not finish");
            let makima_lua::UiAction::Notice { text: message, .. } = action else {
                panic!("nested run_command emitted an unexpected UI action");
            };
            message
        })
        .collect();
    assert!(messages.iter().any(|message| message == "target|value"));
    assert!(messages.iter().any(|message| message == "true|nil"));
}

#[test]
fn nested_run_command_reports_recursion_limit() {
    let host = PluginHost::new(BUNDLE, fresh_registry()).unwrap();
    host.load_source(
        "p",
        r#"
        makima.api.register_command({
            name = "/cycle",
            tui_only = false,
            handler = function(_, ctx)
                local ok, err = makima.api.run_command(ctx, "/cycle")
                if not ok then
                    makima.notify(err)
                end
            end,
        })
        "#,
    )
    .unwrap();
    let registry = host.command_registry();
    let target = registry.bind_target(
        makima_commands::TargetCapabilities::ALL,
        Arc::new(FakeCommandHost),
    );
    let rx = host.ui_action_rx();

    smol::block_on(registry.dispatch_input(&target, "/cycle".into()));

    let action = rx
        .recv_timeout(HANG_GUARD)
        .expect("recursive run_command did not report an error");
    assert!(
        matches!(action, makima_lua::UiAction::Notice { text: msg, .. } if msg == "maximum command recursion depth exceeded")
    );
}

#[test]
fn nested_run_command_rejects_unknown_command() {
    let host = PluginHost::new(BUNDLE, fresh_registry()).unwrap();
    host.load_source(
        "p",
        r#"
        makima.api.register_command({
            name = "/go",
            tui_only = false,
            handler = function(_, ctx)
                local ok, err = makima.api.run_command(ctx, "/bogus")
                makima.notify(tostring(ok) .. "|" .. tostring(err))
            end,
        })
        "#,
    )
    .unwrap();
    let registry = host.command_registry();
    let target = registry.bind_target(
        makima_commands::TargetCapabilities::ALL,
        Arc::new(FakeCommandHost),
    );
    let rx = host.ui_action_rx();

    smol::block_on(registry.dispatch_input(&target, "/go".into()));

    let action = rx
        .recv_timeout(HANG_GUARD)
        .expect("nested run_command sent no notice of its result");
    assert!(
        matches!(action, makima_lua::UiAction::Notice { text: msg, .. } if msg == "nil|unknown command")
    );
}

#[test_case::test_case(r#"return "done""#, "true|nil|done"; "a reply")]
#[test_case::test_case("", "true|nil|nil"; "no reply")]
#[test_case::test_case(r#"error("broken", 0)"#, "nil|command failed: broken|nil"; "an error")]
fn nested_run_command_returns_the_reply_of_the_command(inner: &str, expected: &str) {
    let host = PluginHost::new(BUNDLE, fresh_registry()).unwrap();
    host.load_source(
        "p",
        &format!(
            r#"
            makima.api.register_command({{
                name = "/inner", tui_only = false,
                handler = function() {inner} end,
            }})
            makima.api.register_command({{
                name = "/outer", tui_only = false,
                handler = function(_, ctx)
                    local ok, err, reply = makima.api.run_command(ctx, "/inner")
                    makima.notify(tostring(ok) .. "|" .. tostring(err) .. "|" .. tostring(reply))
                end,
            }})
            "#
        ),
    )
    .unwrap();
    let notices = host.ui_action_rx();
    run_command(&host.command_registry(), "/outer", 0, None)
        .recv_timeout(HANG_GUARD)
        .unwrap()
        .unwrap();
    let Ok(makima_lua::UiAction::Notice { text, .. }) = notices.recv_timeout(HANG_GUARD) else {
        panic!("/outer sent no notice of the result");
    };
    assert_eq!(text, expected);
}

#[test_case::test_case(
    r#"makima.api.register_command({ name = "", handler = function() end })"#,
    "non-empty" ; "empty_name"
)]
#[test_case::test_case(
    r#"makima.api.register_command({ name = "/test", tui_only = false, description = "no handler" })"#,
    "handler" ; "missing_handler"
)]
#[test_case::test_case(
    r#"makima.api.register_command({ name = "/test", tui_only = false, nargs = -1, handler = function() end })"#,
    "unsupported field 'nargs'" ; "negative_nargs"
)]
#[test_case::test_case(
    r#"makima.api.register_command({ name = "/test", tui_only = false, nargs = 2, handler = function() end })"#,
    "unsupported field 'nargs'" ; "nargs_two"
)]
#[test_case::test_case(
    r#"makima.api.register_command({ name = "/test", tui_only = false, nargs = "!", handler = function() end })"#,
    "unsupported field 'nargs'" ; "unknown_string_nargs"
)]
#[test_case::test_case(
    r#"makima.api.register_command({ name = "/test", handler = function() end })"#,
    "tui_only" ; "missing_tui_only"
)]
#[test_case::test_case(
    r#"makima.api.register_command({ name = "/test", tui_only = "yes", handler = function() end })"#,
    "tui_only" ; "invalid_tui_only"
)]
#[test_case::test_case(
    r#"makima.api.register_command({ name = "/test", tui_only = false, argument_hint = "[x]", handler = function() end })"#,
    "unsupported field 'argument_hint'" ; "removed_argument_hint"
)]
#[test_case::test_case(
    r#"makima.api.register_command({ name = "/test", tui_only = false, arguments = { raw = true, completion = { items = {} } }, handler = function() end })"#,
    "requires a non-empty 'name'" ; "unnamed_raw_completion"
)]
#[test_case::test_case(
    r#"makima.api.register_command({ name = "/test", tui_only = false, arguments = { raw = true, name = "text", completion = { mode = "disabled", items = {} } }, handler = function() end })"#,
    "mode must be \"replace\"" ; "disabled_raw_completion"
)]
#[test_case::test_case(
    r#"makima.api.register_command({ name = "/test", tui_only = false, arguments = { raw = true, name = "text", completion = { mode = "extend", items = {} } }, handler = function() end })"#,
    "mode must be \"replace\"" ; "extended_raw_completion"
)]
#[test_case::test_case(
    r#"makima.api.register_command({ name = "/test", tui_only = false, arguments = { [2] = { name = "value", type = "string" } }, handler = function() end })"#,
    "array of argument tables" ; "sparse_arguments"
)]
#[test_case::test_case(
    r#"makima.api.register_command({ name = "/test", tui_only = false, arguments = { { name = "mode", type = "enum", choices = { [1] = "fast", extra = "safe" } } }, handler = function() end })"#,
    "array of strings" ; "keyed_enum_choices"
)]
#[test_case::test_case(
    r#"makima.api.register_command({ name = "/test", tui_only = false, arguments = { { name = "value", type = "string" } }, argument_completion = { [2] = {} }, handler = function() end })"#,
    "unsupported field 'argument_completion'" ; "sparse_argument_completion"
)]
#[test_case::test_case(
    r#"makima.api.register_command({ name = "/test", tui_only = false, arguments = { { name = "value", type = "string", completion = { items = {} } } }, argument_completion = { {} }, handler = function() end })"#,
    "unsupported field 'argument_completion'" ; "completion_sources_conflict"
)]
fn register_command_validation_rejects(src: &str, expected_err: &str) {
    let reg = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
    let err = host
        .load_source("bad_cmd", src)
        .expect_err("expected validation error");
    assert!(matches!(err, PluginError::Lua { .. }));
    assert!(err.to_string().contains(expected_err), "got: {err}");
}

#[test]
fn failed_command_reregistration_preserves_previous_generation() {
    let registry = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&registry)).unwrap();
    host.load_source(
        "stable_cmd",
        r#"
        makima.api.register_command({
            name = "/stable",
            tui_only = false,
            handler = function() makima.notify("stable") end,
        })
        local ok = pcall(makima.api.register_command, {
            name = "/stable",
            tui_only = false,
            arguments = {
                { name = "value", type = "string", completion = {
                    get_items = function() return {} end,
                    on_accept = true,
                } },
            },
            handler = function() makima.notify("replacement") end,
        })
        assert(not ok)
        "#,
    )
    .unwrap();
    let commands = host.command_registry();
    let target = commands.bind_target(
        makima_commands::TargetCapabilities::ALL,
        Arc::new(FakeCommandHost),
    );
    let actions = host.ui_action_rx();

    smol::block_on(commands.dispatch_input(&target, "/stable".into()));

    assert!(matches!(
        actions.recv_timeout(HANG_GUARD).unwrap(),
        makima_lua::UiAction::Notice { text: message, .. } if message == "stable"
    ));
}

#[test]
fn reload_replaces_commands() {
    let reg = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
    host.load_source(
        "reload_cmd",
        r#"makima.api.register_command({ name = "/v1", tui_only = false, handler = function() end })"#,
    )
    .unwrap();

    host.load_source(
        "reload_cmd",
        r#"makima.api.register_command({ name = "/v2", tui_only = false, handler = function() end })"#,
    )
    .unwrap();
    let snapshot = command_snapshot(&host);
    assert_eq!(snapshot.commands().len(), 1);
    assert_eq!(snapshot.commands()[0].spec().name.as_ref(), "/v2");
}

#[test]
fn unload_clears_commands() {
    let reg = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
    host.load_source(
        "cmd_only",
        r#"makima.api.register_command({ name = "/bye", tui_only = false, handler = function() end })"#,
    )
    .unwrap();
    assert_eq!(command_snapshot(&host).commands().len(), 1);

    host.unload("cmd_only").unwrap();
    assert!(command_snapshot(&host).commands().is_empty());
}

#[test]
fn sessions_plugin_registers_commands() {
    let (_reg, host) = builtins_host();
    let snapshot = command_snapshot(&host);
    let names: Vec<&str> = snapshot
        .commands()
        .iter()
        .map(|c| c.spec().name.as_ref())
        .collect();
    assert!(
        names.contains(&"/sessions"),
        "missing /sessions in {names:?}"
    );
    assert!(names.contains(&"/rename"), "missing /rename in {names:?}");
}

/// Every command in a chain needs its own scope, otherwise one allow rule
/// covers commands nobody approved. The redirect case is the one that used to
/// slip: tree-sitter hangs a trailing `2>&1` off the whole chain, so the chain
/// arrived as a single scope starting with `cd `, and a `cd *` rule took it.
#[test_case::test_case(
    "cd /tmp && cargo check 2>&1 | tail -3",
    &["cd /tmp", "cargo check 2>&1", "tail -3"]
    ; "chain_with_redirect_and_pipe"
)]
#[test_case::test_case(
    "ls\n# a note\npwd",
    &["ls", "pwd"]
    ; "comments_are_not_scopes"
)]
#[test_case::test_case(
    "if [ -f x ]; then rm x; fi",
    &["if [ -f x ]; then rm x; fi"]
    ; "block_stays_one_scope"
)]
#[test_case::test_case(
    "cd /tmp && > log",
    &["cd /tmp", "> log"]
    ; "bodiless_redirect_is_its_own_scope"
)]
fn bash_permission_scopes_split_per_command(command: &str, expected: &[&str]) {
    let (reg, _host) = builtins_host();

    let input = serde_json::json!({ "command": command });
    let entry = reg.get("bash").expect("bash registered");
    let inv = entry.tool.parse(&input).expect("parse failed");
    let scopes =
        smol::block_on(inv.permission_scopes(None)).expect("permission_scopes returned None");

    assert!(!scopes.force_prompt, "command: {command}");
    assert_eq!(scopes.scopes, expected, "command: {command}");
}

/// Only guards against hangs; generous so a loaded runner cannot trip it.
const HOST_REPLY_TIMEOUT: Duration = Duration::from_secs(30);

/// Host roundtrips block the caller on their reply, so a wedged Lua thread
/// never surfaces as a timeout the caller can observe; it just hangs the
/// suite. Run the roundtrip on a helper thread and fail on a bounded wait
/// instead.
fn host_roundtrip_bounded(
    guard: makima_lua::test_support::PluginHostGuard,
    run: impl FnOnce(&makima_lua::PluginHost) -> Result<(), makima_lua::PluginError> + Send + 'static,
) -> makima_lua::test_support::PluginHostGuard {
    const ROUNDTRIP_TIMEOUT_MSG: &str = "host roundtrip timed out";
    let (tx, rx) = flume::bounded(1);
    std::thread::spawn(move || {
        let result = run(guard.host());
        let _ = tx.send((result, guard));
    });
    let (result, guard) = rx
        .recv_timeout(HOST_REPLY_TIMEOUT)
        .unwrap_or_else(|_| panic!("{ROUNDTRIP_TIMEOUT_MSG}"));
    result.unwrap();
    guard
}

/// `makima --continue` fires `SessionPickerRequested` at startup. The
/// callback must defer into the command seam instead of suspending async UI
/// roundtrips inside the synchronous autocmd dispatch, or the host wedges
/// with an empty, unresponsive picker.
#[test]
fn session_picker_requested_autocmd_does_not_wedge_host() {
    let (_handle, guard) = makima_lua::test_support::spawn_host_for_tests(BUNDLE, &["sessions"]);
    let actions = guard.host().ui_action_rx();
    // Firing the event must return promptly instead of suspending the dispatch.
    let guard = host_roundtrip_bounded(guard, |host| {
        host.load_source("fire", "makima.api.exec_autocmds('SessionPickerRequested')")
    });
    let picker = SessionsPicker::load(&actions);
    // The host request loop must still serve work while the picker waits.
    let _guard = host_roundtrip_bounded(guard, |host| {
        host.load_source("probe", "local still_alive = true")
    });
    picker.close("esc");
}

/// The autocmd callback is its own deadline-free task, so it opens the
/// picker itself; a silent no-op autocmd would never open a window.
#[test]
fn session_picker_requested_opens_the_picker() {
    let (handle, guard) = makima_lua::test_support::spawn_host_for_tests(BUNDLE, &["sessions"]);
    let actions = guard.host().ui_action_rx();
    handle.fire_autocmd("SessionPickerRequested", json!({}));
    let picker = SessionsPicker::load(&actions);
    picker.wait_for_unfiltered_rows();
    picker.close("esc");
}

/// Starts {input}; the command completes once its picker closes.
fn dispatch_sessions_command(host: &PluginHost, input: &str) -> smol::Task<InputDispatch> {
    let registry = host.command_registry();
    let target = registry.bind_target(TargetCapabilities::ALL, Arc::new(FakeCommandHost));
    let dispatch = registry.dispatch_input(&target, input.into());
    smol::spawn(dispatch)
}

fn assert_completed(dispatch: smol::Task<InputDispatch>) {
    assert!(matches!(
        smol::block_on(dispatch),
        InputDispatch::Dispatched(CommandOutcome::Completed)
    ));
}

fn next_picker_action(actions: &flume::Receiver<UiAction>) -> UiAction {
    actions
        .recv_timeout(HOST_REPLY_TIMEOUT)
        .expect(PICKER_ACTION_TIMEOUT)
}

fn reply_picker_sessions(actions: &flume::Receiver<UiAction>, expected: SessionRequest) {
    let UiAction::Session { req, reply_tx } = next_picker_action(actions) else {
        panic!("expected a sessions picker storage request");
    };
    let rows = match (expected, req) {
        (SessionRequest::Live, SessionRequest::Live) => json!([{
            "id": "1111114bZ6BZRUqUqZep",
            "title": PICKER_OTHER_TITLE,
            "status": "idle",
            "focused": true,
            "open_elsewhere": false,
            "updated_at": 1_700_000_000,
            "message_count": 2,
        }]),
        (SessionRequest::List, SessionRequest::List) => json!([{
            "id": "1111114bZ6BZRUqUqZeq",
            "title": PICKER_MATCH_TITLE,
            "status": "idle",
            "focused": false,
            "open_elsewhere": false,
            "updated_at": 1_700_000_001,
            "message_count": 4,
        }]),
        _ => panic!("unexpected sessions picker storage request"),
    };
    reply_tx.send(Ok(rows)).unwrap();
}

struct SessionsPicker {
    buf: Arc<SharedBuf>,
    event_tx: flume::Sender<WinEvent>,
    cmd_rx: flume::Receiver<WinCommand>,
}

impl SessionsPicker {
    fn load(actions: &flume::Receiver<UiAction>) -> Self {
        let UiAction::OpenWin {
            buf,
            config,
            focus,
            event_tx,
            cmd_rx,
            ..
        } = next_picker_action(actions)
        else {
            panic!("sessions command did not open a window");
        };
        assert_eq!(config.title, PICKER_TITLE);
        assert!(focus);
        let picker = Self {
            buf,
            event_tx,
            cmd_rx,
        };
        reply_picker_sessions(actions, SessionRequest::Live);
        picker.wait_for_render(|text| text.contains(PICKER_LOADING_HINT));
        reply_picker_sessions(actions, SessionRequest::List);
        reply_picker_sessions(actions, SessionRequest::Live);
        picker
    }

    fn wait_for_render(&self, predicate: impl Fn(&str) -> bool) {
        let deadline = Instant::now() + HOST_REPLY_TIMEOUT;
        loop {
            let command = self
                .cmd_rx
                .recv_deadline(deadline)
                .expect(PICKER_RENDER_TIMEOUT);
            match command {
                WinCommand::SetCursor(_) if predicate(&self.buf.take().text()) => return,
                WinCommand::Close => panic!("sessions picker closed before rendering"),
                _ => {}
            }
        }
    }

    fn wait_for_unfiltered_rows(&self) {
        self.wait_for_render(|text| {
            text.lines()
                .next()
                .is_some_and(|line| line.trim() == PICKER_FILTER_PREFIX)
                && text.contains(PICKER_MATCH_TITLE)
                && text.contains(PICKER_OTHER_TITLE)
                && !text.contains(PICKER_LOADING_HINT)
        });
    }

    fn key(&self, key: &str) {
        self.event_tx
            .send(WinEvent::Key { key: key.into() })
            .unwrap();
    }

    fn close(&self, key: &str) {
        self.key(key);
        let deadline = Instant::now() + HOST_REPLY_TIMEOUT;
        loop {
            if matches!(
                self.cmd_rx
                    .recv_deadline(deadline)
                    .expect(PICKER_CLOSE_TIMEOUT),
                WinCommand::Close
            ) {
                return;
            }
        }
    }
}

#[test_case::test_case("/sessions", "esc"; "omitted_query_escape")]
#[test_case::test_case("/sessions", "ctrl+c"; "omitted_query_control_c")]
#[test_case::test_case("/sessions \"\"", "esc"; "empty_query_escape")]
#[test_case::test_case("/sessions \"\"", "ctrl+c"; "empty_query_control_c")]
fn sessions_command_initializes_closes_and_reopens(input: &str, close_key: &str) {
    let (_handle, guard) = makima_lua::test_support::spawn_host_for_tests(BUNDLE, &["sessions"]);
    let actions = guard.host().ui_action_rx();
    let dispatch = dispatch_sessions_command(guard.host(), input);
    let first = SessionsPicker::load(&actions);
    first.wait_for_unfiltered_rows();
    first.close(close_key);
    assert_completed(dispatch);
    let dispatch = dispatch_sessions_command(guard.host(), input);
    let second = SessionsPicker::load(&actions);
    assert!(!Arc::ptr_eq(&first.buf, &second.buf));
    second.wait_for_unfiltered_rows();
    second.close(close_key);
    assert_completed(dispatch);
}

#[test_case::test_case(PICKER_QUERY)]
fn sessions_command_query_filters_and_escape_clears(query: &str) {
    let (_handle, guard) = makima_lua::test_support::spawn_host_for_tests(BUNDLE, &["sessions"]);
    let actions = guard.host().ui_action_rx();
    let dispatch =
        dispatch_sessions_command(guard.host(), &format!("{PICKER_COMMAND} \"{query}\""));
    let picker = SessionsPicker::load(&actions);
    let filter = format!("{PICKER_FILTER_PREFIX} {query}");
    picker.wait_for_render(|text| {
        text.lines()
            .next()
            .is_some_and(|line| line.trim() == filter)
            && text.contains(PICKER_MATCH_TITLE)
            && !text.contains(PICKER_OTHER_TITLE)
            && !text.contains(PICKER_LOADING_HINT)
    });
    picker.key("esc");
    picker.wait_for_unfiltered_rows();
    picker.close("esc");
    assert_completed(dispatch);
}

#[test_case::test_case("esc")]
#[test_case::test_case("ctrl+c")]
fn sessions_keybind_initializes_and_closes(close_key: &str) {
    let (handle, guard) = makima_lua::test_support::spawn_host_for_tests(BUNDLE, &["sessions"]);
    let actions = guard.host().ui_action_rx();
    let keymaps = guard.host().keymap_reader().load();
    let entry = keymaps
        .entries
        .iter()
        .find(|entry| {
            entry.key == KeyCode::Char('p')
                && entry.modifiers == KeyModifiers::CONTROL
                && entry.plugin.as_ref() == "sessions"
        })
        .expect("bundled sessions Ctrl+P keybind is missing");
    assert!(handle.run_keybind_callback(entry.id, None));
    let picker = SessionsPicker::load(&actions);
    picker.wait_for_unfiltered_rows();
    picker.close(close_key);
}

const SESSION_MUTATION_PLUGIN: &str = r#"
makima.api.register_tool({
    name = "mutate_session",
    description = "calls one makima.session function",
    schema = {
        type = "object",
        properties = { call = { type = "string" }, session = { type = "string" } },
        required = { "call", "session" },
    },
    handler = function(input)
        local calls = {
            set_title = function() return makima.session.set_title({ id = input.session, title = "t" }) end,
            new = function() return makima.session.new() end,
            focus = function() return makima.session.focus(input.session) end,
            delete = function() return makima.session.delete(input.session) end,
            hand_over = function() return makima.session.hand_over() end,
            read = function() return makima.session.read({}) end,
            messages = function() return makima.session.messages({ session = input.session }) end,
        }
        local _, err = calls[input.call]()
        return tostring(err)
    end,
})
"#;

#[test_case::test_case("set_title", AgentApiError::DelegatedForeignSession.message() ; "set_title")]
#[test_case::test_case("messages", AgentApiError::DelegatedForeignSession.message() ; "messages")]
#[test_case::test_case("new", AgentApiError::DelegatedSessionLifecycle.message() ; "new")]
#[test_case::test_case("focus", AgentApiError::DelegatedSessionLifecycle.message() ; "focus")]
#[test_case::test_case("delete", AgentApiError::DelegatedSessionLifecycle.message() ; "delete")]
#[cfg_attr(feature = "ukai", test_case::test_case("hand_over", AgentApiError::DelegatedSessionLifecycle.message() ; "hand_over"))]
#[test_case::test_case("read", AgentApiError::SessionRequired.message() ; "read")]
fn tool_handlers_cannot_reach_other_sessions_or_focus(call: &str, expected: &str) {
    let (reg, host) = builtins_host();
    host.load_source("session_mutation", SESSION_MUTATION_PLUGIN)
        .unwrap();
    let out = exec_tool_in_session(
        &reg,
        "mutate_session",
        json!({ "call": call, "session": MakimaId::generate().to_string() }),
        MakimaId::generate(),
    );
    assert_eq!(out, expected);
}

const INPUT_HISTORY_PLUGIN: &str = r#"
makima.api.register_tool({
    name = "use_input_history",
    description = "calls one makima.input_history function",
    schema = {
        type = "object",
        properties = { call = { type = "string" } },
        required = { "call" },
    },
    handler = function(input, ctx)
        local calls = {
            list = function() return makima.input_history.list() end,
            recall = function() return makima.input_history.recall(ctx, 1) end,
            recall_in_front = function() return makima.input_history.recall(nil, 1) end,
            remove = function() return makima.input_history.remove(1) end,
        }
        local _, err = calls[input.call]()
        return tostring(err)
    end,
})
"#;

#[test_case::test_case("list" ; "list")]
#[test_case::test_case("recall" ; "recall")]
#[test_case::test_case("recall_in_front" ; "recall_in_front")]
#[test_case::test_case("remove" ; "remove")]
fn tool_handlers_cannot_use_the_input_history(call: &str) {
    let (reg, host) = builtins_host();
    host.load_source("input_history_tool", INPUT_HISTORY_PLUGIN)
        .unwrap();
    let out = exec_tool_in_session(
        &reg,
        "use_input_history",
        json!({ "call": call }),
        MakimaId::generate(),
    );
    assert_eq!(out, AgentApiError::DelegatedInputHistory.message());
    let asked_the_ui = host.ui_action_rx().try_iter().any(|action| {
        matches!(
            action,
            UiAction::ListInputHistory { .. }
                | UiAction::RecallInputHistory { .. }
                | UiAction::RemoveInputHistory { .. }
        )
    });
    assert!(!asked_the_ui, "a refused call reached the UI");
}

/// Installs an idle root as {host}'s orchestration root whose plugin-requested
/// commands go to {runner}, and returns its manager.
fn install_command_root(host: &PluginHost, runner: CommandRunner) -> AgentManagerHandle {
    let (template, _events, _cancel) = ctx_with_canned_provider();
    let manager = AgentManagerHandle::new(AgentLimits::default()).unwrap();
    let root = smol::block_on(manager.create_root_with_config(
        Some(effective_config(&template)),
        Vec::new(),
        None,
        |_| Ok::<_, String>(Box::new(idle_root()) as Box<dyn ActorBackend>),
    ))
    .unwrap();
    let services = AgentOrchestration::bind_root(TrustedTarget {
        target: root.clone(),
        template,
    });
    services.bind_commands(&root, runner);
    host.event_handle()
        .install_orchestration_services(Arc::new(services));
    host.wait_for_worker_barrier_for_test();
    manager
}

#[test_case::test_case("", 0, &["clear", "pause", "resume"] ; "nothing_typed")]
#[test_case::test_case("pa", 0, &["pause"] ; "verb_prefix")]
#[test_case::test_case("use", 0, &[] ; "objective_resembling_a_verb")]
#[test_case::test_case("ship it", 1, &[] ; "objective_text")]
fn goal_completes_verbs_only_for_the_first_word(arguments: &str, index: usize, expected: &[&str]) {
    let mut plugins = std::collections::HashMap::new();
    plugins.insert(
        "goal".into(),
        makima_config::PluginFileConfig {
            enabled: Some(true),
            ..Default::default()
        },
    );
    let (_registry, host) = builtins_host_with(&PluginsConfig::from_plugins(plugins));
    let registry = host.command_registry();
    let target = registry.bind_target(
        makima_commands::TargetCapabilities::ALL,
        Arc::new(FakeCommandHost),
    );
    let command = registry.resolve_for(&target, "/goal").unwrap();
    let session = registry.open_completion(command, target.id()).unwrap();
    let argument = arguments.rsplit(' ').next().unwrap();
    let result = smol::block_on(session.complete(
        Arc::from(arguments),
        Arc::from(argument),
        index,
        Arc::from("insert"),
    ));
    let makima_commands::CompletionResult::Items(items) = result else {
        panic!("expected completion items, got {result:?}");
    };
    let mut insertions: Vec<_> = items
        .iter()
        .map(|item| item.item().insertion.to_string())
        .collect();
    insertions.sort();
    assert_eq!(insertions, expected);
}
