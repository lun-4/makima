use super::*;
use crate::support::{BUNDLE, SYSTEM_TEMPLATE};
use test_case::test_case;

const SHADOWED_TOOL: &str = "skill";

const EFFICIENT_TOOLS_LABEL: &str = "Most efficient tools: ";

const OFF_TOOL: &str = "insert_lines";

const BATCH_TOOL: &str = "batch";

const CODE_EXECUTION_TOOL: &str = "code_execution";

const REPLACEMENT_PLUGIN: &str = "my_skill";

const REPLACEMENT_DESC: &str = "took the builtin name over";

const ALREADY_CALLED_ERR: &str = "already called";

const UNKNOWN_FIELD_ERR: &str = "unknown field";

#[test_case(
    "makima.setup({ agent = { max_output_lines = 3000 } })",
    |raw| raw.agent.max_output_lines == Some(3000)
    ; "agent_max_output_lines"
)]
#[test_case(
    "makima.setup({ ui = { autocomplete_height = 0.5 } })",
    |raw| raw.ui.autocomplete_height == Some(0.5)
    ; "ui_autocomplete_height"
)]
#[test_case(
    "makima.setup({ agent = { compaction_buffer = 10000 } })",
    |raw| raw.agent.compaction_buffer == Some(makima_config::CompactionBuffer::Tokens(10_000))
    ; "compaction_buffer_tokens"
)]
#[test_case(
    r#"makima.setup({ agent = { compaction_buffer = "15%" } })"#,
    |raw| raw.agent.compaction_buffer == Some(makima_config::CompactionBuffer::Percent(15))
    ; "compaction_buffer_percent"
)]
fn setup_reads_field(lua_src: &str, holds: fn(&makima_config::RawConfig) -> bool) {
    let reg = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
    let raw = host
        .send_run_init_lua(lua_src.to_owned(), "test_init.lua".to_owned(), None)
        .unwrap()
        .expect("expected Some(RawConfig)");
    assert!(holds(&raw));
}

#[test_case(
    "makima.setup({ ui = { splash_animaton = false } })",
    UNKNOWN_FIELD_ERR
    ; "unknown_field"
)]
#[test_case(
    r#"makima.setup({ agent = { max_output_lines = "not a number" } })"#,
    ""
    ; "wrong_type"
)]
#[test_case(
    "makima.setup({ agent = { bash_timeout_secs = 120 } })",
    UNKNOWN_FIELD_ERR
    ; "moved_plugin_option"
)]
#[test_case(
    r#"makima.setup({ provider = { allowed_models = "anthropic/*" } })"#,
    ""
    ; "model_policy_wrong_type"
)]
fn setup_rejects_bad_input(lua_src: &str, expected_substr: &str) {
    let reg = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
    let err = host
        .send_run_init_lua(lua_src.to_owned(), "test_init.lua".to_owned(), None)
        .expect_err("expected error");
    assert!(matches!(err, PluginError::Lua { .. }), "got: {err}");
    if !expected_substr.is_empty() {
        assert!(err.to_string().contains(expected_substr), "got: {err}");
    }
}

#[test]
fn setup_model_policy_lists() {
    let reg = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
    let raw = host
        .send_run_init_lua(
            r#"makima.setup({ provider = {
                allowed_models = { "anthropic/*", "openai/gpt-5" },
                excluded_models = { "*/*-preview" },
            } })"#
                .to_owned(),
            "test_init.lua".to_owned(),
            None,
        )
        .unwrap()
        .expect("expected Some(RawConfig)");
    assert_eq!(
        raw.provider.allowed_models,
        Some(vec!["anthropic/*".into(), "openai/gpt-5".into()])
    );
    assert_eq!(
        raw.provider.excluded_models,
        Some(vec!["*/*-preview".into()])
    );
}

#[test]
fn setup_double_call_error() {
    let reg = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
    let err = host
        .send_run_init_lua(
            "makima.setup({})\nmakima.setup({})".to_owned(),
            "test_init.lua".to_owned(),
            None,
        )
        .expect_err("expected error for double setup");
    assert!(err.to_string().contains(ALREADY_CALLED_ERR), "got: {err}");
}

#[test]
fn setup_not_called_returns_none() {
    let reg = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
    let raw = host
        .send_run_init_lua(
            "-- no setup call".to_owned(),
            "test_init.lua".to_owned(),
            None,
        )
        .unwrap();
    assert!(raw.is_none());
}

#[test]
fn setup_all_sections_at_once() {
    let reg = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
    let raw = host
        .send_run_init_lua(
            r#"makima.setup({
                always_yolo = true,
                always_fast = true,
                always_thinking = "adaptive",
                ui = { splash_animation = false, mouse_scroll_lines = 5 },
                agent = {
                    max_output_lines = 9000,
                    compaction_instructions = "Note plan.md",
                    post_compaction_instructions = "Re-read plan.md",
                    compaction_strategy = "instruct",
                },
                provider = { default_model = "anthropic/claude-opus-4-6" },
                storage = { max_log_files = 3 },
                plugins = { bash = { enabled = true, timeout_secs = 180 }, websearch = { enabled = false } },
            })"#
            .to_owned(),
            "test_init.lua".to_owned(),
            None,
        )
        .unwrap()
        .expect("expected Some(RawConfig)");
    assert_eq!(raw.always_yolo, Some(true));
    assert_eq!(raw.always_fast, Some(true));
    assert_eq!(
        raw.always_thinking,
        Some(AlwaysThinking::Mode("adaptive".into()))
    );
    assert_eq!(raw.ui.splash_animation, Some(false));
    assert_eq!(raw.ui.mouse_scroll_lines, Some(5));
    assert_eq!(raw.agent.max_output_lines, Some(9000));
    assert_eq!(
        raw.agent.compaction_instructions.as_deref(),
        Some("Note plan.md")
    );
    assert_eq!(
        raw.agent.post_compaction_instructions.as_deref(),
        Some("Re-read plan.md")
    );
    assert_eq!(raw.agent.compaction_strategy.as_deref(), Some("instruct"));
    assert_eq!(
        raw.provider.default_model.as_deref(),
        Some("anthropic/claude-opus-4-6")
    );
    assert_eq!(raw.storage.max_log_files, Some(3));
    assert_eq!(raw.plugins["bash"].enabled, Some(true));
    assert_eq!(
        raw.plugins["bash"].opts["timeout_secs"],
        serde_json::json!(180)
    );
    assert_eq!(raw.plugins["websearch"].enabled, Some(false));
}

const OPTS_PROBE_PLUGIN: &str = r#"
local opts = makima.api.register_options({
    timeout_secs = { default = 120, min = 5, desc = "Timeout." },
    label = { type = "string", desc = "Label." },
})
makima.api.register_tool({
    name = "opts_probe",
    description = "returns merged opts",
    schema = { type = "object", properties = {}, additionalProperties = false },
    audiences = { "main" },
    handler = function(input, ctx)
        return (makima.json.encode({
            timeout_secs = opts.timeout_secs,
            label = opts.label,
        }))
    end
})
"#;

const UNKNOWN_OPTION_ERR: &str =
    "unknown option \"typo\" for plugins.opts_plugin (valid options: label, timeout_secs)";

const OPTION_TYPE_ERR: &str =
    "invalid value for plugins.opts_plugin.timeout_secs: expected integer";

const OPTION_MIN_ERR: &str =
    "invalid value for plugins.opts_plugin.timeout_secs: 1 is below minimum (5)";

const OPTION_DESC_ERR: &str = "option \"timeout_secs\": desc is required";

const OPTION_NO_TYPE_ERR: &str = "option \"bare\": type is required when there is no default";

const OPTION_SPEC_KEY_ERR: &str =
    "register_options: invalid spec: timeout_secs.mins: unknown field `mins`";

const OPTION_DEFAULT_TYPE_ERR: &str =
    "option \"timeout_secs\": default 120 does not match type string";

const OPTION_DEFAULT_MIN_ERR: &str = "option \"timeout_secs\": default 1 is below min (5)";

const OPTION_MIN_ON_STRING_ERR: &str = "option \"label\": min is not allowed for type string";

const OPTION_RESERVED_ERR: &str = "option \"enabled\": reserved name";

const OPTION_TWICE_ERR: &str = "register_options: called more than once";

const UNDECLARED_OPTS_ERR: &str = "unknown options in plugins.bare_plugin: timeout_secs \
(this plugin declares no options via makima.api.register_options)";

fn probe_opts(reg: &ToolRegistry) -> serde_json::Value {
    let out = exec_tool(reg, "opts_probe", serde_json::json!({})).unwrap();
    serde_json::from_str(&out).unwrap()
}

#[test_case(
    serde_json::json!({}),
    serde_json::json!(120), serde_json::Value::Null
    ; "defaults_without_user_opts"
)]
#[test_case(
    serde_json::json!({ "timeout_secs": 30, "label": "x" }),
    serde_json::json!(30), serde_json::json!("x")
    ; "user_opts_win"
)]
fn register_options_merges(
    opts: serde_json::Value,
    timeout_secs: serde_json::Value,
    label: serde_json::Value,
) {
    let reg = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
    host.load_source_with_opts("opts_plugin", OPTS_PROBE_PLUGIN, json_obj(opts))
        .unwrap();

    let snap = probe_opts(&reg);
    assert_eq!(snap["timeout_secs"], timeout_secs);
    assert_eq!(snap["label"], label);
}

#[test_case(serde_json::json!({ "typo": 1 }), UNKNOWN_OPTION_ERR ; "unknown_key")]
#[test_case(serde_json::json!({ "timeout_secs": "abc" }), OPTION_TYPE_ERR ; "wrong_type")]
#[test_case(serde_json::json!({ "timeout_secs": 12.5 }), OPTION_TYPE_ERR ; "float_for_integer")]
#[test_case(serde_json::json!({ "timeout_secs": 1 }), OPTION_MIN_ERR ; "below_min")]
fn register_options_rejects_bad_user_opts(opts: serde_json::Value, expected: &str) {
    let reg = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
    let err = host
        .load_source_with_opts("opts_plugin", OPTS_PROBE_PLUGIN, json_obj(opts))
        .expect_err("plugin load should fail");
    assert!(err.to_string().contains(expected), "got: {err}");
}

#[test_case(
    r#"makima.api.register_options({ timeout_secs = { default = 120 } })"#,
    OPTION_DESC_ERR
    ; "missing_desc"
)]
#[test_case(
    r#"makima.api.register_options({ bare = { desc = "no type or default" } })"#,
    OPTION_NO_TYPE_ERR
    ; "missing_type_and_default"
)]
#[test_case(
    r#"makima.api.register_options({ timeout_secs = { default = 120, mins = 5, desc = "T." } })"#,
    OPTION_SPEC_KEY_ERR
    ; "unknown_spec_key"
)]
#[test_case(
    r#"makima.api.register_options({ timeout_secs = { type = "string", default = 120, desc = "T." } })"#,
    OPTION_DEFAULT_TYPE_ERR
    ; "default_contradicts_type"
)]
#[test_case(
    r#"makima.api.register_options({ timeout_secs = { default = 1, min = 5, desc = "T." } })"#,
    OPTION_DEFAULT_MIN_ERR
    ; "default_below_min"
)]
#[test_case(
    r#"makima.api.register_options({ label = { type = "string", min = 1, desc = "L." } })"#,
    OPTION_MIN_ON_STRING_ERR
    ; "min_on_string"
)]
#[test_case(
    r#"makima.api.register_options({ enabled = { default = true, desc = "E." } })"#,
    OPTION_RESERVED_ERR
    ; "reserved_enabled"
)]
#[test_case(
    r#"
    makima.api.register_options({ a = { default = 1, desc = "A." } })
    makima.api.register_options({ b = { default = 2, desc = "B." } })
    "#,
    OPTION_TWICE_ERR
    ; "called_twice"
)]
fn register_options_rejects_bad_spec(src: &str, expected: &str) {
    let reg = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
    let err = host
        .load_source("opts_plugin", src)
        .expect_err("plugin load should fail");
    assert!(err.to_string().contains(expected), "got: {err}");
}

#[test]
fn builtin_opts_flow_from_setup_plugins() {
    let reg = fresh_registry();
    let mut host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
    let raw = host
        .send_run_init_lua(
            "makima.setup({ plugins = { grep = { search_result_limit = 42 } } })".to_owned(),
            "test_init.lua".to_owned(),
            None,
        )
        .unwrap()
        .expect("expected Some(RawConfig)");
    host.load_builtins(&PluginsConfig::from_plugins(raw.plugins))
        .unwrap();

    let options = host.plugin_options().unwrap();
    let grep = options.get("grep").expect("grep options registered");
    let limit = grep
        .iter()
        .find(|o| o.name == "search_result_limit")
        .expect("search_result_limit declared");
    assert!(limit.default.is_some(), "declared default surfaces");
    assert!(limit.min.is_some(), "declared min surfaces");
    assert!(!limit.desc.is_empty(), "declared desc surfaces");
}

fn edit_plugin_config(opts: Value) -> PluginsConfig {
    PluginsConfig {
        enabled: true,
        names: [BATCH_TOOL, CODE_EXECUTION_TOOL, "edit"]
            .map(str::to_owned)
            .to_vec(),
        opts: HashMap::from([("edit".to_owned(), json_obj(opts))]),
    }
}

#[test_case(
    serde_json::json!({}),
    &["edit", "multiedit", "edit_lines"], &["insert_lines"]
    ; "defaults_on_insert_lines_opt_in"
)]
#[test_case(
    serde_json::json!({ "multiedit": false, "edit_lines": false, "insert_lines": true }),
    &["edit", "insert_lines"], &["multiedit", "edit_lines"]
    ; "toggles_flip_sub_tools"
)]
fn edit_sub_tools_follow_edit_opts(opts: serde_json::Value, on: &[&str], off: &[&str]) {
    let (reg, _host) = builtins_host_with(&edit_plugin_config(opts));
    let ctx = support::with_request_tools(&reg, &stub_ctx_with(&AgentMode::Build, None, None));
    let offered = support::tool_names(ctx.request_tools.unwrap().definitions());
    let sandbox = tool_description(&reg, &ctx.config, CODE_EXECUTION_TOOL);
    for (tools, is_on) in [(on, true), (off, false)] {
        for tool in tools {
            assert!(reg.has(tool), "{tool} should be registered");
            assert_eq!(offered.iter().any(|name| name == tool), is_on, "{tool}");
            assert_eq!(sandbox.contains(&format!("- {tool}(")), is_on, "{tool}");
        }
    }
}

#[test_case(OFF_TOOL ; "direct")]
#[test_case(BATCH_TOOL ; "through_batch")]
#[test_case(CODE_EXECUTION_TOOL ; "through_code_execution")]
fn insert_lines_runs_only_while_its_option_is_on(called: &str) {
    const BEFORE: &str = "old\n";
    const AFTER: &str = "new\nold\n";
    for (is_on, expected) in [(false, BEFORE), (true, AFTER)] {
        let (reg, _host) = builtins_host_with(&edit_plugin_config(json!({ OFF_TOOL: is_on })));
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("file.txt");
        std::fs::write(&path, BEFORE).unwrap();
        let insert = json!({ "path": path, "line": 0, "new_string": "new" });
        let input = match called {
            BATCH_TOOL => json!({ "tool_calls": [{ "tool": OFF_TOOL, "parameters": insert }] }),
            CODE_EXECUTION_TOOL => json!({
                "code": format!("await {OFF_TOOL}(path={path:?}, line=0, new_string='new')"),
            }),
            _ => insert,
        };
        let mut ctx = stub_ctx_with(&AgentMode::Build, None, None);
        ctx.turn_bindings = Arc::new(TurnToolBindings::capture(&reg, &ctx.local_tools, None));
        ctx.registry = reg;
        let done = block_on(run_as(
            "insert".to_owned(),
            called,
            &input,
            &ctx,
            CallOrigin::Model,
        ));
        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            expected,
            "{}",
            done.output.as_text()
        );
    }
}

/// User plugins load before the bundled ones.
#[test]
fn user_plugin_keeps_the_name_of_an_edit_tool_that_is_off() {
    let reg = fresh_registry();
    let mut host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
    host.load_source(REPLACEMENT_PLUGIN, &shadow_src(OFF_TOOL))
        .unwrap();
    host.load_builtins(&edit_plugin_config(json!({}))).unwrap();
    assert_eq!(
        tool_description(&reg, &Default::default(), OFF_TOOL),
        REPLACEMENT_DESC
    );
}

#[test]
fn undeclared_opts_fail_the_load() {
    let reg = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
    let err = host
        .load_source_with_opts(
            "bare_plugin",
            "local x = 1",
            json_obj(serde_json::json!({ "timeout_secs": 30 })),
        )
        .expect_err("plugin load should fail");
    assert!(err.to_string().contains(UNDECLARED_OPTS_ERR), "got: {err}");
}

#[test]
fn opts_for_unknown_plugin_fail_load_builtins() {
    let reg = fresh_registry();
    let mut host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
    let mut config = PluginsConfig::from_plugins(HashMap::new());
    config.opts.insert(
        "bsah".to_owned(),
        json_obj(serde_json::json!({ "timeout_secs": 5 })),
    );
    let err = host
        .load_builtins(&config)
        .expect_err("load_builtins should fail");
    assert!(
        err.to_string()
            .contains("plugins.bsah sets options (timeout_secs)"),
        "got: {err}"
    );
}

#[test]
fn unknown_plugin_name_fails_load_builtins() {
    let reg = fresh_registry();
    let mut host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
    let mut config = PluginsConfig::from_plugins(HashMap::new());
    config.names.push("gerp".to_string());
    let err = host
        .load_builtins(&config)
        .expect_err("load_builtins should fail");
    assert!(
        err.to_string().contains("no bundled plugin named \"gerp\""),
        "got: {err}"
    );
}

fn websearch_config(provider: &str) -> PluginsConfig {
    PluginsConfig {
        enabled: true,
        names: vec!["websearch".to_owned()],
        opts: HashMap::from([(
            "websearch".to_owned(),
            json_obj(serde_json::json!({ "provider": provider })),
        )]),
    }
}

/// The backend the plugin talks to is invisible from Rust, so we read it off
/// the one thing it leaks: the description the model gets.
#[test_case("exa", "Exa AI" ; "default_backend")]
#[test_case("youcom", "You.com" ; "opt_in_backend")]
fn websearch_provider_option_selects_the_backend(provider: &str, expected: &str) {
    let (reg, _host) = builtins_host_with(&websearch_config(provider));
    let description = tool_description(&reg, &makima_config::AgentConfig::default(), "websearch");
    assert!(description.contains(expected), "got: {description}");
}

#[test]
fn websearch_unknown_provider_fails_the_load() {
    let reg = fresh_registry();
    let mut host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
    let err = host
        .load_builtins(&websearch_config("altavista"))
        .expect_err("unknown provider should fail");
    assert!(err.to_string().contains("unknown provider"), "got: {err}");
}

fn shadow_src(tool: &str) -> String {
    format!(
        r#"makima.api.register_tool({{
            name = "{tool}",
            description = "{REPLACEMENT_DESC}",
            schema = {MINIMAL_SCHEMA},
            handler = function() return "replaced" end
        }})"#
    )
}

/// Turning a builtin off used to copy its name into `agent.disabled_tools`,
/// the name filter every request runs over the tool array, so a replacement
/// could load and still stay invisible to the model. That is why this walks
/// the whole path: init.lua, config, builtins, then the definitions a request
/// is built from.
#[test]
fn disabled_builtin_hands_its_tool_name_to_a_user_plugin() {
    let reg = fresh_registry();
    let mut host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
    let raw = host
        .send_run_init_lua(
            format!("makima.setup({{ plugins = {{ {SHADOWED_TOOL} = {{ enabled = false }} }} }})"),
            "test_init.lua".to_owned(),
            None,
        )
        .unwrap()
        .expect("setup returns a config");
    let config = raw.into_config().unwrap();
    host.load_builtins(&config.plugins).unwrap();
    host.load_source(REPLACEMENT_PLUGIN, &shadow_src(SHADOWED_TOOL))
        .expect("a disabled builtin leaves its tool name free");

    let shadowed = tool_description(&reg, &config.agent, SHADOWED_TOOL);
    assert_eq!(shadowed, REPLACEMENT_DESC);
}

#[test]
fn enabled_builtin_still_rejects_a_shadowing_plugin() {
    let (_reg, host) = builtins_host();
    let err = host
        .load_source(REPLACEMENT_PLUGIN, &shadow_src(SHADOWED_TOOL))
        .expect_err("an enabled builtin owns its tool name");
    assert!(
        matches!(err, PluginError::NameConflict { .. }),
        "got: {err}"
    );
}

#[test]
fn disabled_plugin_opts_are_ignored_not_rejected() {
    let reg = fresh_registry();
    let mut host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
    let config = PluginsConfig {
        enabled: true,
        names: vec!["grep".to_owned()],
        opts: HashMap::from([(
            "bash".to_owned(),
            json_obj(serde_json::json!({ "timeout_secs": 180 })),
        )]),
    };
    host.load_builtins(&config).unwrap();
    assert!(reg.get("bash").is_none(), "bash stays disabled");
    assert!(reg.get("grep").is_some(), "enabled plugin still loads");
}

#[test_case("true", AlwaysThinking::Toggle(true) ; "bool")]
#[test_case("8192", AlwaysThinking::Budget(8192) ; "number")]
#[test_case("\"adaptive\"", AlwaysThinking::Mode("adaptive".into()) ; "string")]
fn setup_always_thinking_variants(lua_val: &str, expected: AlwaysThinking) {
    let reg = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
    let raw = host
        .send_run_init_lua(
            format!("makima.setup({{ always_thinking = {lua_val} }})"),
            "test_init.lua".to_owned(),
            None,
        )
        .unwrap()
        .expect("expected Some(RawConfig)");
    assert_eq!(raw.always_thinking, Some(expected));
}

#[test]
fn setup_no_tool_registration_in_init_env() {
    let reg = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
    let err = host
        .send_run_init_lua(
            r#"makima.register_tool({
                name = "sneaky",
                description = "should fail",
                audiences = { "main" },
                handler = function() return "nope" end
            })"#
            .to_owned(),
            "test_init.lua".to_owned(),
            None,
        )
        .expect_err("register_tool should not be available in init.lua env");
    assert!(
        matches!(err, PluginError::Lua { .. }),
        "expected Lua error, got: {err}"
    );
}

const PLUGINS_LOADED_EVENT: &str = "PluginsLoaded";

const BUILTIN_KEY: &str = "<C-p>";

const BUILTIN_KEY_OWNER: &str = "sessions";

const BUILTIN_COMMAND_PROBE: &str = "makima.api.get_tool('bash') ~= nil";

const OVERRIDE_FLASH: &str = "overridden";

const UNLOADED_FLASH: &str = "false";

const LOADED_FLASH: &str = "true";

fn plugins_loaded_init(callback_body: &str) -> String {
    format!(
        r#"makima.api.create_autocmd("{PLUGINS_LOADED_EVENT}", {{ callback = function(ev)
            {callback_body}
        end }})
        makima.notify(tostring({BUILTIN_COMMAND_PROBE}))"#
    )
}

fn host_after_init(init: &str) -> (PluginHost, flume::Receiver<UiAction>) {
    let mut host = PluginHost::new(BUNDLE, fresh_registry()).unwrap();
    let rx = host.ui_action_rx();
    let config = host
        .send_run_init_lua(init.to_owned(), "test_init.lua".to_owned(), None)
        .unwrap()
        .expect("setup returns a config or nothing")
        .into_config()
        .unwrap();
    host.load_builtins(&config.plugins).unwrap();
    (host, rx)
}

/// Bundled plugins send other UI actions while they load (label policies, for
/// one), so only flashes count.
fn next_notice(rx: &flume::Receiver<UiAction>) -> String {
    loop {
        if let UiAction::Notice { text: message, .. } =
            rx.recv_timeout(HANG_GUARD).expect("no flash arrived")
        {
            return message;
        }
    }
}

#[test]
fn plugins_loaded_fires_once_after_builtins_and_not_before() {
    let init = plugins_loaded_init(&format!(
        "makima.notify(tostring({BUILTIN_COMMAND_PROBE}) .. '|' .. #ev.data.plugins)"
    ));
    let (_host, rx) = host_after_init(&format!("makima.setup({{}})\n{init}"));

    assert_eq!(next_notice(&rx), UNLOADED_FLASH);
    let (observed, plugin_count) = next_notice(&rx)
        .split_once('|')
        .map(|(a, b)| (a.to_owned(), b.to_owned()))
        .unwrap();
    assert_eq!(observed, LOADED_FLASH);
    assert!(plugin_count.parse::<usize>().unwrap() > 0);
    assert!(
        !rx.try_iter()
            .any(|action| matches!(action, UiAction::Notice { .. })),
        "the event fires exactly once"
    );
}

#[test]
fn plugins_loaded_registration_overrides_the_builtin() {
    let init = plugins_loaded_init(&format!(
        r#"makima.keymap.set("n", "{BUILTIN_KEY}", function() end)
        makima.notify("{OVERRIDE_FLASH}")"#
    ));
    let (host, rx) = host_after_init(&format!("makima.setup({{}})\n{init}"));
    assert_eq!(next_notice(&rx), UNLOADED_FLASH);
    assert_eq!(next_notice(&rx), OVERRIDE_FLASH);

    let keymaps = host.keymap_reader().load();
    let owner = keymaps
        .entries
        .iter()
        .find(|entry| entry.key == KeyCode::Char('p') && entry.modifiers == KeyModifiers::CONTROL)
        .map(|entry| entry.plugin.to_string())
        .expect("Ctrl+P stays mapped");
    assert_ne!(owner, BUILTIN_KEY_OWNER);
}

#[test]
fn builtin_tools_lists_every_tool_the_bundle_registers() {
    let (reg, _host) = builtins_host();
    let mut names = reg.names();
    names.sort();

    let names: Vec<&str> = names.iter().map(|name| &**name).collect();
    assert_eq!(names, BUILTIN_TOOLS);
}

#[test]
fn the_prompt_lists_no_efficient_tool_twice() {
    let (_reg, host) = builtins_host();
    let slots = host.event_handle().collect_prompt_slots();
    let prompt = slots.assemble(SYSTEM_TEMPLATE, "", &Vars::new()).unwrap();
    let tools = prompt
        .lines()
        .find_map(|line| line.strip_prefix(EFFICIENT_TOOLS_LABEL))
        .unwrap()
        .trim_end_matches('.')
        .split(", ")
        .collect::<Vec<_>>();
    let unique = tools.iter().collect::<HashSet<_>>();
    assert_eq!(unique.len(), tools.len(), "{tools:?}");
}
