use super::*;
use makima_domain::{Effort, ModelId};
use test_case::test_case;

#[cfg(unix)]
fn plugin_enabled(enabled: bool) -> PluginFileConfig {
    PluginFileConfig {
        enabled: Some(enabled),
        opts: JsonMap::new(),
    }
}

#[test_case("12000", CompactionBuffer::Tokens(12_000) ; "tokens_number")]
#[test_case("\"20%\"", CompactionBuffer::Percent(20) ; "percent_string")]
#[test_case("\" 5 %\"", CompactionBuffer::Percent(5) ; "percent_with_spaces")]
fn compaction_buffer_deserializes(json: &str, expected: CompactionBuffer) {
    let parsed: CompactionBuffer = serde_json::from_str(json).unwrap();
    assert_eq!(parsed, expected);
}

#[test_case("500" ; "tokens_below_min")]
#[test_case("-1" ; "negative_tokens")]
#[test_case("\"0%\"" ; "zero_percent")]
#[test_case("\"100%\"" ; "percent_too_high")]
#[test_case("\"abc%\"" ; "non_numeric_percent")]
fn compaction_buffer_rejects(json: &str) {
    assert!(serde_json::from_str::<CompactionBuffer>(json).is_err());
}

#[test_case(CompactionBuffer::Tokens(10_000), 64_000, 10_000 ; "tokens_ignore_window")]
#[test_case(CompactionBuffer::Percent(20), 64_000, 12_800 ; "percent_of_window")]
fn compaction_buffer_resolves(buffer: CompactionBuffer, window: u32, expected: u32) {
    assert_eq!(buffer.resolve(window), expected);
}

#[test]
fn compaction_buffer_serializes_percent_as_string() {
    assert_eq!(
        serde_json::to_value(CompactionBuffer::Percent(20)).unwrap(),
        serde_json::json!("20%")
    );
    assert_eq!(
        serde_json::to_value(CompactionBuffer::Tokens(9_000)).unwrap(),
        serde_json::json!(9_000)
    );
}

#[test]
fn empty_config_returns_defaults() {
    let config = RawConfig::default().into_config().unwrap();
    assert!(config.ui.splash_animation);
    assert_eq!(config.ui.notifications, NotificationMethod::Auto);
    assert_eq!(config.agent.max_output_bytes, DEFAULT_MAX_OUTPUT_BYTES);
    assert_eq!(
        config.agent.max_concurrent_agent_turns,
        DEFAULT_MAX_CONCURRENT_AGENT_TURNS
    );
    assert_eq!(config.agent.max_agent_depth, DEFAULT_MAX_AGENT_DEPTH);
    assert_eq!(
        config.agent.max_children_per_agent,
        DEFAULT_MAX_CHILDREN_PER_AGENT
    );
    assert_eq!(config.agent.max_active_agents, DEFAULT_MAX_ACTIVE_AGENTS);
    assert_eq!(
        config.agent.max_retained_agents,
        DEFAULT_MAX_RETAINED_AGENTS
    );
    assert_eq!(
        config.provider.connect_timeout,
        Duration::from_secs(DEFAULT_CONNECT_TIMEOUT_SECS)
    );
    assert_eq!(
        config.storage.max_log_bytes,
        DEFAULT_MAX_LOG_BYTES_MB * 1024 * 1024
    );
}

#[test_case("auto", NotificationMethod::Auto ; "auto")]
#[test_case("osc9", NotificationMethod::Osc9 ; "osc9")]
#[test_case("bell", NotificationMethod::Bell ; "bell")]
#[test_case("off", NotificationMethod::Off ; "off")]
fn notifications_deserialize(value: &str, expected: NotificationMethod) {
    let raw: RawConfig = toml::from_str(&format!("[ui]\nnotifications = \"{value}\"\n")).unwrap();
    assert_eq!(raw.into_config().unwrap().ui.notifications, expected);
}

#[test_case("auto", Shell::Auto ; "auto")]
#[test_case("cmd", Shell::Cmd ; "cmd")]
#[test_case("powershell", Shell::Powershell ; "powershell")]
#[test_case(r"C:\msys64\usr\bin\bash.exe", Shell::Path(r"C:\msys64\usr\bin\bash.exe".into()) ; "path")]
fn shell_deserialize(value: &str, expected: Shell) {
    let raw: RawConfig = toml::from_str(&format!("[agent]\nshell = '{value}'\n")).unwrap();
    assert_eq!(raw.into_config().unwrap().agent.shell, expected);
}

#[test_case("pwsh" ; "pwsh")]
#[test_case("bash.exe" ; "wsl_launcher")]
fn shell_rejects_a_bare_program_name(value: &str) {
    let error = toml::from_str::<RawConfig>(&format!("[agent]\nshell = '{value}'\n")).unwrap_err();
    assert!(error.to_string().contains(SHELL_ERR), "{error}");
}

#[test]
fn notifications_reject_unknown_value() {
    let result: Result<RawConfig, _> = toml::from_str("[ui]\nnotifications = \"desktop\"\n");
    assert!(result.is_err());
}

#[test]
fn partial_agent_config_preserves_unset_fields() {
    let raw = RawConfig {
        agent: AgentFileConfig {
            max_output_lines: Some(5000),
            ..Default::default()
        },
        ..Default::default()
    };
    let config = raw.into_config().unwrap();
    assert_eq!(config.agent.max_output_lines, 5000);
    assert_eq!(config.agent.max_output_bytes, DEFAULT_MAX_OUTPUT_BYTES);
    assert_eq!(config.agent.max_line_bytes, DEFAULT_MAX_LINE_BYTES);
}

#[test]
fn agent_options_of_every_kind_arrive_from_the_file() {
    let raw: RawConfig = toml::from_str(
        "[agent]\n\
         compaction_instructions = \"keep names\"\n\
         compaction_strategy = \"auto\"\n\
         compaction_buffer = \"15%\"\n\
         rtk = false\n",
    )
    .unwrap();
    let agent = raw.into_config().unwrap().agent;

    assert_eq!(agent.compaction_instructions.as_deref(), Some("keep names"));
    assert_eq!(agent.post_compaction_instructions, None);
    assert_eq!(agent.compaction_strategy, "auto");
    assert_eq!(agent.compaction_buffer, CompactionBuffer::Percent(15));
    assert!(!agent.rtk);
    assert!(agent.stale_read_check);
}

#[test_case("max_active_agents"; "canonical")]
#[test_case("max_live_agents"; "legacy_alias")]
fn agent_limits_construct_from_file(active_key: &str) {
    let raw: RawConfig = toml::from_str(&format!(
        "[agent]\n\
         max_concurrent_agent_turns = 2\n\
         max_agent_depth = 3\n\
         max_children_per_agent = 5\n\
         {active_key} = 7\n\
         max_retained_agents = 11\n",
    ))
    .unwrap();
    let config = raw.into_config().unwrap();

    assert_eq!(config.agent.max_concurrent_agent_turns, 2);
    assert_eq!(config.agent.max_agent_depth, 3);
    assert_eq!(config.agent.max_children_per_agent, 5);
    assert_eq!(config.agent.max_active_agents, 7);
    assert_eq!(config.agent.max_retained_agents, 11);
}

#[test]
fn canonical_and_legacy_active_limits_reject_duplicate_assignment() {
    let error =
        toml::from_str::<RawConfig>("[agent]\nmax_active_agents = 3\nmax_live_agents = 4\n")
            .unwrap_err();
    assert!(
        error
            .message()
            .contains("duplicate field `max_active_agents`")
    );
}

#[test]
fn agent_limit_overlay_merges_canonical_and_legacy_keys() {
    let mut base: RawConfig =
        toml::from_str("[agent]\nmax_active_agents = 3\nmax_retained_agents = 5\n").unwrap();
    let overlay: RawConfig =
        toml::from_str("[agent]\nmax_live_agents = 7\nmax_retained_agents = 9\n").unwrap();
    base.merge(overlay);
    let config = base.into_config().unwrap();
    assert_eq!(config.agent.max_active_agents, 7);
    assert_eq!(config.agent.max_retained_agents, 9);
}

#[test_case("max_active_agents"; "active")]
#[test_case("max_live_agents"; "legacy_active")]
#[test_case("max_retained_agents"; "retained")]
fn zero_agent_identity_and_work_limits_from_file_are_rejected(key: &str) {
    let raw: RawConfig = toml::from_str(&format!("[agent]\n{key} = 0\n")).unwrap();
    let field = if key == "max_live_agents" {
        "max_active_agents"
    } else {
        key
    };
    assert!(
        matches!(raw.into_config().unwrap().validate(), Err(ConfigError::BelowMinimum { field: actual, .. }) if actual == field)
    );
}

#[test]
fn merge_overlay_wins_field_by_field() {
    let mut base = RawConfig {
        always_yolo: Some(false),
        ui: UiFileConfig {
            splash_animation: Some(false),
            notifications: Some(NotificationMethod::Bell),
            flash_duration_ms: Some(2000),
            ..Default::default()
        },
        agent: AgentFileConfig {
            max_output_lines: Some(3000),
            max_output_bytes: Some(80_000),
            ..Default::default()
        },
        ..Default::default()
    };
    let overlay = RawConfig {
        always_yolo: Some(true),
        ui: UiFileConfig {
            notifications: Some(NotificationMethod::Off),
            ..Default::default()
        },
        agent: AgentFileConfig {
            max_output_lines: Some(5000),
            max_line_bytes: Some(400),
            ..Default::default()
        },
        ..Default::default()
    };
    base.merge(overlay);

    assert_eq!(base.always_yolo, Some(true), "overlay wins");
    assert_eq!(base.agent.max_output_lines, Some(5000), "overlay wins");
    assert_eq!(base.agent.max_output_bytes, Some(80_000), "base preserved");
    assert_eq!(base.agent.max_line_bytes, Some(400), "overlay adds");
    assert_eq!(base.ui.splash_animation, Some(false), "base preserved");
    assert_eq!(
        base.ui.notifications,
        Some(NotificationMethod::Off),
        "overlay wins"
    );
    assert_eq!(base.ui.flash_duration_ms, Some(2000), "base preserved");
}

fn model(text: &str) -> ModelId {
    ModelId::parse(text).unwrap()
}

#[test]
fn provider_model_lists_inherit_replace_and_clear() {
    let mut global = RawConfig {
        provider: ProviderFileConfig {
            allowed_models: Some(vec!["anthropic/*".into()]),
            excluded_models: Some(vec!["*/*-preview".into()]),
            ..Default::default()
        },
        ..Default::default()
    };
    global.merge(RawConfig {
        provider: ProviderFileConfig {
            allowed_models: Some(Vec::new()),
            excluded_models: None,
            ..Default::default()
        },
        ..Default::default()
    });

    let provider = global.into_config().unwrap().provider;
    assert!(provider.allowed_models.is_empty());
    assert_eq!(provider.excluded_models, ["*/*-preview"]);
    assert!(provider.model_policy.allows(&model("openai/gpt-5")));
    assert!(!provider.model_policy.allows(&model("openai/gpt-5-preview")));
}

#[test]
fn model_policy_matches_qualified_specs() {
    let config = RawConfig {
        provider: ProviderFileConfig {
            allowed_models: Some(vec!["openai/gpt-5".into(), "opencode/*".into()]),
            excluded_models: Some(vec!["*/*-preview".into()]),
            ..Default::default()
        },
        ..Default::default()
    }
    .into_config()
    .unwrap();
    let policy = &config.provider.model_policy;

    assert!(policy.allows(&model("openai/gpt-5")));
    assert!(policy.allows(&model("opencode/nvidia/openai/gpt-oss-120b")));
    assert!(!policy.allows(&model("anthropic/claude-sonnet-4-6")));
    assert!(!policy.allows(&model("opencode/gpt-5-preview")));

    let exclude_only = RawConfig {
        provider: ProviderFileConfig {
            excluded_models: Some(vec!["anthropic/*".into()]),
            ..Default::default()
        },
        ..Default::default()
    }
    .into_config()
    .unwrap();
    assert!(
        exclude_only
            .provider
            .model_policy
            .allows(&model("openai/gpt-5"))
    );
    assert!(
        !exclude_only
            .provider
            .model_policy
            .allows(&model("anthropic/claude-sonnet-4-6"))
    );
}

#[test]
fn invalid_model_pattern_is_a_config_error() {
    let result = RawConfig {
        provider: ProviderFileConfig {
            allowed_models: Some(vec!["[".into()]),
            ..Default::default()
        },
        ..Default::default()
    }
    .into_config();

    assert!(matches!(
        result,
        Err(ConfigError::InvalidModelPattern { field: "allowed_models", pattern, .. }) if pattern == "["
    ));
}

#[test]
fn merge_always_flags_overlay_wins() {
    let mut base = RawConfig {
        always_fast: Some(false),
        always_workflow: Some(false),
        always_thinking: Some(AlwaysThinking::Mode("off".into())),
        ..Default::default()
    };
    let overlay = RawConfig {
        always_fast: Some(true),
        always_workflow: Some(true),
        always_thinking: Some(AlwaysThinking::Toggle(true)),
        ..Default::default()
    };
    base.merge(overlay);

    assert_eq!(base.always_fast, Some(true), "overlay wins");
    assert_eq!(base.always_workflow, Some(true), "overlay wins");
    assert_eq!(
        base.always_thinking,
        Some(AlwaysThinking::Toggle(true)),
        "overlay wins"
    );
}

#[test]
fn always_workflow_resolves_default_and_set() {
    let defaults = RawConfig::default().into_config().unwrap();
    assert!(
        !defaults.session_defaults.workflow,
        "absent resolves to false"
    );

    let raw = RawConfig {
        always_workflow: Some(true),
        ..Default::default()
    };
    assert!(raw.into_config().unwrap().session_defaults.workflow);
}

#[test]
fn always_automode_resolves_default_and_set() {
    let defaults = RawConfig::default().into_config().unwrap();
    assert!(!defaults.always_automode, "absent resolves to false");

    let raw = RawConfig {
        always_automode: Some(true),
        ..Default::default()
    };
    assert!(raw.into_config().unwrap().always_automode);
}

#[test]
fn always_automode_overlay_wins() {
    let mut base = RawConfig {
        always_automode: Some(false),
        ..Default::default()
    };
    base.merge(RawConfig {
        always_automode: Some(true),
        ..Default::default()
    });
    assert_eq!(base.always_automode, Some(true), "overlay wins");
}

#[test_case(AlwaysThinking::Toggle(true), StoredThinking::Adaptive ; "toggle_true")]
#[test_case(AlwaysThinking::Toggle(false), StoredThinking::Off ; "toggle_false")]
#[test_case(AlwaysThinking::Budget(8192), StoredThinking::Budget { tokens: 8192 } ; "budget_number")]
#[test_case(AlwaysThinking::Mode("xhigh".into()), StoredThinking::Effort { level: Effort::XHigh } ; "effort_xhigh")]
#[test_case(AlwaysThinking::Mode("minimal".into()), StoredThinking::Effort { level: Effort::Minimal } ; "effort_minimal")]
fn always_thinking_toggle_resolve(input: AlwaysThinking, expected: StoredThinking) {
    assert_eq!(input.resolve(), Ok(expected));
}

#[test]
fn into_config_resolves_always_thinking() {
    let defaults = RawConfig::default().into_config().unwrap();
    assert!(defaults.session_defaults.thinking.is_none());

    let raw = RawConfig {
        always_thinking: Some(AlwaysThinking::Mode("8192".into())),
        ..Default::default()
    };
    let config = raw.into_config().unwrap();
    assert_eq!(
        config.session_defaults.thinking,
        Some(StoredThinking::Budget { tokens: 8192 })
    );

    let raw = RawConfig {
        always_thinking: Some(AlwaysThinking::Mode("fast".into())),
        ..Default::default()
    };
    let err = raw.into_config().err().expect("expected config error");
    assert!(matches!(err, ConfigError::Thinking(_)));
}

#[test_case("max_output_bytes",  0 ; "zero_output_bytes")]
#[test_case("max_output_lines",  0 ; "zero_output_lines")]
#[test_case("max_line_bytes",  79 ; "max_line_bytes_below_min")]
#[test_case("max_output_bytes",  500 ; "below_min_output_bytes")]
#[test_case("max_concurrent_agent_turns", 0 ; "zero_concurrent_agent_turns")]
#[test_case("max_agent_depth", 0 ; "zero_agent_depth")]
#[test_case("max_children_per_agent", 0 ; "zero_children_per_agent")]
#[test_case("max_active_agents", 0 ; "zero_active_agents")]
#[test_case("max_retained_agents", 0 ; "zero_retained_agents")]
fn validate_rejects_invalid_agent(field: &str, value: usize) {
    let mut config = AgentConfig::default();
    match field {
        "max_output_bytes" => config.max_output_bytes = value,
        "max_output_lines" => config.max_output_lines = value,
        "max_line_bytes" => config.max_line_bytes = value,
        "max_concurrent_agent_turns" => config.max_concurrent_agent_turns = value,
        "max_agent_depth" => config.max_agent_depth = value,
        "max_children_per_agent" => config.max_children_per_agent = value,
        "max_active_agents" => config.max_active_agents = value,
        "max_retained_agents" => config.max_retained_agents = value,
        _ => unreachable!(),
    }
    let err = config.validate().unwrap_err();
    assert!(matches!(err, ConfigError::BelowMinimum { field: f, .. } if f == field));
}

#[test]
fn tool_output_lines_per_tool_override() {
    let raw = RawConfig {
        ui: UiFileConfig {
            tool_output_lines: Some(ToolOutputLinesFile {
                bash: Some(20),
                read: Some(20),
                ..Default::default()
            }),
            ..Default::default()
        },
        ..Default::default()
    };
    let config = raw.into_config().unwrap();
    assert_eq!(config.ui.tool_output_lines.bash, 20);
    assert_eq!(config.ui.tool_output_lines.read, 20);
    assert_eq!(
        config.ui.tool_output_lines.index,
        ToolOutputLines::DEFAULT.index
    );
}

#[test]
fn bell_config_defaults() {
    let bell = BellConfig::default();
    assert!(bell.turn_complete);
    assert!(bell.ask);
    assert!(bell.permission);
    let ui = UiConfig::default();
    assert_eq!(ui.bell, BellConfig::DEFAULT);
}

#[test]
fn bell_config_parse_partial() {
    let raw: RawConfig = toml::from_str("[ui.bell]\nturn_complete = false\n").unwrap();
    let config = raw.into_config().unwrap();
    assert!(!config.ui.bell.turn_complete);
    assert!(config.ui.bell.ask);
    assert!(config.ui.bell.permission);
}

#[test]
fn bell_config_parse_unknown_rejected() {
    let result: Result<RawConfig, _> = toml::from_str("[ui.bell]\nloudness = true\n");
    assert!(result.is_err());
}

#[test_case("provider", "connect_timeout_secs", 0 ; "provider_zero_connect_timeout")]
#[test_case("storage",  "max_log_files",        0 ; "storage_zero_log_files")]
#[test_case("ui",       "mouse_scroll_lines",   0 ; "ui_zero_scroll_lines")]
#[test_case("ui",       "max_input_lines",      0 ; "ui_zero_max_input_lines")]
#[test_case("agent",    "max_output_lines",     1 ; "agent_output_lines_too_low")]
fn validate_rejects_invalid_sections(section: &str, field: &str, value: u64) {
    let mut config = Config {
        always_yolo: false,
        always_automode: false,
        session_defaults: SessionDefaults::default(),
        ui: UiConfig::default(),
        agent: AgentConfig::default(),
        provider: ProviderConfig::default(),
        storage: StorageConfig::default(),
        net: NetConfig::default(),
        trust: TrustConfig::default(),
        permissions: PermissionsConfig::default(),
        plugins: PluginsConfig::default(),
    };
    match (section, field) {
        ("provider", "connect_timeout_secs") => {
            config.provider.connect_timeout = Duration::from_secs(value)
        }
        ("storage", "max_log_files") => config.storage.max_log_files = value as u32,
        ("ui", "mouse_scroll_lines") => config.ui.mouse_scroll_lines = value as u32,
        ("ui", "max_input_lines") => config.ui.max_input_lines = value as u32,
        ("agent", "max_output_lines") => config.agent.max_output_lines = value as usize,
        _ => unreachable!(),
    }
    let err = config.validate().unwrap_err();
    assert!(matches!(
        err,
        ConfigError::BelowMinimum { section: s, field: f, .. } if s == section && f == field
    ));
}

#[test]
fn merge_plugins_overlay_wins_per_key() {
    let mut base: RawConfig = toml::from_str(
        "[plugins.index]\nenabled = true\n\
         [plugins.websearch]\nenabled = true\n\
         [plugins.grep]\nenabled = true\nsearch_result_limit = 200\nmax_line_bytes = 900\n",
    )
    .unwrap();
    let overlay: RawConfig = toml::from_str(
        "[plugins.websearch]\nenabled = false\n\
         [plugins.alpha_tool]\nenabled = true\n\
         [plugins.grep]\nsearch_result_limit = 50\n",
    )
    .unwrap();

    base.merge(overlay);
    assert_eq!(
        base.plugins["index"].enabled,
        Some(true),
        "base-only key preserved"
    );
    assert_eq!(
        base.plugins["websearch"].enabled,
        Some(false),
        "overlay replaces"
    );
    assert_eq!(
        base.plugins["alpha_tool"].enabled,
        Some(true),
        "overlay-only key added"
    );
    let grep = &base.plugins["grep"];
    assert_eq!(
        grep.enabled,
        Some(true),
        "enabled preserved when overlay omits it"
    );
    assert_eq!(
        grep.opts["search_result_limit"],
        serde_json::json!(50),
        "overlay opt wins"
    );
    assert_eq!(
        grep.opts["max_line_bytes"],
        serde_json::json!(900),
        "base opt preserved"
    );
}

#[test_case("", DEFAULT_THINKING_LINES ; "default")]
#[test_case("thinking_lines = -1", -1 ; "full")]
#[test_case("thinking_lines = 0", 0 ; "header_only")]
#[test_case("thinking_lines = 5", 5 ; "tail")]
#[test_case("show_thinking = true", -1 ; "legacy_true")]
#[test_case("show_thinking = false", 0 ; "legacy_false")]
fn thinking_lines_parses_and_validates(setting: &str, expected: i64) {
    let raw: RawConfig = toml::from_str(&format!("[ui]\n{setting}\n")).unwrap();
    let config = raw.into_config().unwrap();
    config.validate().unwrap();
    assert_eq!(config.ui.thinking_lines, expected);
}

#[test_case(-2 ; "below_minimum")]
#[test_case(i64::MIN ; "minimum_integer")]
fn thinking_lines_rejects_invalid_values(value: i64) {
    let raw: RawConfig = toml::from_str(&format!("[ui]\nthinking_lines = {value}\n")).unwrap();
    let config = raw.into_config().unwrap();
    assert!(matches!(
        config.validate(),
        Err(ConfigError::InvalidThinkingLines { value: actual }) if actual == value
    ));
}

#[test_case("true" ; "boolean")]
#[test_case("1.5" ; "float")]
#[test_case("\"3\"" ; "string")]
fn thinking_lines_rejects_non_integer_values(value: &str) {
    assert!(toml::from_str::<RawConfig>(&format!("[ui]\nthinking_lines = {value}\n")).is_err());
}

#[test]
fn thinking_lines_rejects_both_keys() {
    let raw: RawConfig =
        toml::from_str("[ui]\nthinking_lines = 3\nshow_thinking = true\n").unwrap();
    let error = raw.into_config().err().unwrap();
    assert!(matches!(error, ConfigError::ConflictingThinkingSettings));
    assert!(
        error
            .to_string()
            .contains("ui.thinking_lines and ui.show_thinking")
    );
}

#[test_case("thinking_lines = 1", "show_thinking = false", 0 ; "legacy_overrides_new")]
#[test_case("show_thinking = false", "thinking_lines = 2", 2 ; "new_overrides_legacy")]
#[test_case("thinking_lines = 1", "thinking_lines = 2", 2 ; "new_overrides_new")]
#[test_case("show_thinking = true", "show_thinking = false", 0 ; "legacy_overrides_legacy")]
#[test_case("thinking_lines = 1", "scrollbar = false", 1 ; "unrelated_overlay")]
fn thinking_lines_merge_respects_overlay(base: &str, overlay: &str, expected: i64) {
    let mut base: RawConfig = toml::from_str(&format!("[ui]\n{base}\n")).unwrap();
    base.merge(toml::from_str(&format!("[ui]\n{overlay}\n")).unwrap());
    assert_eq!(base.into_config().unwrap().ui.thinking_lines, expected);
}

#[test]
fn thinking_lines_merge_preserves_overlay_conflict() {
    let mut base: RawConfig = toml::from_str("[ui]\nthinking_lines = 1\n").unwrap();
    base.merge(toml::from_str("[ui]\nthinking_lines = 2\nshow_thinking = false\n").unwrap());
    assert!(matches!(
        base.into_config(),
        Err(ConfigError::ConflictingThinkingSettings)
    ));
}

#[test]
fn max_input_lines_defaults_and_deserializes() {
    let raw: RawConfig = toml::from_str("").unwrap();
    let config = raw.into_config().unwrap();
    assert_eq!(config.ui.max_input_lines, DEFAULT_MAX_INPUT_LINES);

    let raw: RawConfig = toml::from_str("[ui]\nmax_input_lines = 5\n").unwrap();
    assert_eq!(raw.ui.max_input_lines.unwrap(), 5);
}

#[test]
fn autocomplete_height_defaults_parses_and_merges() {
    let defaults = RawConfig::default().into_config().unwrap();
    assert_eq!(defaults.ui.autocomplete_height, DEFAULT_AUTOCOMPLETE_HEIGHT);

    let raw: RawConfig = toml::from_str(&format!(
        "[ui]\nautocomplete_height = {DEFAULT_AUTOCOMPLETE_HEIGHT}\n"
    ))
    .unwrap();
    assert_eq!(
        raw.ui.autocomplete_height,
        Some(DEFAULT_AUTOCOMPLETE_HEIGHT)
    );
    assert_eq!(
        raw.into_config().unwrap().ui.autocomplete_height,
        DEFAULT_AUTOCOMPLETE_HEIGHT
    );

    let mut base: RawConfig = toml::from_str("[ui]\nautocomplete_height = 0.4\n").unwrap();
    base.merge(toml::from_str("[ui]\nautocomplete_height = 0.9\n").unwrap());
    assert_eq!(base.ui.autocomplete_height, Some(0.9));
}

#[test_case(0.0 ; "zero")]
#[test_case(-0.1 ; "negative")]
#[test_case(1.1 ; "above_one")]
fn autocomplete_height_validation_rejects_invalid_values(value: f64) {
    let mut config = Config {
        always_yolo: false,
        always_automode: false,
        session_defaults: SessionDefaults::default(),
        ui: UiConfig::default(),
        agent: AgentConfig::default(),
        provider: ProviderConfig::default(),
        storage: StorageConfig::default(),
        net: NetConfig::default(),
        trust: TrustConfig::default(),
        permissions: PermissionsConfig::default(),
        plugins: PluginsConfig::default(),
    };
    config.ui.autocomplete_height = value;
    assert!(matches!(
        config.validate(),
        Err(ConfigError::InvalidAutocompleteHeight { value: actual }) if actual == value
    ));
}

#[test]
fn autocomplete_height_validation_rejects_non_finite_values() {
    for value in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        let mut config = Config {
            always_yolo: false,
            always_automode: false,
            session_defaults: SessionDefaults::default(),
            ui: UiConfig::default(),
            agent: AgentConfig::default(),
            provider: ProviderConfig::default(),
            storage: StorageConfig::default(),
            net: NetConfig::default(),
            trust: TrustConfig::default(),
            permissions: PermissionsConfig::default(),
            plugins: PluginsConfig::default(),
        };
        config.ui.autocomplete_height = value;
        assert!(matches!(
            config.validate(),
            Err(ConfigError::InvalidAutocompleteHeight { value: actual })
                if actual.is_nan() == value.is_nan() && actual.is_infinite() == value.is_infinite()
        ));
    }
}

#[test_case("0.0" ; "zero")]
#[test_case("-0.1" ; "negative")]
#[test_case("1.1" ; "above_one")]
fn autocomplete_height_parsed_values_validate_at_startup(value: &str) {
    let raw: RawConfig = toml::from_str(&format!("[ui]\nautocomplete_height = {value}\n")).unwrap();
    let config = raw.into_config().unwrap();
    assert!(matches!(
        config.validate(),
        Err(ConfigError::InvalidAutocompleteHeight { .. })
    ));
}

#[test_case("[ui]\nsplash_animaton = true\n" ; "top_level_typo")]
#[test_case("agent = { bash_timeout_secs = 60 }\n" ; "moved_bash_timeout")]
#[test_case("agent = { search_result_limit = 50 }\n" ; "moved_search_limit")]
#[test_case("[index]\nmax_file_size_mb = 4\n" ; "removed_index_section")]
fn deny_unknown_fields_rejects(toml_str: &str) {
    let result: Result<RawConfig, _> = toml::from_str(toml_str);
    assert!(
        result.is_err(),
        "unknown field should be rejected: {toml_str}"
    );
}

#[test]
fn deny_unknown_fields_accepts_valid_plugins() {
    const VALID: &str = "[plugins.bash]\nenabled = true\n[plugins.websearch]\nenabled = false\n";
    let result: Result<RawConfig, _> = toml::from_str(VALID);
    assert!(
        result.is_ok(),
        "valid plugins section should parse: {:?}",
        result.err()
    );
}

#[test]
fn plugin_extra_keys_parse_into_opts() {
    let raw: RawConfig =
        toml::from_str("[plugins.bash]\nenabled = true\ntimeout_secs = 180\n").unwrap();
    let bash = &raw.plugins["bash"];
    assert_eq!(bash.enabled, Some(true));
    assert_eq!(bash.opts["timeout_secs"], serde_json::json!(180));
}

#[test]
fn into_config_wires_plugin_names_and_opts() {
    let raw: RawConfig = toml::from_str(
        "[plugins.bash]\ntimeout_secs = 180\n[plugins.websearch]\nenabled = false\n",
    )
    .unwrap();
    let config = raw.into_config().unwrap();
    assert!(config.plugins.names.contains(&"bash".to_string()));
    assert!(!config.plugins.names.contains(&"websearch".to_string()));
    assert!(
        config.plugins.names.contains(&"index".to_string()),
        "untouched builtin stays"
    );
    assert_eq!(
        config.plugins.opts["bash"]["timeout_secs"],
        serde_json::json!(180)
    );
    assert!(
        !config.plugins.opts.contains_key("websearch"),
        "enabled-only tables produce no opts"
    );
}

#[test_case(None, serde_json::json!({}), false ; "off_by_default")]
#[test_case(None, serde_json::json!({ "mcp": true }), true ; "turned_on")]
#[test_case(Some(false), serde_json::json!({ "mcp": true }), false ; "plugin_disabled")]
fn inherits_mcp_only_when_turned_on(enabled: Option<bool>, opts: JsonValue, expected: bool) {
    assert_eq!(inherit_plugin(enabled, opts).inherits_mcp(), expected);
}

#[test_case(None, serde_json::json!({}), true ; "on_by_default")]
#[test_case(None, serde_json::json!({ "skills": false }), false ; "turned_off")]
#[test_case(Some(false), serde_json::json!({}), false ; "plugin_disabled")]
fn inherits_skills_unless_turned_off(enabled: Option<bool>, opts: JsonValue, expected: bool) {
    assert_eq!(inherit_plugin(enabled, opts).inherits_skills(), expected);
}

fn inherit_plugin(enabled: Option<bool>, opts: JsonValue) -> PluginsConfig {
    let inherit = PluginFileConfig {
        enabled,
        opts: opts.as_object().unwrap().clone(),
    };
    PluginsConfig::from_plugins([(INHERIT_PLUGIN.to_owned(), inherit)].into())
}

#[cfg(unix)]
#[test]
fn from_plugins_enable_disable_and_sort() {
    let mut entries = HashMap::new();
    entries.insert("websearch".to_string(), plugin_enabled(false));
    entries.insert("zeta".to_string(), plugin_enabled(true));
    entries.insert("alpha".to_string(), plugin_enabled(true));
    entries.insert("custom_tool".to_string(), PluginFileConfig::default());

    let plugins = PluginsConfig::from_plugins(entries);
    assert!(
        !plugins.names.contains(&"websearch".to_string()),
        "disabled builtin removed"
    );
    assert!(
        plugins.names.contains(&"index".to_string()),
        "untouched builtin stays"
    );
    assert!(
        plugins.names.contains(&"bash".to_string()),
        "bash is a default builtin"
    );
    assert!(
        !plugins.names.contains(&"custom_tool".to_string()),
        "enabled=None non-default ignored"
    );

    let extras: Vec<_> = plugins
        .names
        .iter()
        .filter(|t| !DEFAULT_BUILTINS.contains(&t.as_str()))
        .cloned()
        .collect();
    assert_eq!(
        extras,
        vec!["alpha", "zeta"],
        "extras sorted alphabetically"
    );
}

#[test]
fn merge_tool_output_lines_field_level_overlay() {
    let mut base = RawConfig {
        ui: UiFileConfig {
            tool_output_lines: Some(ToolOutputLinesFile {
                bash: Some(50),
                read: Some(30),
                ..Default::default()
            }),
            ..Default::default()
        },
        ..Default::default()
    };
    let overlay = RawConfig {
        ui: UiFileConfig {
            tool_output_lines: Some(ToolOutputLinesFile {
                bash: Some(100),
                grep: Some(15),
                ..Default::default()
            }),
            ..Default::default()
        },
        ..Default::default()
    };
    base.merge(overlay);
    let tol = base.ui.tool_output_lines.as_ref().unwrap();
    assert_eq!(tol.bash, Some(100), "overlay wins");
    assert_eq!(tol.read, Some(30), "base preserved");
    assert_eq!(tol.grep, Some(15), "overlay added");
}

#[test]
fn default_builtins_sorted() {
    for pair in DEFAULT_BUILTINS.windows(2) {
        assert!(
            pair[0] < pair[1],
            "DEFAULT_BUILTINS not sorted: {:?} >= {:?}",
            pair[0],
            pair[1]
        );
    }
}

#[test]
fn default_builtins_include_splash() {
    assert!(
        DEFAULT_BUILTINS.contains(&"splashes"),
        "the splash picker must be enabled by default"
    );
    assert!(
        DEFAULT_BUILTINS.contains(&"splashes_default"),
        "the home-screen splash renderer must be enabled by default"
    );
}

#[test]
fn removed_sub_tool_tables_error() {
    for &tool in EDIT_SUB_TOOLS {
        let raw: RawConfig = toml::from_str(&format!("[plugins.{tool}]\n")).unwrap();
        let Err(err) = raw.into_config() else {
            panic!("plugins.{tool} should be rejected");
        };
        let msg = err.to_string();
        assert!(
            msg.contains(&format!("plugins.{tool} was removed"))
                && msg.contains("plugins.edit = {"),
            "error should point at plugins.edit, got: {msg}"
        );
    }
}

#[test_case("enabled = false" ; "enabled_false")]
#[test_case("search_result_limit = 50" ; "opts_only")]
fn unknown_plugin_name_errors(body: &str) {
    let raw: RawConfig = toml::from_str(&format!("[plugins.gerp]\n{body}\n")).unwrap();
    let Err(err) = raw.into_config() else {
        panic!("plugins.gerp should be rejected");
    };
    let msg = err.to_string();
    assert!(
        msg.contains("no bundled plugin is named \"gerp\"") && msg.contains("grep"),
        "error should name the typo and list bundled plugins, got: {msg}"
    );
}

#[test]
fn disabling_a_plugin_leaves_its_tool_name_free() {
    let raw: RawConfig = toml::from_str("[plugins.grep]\nenabled = false\n").unwrap();
    let config = raw.into_config().unwrap();
    assert!(
        config.agent.disabled_tools.is_empty(),
        "a disabled plugin never registers, so nothing may filter its name away"
    );
}

#[test]
fn disabled_plugin_keeps_opts_but_not_load_entry() {
    let raw: RawConfig =
        toml::from_str("[plugins.bash]\nenabled = false\ntimeout_secs = 180\n").unwrap();
    let config = raw.into_config().unwrap();
    assert!(!config.plugins.names.contains(&"bash".to_string()));
    assert_eq!(
        config.plugins.opts["bash"]["timeout_secs"],
        serde_json::json!(180),
        "opts survive for when the plugin is re-enabled"
    );
}

#[test_case("", true ; "on_by_default")]
#[test_case("[plugins.keep_awake]\nenabled = false\n", false ; "turned_off")]
fn keep_awake_loads_unless_turned_off(toml_src: &str, loads: bool) {
    let raw: RawConfig = toml::from_str(toml_src).unwrap();
    let config = raw.into_config().unwrap();
    assert_eq!(
        config.plugins.names.contains(&"keep_awake".to_string()),
        loads
    );
}

#[test]
fn renamed_tools_table_errors() {
    let raw: RawConfig = toml::from_str("[tools.bash]\nenabled = true\n").unwrap();
    let Err(err) = raw.into_config() else {
        panic!("old tools table should be rejected");
    };
    assert!(
        err.to_string().contains("renamed to `plugins`"),
        "got: {err}"
    );
}

#[test]
fn edit_sub_tool_toggles_flow_as_edit_opts() {
    let raw: RawConfig =
        toml::from_str("[plugins.edit]\nmultiedit = false\nedit_lines = true\n").unwrap();
    let config = raw.into_config().unwrap();
    assert_eq!(
        config.plugins.opts["edit"]["multiedit"],
        serde_json::json!(false)
    );
    assert_eq!(
        config.plugins.opts["edit"]["edit_lines"],
        serde_json::json!(true)
    );
    assert!(config.agent.disabled_tools.is_empty());
}

const GLOBAL_ALLOWED_HOST: &str = "ollama.lan";
const PROJECT_ALLOWED_HOST: &str = "searx.lan:8888";

#[test]
fn allowed_private_hosts_merge_and_defaults() {
    let global = RawConfig {
        net: NetFileConfig {
            allowed_private_hosts: Some(vec![GLOBAL_ALLOWED_HOST.into()]),
        },
        ..Default::default()
    };
    let project = RawConfig {
        net: NetFileConfig {
            allowed_private_hosts: Some(vec![PROJECT_ALLOWED_HOST.into()]),
        },
        ..Default::default()
    };
    let mut merged = global;
    merged.merge(project);
    let config = merged.into_config().unwrap();
    assert_eq!(
        config.net.allowed_private_hosts,
        vec![PROJECT_ALLOWED_HOST.to_string()]
    );
}

#[test]
fn memory_shows_as_many_lines_as_its_plugin_draws() {
    let lines = ToolOutputLines::DEFAULT;
    assert_eq!(lines.get("memory"), lines.other);
}
