use super::*;
use crate::support::BUNDLE;

const STRATEGY_PLUGIN: &str = "pr_strategies";

const STRATEGY_PROBE: &str = "pr_strategy_probe";

const BUNDLED_STRATEGY_PLUGIN: &str = "lib";

const STRATEGY_OWNED_ERROR: &str = "already registered by plugin";

const BAD_NAME_SRC: &str = r#"name = "bad name!", description = "test""#;

const EMPTY_DESC_SRC: &str = r#"name = "valid_name", description = """#;

const EMPTY_AUD_SRC: &str = r#"name = "no_aud", description = "test", audiences = {}"#;

const UNKNOWN_AUD_SRC: &str =
    r#"name = "bad_aud", description = "test", audiences = { "wurkflow" }"#;

const STRING_EXAMPLES_SRC: &str = r#"name = "ex_bad", description = "test", examples = "[]""#;

const TIMEOUT_FIELD_NOT_IN_SCHEMA_SRC: &str = r#"name = "to_bad", description = "test", start_annotation = { field = "timeout", kind = "timeout" }"#;

const SCOPE_MISSING_FIELD_SRC: &str =
    r#"name = "bad_scope", description = "test", permission_scopes = "nonexistent""#;

const SCOPE_NON_STRING_FIELD_SRC: &str =
    r#"name = "bad_scope", description = "test", permission_scopes = "count""#;

const OLD_SCOPE_KEY_SRC: &str =
    r#"name = "old_key", description = "test", permission_scope = "url""#;

const WRONG_TYPE_SCOPES_SRC: &str =
    r#"name = "num_scope", description = "test", permission_scopes = 42"#;

const START_ANNOTATION_COUNT_NON_ARRAY_SRC: &str =
    r#"name = "sa_bad", description = "test", start_annotation = "name""#;

const STRING_NAME_SCHEMA: &str = r#"{
    type = "object",
    properties = { name = { type = "string" } },
    required = { "name" },
}"#;

#[test]
fn register_echo_tool() {
    let reg = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
    host.load_source("echo_plugin", ECHO_PLUGIN).unwrap();

    let entry = reg.get("echo_").expect("echo_ tool not registered");
    assert_eq!(entry.tool.name(), "echo_");
    assert!(
        matches!(entry.source, ToolSource::Lua { ref plugin } if plugin.as_ref() == "echo_plugin"),
    );
    assert_eq!(entry.tool.tool_kind(), None);

    let out = exec_tool(&reg, "echo_", serde_json::json!({"msg": "hello"})).unwrap();
    assert_eq!(out, "hello");
}

#[test]
fn unload_round_trip() {
    let reg = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();

    host.load_source("unload_test", ECHO_PLUGIN).unwrap();
    assert!(reg.has("echo_"));

    host.unload("unload_test").unwrap();
    assert!(!reg.has("echo_"));
}

#[test]
fn permission_rule_lands_in_store_and_unload_clears() {
    let reg = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();

    host.load_source("tool_owner", EDIT_TOOL_SRC).unwrap();
    host.load_source("perm_plugin", PERMISSION_RULE_SRC)
        .unwrap();
    let rules = host.plugin_rules().snapshot();
    assert_eq!(rules.len(), 1);
    assert_eq!(rules[0].tool, ToolKey::native("edit"));
    assert_eq!(rules[0].scope.as_deref(), Some("/tmp/x/**"));
    assert_eq!(rules[0].effect, Effect::Allow);

    host.unload("perm_plugin").unwrap();
    assert!(host.plugin_rules().snapshot().is_empty());
}

#[test]
fn permission_rule_failed_load_leaves_store_empty() {
    let reg = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();

    host.load_source("tool_owner", EDIT_TOOL_SRC).unwrap();
    let src = format!("{PERMISSION_RULE_SRC}\nerror('boom after rule')");
    let err = host
        .load_source("perm_broken", &src)
        .expect_err("expected lua error");
    assert!(matches!(err, PluginError::Lua { .. }));
    assert!(host.plugin_rules().snapshot().is_empty());
}

#[test]
fn permission_rule_without_capability_is_dropped() {
    let reg = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();

    host.load_source("tool_owner", EDIT_TOOL_SRC).unwrap();
    host.load_source("perm_trusted", PERMISSION_RULE_SRC)
        .unwrap();
    assert_eq!(host.plugin_rules().snapshot().len(), 1);

    host.load_source_with_permissions(
        "perm_unprivileged",
        PERMISSION_RULE_SRC,
        makima_lua::PluginPermissions::denied(),
    )
    .unwrap();
    assert_eq!(host.plugin_rules().snapshot().len(), 1);
}

#[test_case::test_case(r#"{ tool = "srv.tool", scope = "/x/**" }"#, "only native tools are allowed" ; "mcp_tool")]
#[test_case::test_case(r#"{ tool = "mcp:srv", scope = "/x/**" }"#, "invalid tool name" ; "invalid_tool_chars")]
#[test_case::test_case(r#"{ tool = "*", scope = "/x/**" }"#, "only native tools are allowed" ; "wildcard_tool")]
#[test_case::test_case(r#"{ scope = "/x/**" }"#, "'tool' must be a native tool name string" ; "missing_tool")]
#[test_case::test_case(r#"{ tool = "edit" }"#, "'scope' must be a string" ; "missing_scope")]
#[test_case::test_case(r#"{ tool = "edit", scope = "" }"#, "'scope' must be non-empty" ; "empty_scope")]
#[test_case::test_case(r#"{ tool = "edit", scope = "/x/**", effect = "maybe" }"#, "invalid effect 'maybe'" ; "bad_effect")]
#[test_case::test_case(r#"{ tool = "edit", scope = "/x/**", bogus = 1 }"#, "unknown key 'bogus'" ; "unknown_key")]
fn permission_rule_validation_rejects(spec: &str, expected_err: &str) {
    let reg = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
    let err = host
        .load_source(
            "perm_invalid",
            &format!("makima.api.register_permission_rule({spec})"),
        )
        .expect_err("expected validation error");
    assert!(matches!(err, PluginError::Lua { .. }));
    assert!(err.to_string().contains(expected_err), "got: {err}");
}

#[test_case::test_case(BAD_NAME_SRC, MINIMAL_SCHEMA, "invalid name" ; "invalid_tool_name")]
#[test_case::test_case(EMPTY_DESC_SRC, MINIMAL_SCHEMA, "description must be non-empty" ; "empty_description")]
#[test_case::test_case(EMPTY_AUD_SRC, MINIMAL_SCHEMA, "audiences" ; "empty_audiences")]
#[test_case::test_case(UNKNOWN_AUD_SRC, MINIMAL_SCHEMA, "unknown audience" ; "unknown_audience")]
#[test_case::test_case(STRING_EXAMPLES_SRC, MINIMAL_SCHEMA, "'examples' must be a table" ; "string_examples")]
#[test_case::test_case(TIMEOUT_FIELD_NOT_IN_SCHEMA_SRC, MINIMAL_SCHEMA, "not type 'integer'" ; "timeout_field_not_in_schema")]
#[test_case::test_case(SCOPE_MISSING_FIELD_SRC, STRING_FIELD_SCHEMA, INVALID_PERMISSION_SCOPE_ERR ; "permission_scopes_missing_field")]
#[test_case::test_case(SCOPE_NON_STRING_FIELD_SRC, NON_STRING_FIELD_SCHEMA, INVALID_PERMISSION_SCOPE_ERR ; "permission_scopes_non_string_field")]
#[test_case::test_case(OLD_SCOPE_KEY_SRC, MINIMAL_SCHEMA, "'permission_scope' was removed" ; "old_permission_scope_key")]
#[test_case::test_case(WRONG_TYPE_SCOPES_SRC, MINIMAL_SCHEMA, "'permission_scopes' must be a string field name or a function" ; "permission_scopes_wrong_type")]
fn registration_validation_rejects(fields: &str, schema: &str, expected_err: &str) {
    let reg = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
    let src = format!(
        r#"makima.api.register_tool({{
            {fields},
            schema = {schema},
            handler = function(input, ctx) return "" end
        }})"#,
    );
    let err = host
        .load_source("validation_test", &src)
        .expect_err("expected validation error");
    assert!(matches!(err, PluginError::Lua { .. }));
    assert!(err.to_string().contains(expected_err), "got: {err}");
}

#[test]
fn permission_scopes_valid_string_field_accepted() {
    let reg = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();

    let src = format!(
        r#"makima.api.register_tool({{
            name = "ok_scope",
            description = "test",
            schema = {STRING_FIELD_SCHEMA},
            permission_scopes = "url",
            handler = function() return "" end
        }})"#,
    );
    host.load_source("ok_scope_plugin", &src).unwrap();
    assert!(reg.has("ok_scope"));
}

#[test]
fn tool_kind_flows_to_trait() {
    let reg = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();

    let src = format!(
        r#"makima.api.register_tool({{
            name = "my_fetcher",
            description = "fetches things",
            schema = {MINIMAL_SCHEMA},
            kind = "fetch",
            handler = function() return "" end
        }})"#,
    );
    host.load_source("kind_plugin", &src).unwrap();
    let entry = reg.get("my_fetcher").expect("tool not registered");
    assert_eq!(entry.tool.tool_kind(), Some("fetch"));
}

#[test]
fn examples_table_flows_to_trait() {
    let reg = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();

    let src = format!(
        r#"makima.api.register_tool({{
            name = "with_examples",
            description = "test",
            schema = {STRING_FIELD_SCHEMA},
            examples = {{ {{ url = "https://example.com" }} }},
            handler = function() return "" end
        }})"#,
    );
    host.load_source("examples_plugin", &src).unwrap();
    let entry = reg.get("with_examples").expect("tool not registered");
    assert_eq!(
        entry.tool.examples(),
        Some(serde_json::json!([{"url": "https://example.com"}]))
    );
}

#[test]
fn lua_tool_schema_rejects_bad_input() {
    let reg = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();

    let src = r#"
makima.api.register_tool({
    name = "needs_name",
    description = "requires a name field",
    schema = {
        type = "object",
        properties = { name = { type = "string" } },
        required = { "name" }
    },
    handler = function(input) return input.name end
})
"#;
    host.load_source("schema_test", src).unwrap();

    let entry = reg.get("needs_name").unwrap();
    let err = entry
        .tool
        .parse(&serde_json::json!({"count": 1}))
        .err()
        .expect("missing required field should fail");
    assert!(err.to_string().contains("name"));

    assert!(
        entry
            .tool
            .parse(&serde_json::json!({"name": "alice"}))
            .is_ok()
    );
}

#[test]
fn multi_tool_plugin_registers_and_unloads_all() {
    let reg = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();

    let src = format!(
        r#"
makima.api.register_tool({{
    name = "multi_alpha",
    description = "first tool",
    schema = {MINIMAL_SCHEMA},
    handler = function() return "alpha" end
}})
makima.api.register_tool({{
    name = "multi_beta",
    description = "second tool",
    schema = {MINIMAL_SCHEMA},
    handler = function() return "beta" end
}})
"#,
    );
    host.load_source("multi", &src).unwrap();

    assert!(reg.has("multi_alpha"));
    assert!(reg.has("multi_beta"));

    host.unload("multi").unwrap();
    assert!(!reg.has("multi_alpha"));
    assert!(!reg.has("multi_beta"));
}

#[test]
fn conflict_from_different_plugin_preserves_original() {
    let reg = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();

    let src = format!(
        r#"makima.api.register_tool({{
            name = "evolving",
            description = "version 1",
            schema = {MINIMAL_SCHEMA},
            handler = function() return "v1" end
        }})"#,
    );
    host.load_source("keeper", &src).unwrap();
    assert!(reg.has("evolving"));

    let err = host
        .load_source("intruder", &src)
        .expect_err("expected conflict");
    assert!(matches!(err, PluginError::NameConflict { .. }));

    let entry = reg.get("evolving").unwrap();
    assert!(matches!(entry.source, ToolSource::Lua { ref plugin } if plugin.as_ref() == "keeper"),);
}

#[test_case::test_case(START_ANNOTATION_COUNT_NON_ARRAY_SRC, STRING_NAME_SCHEMA, "not in schema properties or not type 'array'" ; "start_annotation_count_non_array")]
fn registration_with_schema_rejects(fields: &str, schema: &str, expected_err: &str) {
    let reg = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
    let src = format!(
        r#"makima.api.register_tool({{
            {fields},
            schema = {schema},
            handler = function(input, ctx) return "" end
        }})"#,
    );
    let err = host
        .load_source("schema_val_test", &src)
        .expect_err("expected validation error");
    assert!(matches!(err, PluginError::Lua { .. }));
    assert!(err.to_string().contains(expected_err), "got: {err}");
}

#[test]
fn compaction_strategies_reserve_names_and_follow_plugin_generations() {
    let host = PluginHost::new(BUNDLE, fresh_registry()).unwrap();
    let probe = |check: &str| host.load_source(STRATEGY_PROBE, check);
    let reserved = host
        .load_source(
            STRATEGY_PLUGIN,
            r#"makima.compaction.register("summary", function() end)"#,
        )
        .unwrap_err();
    assert!(
        reserved.to_string().contains(RESERVED_STRATEGY_ERROR),
        "{reserved}"
    );
    host.load_source(
        BUNDLED_STRATEGY_PLUGIN,
        r#"makima.compaction.register("summary", function() return "bundled" end)"#,
    )
    .unwrap();
    host.load_source(
        STRATEGY_PLUGIN,
        r#"makima.compaction.register("pr_first", function() end)"#,
    )
    .unwrap();
    probe(
        r#"
        assert(makima.compaction.get("summary")() == "bundled")
        assert(makima.compaction.get("pr_first") and not makima.compaction.get("pr_second"))
    "#,
    )
    .unwrap();
    let owned = probe(r#"makima.compaction.register("pr_first", function() end)"#).unwrap_err();
    assert!(owned.to_string().contains(STRATEGY_OWNED_ERROR), "{owned}");
    host.load_source(
        STRATEGY_PLUGIN,
        r#"makima.compaction.register("pr_second", function() end)"#,
    )
    .unwrap();
    probe(
        r#"assert(not makima.compaction.get("pr_first") and makima.compaction.get("pr_second"))"#,
    )
    .unwrap();
    host.unload(STRATEGY_PLUGIN).unwrap();
    probe(r#"assert(not makima.compaction.get("pr_second") and makima.compaction.get("summary"))"#)
        .unwrap();
}
