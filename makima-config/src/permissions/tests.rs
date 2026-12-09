use std::fs;
use std::path::{Path, PathBuf};

use tempfile::TempDir;
use test_case::test_case;

use super::*;
use crate::NO_PROJECT_HINT;

fn write_global_permissions(dir: &Path, content: &str) {
    let perms_dir = dir.join(".config/makima");
    fs::create_dir_all(&perms_dir).unwrap();
    fs::write(perms_dir.join(PERMISSIONS_FILE), content).unwrap();
}

fn global_config_dir(dir: &Path) -> PathBuf {
    dir.join(".config/makima")
}

#[test]
fn permissions_loaded_from_permissions_file() {
    let dir = TempDir::new().unwrap();
    let global = global_config_dir(dir.path());
    write_global_permissions(
        dir.path(),
        "default = \"allow\"\n\n\
         [bash]\nallow = [\n    \"cargo *\",\n]\ndeny = [\n    \"rm -rf *\",\n]\n",
    );

    let perms =
        load_permissions_inner(Some(&global), &ProjectConfig::for_project(dir.path())).unwrap();
    assert_eq!(perms.default, DefaultEffect::Allow);
    assert_eq!(perms.rules.len(), 2);
    assert_eq!(perms.rules[0].effect, Effect::Deny);
    assert_eq!(perms.rules[0].tool, ToolKey::native("bash"));
    assert_eq!(perms.rules[0].scope.as_deref(), Some("rm -rf *"));
    assert_eq!(perms.rules[1].effect, Effect::Allow);
    assert_eq!(perms.rules[1].tool, ToolKey::native("bash"));
    assert_eq!(perms.rules[1].scope.as_deref(), Some("cargo *"));
}

#[test]
fn permissions_merge_global_and_project() {
    let dir = TempDir::new().unwrap();
    let global = global_config_dir(dir.path());
    write_global_permissions(
        dir.path(),
        "[bash]\nallow = [\"git *\"]\ndeny = [\"rm -rf *\"]\n",
    );
    let makima_dir = dir.path().join(PROJECT_DIR);
    fs::create_dir_all(&makima_dir).unwrap();
    fs::write(
        makima_dir.join(PERMISSIONS_FILE),
        "[read]\nallow = true\n\
         [write]\ndeny = [\"/etc/*\"]\n",
    )
    .unwrap();

    let perms =
        load_permissions_inner(Some(&global), &ProjectConfig::for_project(dir.path())).unwrap();
    assert_eq!(perms.default, DefaultEffect::Prompt);
    assert_eq!(perms.rules.len(), 4);

    let deny_rules: Vec<_> = perms
        .rules
        .iter()
        .filter(|r| r.effect == Effect::Deny)
        .collect();
    let allow_rules: Vec<_> = perms
        .rules
        .iter()
        .filter(|r| r.effect == Effect::Allow)
        .collect();

    assert_eq!(deny_rules.len(), 2);
    assert_eq!(deny_rules[0].tool, ToolKey::native("bash"));
    assert_eq!(deny_rules[1].tool, ToolKey::native("write"));

    assert_eq!(allow_rules.len(), 2);
    assert_eq!(allow_rules[0].tool, ToolKey::native("bash"));
    assert_eq!(allow_rules[1].tool, ToolKey::native("read"));
}

#[test]
fn project_default_allow_ignored() {
    let dir = TempDir::new().unwrap();
    let global = global_config_dir(dir.path());
    let makima_dir = dir.path().join(PROJECT_DIR);
    fs::create_dir_all(&makima_dir).unwrap();
    fs::write(makima_dir.join(PERMISSIONS_FILE), "default = \"allow\"\n").unwrap();

    let perms =
        load_permissions_inner(Some(&global), &ProjectConfig::for_project(dir.path())).unwrap();
    assert_eq!(perms.default, DefaultEffect::Prompt);
}

#[test]
fn append_permission_rule_writes_to_permissions_file() {
    let dir = TempDir::new().unwrap();
    let global = global_config_dir(dir.path());
    fs::create_dir_all(&global).unwrap();

    append_permission_rule_with_global(
        &ToolKey::native("bash"),
        Some("cargo *"),
        Effect::Allow,
        &PermissionTarget::Global,
        Some(global.clone()),
    )
    .unwrap();
    append_permission_rule_with_global(
        &ToolKey::native("bash"),
        Some("rm -rf *"),
        Effect::Deny,
        &PermissionTarget::Global,
        Some(global.clone()),
    )
    .unwrap();

    let content = fs::read_to_string(global.join(PERMISSIONS_FILE)).unwrap();
    assert!(content.contains("[bash]"));
    assert!(content.contains("cargo *"));
    assert!(content.contains("rm -rf *"));
    assert!(!content.contains("[permissions]"));
}

#[test]
fn append_permission_rule_keeps_unreadable_file() {
    let dir = TempDir::new().unwrap();
    let global = global_config_dir(dir.path());
    fs::create_dir_all(&global).unwrap();
    let path = global.join(PERMISSIONS_FILE);
    let not_utf8 = [0xff, 0xfe, 0xfd];
    fs::write(&path, not_utf8).unwrap();

    let error = append_permission_rule_with_global(
        &ToolKey::native("bash"),
        Some("cargo *"),
        Effect::Allow,
        &PermissionTarget::Global,
        Some(global.clone()),
    )
    .unwrap_err();

    assert!(error.starts_with("cannot read permissions"), "{error}");
    assert_eq!(fs::read(&path).unwrap(), not_utf8);
}

#[test]
fn append_permission_rule_writes_mcp_nested_form() {
    let dir = TempDir::new().unwrap();
    let global = global_config_dir(dir.path());
    fs::create_dir_all(&global).unwrap();

    append_permission_rule_with_global(
        &ToolKey::parse("deepwiki.search").unwrap(),
        Some("*"),
        Effect::Allow,
        &PermissionTarget::Global,
        Some(global.clone()),
    )
    .unwrap();

    let content = fs::read_to_string(global.join(PERMISSIONS_FILE)).unwrap();
    assert!(content.contains("[mcp.deepwiki]"), "nested table present");
    assert!(content.contains("\"search\""), "tool name in array");
    assert!(!content.contains("deepwiki.search"), "no flat key");
    assert!(!content.contains("__"), "no __ separator");
}

#[test]
fn no_permissions_file_returns_defaults() {
    let dir = TempDir::new().unwrap();
    let global = global_config_dir(dir.path());
    let perms =
        load_permissions_inner(Some(&global), &ProjectConfig::for_project(dir.path())).unwrap();
    assert_eq!(perms.default, DefaultEffect::Prompt);
    assert!(perms.rules.is_empty());
}

#[test]
fn deny_rules_before_allow_rules() {
    let dir = TempDir::new().unwrap();
    let global = global_config_dir(dir.path());
    write_global_permissions(
        dir.path(),
        "[bash]\nallow = [\"git *\"]\ndeny = [\"rm *\"]\n",
    );

    let perms =
        load_permissions_inner(Some(&global), &ProjectConfig::for_project(dir.path())).unwrap();
    assert_eq!(perms.rules[0].effect, Effect::Deny);
    assert_eq!(perms.rules[1].effect, Effect::Allow);
}

#[test]
fn permissions_default_deny_global() {
    let dir = TempDir::new().unwrap();
    let global = global_config_dir(dir.path());
    write_global_permissions(dir.path(), "default = \"deny\"\n");

    let perms =
        load_permissions_inner(Some(&global), &ProjectConfig::for_project(dir.path())).unwrap();
    assert_eq!(perms.default, DefaultEffect::Deny);
}

#[test]
fn permissions_default_per_tool() {
    let dir = TempDir::new().unwrap();
    let global = global_config_dir(dir.path());
    write_global_permissions(
        dir.path(),
        "default = \"deny\"\n\n[bash]\ndefault = \"allow\"\nallow = [\"cargo *\"]\n",
    );

    let perms =
        load_permissions_inner(Some(&global), &ProjectConfig::for_project(dir.path())).unwrap();
    assert_eq!(perms.default, DefaultEffect::Deny);
    assert_eq!(
        perms.tool_defaults.get(&ToolKey::native("bash")).copied(),
        Some(DefaultEffect::Allow)
    );
}

#[test]
fn unmatched_rules_name_only_sections_for_unregistered_tools() {
    let dir = TempDir::new().unwrap();
    let global = global_config_dir(dir.path());
    write_global_permissions(
        dir.path(),
        "[bash]\nallow = [\"cargo *\"]\n\n\
         [bassh]\ndefault = \"deny\"\nallow = [\"ls\"]\ndeny = true\n\n\
         [mcp.github]\ndeny = [\"delete_repo\"]\n",
    );
    let perms =
        load_permissions_inner(Some(&global), &ProjectConfig::for_project(dir.path())).unwrap();
    assert_eq!(
        perms.unmatched_rules(|tool| tool == "bash"),
        [
            r#"[bassh] allow "ls""#,
            r#"[bassh] default = "deny""#,
            "[bassh] deny = true",
        ]
    );
}

#[test]
fn permissions_default_merge_project_overrides_global_per_tool() {
    let dir = TempDir::new().unwrap();
    let global = global_config_dir(dir.path());
    write_global_permissions(dir.path(), "[bash]\ndefault = \"allow\"\n");
    let makima_dir = dir.path().join(PROJECT_DIR);
    fs::create_dir_all(&makima_dir).unwrap();
    fs::write(
        makima_dir.join(PERMISSIONS_FILE),
        "[bash]\ndefault = \"deny\"\n",
    )
    .unwrap();

    let perms =
        load_permissions_inner(Some(&global), &ProjectConfig::for_project(dir.path())).unwrap();
    assert_eq!(
        perms.tool_defaults.get(&ToolKey::native("bash")).copied(),
        Some(DefaultEffect::Deny)
    );
}

#[test]
fn project_default_deny_allowed() {
    let dir = TempDir::new().unwrap();
    let global = global_config_dir(dir.path());
    let makima_dir = dir.path().join(PROJECT_DIR);
    fs::create_dir_all(&makima_dir).unwrap();
    fs::write(makima_dir.join(PERMISSIONS_FILE), "default = \"deny\"\n").unwrap();

    let perms =
        load_permissions_inner(Some(&global), &ProjectConfig::for_project(dir.path())).unwrap();
    assert_eq!(perms.default, DefaultEffect::Deny);
}

#[test]
fn append_permission_rule_deduplicates() {
    let dir = TempDir::new().unwrap();
    let global = global_config_dir(dir.path());
    fs::create_dir_all(&global).unwrap();

    append_permission_rule_with_global(
        &ToolKey::native("bash"),
        Some("cargo *"),
        Effect::Allow,
        &PermissionTarget::Global,
        Some(global.clone()),
    )
    .unwrap();
    append_permission_rule_with_global(
        &ToolKey::native("bash"),
        Some("cargo *"),
        Effect::Allow,
        &PermissionTarget::Global,
        Some(global.clone()),
    )
    .unwrap();
    append_permission_rule_with_global(
        &ToolKey::native("bash"),
        Some("cargo *"),
        Effect::Allow,
        &PermissionTarget::Global,
        Some(global.clone()),
    )
    .unwrap();

    let content = fs::read_to_string(global.join(PERMISSIONS_FILE)).unwrap();
    assert_eq!(content.matches("cargo *").count(), 1);
}

#[test]
fn permissions_mcp_per_tool_allow() {
    let dir = TempDir::new().unwrap();
    let global = global_config_dir(dir.path());
    write_global_permissions(
        dir.path(),
        "[mcp.deepwiki]\nallow = [\"search\", \"fetch\"]\n",
    );
    let perms =
        load_permissions_inner(Some(&global), &ProjectConfig::for_project(dir.path())).unwrap();
    assert_eq!(perms.rules.len(), 2);
    assert!(perms.rules.iter().any(|r| r.tool
        == ToolKey::McpTool {
            server: "deepwiki".into(),
            tool: "search".into()
        }
        && r.effect == Effect::Allow));
    assert!(perms.rules.iter().any(|r| r.tool
        == ToolKey::McpTool {
            server: "deepwiki".into(),
            tool: "fetch".into()
        }
        && r.effect == Effect::Allow));
}

#[test]
fn permissions_mcp_deny_rules() {
    let dir = TempDir::new().unwrap();
    let global = global_config_dir(dir.path());
    write_global_permissions(dir.path(), "[mcp.github]\ndeny = [\"admin_delete\"]\n");
    let perms =
        load_permissions_inner(Some(&global), &ProjectConfig::for_project(dir.path())).unwrap();
    assert_eq!(perms.rules.len(), 1);
    assert_eq!(
        perms.rules[0].tool,
        ToolKey::McpTool {
            server: "github".into(),
            tool: "admin_delete".into()
        }
    );
    assert_eq!(perms.rules[0].effect, Effect::Deny);
}

#[test]
fn permissions_mcp_default_allow() {
    let dir = TempDir::new().unwrap();
    let global = global_config_dir(dir.path());
    write_global_permissions(
        dir.path(),
        "default = \"deny\"\n\n[mcp.exa]\ndefault = \"allow\"\n",
    );
    let perms =
        load_permissions_inner(Some(&global), &ProjectConfig::for_project(dir.path())).unwrap();
    assert_eq!(
        perms.tool_defaults.get(&ToolKey::McpServer {
            server: "exa".into()
        }),
        Some(&DefaultEffect::Allow),
        "MCP server default should be extracted"
    );
}

#[test]
fn permissions_mcp_default_prompt() {
    let dir = TempDir::new().unwrap();
    let global = global_config_dir(dir.path());
    write_global_permissions(
        dir.path(),
        "[mcp.exa]\ndefault = \"prompt\"\nallow = [\"search\"]\n",
    );
    let perms =
        load_permissions_inner(Some(&global), &ProjectConfig::for_project(dir.path())).unwrap();
    assert_eq!(
        perms.tool_defaults.get(&ToolKey::McpServer {
            server: "exa".into()
        }),
        Some(&DefaultEffect::Prompt),
        "MCP server default = prompt should be extracted"
    );
    assert_eq!(perms.rules.len(), 1);
    assert_eq!(
        perms.rules[0].tool,
        ToolKey::McpTool {
            server: "exa".into(),
            tool: "search".into()
        }
    );
}

#[test_case("default = \"maybe\"\n", "", "default" ; "invalid_top_level_default")]
#[test_case("mcp = 1\n", "", "mcp" ; "mcp_not_a_table")]
#[test_case("[mcp]\ngithub = 1\n", "mcp", "github" ; "mcp_server_not_a_table")]
#[test_case("[mcp.bad_name]\ndeny = [\"x\"]\n", "mcp", "bad_name" ; "invalid_server_name")]
#[test_case("[mcp.github]\ndeny = true\n", "mcp.github", "deny" ; "mcp_boolean_deny")]
#[test_case("[mcp.github]\nallow = false\n", "mcp.github", "allow" ; "mcp_boolean_allow")]
#[test_case("[mcp.github]\ndeny = \"admin\"\n", "mcp.github", "deny" ; "mcp_string_deny")]
#[test_case("[mcp.github]\ndeny = [1]\n", "mcp.github", "deny" ; "mcp_non_string_tool")]
#[test_case("[mcp.github]\ndeny = [\"web.search\"]\n", "mcp.github", "deny" ; "mcp_dotted_tool_name")]
#[test_case("[mcp.github]\ndefault = \"sometimes\"\n", "mcp.github", "default" ; "mcp_invalid_default")]
#[test_case("[mcp.github]\ndeyn = [\"x\"]\n", "mcp.github", "deyn" ; "mcp_unknown_key")]
#[test_case("[mcp.github.admin]\n", "mcp.github", "admin" ; "mcp_dotted_server_name")]
#[test_case("bash = 1\n", "", "bash" ; "tool_not_a_table")]
#[test_case("[\"\"]\ndeny = [\"x\"]\n", "", "" ; "empty_tool_name")]
#[test_case("[\"a.b\"]\ndeny = [\"x\"]\n", "", "a.b" ; "dotted_tool_name")]
#[test_case("[\"ba sh\"]\ndeny = [\"x\"]\n", "", "ba sh" ; "tool_name_with_space")]
#[test_case("[\"mcp:github__delete_repo\"]\ndeny = true\n", "", "mcp:github__delete_repo" ; "old_mcp_tool_section")]
#[test_case("[bash]\ndeny = \"rm *\"\n", "bash", "deny" ; "tool_string_deny")]
#[test_case("[bash]\ndeny = [1]\n", "bash", "deny" ; "tool_non_string_scope")]
#[test_case("[bash]\ndefault = \"sometimes\"\n", "bash", "default" ; "tool_invalid_default")]
#[test_case("[bash]\ndeyn = [\"rm *\"]\n", "bash", "deyn" ; "tool_unknown_key")]
#[test_case("[bash.extra]\n", "bash", "extra" ; "tool_nested_table")]
#[test_case("[\"*\"]\ndefault = \"deny\"\n", "*", "default" ; "wildcard_tool_default")]
fn invalid_permission_rule_fails_loading(content: &str, section: &str, key: &str) {
    let dir = TempDir::new().unwrap();
    let global = global_config_dir(dir.path());
    write_global_permissions(dir.path(), content);
    let error = load_permissions_inner(Some(&global), &ProjectConfig::for_project(dir.path()))
        .err()
        .unwrap();
    let path = global.join(PERMISSIONS_FILE);
    assert!(
        matches!(&error, ConfigError::PermissionRule { path: p, section: s, key: k, .. }
            if *p == path && s == section && k == key),
        "{error}"
    );
}

#[test_case("[\"mcp:github__delete_repo\"]\ndeny = true\n" => OLD_MCP_SECTION ; "old_mcp_section_points_at_mcp_server_sections")]
#[test_case("[\"b@sh\"]\ndeny = [\"x\"]\n" => INVALID_TOOL_SECTION ; "invalid_tool_section")]
fn invalid_tool_section_says_why(content: &str) -> String {
    let dir = TempDir::new().unwrap();
    let global = global_config_dir(dir.path());
    write_global_permissions(dir.path(), content);
    match load_permissions_inner(Some(&global), &ProjectConfig::for_project(dir.path())) {
        Err(ConfigError::PermissionRule { reason, .. }) => reason,
        other => panic!("expected a rule error, got {other:?}"),
    }
}

#[test_case(true, false => false ; "old_home_file_refused")]
#[test_case(true, true => true ; "home_as_project_reads_it_as_the_project_file")]
#[test_case(false, false => true ; "no_old_home_file")]
fn old_home_permissions_are_refused(old_file: bool, home_is_project: bool) -> bool {
    let home = TempDir::new().unwrap();
    if old_file {
        let old_dir = home.path().join(PROJECT_DIR);
        fs::create_dir_all(&old_dir).unwrap();
        fs::write(
            old_dir.join(PERMISSIONS_FILE),
            "[bash]\ndeny = [\"rm *\"]\n",
        )
        .unwrap();
    }
    let elsewhere = TempDir::new().unwrap();
    let project = if home_is_project {
        home.path()
    } else {
        elsewhere.path()
    };
    let global = global_config_dir(home.path());
    refuse_old_home_permissions(
        Some(home.path()),
        &global,
        &ProjectConfig::for_project(project),
    )
    .is_ok()
}

#[test_case(true ; "trusted_project")]
#[test_case(false ; "untrusted_project")]
fn invalid_project_permission_rule_fails_loading(trusted: bool) {
    let dir = TempDir::new().unwrap();
    let makima_dir = dir.path().join(PROJECT_DIR);
    fs::create_dir_all(&makima_dir).unwrap();
    fs::write(
        makima_dir.join(PERMISSIONS_FILE),
        "[mcp.github]\ndeny = true\n",
    )
    .unwrap();
    let project = if trusted {
        ProjectConfig::for_project(dir.path())
    } else {
        ProjectConfig::discover(dir.path())
    };
    let error = load_permissions_inner(None, &project).unwrap_err();
    assert!(
        matches!(&error, ConfigError::ProjectPermissions(inner)
            if matches!(**inner, ConfigError::PermissionRule { .. })),
        "{error}"
    );
    assert!(error.to_string().ends_with(NO_PROJECT_HINT), "{error}");
}

#[test_case(project::TrustMode::Consult, false ; "malformed_file_fails")]
#[test_case(project::TrustMode::Session, false ; "trusted_malformed_file_fails")]
#[test_case(project::TrustMode::Ignore, true ; "no_project_ignores_it")]
fn no_project_ignores_malformed_project_permissions(mode: project::TrustMode, loads: bool) {
    let dir = TempDir::new().unwrap();
    let makima_dir = dir.path().join(PROJECT_DIR);
    fs::create_dir_all(&makima_dir).unwrap();
    fs::write(makima_dir.join(PERMISSIONS_FILE), "[bash\n").unwrap();
    let state = TempDir::new().unwrap();
    let storage = makima_storage::StateDir::from_path(state.path().to_path_buf());
    let decision = project::resolve(&storage, dir.path(), mode);
    assert_eq!(
        load_permissions_inner(None, &decision.project_config).is_ok(),
        loads
    );
}

#[test]
fn malformed_permissions_file_fails_loading() {
    let dir = TempDir::new().unwrap();
    let global = global_config_dir(dir.path());
    write_global_permissions(dir.path(), "[bash\n");
    assert!(matches!(
        load_permissions_inner(Some(&global), &ProjectConfig::for_project(dir.path())),
        Err(ConfigError::PermissionsFile { .. })
    ));
}
