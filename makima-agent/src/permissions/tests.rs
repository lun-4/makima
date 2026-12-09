use std::future::Future;

use flume::Receiver;

use super::scope::{generalize_bash_segment, generalize_scope};
use super::*;
use crate::Envelope;
use crate::journal::JournalChange;
use crate::session::AnswerKey;
use makima_providers::{Message, TokenUsage};
use makima_storage::id::AgentId;
use makima_storage::session_state::StateChange;
use makima_storage::sessions::Session;
use std::sync::Barrier;
use std::thread;
use test_case::test_case;

const PLAN_FILE: &str = "/home/user/.local/state/makima/plans/test.md";
const TEST_CWD: &str = "/tmp";
const MCP_SERVER: &str = "deepwiki";
const MCP_TOOL: &str = "deepwiki.search";
const MCP_ARGS: &str = "{\"q\":\"makima\"}";
const READ_TOOL: &str = "read";
const READ_SCOPE: &str = "/home/user/project/src/main.rs";

const ALLOWED: &str = "allowed";
const DENIED: &str = "denied";
const PROMPTS: &str = "prompts";
const PROJECT_DIR: &str = ".makima";
const PROJECT_PERMISSIONS: &str = ".makima/permissions.toml";

fn outcome(check: PermissionCheck) -> &'static str {
    match check {
        PermissionCheck::Allowed => ALLOWED,
        PermissionCheck::Denied => DENIED,
        PermissionCheck::NeedsPrompt { .. } => PROMPTS,
    }
}

fn mcp_tool_key() -> ToolKey {
    ToolKey::parse(MCP_TOOL).expect("test tool key parses")
}

fn mcp_server_key() -> ToolKey {
    ToolKey::McpServer {
        server: MCP_SERVER.into(),
    }
}
fn make_config(rules: Vec<PermissionRule>) -> PermissionsConfig {
    PermissionsConfig {
        rules,
        ..Default::default()
    }
}

fn allow_rule(scope: &str) -> PermissionRule {
    PermissionRule {
        tool: ToolKey::native("bash"),
        scope: Some(scope.into()),
        effect: Effect::Allow,
    }
}

fn deny_rule(scope: &str) -> PermissionRule {
    PermissionRule {
        tool: ToolKey::native("bash"),
        scope: Some(scope.into()),
        effect: Effect::Deny,
    }
}

fn mgr_with(config: PermissionsConfig, cwd: PathBuf) -> PermissionManager {
    let project_config = ProjectConfig::for_project(&cwd);
    PermissionManager::new(config, cwd, project_config, Arc::default())
}

fn default_mgr() -> PermissionManager {
    mgr_with(PermissionsConfig::default(), PathBuf::from("/tmp"))
}

fn plugin_edit_rule(scope: &str, effect: Effect) -> PermissionRule {
    PermissionRule {
        tool: ToolKey::native("edit"),
        scope: Some(scope.into()),
        effect,
    }
}

#[test_case("*", "anything" => true ; "star")]
#[test_case("cargo *", "cargo test" => true ; "prefix")]
#[test_case("cargo *", "git push" => false ; "prefix_no_match")]
#[test_case("pwd *", "pwd" => true ; "space_star_matches_bare_command")]
#[test_case("pwd *", "pwd -L" => true ; "space_star_matches_with_args")]
#[test_case("pwd *", "pwdx" => false ; "space_star_no_partial_token")]
#[test_case("src/**", "src/main.rs" => true ; "glob")]
#[test_case("src/**", "src/deep/nested/file.rs" => true ; "glob_deep_nested")]
#[test_case("src/**", "src" => true ; "glob_exact_prefix")]
#[test_case("src/**", "srcfoo" => false ; "glob_no_bare_prefix")]
#[test_case("src/**", "other/src/main.rs" => false ; "glob_no_inner_match")]
fn scope_match(pattern: &str, value: &str) -> bool {
    scope_matches(pattern, value)
}

/// A pattern is universal only when the trailing glob is all it says.
#[test_case("*" => true ; "star")]
#[test_case("**" => true ; "double_star")]
#[test_case("/*" => true ; "root_star")]
#[test_case("/**" => true ; "root_double_star")]
#[test_case("//**" => true ; "doubled_root_slash")]
#[test_case("/./**" => true ; "root_dot")]
#[test_case("/usr/../**" => true ; "root_by_parent")]
#[test_case("/tmp/**" => false ; "directory_subtree")]
#[test_case("cargo *" => false ; "bash_command")]
#[test_case("/" => false ; "root_without_glob")]
#[test_case("" => false ; "empty")]
fn universal_scope(pattern: &str) -> bool {
    is_universal_scope(pattern)
}
#[test_case(vec!["cd /tmp", "cargo test"], vec!["cd *", "cargo *"], true ; "all_allowed")]
#[test_case(vec!["cd /tmp", "cargo test"], vec!["cargo *"], false ; "missing_rule")]
fn compound_check(scopes: Vec<&str>, rules: Vec<&str>, expect_allowed: bool) {
    let mgr = mgr_with(
        make_config(rules.into_iter().map(allow_rule).collect()),
        PathBuf::from("/tmp"),
    );
    let check = mgr.check_multi(&ToolKey::native("bash"), &scopes, false, None);
    assert_eq!(matches!(check, PermissionCheck::Allowed), expect_allowed);
}

#[test]
fn compound_denied_if_any_segment_denied() {
    let mgr = mgr_with(
        make_config(vec![
            allow_rule("cd *"),
            allow_rule("cargo *"),
            deny_rule("rm *"),
        ]),
        PathBuf::from("/tmp"),
    );
    assert!(matches!(
        mgr.check_multi(
            &ToolKey::native("bash"),
            &["cd /tmp", "cargo test", "rm -rf /"],
            false,
            None
        ),
        PermissionCheck::Denied
    ));
}

#[test]
fn complex_constructs_force_prompt_even_with_allow_star() {
    let mgr = mgr_with(make_config(vec![allow_rule("*")]), PathBuf::from("/tmp"));
    assert!(matches!(
        mgr.check_multi(&ToolKey::native("bash"), &["echo $(whoami)"], true, None),
        PermissionCheck::NeedsPrompt { .. }
    ));
}

#[test_case("write", "/tmp/file.txt" => true ; "write_in_cwd")]
#[test_case("write", "/etc/passwd" => false ; "write_outside_cwd")]
#[test_case("task_spawn", "research" => true ; "task_spawn_allowed")]
#[test_case("bash", "cargo test" => false ; "bash_prompts")]
fn builtin_check(tool: &str, scope: &str) -> bool {
    matches!(
        default_mgr().check(&ToolKey::native(tool), scope, None),
        PermissionCheck::Allowed
    )
}

#[test]
#[cfg(unix)]
fn scope_matches_resolves_symlinked_parent() {
    let tmp = std::env::temp_dir();
    let real = tmp.join("__makima_test_scope_symlink_real");
    let link = tmp.join("__makima_test_scope_symlink_link");
    let _ = std::fs::remove_dir_all(&real);
    let _ = std::fs::remove_file(&link);
    std::fs::create_dir_all(&real).unwrap();
    std::os::unix::fs::symlink(&real, &link).unwrap();

    let pattern = format!("{}/**", real.display());
    let value = format!("{}/new_file.txt", link.display());
    assert!(
        scope_matches(&pattern, &value),
        "symlinked parent should resolve: pattern={pattern}, value={value}"
    );

    let _ = std::fs::remove_dir_all(&real);
    let _ = std::fs::remove_file(&link);
}

#[test]
fn scope_matches_relative_pattern_before_dir_exists() {
    // A relative rule like `dist/**` must match an absolute value even
    // before the directory exists.
    let cwd = std::env::current_dir().unwrap();
    let value = cwd.join("__makima_nonexistent_dist/file.txt");
    assert!(!value.exists(), "test dir must not exist");
    assert!(
        scope_matches("__makima_nonexistent_dist/**", &value.to_string_lossy()),
        "relative pattern should match absolute value: value={}",
        value.display()
    );
}

#[test]
#[cfg(unix)]
fn scope_matches_symlinked_parent_with_nonexistent_tail() {
    // Regression: symlinked leading component plus a non-existent tail
    // (`proj`). Both sides must resolve the symlink before appending the
    // lexical tail, else the prefix stays lexical and this returns false.
    let tmp = std::env::temp_dir();
    let real = tmp.join("__makima_test_scope_symlink_tail_real");
    let link = tmp.join("__makima_test_scope_symlink_tail_link");
    let _ = std::fs::remove_dir_all(&real);
    let _ = std::fs::remove_file(&link);
    std::fs::create_dir_all(&real).unwrap();
    std::os::unix::fs::symlink(&real, &link).unwrap();

    // `proj` under the symlink does not exist.
    let pattern = format!("{}/proj/**", link.display());
    let value = format!("{}/proj/file.txt", link.display());
    assert!(
        scope_matches(&pattern, &value),
        "symlinked parent with non-existent tail should match: pattern={pattern}, value={value}"
    );

    let _ = std::fs::remove_dir_all(&real);
    let _ = std::fs::remove_file(&link);
}

#[test]
fn path_traversal_prompts() {
    let path = normalize_scope_path("/tmp/../etc/passwd", Path::new("/"));
    assert!(matches!(
        default_mgr().check(&ToolKey::native("write"), &path, None),
        PermissionCheck::NeedsPrompt { .. }
    ));
}

#[test]
fn session_rule_overrides_config() {
    let mgr = mgr_with(
        make_config(vec![allow_rule("cargo *")]),
        PathBuf::from("/tmp"),
    );
    mgr.add_session_rule(deny_rule("cargo *"));
    assert!(matches!(
        mgr.check(&ToolKey::native("bash"), "cargo test", None),
        PermissionCheck::Denied
    ));
}

#[test]
fn deny_overrides_default_allow() {
    let mgr = mgr_with(
        PermissionsConfig {
            default: DefaultEffect::Allow,
            rules: vec![deny_rule("rm *")],
            ..Default::default()
        },
        PathBuf::from("/tmp"),
    );
    assert!(matches!(
        mgr.check(&ToolKey::native("bash"), "rm -rf /", None),
        PermissionCheck::Denied
    ));
}

// When you allow "cargo test", we generalize to "cargo *" for convenience.
// But denies stay exact, you probably have a good reason to block that specific thing.
#[test]
fn allow_decision_generalizes() {
    let mgr = default_mgr();
    mgr.apply_decision(
        &ToolKey::native("bash"),
        &["cargo test --all".into()],
        &PermissionAnswer::AllowSession,
    );
    assert!(matches!(
        mgr.check(&ToolKey::native("bash"), "cargo build", None),
        PermissionCheck::Allowed
    ));
}

#[test]
fn deny_decision_uses_exact() {
    let mgr = default_mgr();
    mgr.apply_decision(
        &ToolKey::native("bash"),
        &["cargo test".into()],
        &PermissionAnswer::DenyAlwaysLocal,
    );
    assert!(matches!(
        mgr.check(&ToolKey::native("bash"), "cargo test", None),
        PermissionCheck::Denied
    ));
    assert!(matches!(
        mgr.check(&ToolKey::native("bash"), "cargo build", None),
        PermissionCheck::NeedsPrompt { .. }
    ));
}

/// A trusted folder collects the answer in `.makima/permissions.toml`. An
/// untrusted one keeps it for the session and gets no `.makima` directory,
/// for deny as much as for allow, because declining to trust a checkout
/// has to leave nothing behind in it. The deny that lasts is the global
/// one.
#[test_case(PermissionAnswer::AllowAlwaysProject, true, true ; "allow_is_written_when_trusted")]
#[test_case(PermissionAnswer::DenyAlwaysProject, false, true ; "deny_is_written_when_trusted")]
#[test_case(PermissionAnswer::AllowAlwaysProject, true, false ; "allow_stays_in_the_session_when_untrusted")]
#[test_case(PermissionAnswer::DenyAlwaysProject, false, false ; "deny_stays_in_the_session_when_untrusted")]
fn project_answer_is_written_only_in_a_trusted_folder(
    answer: PermissionAnswer,
    allowed: bool,
    trusted: bool,
) {
    let project = tempfile::tempdir().unwrap();
    let mgr = PermissionManager::new(
        PermissionsConfig::default(),
        project.path().to_path_buf(),
        if trusted {
            ProjectConfig::for_project(project.path())
        } else {
            ProjectConfig::discover(project.path())
        },
        Arc::default(),
    );

    mgr.apply_decision(&ToolKey::native("bash"), &["cargo test".into()], &answer);

    assert_eq!(mgr.session_rules_snapshot().len(), 1);
    assert_eq!(project.path().join(PROJECT_DIR).exists(), trusted);
    assert_eq!(project.path().join(PROJECT_PERMISSIONS).is_file(), trusted);
    let check = mgr.check(&ToolKey::native("bash"), "cargo test", None);
    assert_eq!(matches!(check, PermissionCheck::Allowed), allowed);
    assert_eq!(matches!(check, PermissionCheck::Denied), !allowed);
}

#[test]
fn boundary_inside_proceeds() {
    let tmp = std::env::temp_dir();
    let mgr = mgr_with(PermissionsConfig::default(), tmp.clone());
    assert!(
        mgr.boundary_block_reason(&tmp.join("some_file.txt"))
            .is_none()
    );
}

#[test]
fn boundary_outside_proceeds_via_prompt() {
    let tmp = std::env::temp_dir();
    let mgr = mgr_with(PermissionsConfig::default(), tmp);
    #[cfg(unix)]
    let outside = Path::new("/etc/hosts");
    #[cfg(windows)]
    let outside = Path::new(r"C:\Windows\System32\drivers\etc\hosts");
    assert!(mgr.boundary_block_reason(outside).is_none());
}

#[test]
fn boundary_dotdot_smuggling_proceeds_via_prompt() {
    let tmp = std::env::temp_dir();
    let sub = tmp.join("__makima_test_boundary");
    std::fs::create_dir_all(&sub).unwrap();
    #[cfg(unix)]
    let attack = sub
        .join("x")
        .join("..")
        .join("..")
        .join("..")
        .join("etc")
        .join("passwd");
    #[cfg(windows)]
    let attack = sub
        .join("x")
        .join("..")
        .join("..")
        .join("..")
        .join("Windows")
        .join("System32");
    let mgr = mgr_with(PermissionsConfig::default(), sub.clone());
    assert!(
        mgr.boundary_block_reason(&attack).is_none(),
        "outside-cwd dotdot path should prompt, not hard-block: {}",
        attack.display()
    );
    let _ = std::fs::remove_dir_all(&sub);
}

#[test]
#[cfg(unix)]
fn boundary_symlink_escape_proceeds_via_prompt() {
    // Lexical normalization resolves this inside (/project/escape), but
    // incremental canonicalization follows the symlink first, so `..`
    // escapes outside. The permission prompt catches it, not this function.
    let tmp = std::env::temp_dir();
    let project = tmp.join("__makima_test_symlink_escape");
    let _ = std::fs::remove_dir_all(&project);
    std::fs::create_dir_all(&project).unwrap();
    let link = project.join("link");
    let _ = std::os::unix::fs::symlink(&tmp, &link);

    let attack = link.join("..").join("escape_target");
    let mgr = mgr_with(PermissionsConfig::default(), project.clone());
    assert!(
        mgr.boundary_block_reason(&attack).is_none(),
        "outside-boundary edits are gated by the prompt, not hard-blocked: {}",
        attack.display()
    );
    let _ = std::fs::remove_dir_all(&project);
}

#[test]
fn boundary_nonexistent_cwd_proceeds_via_lexical_tail() {
    let missing = std::env::temp_dir().join("__makima_test_absent_cwd_xyz");
    let _ = std::fs::remove_dir_all(&missing);
    let mgr = mgr_with(PermissionsConfig::default(), missing.clone());
    assert!(
        mgr.boundary_block_reason(&missing.join("file.txt"))
            .is_none()
    );
}

#[test]
fn permission_answer_roundtrip() {
    for a in [
        PermissionAnswer::AllowOnce,
        PermissionAnswer::AllowSession,
        PermissionAnswer::AllowAlwaysLocal,
        PermissionAnswer::Deny,
        PermissionAnswer::DenyWithGuidance("hint".into()),
    ] {
        assert_eq!(PermissionAnswer::decode(&a.encode()), Some(a));
    }
}

#[test_case("Echo Ready", false, true => DENIED ; "native_head_matches_deny")]
#[test_case("Echo ready", false, true => ALLOWED ; "native_arguments_keep_case")]
#[test_case("Echo Ready", true, true => DENIED ; "forced_prompt_keeps_deny")]
#[test_case("Echo Ready", false, false => ALLOWED ; "bash_heads_keep_case")]
fn command_head_case_respects_shell_and_deny(
    command: &str,
    force_prompt: bool,
    ignore_command_head_case: bool,
) -> &'static str {
    let mgr = mgr_with(
        make_config(vec![allow_rule("*"), deny_rule("ECHO Ready")]),
        PathBuf::from(TEST_CWD),
    );
    outcome(mgr.check_inner(
        &ToolKey::native(BASH_TOOL_NAME),
        &[command],
        &[],
        force_prompt,
        ignore_command_head_case,
        None,
    ))
}

#[test_case(Effect::Deny, false => DENIED ; "target_deny_wins_over_raw_allow")]
#[test_case(Effect::Deny, true => DENIED ; "target_deny_wins_over_yolo")]
#[test_case(Effect::Allow, false => PROMPTS ; "target_allow_does_not_claim_raw_scope")]
fn supplemental_scopes_only_apply_deny_rules(effect: Effect, yolo: bool) -> &'static str {
    const INPUT: &str = "echo Ready";
    const TARGET: &str = "Microsoft.PowerShell.Utility\\Write-Output Ready";
    let mut rule = deny_rule(TARGET);
    rule.effect = effect;
    let mut config = make_config(vec![rule]);
    if effect == Effect::Deny {
        config.rules.push(allow_rule(INPUT));
    }
    config.yolo = yolo;
    let mgr = mgr_with(config, PathBuf::from(TEST_CWD));
    let check = mgr.check_inner(
        &ToolKey::native(BASH_TOOL_NAME),
        &[INPUT],
        &[TARGET.into()],
        false,
        true,
        None,
    );
    if let PermissionCheck::NeedsPrompt { scopes, .. } = &check {
        assert_eq!(scopes, &[INPUT]);
    }
    outcome(check)
}

#[test]
fn check_multi_force_prompt_skips_allow_rules() {
    let mgr = mgr_with(
        make_config(vec![allow_rule("cargo *"), allow_rule("git *")]),
        PathBuf::from("/tmp"),
    );
    assert!(matches!(
        mgr.check_multi(
            &ToolKey::native("bash"),
            &["cargo test", "git push"],
            false,
            None
        ),
        PermissionCheck::Allowed
    ));
    match mgr.check_multi(
        &ToolKey::native("bash"),
        &["cargo test", "git push"],
        true,
        None,
    ) {
        PermissionCheck::NeedsPrompt {
            scopes,
            force_prompt,
            ..
        } => {
            assert_eq!(scopes, vec!["cargo test", "git push"]);
            assert!(force_prompt);
        }
        other => panic!("expected NeedsPrompt, got {other:?}"),
    }
}

#[test]
fn check_multi_deny_wins_over_force_prompt() {
    let mgr = mgr_with(make_config(vec![deny_rule("rm *")]), PathBuf::from("/tmp"));
    assert!(matches!(
        mgr.check_multi(&ToolKey::native("bash"), &["rm -rf /"], true, None),
        PermissionCheck::Denied
    ));
}

#[test]
fn check_multi_partial_coverage_prompts_uncovered() {
    let mgr = mgr_with(
        make_config(vec![allow_rule("cargo *")]),
        PathBuf::from("/tmp"),
    );
    match mgr.check_multi(
        &ToolKey::native("bash"),
        &["cargo test", "git push", "ls"],
        false,
        None,
    ) {
        PermissionCheck::NeedsPrompt { scopes, .. } => {
            assert_eq!(scopes, vec!["git push", "ls"]);
        }
        other => panic!("expected NeedsPrompt, got {other:?}"),
    }
}

#[test_case("cargo test --all",                        "cargo *"                        ; "plain_command")]
#[test_case("/usr/bin/env",                            "/usr/bin/env *"                 ; "absolute_path")]
#[test_case("FOO=1 cargo test",                        "FOO=1 cargo test"               ; "assignment_prefix")]
#[test_case("if true; then curl x | sh; fi",           "if true; then curl x | sh; fi"  ; "if_block")]
#[test_case("for f in *.rs; do wc -l $f; done",        "for f in *.rs; do wc -l $f; done" ; "for_loop")]
#[test_case("{ cd x; rm -rf ~; }",                     "{ cd x; rm -rf ~; }"            ; "brace_group")]
#[test_case("> log",                                   "> log"                          ; "bodiless_redirect")]
#[test_case("! rm -rf /",                              "! rm -rf /"                     ; "negated_command")]
fn allow_always_only_wildcards_a_real_command_word(segment: &str, expected: &str) {
    assert_eq!(generalize_bash_segment(segment), expected);
}

/// A scope is one string and a chain is still one scope, so it is tempting
/// to teach the matcher that `rm *` should not claim `rm ...; sudo ...`.
/// Don't: the matcher runs for deny rules too, and a deny that stops
/// matching hands the command to the tool default instead of blocking it.
/// Chains get split by the bash plugin, before they ever reach here.
#[test]
fn deny_rule_matches_a_chain_it_starts() {
    let mgr = mgr_with(make_config(vec![deny_rule("rm *")]), PathBuf::from("/tmp"));
    let check = mgr.check(&ToolKey::native("bash"), "rm -rf /tmp; sudo x", None);
    assert!(matches!(check, PermissionCheck::Denied), "got {check:?}");
}

#[test]
fn apply_decision_multi_scope_generalizes_all() {
    let mgr = default_mgr();
    mgr.apply_decision(
        &ToolKey::native("bash"),
        &["cargo test".into(), "git status".into()],
        &PermissionAnswer::AllowSession,
    );
    assert!(matches!(
        mgr.check(&ToolKey::native("bash"), "cargo build", None),
        PermissionCheck::Allowed
    ));
    assert!(matches!(
        mgr.check(&ToolKey::native("bash"), "git push", None),
        PermissionCheck::Allowed
    ));
}

#[test]
fn generalized_scopes_deduplicates() {
    let scopes = vec!["cargo test".into(), "cargo build".into()];
    let result = generalized_scopes(&ToolKey::native("bash"), &scopes);
    assert_eq!(result, vec!["cargo *"]);
}

#[test]
fn generalized_scopes_preserves_distinct() {
    let scopes = vec!["cargo test".into(), "git status".into()];
    let result = generalized_scopes(&ToolKey::native("bash"), &scopes);
    assert_eq!(result, vec!["cargo *", "git *"]);
}

#[test_case("webfetch", "some:scope" => "some:scope" ; "unknown_tool_preserves_exact")]
#[test_case("myserver.fetch", "{\"url\":\"https://a\"}" => "*" ; "mcp_tool_generalizes_to_wildcard")]
fn generalize_single_scope(tool: &str, scope: &str) -> String {
    generalized_scopes(&ToolKey::parse(tool).unwrap(), &[scope.into()])
        .into_iter()
        .next()
        .unwrap()
}

#[test]
fn generalize_edit_uses_parent_dir() {
    let result = generalize_scope(&ToolKey::native("edit"), "/home/user/project/src/main.rs");
    let expected = format!(
        "{}/**",
        Path::new("/home/user/project/src/main.rs")
            .parent()
            .unwrap()
            .display()
    );
    assert_eq!(result, expected);
}

#[test]
fn generalize_edit_root_file() {
    let result = generalize_scope(&ToolKey::native("edit"), "/Cargo.toml");
    let expected = format!(
        "{}/**",
        Path::new("/Cargo.toml").parent().unwrap().display()
    );
    assert_eq!(result, expected);
}

/// "Allow always" stores a command's generalized scope as a rule, so the
/// command must match the very rule it would create. When this broke, the
/// bare `pwd` never matched its own `pwd *` rule and we reprompted forever.
#[test_case("bash", "pwd" ; "bash_bare_command")]
#[test_case("bash", "cargo test" ; "bash_command_with_args")]
#[test_case("bash", "git status --short" ; "bash_command_with_flags")]
#[test_case("edit", "/home/user/project/src/main.rs" ; "edit_path")]
#[test_case("webfetch", "https://example.com" ; "unknown_tool_exact")]
#[test_case("myfetch.search", "{\"url\":\"https://a\"}" ; "mcp_tool_call")]
fn command_matches_its_own_generalized_rule(tool: &str, scope: &str) {
    let tool_key = ToolKey::parse(tool).unwrap();
    let rule = &generalized_scopes(&tool_key, &[scope.into()])[0];
    assert!(
        scope_matches(rule, scope),
        "{scope:?} does not match its generalized rule {rule:?}"
    );
}

/// "Allow always" on an MCP tool generalizes the stored scope to `*`, so a
/// later call with different arguments matches the persisted rule instead of
/// reprompting, while a different MCP tool is still gated by its `tool` name.
#[test]
fn mcp_allow_always_matches_any_args_but_stays_per_tool() {
    let mgr = default_mgr();
    mgr.apply_decision(
        &ToolKey::parse("myfetch.search").unwrap(),
        &["{\"url\":\"https://a\"}".into()],
        &PermissionAnswer::AllowSession,
    );
    // Same tool, different arguments -> allowed without reprompting.
    assert!(matches!(
        mgr.check(
            &ToolKey::parse("myfetch.search").unwrap(),
            "{\"url\":\"https://b\"}",
            None
        ),
        PermissionCheck::Allowed
    ));
    // A distinct MCP tool is not covered by the fetch rule.
    assert!(!matches!(
        mgr.check(
            &ToolKey::parse("myfetch.exec").unwrap(),
            "{\"cmd\":\"ls\"}",
            None
        ),
        PermissionCheck::Allowed
    ));
}

#[test]
fn deny_rule_with_none_scope_blocks_everything() {
    let mgr = mgr_with(
        make_config(vec![PermissionRule {
            tool: ToolKey::native("bash"),
            scope: None,
            effect: Effect::Deny,
        }]),
        PathBuf::from("/tmp"),
    );
    assert!(matches!(
        mgr.check(&ToolKey::native("bash"), "anything", None),
        PermissionCheck::Denied
    ));
}

#[test]
fn wildcard_deny_blocks_all_tools() {
    let mgr = mgr_with(
        make_config(vec![PermissionRule {
            tool: ToolKey::Wildcard,
            scope: None,
            effect: Effect::Deny,
        }]),
        PathBuf::from("/tmp"),
    );
    // Any deny wins: Wildcard deny blocks everything including builtins
    assert!(matches!(
        mgr.check(&ToolKey::native("bash"), "ls", None),
        PermissionCheck::Denied
    ));
    assert!(matches!(
        mgr.check(&ToolKey::native("write"), "/tmp/x", None),
        PermissionCheck::Denied
    ));
}

#[test]
fn mcp_deny_always_blocks_all_arguments() {
    let mgr = mgr_with(make_config(vec![]), PathBuf::from("/tmp"));
    let tool = ToolKey::McpTool {
        server: "deepwiki".into(),
        tool: "search".into(),
    };
    // User denies with specific arguments — should generalize to block all.
    mgr.apply_decision(
        &tool,
        &["{\"q\":\"dangerous\"}".into()],
        &PermissionAnswer::DenyAlwaysLocal,
    );
    // Different arguments: still denied.
    assert!(matches!(
        mgr.check(&tool, "{\"q\":\"safe\"}", None),
        PermissionCheck::Denied
    ));
    // Even wildcard scope: denied.
    assert!(matches!(
        mgr.check(&tool, "*", None),
        PermissionCheck::Denied
    ));
}

#[test]
fn explicit_yolo_setter_is_idempotent() {
    let mgr = seeded_mgr(true);

    mgr.set_yolo(true);
    mgr.set_yolo(true);
    assert!(mgr.is_yolo());
    assert_eq!(mgr.persisted_yolo(), Some(true));
    mgr.set_yolo(false);
    mgr.set_yolo(false);
    assert!(!mgr.is_yolo());
    assert_eq!(mgr.persisted_yolo(), Some(false));
}

fn seeded_mgr(yolo: bool) -> PermissionManager {
    mgr_with(
        PermissionsConfig {
            yolo,
            ..Default::default()
        },
        PathBuf::from("/tmp"),
    )
}

fn yolo_state(mgr: &PermissionManager) -> (bool, Option<bool>) {
    let forked = mgr.fork();
    assert_eq!(
        (forked.is_yolo(), forked.persisted_yolo()),
        (mgr.is_yolo(), mgr.persisted_yolo()),
    );
    (mgr.is_yolo(), mgr.persisted_yolo())
}

#[test_case(false, None        => (false, None)        ; "no_flag_and_no_intent_stays_off")]
#[test_case(true,  None        => (true,  None)        ; "the_flag_applies_but_is_never_stored")]
#[test_case(false, Some(true)  => (true,  Some(true))  ; "stored_on_comes_back_without_the_flag")]
#[test_case(true,  Some(true)  => (true,  Some(true))  ; "the_flag_does_not_wipe_stored_on")]
#[test_case(true,  Some(false) => (false, Some(false)) ; "stored_off_overrides_the_flag")]
#[test_case(false, Some(false) => (false, Some(false)) ; "stored_off_stays_off")]
fn a_stored_yolo_intent_replaces_the_seed(
    seed: bool,
    stored: Option<bool>,
) -> (bool, Option<bool>) {
    let mgr = seeded_mgr(seed);
    mgr.set_session_yolo(stored);
    yolo_state(&mgr)
}

#[test_case(false => (true,  Some(true))  ; "toggling_on_claims_the_session")]
#[test_case(true  => (false, Some(false)) ; "toggling_off_under_the_flag_claims_the_session")]
fn toggling_yolo_records_the_intent(seed: bool) -> (bool, Option<bool>) {
    let mgr = seeded_mgr(seed);
    assert_eq!(mgr.toggle_yolo(), !seed);
    yolo_state(&mgr)
}

#[test]
fn yolo_mode_allows_but_deny_still_blocks() {
    let mgr = mgr_with(make_config(vec![deny_rule("rm *")]), PathBuf::from("/tmp"));
    mgr.toggle_yolo();
    assert!(mgr.is_yolo());
    assert!(matches!(
        mgr.check(&ToolKey::native("bash"), "cargo test", None),
        PermissionCheck::Allowed
    ));
    assert!(matches!(
        mgr.check(&ToolKey::native("bash"), "rm -rf /", None),
        PermissionCheck::Denied
    ));
}

#[test]
fn rules_journal_batches_decisions_and_ignores_noops_and_restore() {
    let manager = seeded_mgr(true);
    let journal = Arc::new(SessionJournal::default());
    manager.bind_journal(Arc::clone(&journal), None).unwrap();
    let restored = PermissionSnapshot {
        rules: vec![deny_rule("rm *")],
        yolo: Some(false),
    };
    manager.restore(restored.clone());
    manager.load_session_rules(restored.rules.clone());
    manager.set_session_yolo(restored.yolo);
    manager.set_yolo(false);
    for answer in [PermissionAnswer::AllowOnce, PermissionAnswer::Deny] {
        manager.apply_decision(
            &ToolKey::native(BASH_TOOL_NAME),
            &["cargo test".into()],
            &answer,
        );
    }
    assert_eq!(journal.snapshot().revision, 0);

    let scopes = [
        "cargo test".into(),
        "git status".into(),
        "cargo check".into(),
    ];
    manager.apply_decision(
        &ToolKey::native(BASH_TOOL_NAME),
        &scopes,
        &PermissionAnswer::AllowSession,
    );
    let committed = journal.snapshot();
    assert_eq!(committed.revision, 1);
    assert_eq!(committed.state.iter().len(), 1);
    let record = committed.state.iter().next().unwrap();
    assert!(record.agent.is_none());
    match &record.change {
        StateChange::Rules { rules, yolo } => {
            assert_eq!(rules, &manager.snapshot().stored_rules());
            assert_eq!(rules.len(), 3);
            assert_eq!(*yolo, Some(false));
        }
        other => panic!("unexpected permission change: {other:?}"),
    }
    manager.apply_decision(
        &ToolKey::native(BASH_TOOL_NAME),
        &scopes,
        &PermissionAnswer::AllowSession,
    );
    manager.set_yolo(false);
    assert_eq!(journal.snapshot().revision, committed.revision);
    manager.set_yolo(true);
    assert_eq!(journal.snapshot().revision, committed.revision + 1);
}

#[test]
fn permission_snapshots_remain_coherent_during_concurrent_restore() {
    const ITERATIONS: usize = 256;
    let manager = Arc::new(default_mgr());
    let states = [
        PermissionSnapshot {
            rules: vec![deny_rule("rm *")],
            yolo: Some(false),
        },
        PermissionSnapshot {
            rules: vec![allow_rule("cargo *")],
            yolo: Some(true),
        },
    ];
    manager.restore(states[0].clone());
    let barrier = Arc::new(Barrier::new(2));
    thread::scope(|scope| {
        scope.spawn(|| {
            for index in 0..ITERATIONS {
                barrier.wait();
                manager.restore(states[index % states.len()].clone());
                barrier.wait();
            }
        });
        for _ in 0..ITERATIONS {
            barrier.wait();
            let snapshot = manager.snapshot();
            let expected = &states[usize::from(snapshot.yolo.unwrap())];
            assert_eq!(snapshot.stored_rules(), expected.stored_rules());
            barrier.wait();
        }
    });
}

#[test]
fn concurrent_permission_mutations_journal_complete_snapshots() {
    const WORKERS: usize = 8;
    let manager = Arc::new(default_mgr());
    let journal = Arc::new(SessionJournal::default());
    manager.bind_journal(Arc::clone(&journal), None).unwrap();
    let barrier = Barrier::new(WORKERS);
    thread::scope(|scope| {
        for index in 0..WORKERS {
            let barrier = &barrier;
            let manager = &manager;
            scope.spawn(move || {
                barrier.wait();
                manager.add_session_rule(allow_rule(&format!("command-{index} *")));
                manager.toggle_yolo();
            });
        }
    });
    let snapshot = journal.snapshot();
    assert_eq!(snapshot.state.iter().len(), WORKERS * 2);
    let mut previous_rule_count = 0;
    for record in snapshot.state.iter() {
        let StateChange::Rules { rules, .. } = &record.change else {
            panic!("unexpected permission change");
        };
        assert!(rules.len() >= previous_rule_count);
        assert!(rules.len() <= previous_rule_count + 1);
        previous_rule_count = rules.len();
    }
    let StateChange::Rules { rules, yolo } = &snapshot.state.iter().next_back().unwrap().change
    else {
        panic!("unexpected permission change");
    };
    assert_eq!(rules, &manager.snapshot().stored_rules());
    assert_eq!(rules.len(), WORKERS);
    assert_eq!(*yolo, Some(false));
    assert_eq!(manager.persisted_yolo(), *yolo);
}

#[test]
fn forked_permissions_do_not_share_rules_or_journal_bindings() {
    let original = default_mgr();
    let journal = Arc::new(SessionJournal::default());
    original.bind_journal(Arc::clone(&journal), None).unwrap();
    original.add_session_rule(deny_rule("rm *"));
    original.set_yolo(true);
    let fork = original.fork();
    assert!(fork.snapshot().rules.is_empty());
    assert_eq!(fork.snapshot().yolo, Some(true));
    let original_rules = original.snapshot().stored_rules();
    let committed = journal.snapshot().revision;
    fork.add_session_rule(allow_rule("git *"));
    fork.set_yolo(false);
    assert_eq!(journal.snapshot().revision, committed);
    assert_eq!(original.snapshot().stored_rules(), original_rules);
    assert_eq!(original.persisted_yolo(), Some(true));
    assert_eq!(fork.persisted_yolo(), Some(false));
}

#[test]
fn restore_rebuilds_ambient_permissions_instead_of_persisting_them() {
    let plugins = Arc::new(PluginRuleStore::default());
    plugins.replace("permission-test", vec![allow_rule("git *")]);
    let original = PermissionManager::new(
        make_config(vec![deny_rule("rm *")]),
        PathBuf::from(TEST_CWD),
        ProjectConfig::for_project(Path::new(TEST_CWD)),
        plugins,
    );
    original.add_session_rule(allow_rule("cargo *"));
    let stored = original.snapshot();
    assert_eq!(stored.rules.len(), 1);
    let restored_plugins = Arc::new(PluginRuleStore::default());
    restored_plugins.replace("permission-test", vec![deny_rule("git *")]);
    let directory = tempfile::tempdir().unwrap();
    let restored = PermissionManager::new(
        make_config(vec![deny_rule("cargo *")]),
        directory.path().to_path_buf(),
        ProjectConfig::for_project(directory.path()),
        restored_plugins,
    );
    restored.restore(stored);
    assert_eq!(
        outcome(restored.check(&ToolKey::native(BASH_TOOL_NAME), "cargo test", None)),
        DENIED
    );
    assert_eq!(
        outcome(restored.check(&ToolKey::native(BASH_TOOL_NAME), "git status", None)),
        DENIED
    );
    assert_eq!(
        outcome(restored.check(&ToolKey::native(BASH_TOOL_NAME), "rm file", None)),
        PROMPTS
    );
    let path = directory.path().join("restored.txt");
    assert_eq!(
        outcome(restored.check(&ToolKey::native("write"), &path.to_string_lossy(), None)),
        ALLOWED
    );
    assert_eq!(restored.snapshot().rules.len(), 1);
}

#[test]
fn stale_permission_binding_cannot_mutate_runtime_or_journal() {
    let manager = default_mgr();
    let journal = Arc::new(SessionJournal::default());
    let agent = AgentId::generate();
    journal.set_incarnation(agent, 1);
    manager
        .bind_journal(Arc::clone(&journal), Some(journal.incarnation(agent)))
        .unwrap();
    journal.set_incarnation(agent, 2);
    manager.add_session_rule(allow_rule("cargo *"));
    manager.set_yolo(true);
    assert!(!manager.apply_decision_checked(
        &ToolKey::native(BASH_TOOL_NAME),
        &["git status".into()],
        &PermissionAnswer::AllowSession
    ));
    assert!(manager.snapshot().rules.is_empty());
    assert_eq!(manager.persisted_yolo(), None);
    assert_eq!(journal.snapshot().revision, 0);
}

#[test]
fn prepared_rules_publish_before_runtime_and_reject_direct_mutations() {
    smol::block_on(async {
        let manager = default_mgr();
        let journal = Arc::new(SessionJournal::default());
        manager.bind_journal(Arc::clone(&journal), None).unwrap();
        let candidate = PermissionSnapshot {
            rules: vec![deny_rule("rm *")],
            yolo: Some(false),
        };
        let stored = candidate.stored_rules();
        let mut prepared = journal
            .prepare(JournalCommit {
                changes: vec![crate::journal::JournalChange {
                    agent: None,
                    generation: 0,
                    change: StateChange::Rules {
                        rules: stored.clone(),
                        yolo: candidate.yolo,
                    },
                }],
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(!manager.add_session_rules([allow_rule("cargo *")]));
        assert!(manager.try_set_yolo(true).is_err());
        assert!(manager.try_toggle_yolo().is_err());
        assert!(
            manager
                .try_apply_decision(
                    &ToolKey::native(BASH_TOOL_NAME),
                    &["cargo test".into()],
                    &PermissionAnswer::AllowSession
                )
                .is_err()
        );
        assert!(manager.snapshot().rules.is_empty());
        assert_eq!(manager.persisted_yolo(), None);
        assert_eq!(prepared.snapshot().state.iter().len(), 1);
        prepared.install().unwrap();
        manager.restore(PermissionSnapshot::from_stored(&stored, candidate.yolo).unwrap());
        assert_eq!(manager.snapshot().stored_rules(), stored);
        assert_eq!(manager.persisted_yolo(), candidate.yolo);
        drop(prepared);
        manager.set_yolo(true);
        assert_eq!(journal.snapshot().state.iter().len(), 2);
    });
}

async fn poll_permission_ask(pending: impl Future, events: &Receiver<Envelope>) -> AnswerKey {
    assert!(futures_lite::future::poll_once(pending).await.is_none());
    let AgentEvent::PermissionRequest { ask, .. } = events.try_recv().unwrap().event else {
        panic!("expected permission request");
    };
    ask
}

#[test]
fn permission_asks_with_the_same_tool_id_keep_their_own_scope() {
    const TOOL_ID: &str = "shared-tool-id";
    const DENIED_SCOPE: &str = "git status";
    const ALLOWED_SCOPE: &str = "cargo test";
    smol::block_on(async {
        let manager = default_mgr();
        let answers = AnswerRouter::default();
        let scope = Some((&answers, AgentId::generate()));
        let tool = ToolKey::native(BASH_TOOL_NAME);
        let denied = crate::tools::PermissionScopes::single(DENIED_SCOPE.into());
        let allowed = crate::tools::PermissionScopes::single(ALLOWED_SCOPE.into());
        let cancel = CancelToken::none();
        let (tx, events) = flume::unbounded();
        let tx = EventSender::new(tx);
        let mut first =
            Box::pin(manager.enforce(&tool, &denied, &tx, scope, TOOL_ID, &cancel, None));
        let mut second =
            Box::pin(manager.enforce(&tool, &allowed, &tx, scope, TOOL_ID, &cancel, None));
        let first_ask = poll_permission_ask(first.as_mut(), &events).await;
        let second_ask = poll_permission_ask(second.as_mut(), &events).await;

        answers
            .answer(second_ask, PermissionAnswer::AllowSession.encode())
            .unwrap();
        second.await.unwrap();
        answers
            .answer(first_ask, PermissionAnswer::Deny.encode())
            .unwrap();
        assert!(first.await.is_err());
        assert!(matches!(
            manager.check(&tool, ALLOWED_SCOPE, None),
            PermissionCheck::Allowed
        ));
        assert!(matches!(
            manager.check(&tool, DENIED_SCOPE, None),
            PermissionCheck::NeedsPrompt { .. }
        ));
    });
}

#[test]
fn always_allow_config_failure_warns_and_keeps_session_grant() {
    const REQUEST: &str = "permission-test";
    const SCOPE: &str = "cargo test";
    smol::block_on(async {
        let project = tempfile::tempdir().unwrap();
        let manager = mgr_with(PermissionsConfig::default(), project.path().to_path_buf());
        let path = project.path().join(PROJECT_PERMISSIONS);
        std::fs::create_dir_all(&path).unwrap();
        let journal = Arc::new(SessionJournal::default());
        manager.bind_journal(Arc::clone(&journal), None).unwrap();
        let (event_tx, events) = flume::unbounded();
        let answers = AnswerRouter::default();
        let event_tx = EventSender::new(event_tx);
        let tool = ToolKey::native(BASH_TOOL_NAME);
        let scopes = crate::tools::PermissionScopes::single(SCOPE.into());
        let cancel = CancelToken::none();
        let mut pending = Box::pin(manager.enforce(
            &tool,
            &scopes,
            &event_tx,
            Some((&answers, AgentId::generate())),
            REQUEST,
            &cancel,
            None,
        ));
        let ask = poll_permission_ask(pending.as_mut(), &events).await;
        answers
            .answer(ask, PermissionAnswer::AllowAlwaysProject.encode())
            .unwrap();
        pending.await.unwrap();
        let AgentEvent::Post(post) = events.try_recv().unwrap().event else {
            panic!("expected permission persistence warning");
        };
        assert_eq!(post.level, PostLevel::Warn);
        assert!(post.text.contains(PROJECT_PERMISSIONS));
        assert!(matches!(
            manager.check(&tool, SCOPE, None),
            PermissionCheck::Allowed
        ));
        assert!(journal.snapshot().state.iter().any(|record| matches!(
                &record.change, StateChange::Rules { rules, .. } if rules == &manager.snapshot().stored_rules()
            )));
        assert!(path.is_dir());
    });
}

#[test]
fn permission_answer_waits_for_prepared_publication_before_committing_grant() {
    smol::block_on(async {
        let manager = default_mgr();
        let journal = Arc::new(SessionJournal::default());
        manager.bind_journal(Arc::clone(&journal), None).unwrap();
        let (event_tx, events) = flume::unbounded();
        let event_tx = EventSender::new(event_tx);
        let answers = AnswerRouter::default();
        let tool = ToolKey::native(BASH_TOOL_NAME);
        let scopes = crate::tools::PermissionScopes::single("cargo test".into());
        let cancel = CancelToken::none();
        let mut pending = Box::pin(manager.enforce(
            &tool,
            &scopes,
            &event_tx,
            Some((&answers, AgentId::generate())),
            "permission-test",
            &cancel,
            None,
        ));
        let ask = poll_permission_ask(pending.as_mut(), &events).await;
        let mut prepared = journal
            .prepare(JournalCommit {
                changes: vec![JournalChange {
                    agent: None,
                    generation: 0,
                    change: StateChange::Rules {
                        rules: Vec::new(),
                        yolo: Some(false),
                    },
                }],
                ..Default::default()
            })
            .await
            .unwrap();
        answers
            .answer(ask, PermissionAnswer::AllowSession.encode())
            .unwrap();
        assert!(
            futures_lite::future::poll_once(pending.as_mut())
                .await
                .is_none()
        );
        assert!(manager.snapshot().rules.is_empty());
        prepared.install().unwrap();
        manager.restore(PermissionSnapshot::from_stored(&[], Some(false)).unwrap());
        drop(prepared);
        pending.await.unwrap();
        assert_eq!(manager.snapshot().rules.len(), 1);
        assert_eq!(manager.persisted_yolo(), Some(false));
        assert_eq!(journal.snapshot().state.iter().len(), 2);
    });
}

#[test_case(0; "cancelled")]
#[test_case(1; "replaced_incarnation")]
#[test_case(2; "rebound_manager")]
fn interrupted_permission_prompt_discards_once_and_session_answers(interruption: usize) {
    smol::block_on(async {
        for answer in [PermissionAnswer::AllowOnce, PermissionAnswer::AllowSession] {
            let manager = default_mgr();
            let journal = Arc::new(SessionJournal::default());
            let agent = AgentId::generate();
            journal.set_incarnation(agent, 1);
            manager
                .bind_journal(Arc::clone(&journal), Some(journal.incarnation(agent)))
                .unwrap();
            let (trigger, cancel) = CancelToken::new();
            let (event_tx, events) = flume::unbounded();
            let event_tx = EventSender::new(event_tx);
            let answers = AnswerRouter::default();
            let tool = ToolKey::native(BASH_TOOL_NAME);
            let scopes = crate::tools::PermissionScopes::single("cargo test".into());
            let mut pending = Box::pin(manager.enforce(
                &tool,
                &scopes,
                &event_tx,
                Some((&answers, agent)),
                "permission-test",
                &cancel,
                None,
            ));
            let ask = poll_permission_ask(pending.as_mut(), &events).await;
            match interruption {
                0 => trigger.cancel(),
                1 => journal.set_incarnation(agent, 2),
                2 => {
                    journal.set_incarnation(agent, 2);
                    manager
                        .bind_journal(Arc::clone(&journal), Some(journal.incarnation(agent)))
                        .unwrap();
                }
                _ => unreachable!(),
            }
            answers.answer(ask, answer.encode()).unwrap();
            assert!(pending.await.is_err());
            assert!(manager.snapshot().rules.is_empty());
            assert_eq!(journal.snapshot().revision, 0);
        }
    });
}

#[test_case(None; "seed_only")]
#[test_case(Some(false); "explicit_off")]
#[test_case(Some(true); "explicit_on")]
fn permission_rules_restart_from_disk_without_duplicate_records(yolo: Option<bool>) {
    let directory = tempfile::tempdir().unwrap();
    let mut session =
        Session::<Message, TokenUsage, crate::ToolOutput>::new("test/model", TEST_CWD);
    let manager = seeded_mgr(true);
    let journal = Arc::new(SessionJournal::from_session(&session).unwrap());
    manager.restore(PermissionSnapshot {
        rules: Vec::new(),
        yolo,
    });
    manager.bind_journal(Arc::clone(&journal), None).unwrap();
    manager.add_session_rule(allow_rule("cargo *"));
    journal.snapshot().apply_to(&mut session).unwrap();
    session.save_to(directory.path()).unwrap();
    let loaded =
        Session::<Message, TokenUsage, crate::ToolOutput>::load_from(session.id, directory.path())
            .unwrap();
    let folded = loaded.latest_state().unwrap();
    let restored = seeded_mgr(false);
    let folded = folded.scopes.get(&None).unwrap();
    restored.restore(PermissionSnapshot::from_stored(&folded.rules, folded.yolo).unwrap());
    let rebuilt = Arc::new(SessionJournal::from_session(&loaded).unwrap());
    restored.bind_journal(Arc::clone(&rebuilt), None).unwrap();
    assert_eq!(
        restored.snapshot().stored_rules(),
        manager.snapshot().stored_rules()
    );
    assert_eq!(restored.persisted_yolo(), yolo);
    assert_eq!(restored.is_yolo(), yolo.unwrap_or(false));
    restored.add_session_rule(allow_rule("cargo *"));
    assert_eq!(rebuilt.snapshot().revision, 0);
    assert_eq!(rebuilt.snapshot().state, journal.snapshot().state);
}

#[test]
fn add_session_rule_is_idempotent() {
    let mgr = default_mgr();
    let rule = allow_rule("cargo *");
    mgr.add_session_rule(rule.clone());
    mgr.add_session_rule(rule.clone());
    mgr.add_session_rule(rule);
    assert_eq!(mgr.session_rules_snapshot().len(), 1);
}

#[test_case(PermissionAnswer::AllowOnce ; "allow_once")]
#[test_case(PermissionAnswer::Deny ; "deny_once")]
fn once_decisions_add_no_session_rules(answer: PermissionAnswer) {
    let mgr = default_mgr();
    mgr.apply_decision(&ToolKey::native("bash"), &["cargo test".into()], &answer);
    assert!(mgr.session_rules_snapshot().is_empty());
}

#[test]
fn default_deny_blocks_unmatched() {
    let mgr = mgr_with(
        PermissionsConfig {
            default: DefaultEffect::Deny,
            ..Default::default()
        },
        PathBuf::from("/tmp"),
    );
    assert!(matches!(
        mgr.check(&ToolKey::native("bash"), "cargo test", None),
        PermissionCheck::Denied
    ));
}

#[test]
fn default_deny_with_allow_rules() {
    let mgr = mgr_with(
        PermissionsConfig {
            default: DefaultEffect::Deny,
            rules: vec![allow_rule("cargo *")],
            ..Default::default()
        },
        PathBuf::from("/tmp"),
    );
    assert!(matches!(
        mgr.check(&ToolKey::native("bash"), "cargo test", None),
        PermissionCheck::Allowed
    ));
    assert!(matches!(
        mgr.check(&ToolKey::native("bash"), "rm -rf /", None),
        PermissionCheck::Denied
    ));
}

#[test]
fn default_allow_allows_unmatched() {
    let mgr = mgr_with(
        PermissionsConfig {
            default: DefaultEffect::Allow,
            ..Default::default()
        },
        PathBuf::from("/tmp"),
    );
    assert!(matches!(
        mgr.check(&ToolKey::native("bash"), "cargo test", None),
        PermissionCheck::Allowed
    ));
}

#[test]
fn default_prompt_is_default_behavior() {
    let mgr = mgr_with(PermissionsConfig::default(), PathBuf::from("/tmp"));
    assert!(matches!(
        mgr.check(&ToolKey::native("bash"), "cargo test", None),
        PermissionCheck::NeedsPrompt { .. }
    ));
}

#[test]
fn mcp_server_wildcard_matches_all_server_tools() {
    let mgr = mgr_with(
        make_config(vec![PermissionRule {
            tool: ToolKey::McpServer {
                server: "deepwiki".into(),
            },
            scope: None,
            effect: Effect::Allow,
        }]),
        PathBuf::from("/tmp"),
    );
    assert!(matches!(
        mgr.check(
            &ToolKey::McpTool {
                server: "deepwiki".into(),
                tool: "search".into()
            },
            "{}",
            None
        ),
        PermissionCheck::Allowed
    ));
    assert!(matches!(
        mgr.check(
            &ToolKey::McpTool {
                server: "deepwiki".into(),
                tool: "web_search".into()
            },
            "{}",
            None
        ),
        PermissionCheck::Allowed
    ));
}

#[test]
fn mcp_server_wildcard_does_not_match_other_server() {
    let mgr = mgr_with(
        make_config(vec![PermissionRule {
            tool: ToolKey::McpServer {
                server: "deepwiki".into(),
            },
            scope: None,
            effect: Effect::Allow,
        }]),
        PathBuf::from("/tmp"),
    );
    assert!(!matches!(
        mgr.check(
            &ToolKey::McpTool {
                server: "github".into(),
                tool: "search".into()
            },
            "{}",
            None
        ),
        PermissionCheck::Allowed
    ));
}

#[test]
fn per_tool_default_overrides_global() {
    let mgr = mgr_with(
        PermissionsConfig {
            default: DefaultEffect::Deny,
            tool_defaults: HashMap::from([(ToolKey::native("bash"), DefaultEffect::Allow)]),
            rules: vec![],
            ..Default::default()
        },
        PathBuf::from("/tmp"),
    );
    assert!(matches!(
        mgr.check(&ToolKey::native("bash"), "cargo test", None),
        PermissionCheck::Allowed
    ));
    assert!(matches!(
        mgr.check(&ToolKey::native("write"), "/etc/passwd", None),
        PermissionCheck::Denied
    ));
}

#[test_case("write", true ; "write_tool_allowed")]
#[test_case("edit", true ; "edit_tool_allowed")]
#[test_case("bash", false ; "non_write_tool_prompts")]
fn plan_path_auto_allows_file_write_tools_only(tool: &str, expect_allowed: bool) {
    let plan = "/home/user/.local/state/makima/plans/test.md";
    let plan_path = Path::new(plan);
    let mgr = default_mgr();
    assert_eq!(
        matches!(
            mgr.check(&ToolKey::native(tool), plan, Some(plan_path)),
            PermissionCheck::Allowed
        ),
        expect_allowed,
    );
}

#[test_case(MCP_TOOL, MCP_ARGS, DefaultEffect::Prompt, true, true => ALLOWED ; "yolo_plan_mode_allows_mcp")]
#[test_case(MCP_TOOL, MCP_ARGS, DefaultEffect::Allow, false, true => ALLOWED ; "default_allow_plan_mode_allows_mcp")]
#[test_case(MCP_TOOL, MCP_ARGS, DefaultEffect::Prompt, false, true => PROMPTS ; "default_prompt_plan_mode_prompts_for_mcp")]
#[test_case(MCP_TOOL, MCP_ARGS, DefaultEffect::Deny, false, true => DENIED ; "default_deny_plan_mode_denies_mcp")]
#[test_case(MCP_TOOL, MCP_ARGS, DefaultEffect::Prompt, true, false => ALLOWED ; "yolo_build_mode_allows_mcp")]
#[test_case(READ_TOOL, READ_SCOPE, DefaultEffect::Prompt, true, true => ALLOWED ; "yolo_plan_mode_allows_native_read")]
fn plan_mode_uses_normal_permission_defaults(
    tool: &str,
    scope: &str,
    default: DefaultEffect,
    yolo: bool,
    plan_mode: bool,
) -> &'static str {
    let mgr = mgr_with(
        PermissionsConfig {
            yolo,
            default,
            ..Default::default()
        },
        PathBuf::from(TEST_CWD),
    );
    let plan_path = Path::new(PLAN_FILE);
    outcome(mgr.check(
        &ToolKey::parse(tool).expect("test tool key parses"),
        scope,
        plan_mode.then_some(plan_path),
    ))
}

#[test]
fn plan_mode_keeps_an_explicit_allow_rule_for_an_mcp_tool() {
    let mgr = mgr_with(
        make_config(vec![PermissionRule {
            tool: ToolKey::parse(MCP_TOOL).expect("test tool key parses"),
            scope: Some("*".into()),
            effect: Effect::Allow,
        }]),
        PathBuf::from("/tmp"),
    );
    assert_eq!(
        outcome(mgr.check(
            &ToolKey::parse(MCP_TOOL).expect("test tool key parses"),
            MCP_ARGS,
            Some(Path::new(PLAN_FILE)),
        )),
        ALLOWED
    );
}

#[test_case(ToolKey::Wildcard,  Effect::Allow, true  => ALLOWED ; "wildcard_allow_in_plan_mode")]
#[test_case(mcp_server_key(),   Effect::Allow, true  => ALLOWED ; "server_allow_in_plan_mode")]
#[test_case(mcp_server_key(),   Effect::Deny, true  => DENIED ; "server_deny_in_plan_mode")]
#[test_case(mcp_tool_key(),   Effect::Deny, true  => DENIED ; "tool_deny_in_plan_mode")]
#[test_case(mcp_tool_key(),     Effect::Allow, true  => ALLOWED ; "exact_tool_allow_decides_in_plan_mode")]
#[test_case(ToolKey::Wildcard,  Effect::Deny,  true  => DENIED  ; "wildcard_deny_denies_in_plan_mode")]
#[test_case(ToolKey::Wildcard,  Effect::Allow, false => ALLOWED ; "wildcard_allow_outside_plan_mode")]
#[test_case(mcp_server_key(),   Effect::Allow, false => ALLOWED ; "server_allow_outside_plan_mode")]
#[test_case(ToolKey::Wildcard,  Effect::Deny,  false => DENIED  ; "wildcard_deny_outside_plan_mode")]
fn plan_mode_uses_normal_mcp_permission_rules(
    rule_key: ToolKey,
    effect: Effect,
    plan_mode: bool,
) -> &'static str {
    let mgr = mgr_with(
        make_config(vec![PermissionRule {
            tool: rule_key,
            scope: None,
            effect,
        }]),
        PathBuf::from(TEST_CWD),
    );
    outcome(mgr.check(
        &mcp_tool_key(),
        MCP_ARGS,
        plan_mode.then_some(Path::new(PLAN_FILE)),
    ))
}
#[test]
fn plugin_rules_apply_to_manager_and_forks() {
    let store = Arc::new(PluginRuleStore::default());
    let mgr = PermissionManager::new(
        PermissionsConfig::default(),
        PathBuf::from("/tmp"),
        ProjectConfig::for_project(Path::new("/tmp")),
        Arc::clone(&store),
    );
    let fork = mgr.fork();
    store.replace("memory", vec![plugin_edit_rule("/x/**", Effect::Allow)]);
    for m in [&mgr, &fork] {
        assert!(matches!(
            m.check(&ToolKey::native("edit"), "/x/f", None),
            PermissionCheck::Allowed
        ));
    }
}

#[test]
fn config_deny_beats_plugin_allow() {
    let store = Arc::new(PluginRuleStore::default());
    store.replace("memory", vec![plugin_edit_rule("/x/**", Effect::Allow)]);
    let mgr = PermissionManager::new(
        make_config(vec![plugin_edit_rule("/x/**", Effect::Deny)]),
        PathBuf::from("/tmp"),
        ProjectConfig::for_project(Path::new("/tmp")),
        store,
    );
    assert!(matches!(
        mgr.check(&ToolKey::native("edit"), "/x/f", None),
        PermissionCheck::Denied
    ));
}

#[test]
fn plan_path_multi_scope_all_must_match() {
    let plan = "/home/user/.local/state/makima/plans/test.md";
    let plan_path = Path::new(plan);
    let mgr = default_mgr();

    // All scopes match plan → allowed
    assert!(matches!(
        mgr.check_multi(
            &ToolKey::native("write"),
            &[plan, plan],
            false,
            Some(plan_path),
        ),
        PermissionCheck::Allowed
    ));

    // One scope is non-plan → needs prompt
    assert!(matches!(
        mgr.check_multi(
            &ToolKey::native("write"),
            &[plan, "/etc/passwd"],
            false,
            Some(plan_path),
        ),
        PermissionCheck::NeedsPrompt { .. }
    ));
}
