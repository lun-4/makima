//! The inherit plugin's launch pass: which foreign files it imports for a
//! project, what the stored session holds, and what the next launch leaves
//! alone. The foreign files are in memory; the sessions go to a real store.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use makima_agent::agent::remove_orphaned_tool_results;
use makima_agent::mcp::config::McpConfig;
use makima_agent::session::writer::StoredSession;
use makima_agent::tools::ToolRegistry;
use makima_config::{PluginsConfig, ProjectConfig};
use makima_lua::orchestration::{AgentOrchestration, ModelCatalog};
use makima_lua::test_support::{FsBackend, HANG_GUARD, InMemoryFs, run_command, spawn_host};
use makima_lua::{CompletionCtx, PluginHost, UiAction};
use makima_providers::{ContentBlock, Message, ModelId, Role};
use makima_storage::StateDir;
use makima_storage::model::push_recent;
use makima_storage::sessions::SessionSummary;
use serde_json::{Value, json};
use tempfile::TempDir;
use test_case::test_case;

use crate::support::{AFTER_INSTRUCTIONS_SLOT, BUNDLE, PROMPTS_PLUGIN, SYSTEM_TEMPLATE};

const LAUNCH_EVENT: &str = "SessionFocusChanged";
const LAST_USED_MODEL: &str = "openai/gpt-5";
const CWD_EVENT: &str = "SessionCwdChanged";
const PLUGIN: &str = "inherit";
const MEMORY_PLUGIN: &str = "memory";
const SKILL_PLUGIN: &str = "skill";
const FIRST_PROMPT: &str = "fix the parser";
const TOOL_OUTPUT: &str = "3 tests failed";
/// The pass says nothing when nothing is new, so its end is seen by a second
/// pass that has something to say.
const FENCE_PROMPT: &str = "fence";
const FENCE_PROJECT: &str = "/fence-project";
const MEMORY: &str = "---\nname: build\n---\nuse just";
const MEMORY_BODY: &str = "---\nuse just";
const RULE: &str = "answer in haiku";
const SKILL: &str = "codex-only-skill";
const SKILL_BODY: &str = "---\nname: codex-only-skill\ndescription: d\n---\nbody";
const ESCAPING_SKILL: &str = "escaped";
const RULE_FILE: &str = "AGENTS.md";
const MCP_FILE: &str = "mcp.toml";
const IMPORT_MARKER: &str = "<!-- imported by makima /inherit from ";
#[cfg(unix)]
const LINK_ERR: &str = "is a link";
const UNREADABLE: &[u8] = &[0xff, 0xfe, 0xfd];
/// When the chat began and ended, as its transcript says, and in unix seconds.
const STARTED: (&str, u64) = ("2023-03-01T09:00:00Z", 1_677_661_200);
const ENDED: (&str, u64) = ("2023-03-01T10:30:00.250+01:00", 1_677_663_000);
/// One MCP server of each kind: only `ON` applies everywhere and is on, and
/// only `HERE` is kept for this project.
const ON: &str = "on";
const OFF: &str = "off";
const HERE: &str = "here";
const ELSEWHERE: &str = "elsewhere";
const SHIPPED: &str = "shipped";
const SECRET: &str = "elsewhere-secret";
const PLAIN_SECRET: &str = "plain-secret";
const NOT_COPIED: &str = "Not copied";
const UNSET_VARIABLE: &str = "${MAKIMA_TEST_INHERIT_UNSET_TOKEN}";
const SET_VARIABLE: &str = "${PATH}";
const PROJECT_RULE: &str = "only in this repository";
const LOCAL_RULE_FILE: &str = "AGENTS.local.md";
const SKILL_FILE: &str = "SKILL.md";
/// A skill as Claude Code also takes it: no frontmatter, a heading first.
const BARE_SKILL: &str = "bare";
const BARE_SKILL_TEXT: &str = "# Bare: does the bare thing\n\nSteps.\n";
const BARE_DESCRIPTION: &str = "Bare: does the bare thing";
/// One name in makima's folders and in those of every other agent.
const SHARED_NAME: &str = "shared";
const OWN_DESCRIPTION: &str = "makima's own";
const FOREIGN_DESCRIPTION: &str = "another agent's";
#[cfg(unix)]
const SCRIPT: &str = "scripts/run.sh";
#[cfg(unix)]
const EXECUTABLE_MODE: u32 = 0o755;
#[cfg(unix)]
const EXECUTE_BITS: u32 = 0o111;
/// What a skill keeps beside its `SKILL.md`.
const SKILL_EXTRAS: &[&str] = &["scripts/run.sh", "references/notes.md"];
#[cfg(unix)]
const OUTSIDE: &str = "somebody else's file";
/// The skill folders of other agents, under the home directory and under
/// the project, which `skills` takes and which are read with the defaults.
const INHERITED_SKILL_DIRS: (&[&str], &[&str]) = (
    &[
        ".claude/skills",
        ".config/opencode/skills",
        ".omp/agent/skills",
        ".codex/skills",
        ".copilot/skills",
    ],
    &[
        ".claude/skills",
        ".opencode/skills",
        ".github/skills",
        ".codex/skills",
        ".cursor/skills",
    ],
);
/// Makima's own, which are read whatever `skills` says.
const OWN_SKILL_DIRS: (&[&str], &[&str]) =
    (&[".agents/skills"], &[".makima/skills", ".agents/skills"]);
/// Where other agents keep what the plugin reads.
const FOREIGN_PLACES: &[&str] = &[
    ".claude/skills",
    ".config/opencode",
    ".opencode",
    ".omp",
    ".codex",
    ".copilot",
    ".cursor",
    ".gemini",
    ".codeium",
    ".windsurf",
    ".continue",
    ".github",
    ".vscode",
    ".claude.json",
    ".claude/projects",
    ".claude/plugins",
    ".claude/CLAUDE.md",
    "inherit.json",
];

struct Machine {
    fs: Arc<InMemoryFs>,
    state: TempDir,
}

impl Machine {
    fn new() -> Self {
        // makima's own config dir, where `/inherit` writes through the in-memory files.
        makima_storage::paths::init_shared_for_test();
        let machine = Self {
            fs: Arc::new(InMemoryFs::new()),
            state: tempfile::tempdir().unwrap(),
        };
        // The state directory exists on a real disk, where `makima.db` is.
        machine
            .fs
            .seed(&machine.state.path().join("makima.db"), Vec::new());
        machine
    }

    fn storage(&self) -> StateDir {
        StateDir::from_path(self.state.path().to_path_buf())
    }

    fn boot(&self, options: Value) -> PluginHost {
        let mut host = spawn_host(
            BUNDLE,
            Arc::new(ToolRegistry::new()),
            Arc::clone(&self.fs) as _,
            Some(self.state.path().to_path_buf()),
            None,
        );
        let options = options.as_object().unwrap().clone();
        host.load_builtins(&PluginsConfig {
            enabled: true,
            names: vec![
                PLUGIN.to_owned(),
                MEMORY_PLUGIN.to_owned(),
                SKILL_PLUGIN.to_owned(),
                PROMPTS_PLUGIN.to_owned(),
            ],
            opts: [(PLUGIN.to_owned(), options)].into(),
        })
        .unwrap();
        host
    }

    fn seed_transcript(&self, file: &str, cwd: &str, prompt: &str) {
        let path = home()
            .join(".omp/agent/sessions/--project--")
            .join(format!("{file}.jsonl"));
        let mut last = message(
            json!({ "role": "toolResult", "toolCallId": "call", "isError": true, "content": [
                { "type": "text", "text": TOOL_OUTPUT }
            ] }),
        );
        last["timestamp"] = json!(ENDED.0);
        let records = [
            json!({ "type": "session", "cwd": cwd, "timestamp": STARTED.0 }),
            message(json!({ "role": "user", "content": prompt })),
            message(json!({ "role": "assistant", "content": [
                { "type": "toolCall", "id": "call", "name": "bash", "arguments": {} }
            ] })),
            last,
        ];
        let text = records.map(|record| record.to_string()).join("\n");
        self.fs.seed(&path, text.into_bytes());
    }

    /// Without the ones of a fence.
    fn sessions(&self) -> Vec<SessionSummary> {
        let mut sessions = StoredSession::list_all(&self.storage()).unwrap();
        sessions.retain(|session| session.title != FENCE_PROMPT);
        sessions
    }

    /// Passes run one at a time in order, so once this one reports, every
    /// earlier one is over.
    fn fence(&self, host: &PluginHost, file: &str) {
        self.seed_transcript(file, FENCE_PROJECT, FENCE_PROMPT);
        host.event_handle()
            .fire_autocmd(CWD_EVENT, json!({ "cwd": FENCE_PROJECT }));
        while !next_notice(host).contains(FENCE_PROMPT) {}
    }

    fn imported_memories(&self) -> usize {
        self.fs
            .files()
            .into_iter()
            .filter(|(path, bytes)| {
                path.starts_with(self.state.path())
                    && String::from_utf8_lossy(bytes).ends_with(MEMORY_BODY)
            })
            .count()
    }

    /// One of each kind, for this project.
    fn seed_every_kind(&self) {
        self.seed_transcript("here", &cwd(), FIRST_PROMPT);
        self.fs
            .seed(&claude_memory_path(), MEMORY.as_bytes().to_vec());
        self.fs
            .seed(&home().join(".claude/CLAUDE.md"), RULE.as_bytes().to_vec());
        self.fs.seed(
            &home().join(".codex/skills").join(SKILL).join("SKILL.md"),
            SKILL_BODY.as_bytes().to_vec(),
        );
    }

    /// A skill in each folder of {dirs}, named after where it is, and their names.
    fn seed_skills(&self, (global, project): (&[&str], &[&str])) -> Vec<String> {
        let roots = global.iter().map(|dir| ("home", home(), dir)).chain(
            project
                .iter()
                .map(|dir| ("project", PathBuf::from(cwd()), dir)),
        );
        roots
            .map(|(place, root, dir)| {
                let name = format!("{place}{dir}").replace(['/', '.'], "-");
                self.fs.seed(
                    &root.join(dir).join(&name).join(SKILL_FILE),
                    format!("---\nname: {name}\ndescription: d\n---\nbody").into_bytes(),
                );
                name
            })
            .collect()
    }

    fn file(&self, path: &Path) -> Option<Vec<u8>> {
        self.fs
            .files()
            .into_iter()
            .find_map(|(file, bytes)| (file == path).then_some(bytes))
    }

    fn written_paths(&self) -> Vec<PathBuf> {
        self.fs.files().into_iter().map(|(path, _)| path).collect()
    }

    fn servers_in(&self, path: &Path) -> Vec<String> {
        let Some(bytes) = self.file(path) else {
            return Vec::new();
        };
        let config: McpConfig = toml::from_str(&String::from_utf8(bytes).unwrap()).unwrap();
        let mut names: Vec<_> = config.mcp.into_keys().collect();
        names.sort();
        names
    }

    fn seed_mcp_servers(&self) {
        self.fs.seed(
            &home().join(".codex").join("config.toml"),
            format!(
                "[mcp_servers.{ON}]\ncommand = \"on-mcp\"\n[mcp_servers.{OFF}]\ncommand = \"off-mcp\"\nenabled = false\n"
            )
            .into_bytes(),
        );
        let claude = json!({ "projects": {
            cwd(): { "mcpServers": { HERE: { "command": "here-mcp" } } },
            "/another-project": { "mcpServers": {
                ELSEWHERE: { "command": "elsewhere-mcp", "env": { "TOKEN": SECRET } }
            } },
        } });
        self.fs.seed(
            &home().join(".claude.json"),
            claude.to_string().into_bytes(),
        );
        let shipped = json!({ "mcpServers": { SHIPPED: { "command": "shipped-mcp" } } });
        self.fs.seed(
            &Path::new(&cwd()).join(".mcp.json"),
            shipped.to_string().into_bytes(),
        );
    }

    fn foreign_paths_looked_at(&self) -> Vec<PathBuf> {
        self.fs
            .looked_at()
            .into_iter()
            .filter(|path| {
                let path = path.to_string_lossy().replace('\\', "/");
                FOREIGN_PLACES
                    .iter()
                    .any(|place| path.contains(&format!("/{place}")))
            })
            .collect()
    }
}

fn config_dir() -> PathBuf {
    makima_storage::paths::config_dir().unwrap()
}

fn inherit(host: &PluginHost, subcommand: &str) -> String {
    run_command(
        &host.command_registry(),
        &format!("/inherit {subcommand}"),
        0,
        None,
    )
    .recv_timeout(HANG_GUARD)
    .unwrap()
    .unwrap();
    next_notice(host)
}

fn claude_project_dir() -> PathBuf {
    let encoded: String = cwd()
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
        .collect();
    home().join(".claude/projects").join(encoded)
}

fn claude_memory_path() -> PathBuf {
    claude_project_dir().join("memory/build.md")
}

/// Whether each call has its result in the message right after it, as a
/// provider requires of a conversation that goes on.
fn every_call_answered(messages: &[Message]) -> bool {
    messages.iter().enumerate().all(|(index, message)| {
        message.role != Role::Assistant
            || message.content.iter().all(|block| match block {
                ContentBlock::ToolUse { id, .. } => messages.get(index + 1).is_some_and(|next| {
                    next.content.iter().any(|answer| {
                        matches!(answer, ContentBlock::ToolResult { tool_use_id, .. } if tool_use_id == id)
                    })
                }),
                _ => true,
            })
    })
}

fn rules_in_prompt(host: &PluginHost) -> bool {
    host.event_handle()
        .collect_prompt_slots()
        .get(SYSTEM_TEMPLATE, AFTER_INSTRUCTIONS_SLOT)
        .iter()
        .any(|entry| entry.content.contains(RULE))
}

fn skill_offered(host: &PluginHost) -> bool {
    offered_skills(host).contains(&SKILL.to_owned())
}

fn offered_skills(host: &PluginHost) -> Vec<String> {
    host.event_handle()
        .collect_completion_items(&CompletionCtx::default())
        .into_iter()
        .filter_map(|item| item.label.strip_prefix("skill:").map(str::to_owned))
        .collect()
}

fn skill_description(host: &PluginHost, name: &str) -> Option<String> {
    host.event_handle()
        .collect_completion_items(&CompletionCtx::default())
        .into_iter()
        .find(|item| item.label.strip_prefix("skill:") == Some(name))
        .and_then(|item| item.description)
}

fn skill_markdown(name: &str, description: &str) -> Vec<u8> {
    format!("---\nname: {name}\ndescription: {description}\n---\nbody").into_bytes()
}

fn without_skills() -> Value {
    json!({ "skills": false })
}

fn message(message: Value) -> Value {
    json!({ "type": "message", "message": message })
}

fn home() -> PathBuf {
    makima_storage::paths::home().unwrap()
}

fn cwd() -> String {
    std::env::current_dir()
        .unwrap()
        .to_str()
        .unwrap()
        .to_owned()
}

fn launch(host: &PluginHost) {
    host.event_handle()
        .fire_autocmd(LAUNCH_EVENT, json!({ "session_id": "s" }));
}

fn next_notice(host: &PluginHost) -> String {
    let actions = host.ui_action_rx();
    loop {
        if let UiAction::Notice { text, .. } = actions.recv_timeout(HANG_GUARD).expect("no notice")
        {
            return text;
        }
    }
}

#[test]
fn launch_imports_only_this_projects_conversations() {
    let machine = Machine::new();
    machine.seed_transcript("here", &cwd(), FIRST_PROMPT);
    machine.seed_transcript("elsewhere", "/another-project", "not this one");
    let host = machine.boot(json!({ "sessions": true }));
    launch(&host);
    let notice = next_notice(&host);
    assert!(notice.contains(FIRST_PROMPT), "{notice}");

    let sessions = machine.sessions();
    let [summary] = sessions.as_slice() else {
        panic!("one session, not {}", sessions.len());
    };
    assert_eq!(summary.title, FIRST_PROMPT);
    let session = StoredSession::load(summary.id, &machine.storage()).unwrap();
    let blocks: Vec<_> = session
        .messages()
        .iter()
        .flat_map(|message| &message.content)
        .collect();
    assert!(matches!(
        blocks.as_slice(),
        [
            ContentBlock::Text { .. },
            ContentBlock::ToolUse { input, .. },
            ContentBlock::ToolResult { content, is_error: true, .. },
        ] if input.is_object() && content == TOOL_OUTPUT
    ));
}

#[test]
fn a_deleted_import_does_not_come_back() {
    let machine = Machine::new();
    machine.seed_transcript("here", &cwd(), FIRST_PROMPT);
    let host = machine.boot(json!({ "sessions": true }));
    launch(&host);
    machine.fence(&host, "fence-1");
    drop(host);
    let imported = machine.sessions();
    assert_eq!(imported.len(), 1);
    StoredSession::delete(imported[0].id, &machine.storage()).unwrap();

    let host = machine.boot(json!({ "sessions": true }));
    launch(&host);
    machine.fence(&host, "fence-2");
    assert_eq!(machine.sessions(), []);
}

#[test]
fn importing_by_hand_after_the_launch_makes_no_second_copy() {
    let machine = Machine::new();
    machine.seed_transcript("here", &cwd(), FIRST_PROMPT);
    let host = machine.boot(json!({ "sessions": true }));
    launch(&host);
    next_notice(&host);
    run_command(&host.command_registry(), "/inherit conversations", 0, None)
        .recv_timeout(HANG_GUARD)
        .unwrap()
        .unwrap();
    let notice = next_notice(&host);
    assert!(notice.contains("1 already imported"), "{notice}");
    assert_eq!(machine.sessions().len(), 1);
}

#[test]
fn omp_memories_of_this_project_are_imported() {
    let machine = Machine::new();
    let root = home().join(".omp/agent/memories");
    let cwd = cwd();
    let project = cwd
        .strip_prefix(['/', '\\'])
        .unwrap_or(&cwd)
        .replace(['/', '\\', ':'], "-");
    for (dir, file) in [
        (format!("--{project}--"), "MEMORY.md"),
        (format!("--{project}--"), "learned.md"),
        (format!("--{project}--"), "memory_summary.md"),
        ("--another-project--".to_owned(), "MEMORY.md"),
    ] {
        machine
            .fs
            .seed(&root.join(dir).join(file), MEMORY_BODY.as_bytes().to_vec());
    }
    let host = machine.boot(json!({ "sessions": true, "memories": true }));
    launch(&host);
    machine.fence(&host, "fence");
    assert_eq!(machine.imported_memories(), 2);
}

#[test]
fn only_skills_are_taken_with_the_defaults() {
    let machine = Machine::new();
    machine.seed_every_kind();
    let own = machine.seed_skills(OWN_SKILL_DIRS);
    let inherited = machine.seed_skills(INHERITED_SKILL_DIRS);
    let host = machine.boot(json!({}));
    launch(&host);
    host.event_handle()
        .fire_autocmd(CWD_EVENT, json!({ "cwd": cwd() }));
    let offered = offered_skills(&host);
    let missing: Vec<_> = own
        .iter()
        .chain(&inherited)
        .filter(|name| !offered.contains(name))
        .collect();
    assert_eq!(missing, Vec::<&String>::new());
    assert!(!rules_in_prompt(&host));
    assert_eq!(machine.sessions(), []);
    assert_eq!(machine.imported_memories(), 0);
}

#[test]
fn without_inherited_skills_nothing_foreign_is_read() {
    let machine = Machine::new();
    machine.seed_every_kind();
    let own = machine.seed_skills(OWN_SKILL_DIRS);
    let inherited = machine.seed_skills(INHERITED_SKILL_DIRS);
    let host = machine.boot(without_skills());
    launch(&host);
    host.event_handle()
        .fire_autocmd(CWD_EVENT, json!({ "cwd": cwd() }));
    let offered = offered_skills(&host);
    let missing: Vec<_> = own.iter().filter(|name| !offered.contains(name)).collect();
    assert_eq!(missing, Vec::<&String>::new());
    let foreign: Vec<_> = offered
        .iter()
        .filter(|name| inherited.contains(name) || *name == SKILL)
        .collect();
    assert_eq!(foreign, Vec::<&String>::new());
    assert_eq!(machine.foreign_paths_looked_at(), Vec::<PathBuf>::new());
    assert_eq!(machine.sessions(), []);
    assert_eq!(machine.imported_memories(), 0);
}

struct Taken {
    sessions: usize,
    memories: usize,
    rules: bool,
    skills: bool,
}

const DEFAULTS: Taken = Taken {
    sessions: 0,
    memories: 0,
    rules: false,
    skills: true,
};

#[test_case(json!({ "sessions": true }), Taken { sessions: 1, ..DEFAULTS } ; "sessions")]
#[test_case(json!({ "memories": true }), Taken { memories: 1, ..DEFAULTS } ; "memories")]
#[test_case(json!({ "rules": true }), Taken { rules: true, ..DEFAULTS } ; "rules")]
#[test_case(without_skills(), Taken { skills: false, ..DEFAULTS } ; "skills")]
fn each_kind_is_taken_only_when_turned_on(options: Value, expected: Taken) {
    let machine = Machine::new();
    machine.seed_every_kind();
    let host = machine.boot(options.clone());
    launch(&host);
    if options["sessions"] == json!(true) {
        machine.fence(&host, "fence");
    } else if options["memories"] == json!(true) {
        // Nothing announces a pass over memories alone.
        makima_lua::test_support::poll_until("memory import", || {
            (machine.imported_memories() == expected.memories).then_some(())
        });
    }
    assert_eq!(machine.sessions().len(), expected.sessions);
    assert_eq!(machine.imported_memories(), expected.memories);
    assert_eq!(rules_in_prompt(&host), expected.rules);
    assert_eq!(skill_offered(&host), expected.skills);
}

#[test]
fn a_deleted_import_by_hand_does_not_come_back_at_launch() {
    let machine = Machine::new();
    machine.seed_transcript("here", &cwd(), FIRST_PROMPT);
    let host = machine.boot(json!({}));
    let notice = inherit(&host, "conversations");
    assert!(notice.contains("1 imported"), "{notice}");
    drop(host);
    let imported = machine.sessions();
    assert_eq!(imported.len(), 1);
    StoredSession::delete(imported[0].id, &machine.storage()).unwrap();

    let host = machine.boot(json!({ "sessions": true }));
    launch(&host);
    machine.fence(&host, "fence");
    assert_eq!(machine.sessions(), []);
}

#[test]
fn an_imported_session_keeps_the_dates_of_the_chat() {
    let machine = Machine::new();
    machine.seed_transcript("here", &cwd(), FIRST_PROMPT);
    let host = machine.boot(json!({}));
    inherit(&host, "conversations");
    let sessions = machine.sessions();
    let [summary] = sessions.as_slice() else {
        panic!("one session, not {}", sessions.len());
    };
    let session = StoredSession::load(summary.id, &machine.storage()).unwrap();
    assert_eq!(
        (session.created_at, session.updated_at),
        (STARTED.1, ENDED.1)
    );
}

/// An import on a running session waits for the stored recent models.
#[test]
fn an_imported_session_takes_the_model_used_last() {
    let machine = Machine::new();
    machine.seed_transcript("here", &cwd(), FIRST_PROMPT);
    let used_last: ModelId = LAST_USED_MODEL.parse().unwrap();
    push_recent(&machine.storage(), &used_last).unwrap();
    let host = machine.boot(json!({}));
    let catalog = ModelCatalog::default().remembering(machine.storage());
    host.event_handle().install_orchestration_services(Arc::new(
        AgentOrchestration::default().with_catalog(catalog),
    ));

    inherit(&host, "conversations");

    let sessions = machine.sessions();
    let [summary] = sessions.as_slice() else {
        panic!("one session, not {}", sessions.len());
    };
    let session = StoredSession::load(summary.id, &machine.storage()).unwrap();
    assert_eq!(session.model, used_last);
}

#[test]
fn copied_mcp_servers_are_those_that_would_start_here() {
    let machine = Machine::new();
    machine.seed_mcp_servers();
    let host = machine.boot(json!({}));
    let notice = inherit(&host, "import-mcp");
    assert_eq!(machine.servers_in(&config_dir().join(MCP_FILE)), [ON]);
    assert!(
        notice.contains(&format!("{NOT_COPIED}: {HERE}")),
        "{notice}"
    );
    let leaked = machine
        .fs
        .files()
        .into_iter()
        .filter(|(path, bytes)| {
            path.ends_with(MCP_FILE) && String::from_utf8_lossy(bytes).contains(SECRET)
        })
        .count();
    assert_eq!(leaked, 0);
}

#[test]
fn copied_skills_stay_in_the_makima_skill_folder() {
    let machine = Machine::new();
    machine.seed_every_kind();
    machine.fs.seed(
        &home().join(".codex/skills/evil/SKILL.md"),
        format!("---\nname: ../../../{ESCAPING_SKILL}\ndescription: d\n---\nbody").into_bytes(),
    );
    let host = machine.boot(without_skills());
    inherit(&host, "all");
    let skills = Path::new(&cwd()).join(".makima").join("skills");
    assert_eq!(
        machine.file(&skills.join(SKILL).join("SKILL.md")),
        Some(SKILL_BODY.as_bytes().to_vec())
    );
    let astray: Vec<_> = machine
        .written_paths()
        .into_iter()
        .filter(|path| {
            path.to_string_lossy().contains(ESCAPING_SKILL)
                || path.starts_with(Path::new(&cwd()).join(".claude"))
        })
        .collect();
    assert_eq!(astray, Vec::<PathBuf>::new());
}

#[test_case(RULE_FILE ; "rules")]
#[test_case(MCP_FILE ; "mcp")]
fn a_config_that_cannot_be_read_is_not_overwritten(file: &str) {
    let machine = Machine::new();
    machine.seed_every_kind();
    machine.seed_mcp_servers();
    let path = config_dir().join(file);
    machine.fs.seed(&path, UNREADABLE.to_vec());
    let host = machine.boot(json!({}));
    inherit(&host, "all");
    assert_eq!(machine.file(&path).as_deref(), Some(UNREADABLE));
}

#[test]
fn a_rule_block_without_its_end_is_not_replaced() {
    let machine = Machine::new();
    machine.seed_every_kind();
    let rule = home().join(".claude").join("CLAUDE.md");
    let own = format!(
        "{IMPORT_MARKER}{} -->\nold rule\nwhat the user wrote after it\n",
        rule.display()
    );
    let path = config_dir().join(RULE_FILE);
    machine.fs.seed(&path, own.clone().into_bytes());
    let host = machine.boot(json!({}));
    inherit(&host, "all");
    assert_eq!(machine.file(&path), Some(own.into_bytes()));
}

#[test]
fn a_server_for_this_project_alone_is_copied_nowhere() {
    let machine = Machine::new();
    let local = [
        (
            "local-environment",
            json!({ "command": "l", "env": { "TOKEN": PLAIN_SECRET } }),
        ),
        (
            "local-argument",
            json!({ "command": "l", "args": ["--api-key", PLAIN_SECRET] }),
        ),
        (
            "local-url",
            json!({ "type": "http", "url": format!("https://mcp.test/?api_key={PLAIN_SECRET}") }),
        ),
        (
            "local-default",
            json!({ "command": "l", "env": { "TOKEN": format!("${{TOKEN:-{PLAIN_SECRET}}}") } }),
        ),
    ];
    let servers: serde_json::Map<_, _> = local
        .iter()
        .map(|(name, server)| ((*name).to_owned(), server.clone()))
        .collect();
    let claude = json!({
        "mcpServers": {
            "global-reference": { "command": "g", "env": { "TOKEN": UNSET_VARIABLE } },
            "global-argument": { "command": "g", "args": [SET_VARIABLE] },
        },
        "projects": { cwd(): { "mcpServers": servers } },
    });
    let claude_file = home().join(".claude.json");
    machine
        .fs
        .seed(&claude_file, claude.to_string().into_bytes());
    let host = machine.boot(json!({}));
    let notice = inherit(&host, "import-mcp");
    let global = config_dir().join(MCP_FILE);
    assert_eq!(machine.servers_in(&global), ["global-reference"]);
    let written = String::from_utf8(machine.file(&global).unwrap()).unwrap();
    assert!(written.contains(UNSET_VARIABLE), "{written}");
    for name in local
        .iter()
        .map(|(name, _)| *name)
        .chain(["global-argument"])
    {
        assert!(
            notice.contains(&format!("{NOT_COPIED}: {name}")),
            "{notice}"
        );
    }
    let leaked: Vec<_> = machine
        .fs
        .files()
        .into_iter()
        .filter(|(path, bytes)| {
            path != &claude_file && String::from_utf8_lossy(bytes).contains(PLAIN_SECRET)
        })
        .map(|(path, _)| path)
        .collect();
    assert_eq!(leaked, Vec::<PathBuf>::new());
}

#[test]
fn a_repositorys_rules_stay_in_the_repository() {
    let machine = Machine::new();
    machine.seed_every_kind();
    machine.fs.seed(
        &Path::new(&cwd()).join(".cursor/rules/style.mdc"),
        PROJECT_RULE.as_bytes().to_vec(),
    );
    let host = machine.boot(json!({}));
    inherit(&host, "all");
    let text = |path: PathBuf| String::from_utf8(machine.file(&path).unwrap_or_default()).unwrap();
    let global = text(config_dir().join(RULE_FILE));
    assert!(
        global.contains(RULE) && !global.contains(PROJECT_RULE),
        "{global}"
    );
    let root = ProjectConfig::discover(Path::new(&cwd()))
        .config_root()
        .to_path_buf();
    assert!(text(root.join(LOCAL_RULE_FILE)).contains(PROJECT_RULE));
}

#[test]
fn a_memory_imported_by_hand_stays_deleted() {
    let machine = Machine::new();
    machine
        .fs
        .seed(&claude_memory_path(), MEMORY.as_bytes().to_vec());
    let host = machine.boot(json!({}));
    inherit(&host, "all");
    drop(host);
    let [(imported, _)] = machine
        .fs
        .files()
        .into_iter()
        .filter(|(path, bytes)| {
            path.starts_with(machine.state.path())
                && String::from_utf8_lossy(bytes).ends_with(MEMORY_BODY)
        })
        .collect::<Vec<_>>()
        .try_into()
        .unwrap();
    smol::block_on(machine.fs.rm(imported, false, false)).unwrap();

    let host = machine.boot(json!({ "sessions": true, "memories": true }));
    launch(&host);
    machine.fence(&host, "fence");
    assert_eq!(machine.imported_memories(), 0);
}

#[test]
fn an_imported_chat_with_parallel_calls_can_go_on() {
    let machine = Machine::new();
    let call = |id: &str| {
        json!({ "type": "assistant", "cwd": cwd(), "message": { "id": "m", "content": [
            { "type": "tool_use", "id": id, "name": "read", "input": {} }
        ] } })
    };
    let result = |id: &str| {
        json!({ "type": "user", "message": { "content": [
            { "type": "tool_result", "tool_use_id": id, "content": TOOL_OUTPUT }
        ] } })
    };
    let records = [
        json!({ "type": "user", "cwd": cwd(), "message": { "content": FIRST_PROMPT } }),
        call("a"),
        call("b"),
        result("a"),
        result("b"),
        json!({ "type": "assistant", "message": { "id": "n", "content": [{ "type": "text", "text": "done" }] } }),
    ];
    let text = records.map(|record| record.to_string()).join("\n");
    machine.fs.seed(
        &claude_project_dir().join("parallel.jsonl"),
        text.into_bytes(),
    );
    let host = machine.boot(json!({}));
    inherit(&host, "conversations");
    let sessions = machine.sessions();
    let [summary] = sessions.as_slice() else {
        panic!("one session, not {}", sessions.len());
    };
    let mut messages = StoredSession::load(summary.id, &machine.storage())
        .unwrap()
        .messages()
        .to_vec();
    assert!(every_call_answered(&messages));
    assert!(!remove_orphaned_tool_results(&mut messages));
}

#[test]
fn a_skill_is_copied_with_its_folder() {
    let machine = Machine::new();
    machine.seed_every_kind();
    let source = home().join(".codex/skills").join(SKILL);
    for extra in SKILL_EXTRAS {
        machine
            .fs
            .seed(&source.join(extra), extra.as_bytes().to_vec());
    }
    let host = machine.boot(without_skills());
    inherit(&host, "all");
    let copy = Path::new(&cwd()).join(".makima/skills").join(SKILL);
    for file in SKILL_EXTRAS.iter().chain(&[SKILL_FILE]) {
        let copied = machine.file(&copy.join(file));
        assert!(copied.is_some(), "{file} was not copied");
        assert_eq!(copied, machine.file(&source.join(file)), "{file}");
    }
}

/// Copied, a skill without frontmatter gets one that the skill plugin takes,
/// and makima still starts in that project.
#[test]
fn a_skill_without_frontmatter_is_copied_so_that_it_loads() {
    let machine = Machine::new();
    machine.fs.seed(
        &home()
            .join(".codex/skills")
            .join(BARE_SKILL)
            .join(SKILL_FILE),
        BARE_SKILL_TEXT.as_bytes().to_vec(),
    );
    inherit(&machine.boot(without_skills()), "all");
    let host = machine.boot(without_skills());
    assert_eq!(
        skill_description(&host, BARE_SKILL).as_deref(),
        Some(BARE_DESCRIPTION)
    );
}

/// Skills of other agents never take the place of makima's own, wherever
/// either of them is.
#[test_case(|| config_dir().join("skills") ; "config")]
#[test_case(|| home().join(".agents/skills") ; "home_agents")]
#[test_case(|| Path::new(&cwd()).join(".makima/skills") ; "project_makima")]
#[test_case(|| Path::new(&cwd()).join(".agents/skills") ; "project_agents")]
fn makimas_own_skill_wins_over_another_agents(own: fn() -> PathBuf) {
    let machine = Machine::new();
    let own = own();
    let (global, project) = INHERITED_SKILL_DIRS;
    let foreign = global
        .iter()
        .map(|dir| home().join(dir))
        .chain(project.iter().map(|dir| Path::new(&cwd()).join(dir)));
    for dir in foreign {
        machine.fs.seed(
            &dir.join(SHARED_NAME).join(SKILL_FILE),
            skill_markdown(SHARED_NAME, FOREIGN_DESCRIPTION),
        );
    }
    machine.fs.seed(
        &own.join(SHARED_NAME).join(SKILL_FILE),
        skill_markdown(SHARED_NAME, OWN_DESCRIPTION),
    );
    let host = machine.boot(json!({}));
    assert_eq!(
        skill_description(&host, SHARED_NAME).as_deref(),
        Some(OWN_DESCRIPTION)
    );
}

/// A `SKILL.md` may say to run a script beside it, so the copy runs too.
#[cfg(unix)]
#[test]
fn a_copied_script_stays_executable() {
    use std::os::unix::fs::PermissionsExt;

    let project = tempfile::tempdir().unwrap();
    let others = tempfile::tempdir().unwrap();
    let skill = others.path().join(SKILL);
    std::fs::create_dir_all(skill.join(SCRIPT).parent().unwrap()).unwrap();
    std::fs::write(skill.join(SKILL_FILE), SKILL_BODY).unwrap();
    std::fs::write(skill.join(SCRIPT), "#!/bin/sh\n").unwrap();
    std::fs::set_permissions(
        skill.join(SCRIPT),
        std::fs::Permissions::from_mode(EXECUTABLE_MODE),
    )
    .unwrap();
    let host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
    let script = format!(
        r#"local H = require("inherit_helpers")
local skill = {{ name = "{SKILL}", location = {location:?}, text = "", has_frontmatter = true }}
assert(H.copy_skill(skill, {project:?}))"#,
        location = skill.join(SKILL_FILE).to_str().unwrap(),
        project = project.path().to_str().unwrap(),
    );
    host.load_source("copy_check", &script).unwrap();
    let copy = project.path().join(".makima/skills").join(SKILL);
    let mode = std::fs::metadata(copy.join(SCRIPT))
        .unwrap()
        .permissions()
        .mode();
    assert_ne!(mode & EXECUTE_BITS, 0, "{mode:o}");
    let mode = std::fs::metadata(copy.join(SKILL_FILE))
        .unwrap()
        .permissions()
        .mode();
    assert_eq!(mode & EXECUTE_BITS, 0, "{mode:o}");
}

#[test]
fn a_gemini_jsonl_chat_is_imported() {
    let machine = Machine::new();
    let project = home().join(".gemini/tmp/project-hash");
    machine
        .fs
        .seed(&project.join(".project_root"), cwd().into_bytes());
    let call = json!({ "id": "g1", "name": "read", "args": {}, "status": "success", "result": [
        { "functionResponse": { "id": "g1", "name": "read", "response": { "output": TOOL_OUTPUT } } }
    ] });
    let records = [
        json!({ "sessionId": "s", "projectHash": "project-hash", "startTime": STARTED.0 }),
        json!({ "id": "u1", "type": "user", "content": [{ "text": FIRST_PROMPT }] }),
        json!({ "id": "m1", "type": "gemini", "content": "", "toolCalls": [call] }),
    ];
    let text = records.map(|record| record.to_string()).join("\n");
    machine.fs.seed(
        &project.join("chats/session-2026-01-01T00-00-s.jsonl"),
        text.into_bytes(),
    );
    let host = machine.boot(json!({}));
    inherit(&host, "conversations");
    let sessions = machine.sessions();
    let [summary] = sessions.as_slice() else {
        panic!("one session, not {}", sessions.len());
    };
    assert_eq!(summary.title, FIRST_PROMPT);
    let session = StoredSession::load(summary.id, &machine.storage()).unwrap();
    let blocks: Vec<_> = session
        .messages()
        .iter()
        .flat_map(|message| &message.content)
        .filter(|block| !matches!(block, ContentBlock::Text { text } if text.is_empty()))
        .collect();
    assert!(
        matches!(
            blocks.as_slice(),
            [
                ContentBlock::Text { text },
                ContentBlock::ToolUse { .. },
                ContentBlock::ToolResult { content, .. },
            ] if text == FIRST_PROMPT && content == TOOL_OUTPUT
        ),
        "{blocks:?}"
    );
}

/// A repository can ship a link where makima writes its own files. Each
/// place `/inherit` writes to in a project refuses to go through one.
#[cfg(unix)]
#[test]
fn nothing_is_written_through_a_link() {
    let project = tempfile::tempdir().unwrap();
    let elsewhere = tempfile::tempdir().unwrap();
    let outside_file = elsewhere.path().join("authorized_keys");
    std::fs::write(&outside_file, OUTSIDE).unwrap();
    std::fs::write(project.path().join(".cursorrules"), RULE).unwrap();
    std::os::unix::fs::symlink(&outside_file, project.path().join(LOCAL_RULE_FILE)).unwrap();
    std::os::unix::fs::symlink(elsewhere.path(), project.path().join(".makima")).unwrap();
    let skill = project.path().join("skill");
    std::fs::create_dir(&skill).unwrap();
    std::fs::write(skill.join(SKILL_FILE), SKILL_BODY).unwrap();
    std::os::unix::fs::symlink(&outside_file, skill.join("notes.md")).unwrap();
    let host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
    let source = format!(
        r#"local H = require("inherit_helpers")
local project = makima.env.project_root({project:?})
local function refused(ok, err)
  assert(ok == nil, "written through a link")
  assert(err:find("{LINK_ERR}", 1, true), err)
end
local rule = H.project_rules(project)[1]
refused(H.read_own(rule.base, rule.target))
refused(H.write_own(rule.base, rule.target, "x"))
refused(H.write_own(project, makima.fs.joinpath(project, ".makima", "{MCP_FILE}"), "x"))
refused(H.skill_target(project, "{SKILL}"))
refused(H.skill_files({skill:?}))"#,
        project = project.path().to_str().unwrap(),
        skill = skill.to_str().unwrap(),
    );
    host.load_source("link_check", &source).unwrap();
    assert_eq!(std::fs::read_to_string(&outside_file).unwrap(), OUTSIDE);
    let outside: Vec<_> = std::fs::read_dir(elsewhere.path())
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    assert_eq!(outside, ["authorized_keys"]);
}
