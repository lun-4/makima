//! The inherit plugin's launch pass: which foreign files it imports for a
//! project, what the stored session holds, and what the next launch leaves
//! alone. The foreign files are in memory; the sessions go to a real store.

use std::path::PathBuf;
use std::sync::Arc;

use makima_agent::prompt::{PromptId, Slot};
use makima_agent::session::writer::StoredSession;
use makima_agent::tools::ToolRegistry;
use makima_config::PluginsConfig;
use makima_lua::test_support::{HANG_GUARD, InMemoryFs, run_command, spawn_host};
use makima_lua::{CompletionCtx, PluginHost, UiAction};
use makima_providers::ContentBlock;
use makima_storage::StateDir;
use makima_storage::sessions::SessionSummary;
use serde_json::{Value, json};
use tempfile::TempDir;
use test_case::test_case;

use crate::support::BUNDLE;

const LAUNCH_EVENT: &str = "SessionFocusChanged";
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
/// Where other agents keep what the plugin reads. Makima's own skill folders
/// (`.claude/skills` and the like) are not among them.
const FOREIGN_PLACES: &[&str] = &[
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
        let records = [
            json!({ "type": "session", "cwd": cwd }),
            message(json!({ "role": "user", "content": prompt })),
            message(json!({ "role": "assistant", "content": [
                { "type": "toolCall", "id": "call", "name": "bash", "arguments": {} }
            ] })),
            message(
                json!({ "role": "toolResult", "toolCallId": "call", "isError": true, "content": [
                    { "type": "text", "text": TOOL_OUTPUT }
                ] }),
            ),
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

fn claude_memory_path() -> PathBuf {
    let encoded: String = cwd()
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
        .collect();
    home()
        .join(".claude/projects")
        .join(encoded)
        .join("memory/build.md")
}

fn rules_in_prompt(host: &PluginHost) -> bool {
    host.event_handle()
        .collect_prompt_slots()
        .get(PromptId::System, Slot::AfterInstructions)
        .iter()
        .any(|entry| entry.content.contains(RULE))
}

fn skill_offered(host: &PluginHost) -> bool {
    let label = format!("skill:{SKILL}");
    host.event_handle()
        .collect_completion_items(&CompletionCtx::default())
        .iter()
        .any(|item| item.label == label)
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
fn nothing_is_read_or_imported_with_the_defaults() {
    let machine = Machine::new();
    machine.seed_every_kind();
    let host = machine.boot(json!({}));
    launch(&host);
    host.event_handle()
        .fire_autocmd(CWD_EVENT, json!({ "cwd": cwd() }));
    assert!(!rules_in_prompt(&host));
    assert!(!skill_offered(&host));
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

const NONE: Taken = Taken {
    sessions: 0,
    memories: 0,
    rules: false,
    skills: false,
};

#[test_case(json!({ "sessions": true }), Taken { sessions: 1, ..NONE } ; "sessions")]
#[test_case(json!({ "memories": true }), Taken { memories: 1, ..NONE } ; "memories")]
#[test_case(json!({ "rules": true }), Taken { rules: true, ..NONE } ; "rules")]
#[test_case(json!({ "skills": true }), Taken { skills: true, ..NONE } ; "skills")]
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
