use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fs;
use std::path::{Path, PathBuf};

use tree_sitter::{Node, Parser, Tree};

/// The screens of makima, and those of ukai around them.
const TUI_ROOTS: &[&str] = &["makima-ui/src", "ukai-tui/src"];
const FRONTEND_ROOTS: &[&str] = &["makima-ui/src", "ukai-tui/src", "makima-acp/src", "src"];
const SOURCE_SCAN_ERROR: &str = "failed to scan production Rust sources";
const MODEL_LIST_CRATES: &[&str] = &["makima-lua/src", "makima-agent/src"];
/// What reads models or picks one without asking whether the provider is
/// logged in, or could hold a copy of the list, and the only files that may
/// use it, with why.
const MODEL_LIST_SITES: &[(&str, &[(&str, &str)])] = &[
    (
        "listings",
        &[(
            "makima-lua/src/api/agent/reactivation.rs",
            "looks up the descriptor of a saved child's own model",
        )],
    ),
    (
        "fetch_all",
        &[
            (
                "makima-lua/src/orchestration/catalog.rs",
                "refreshes the registry for every frontend",
            ),
            (
                "makima-lua/src/api/agent/reactivation.rs",
                "refreshes the registry for a saved child's own model",
            ),
            (
                "src/cmd/subcmd.rs",
                "refreshes the registry for `makima models`",
            ),
        ],
    ),
    (
        "startup_placeholder",
        &[(
            "src/cmd/stack.rs",
            "the login screen needs a model before any login",
        )],
    ),
    (
        "models_of",
        &[
            (
                "makima-lua/src/orchestration/catalog.rs",
                "passes it on to the SDK",
            ),
            (
                "src/sdk_mode/mod.rs",
                "resolves a bare id on the provider the session runs on",
            ),
        ],
    ),
    // The list of the model picker comes from the worker.
    ("ArcSwapOption<Vec<ModelId>>", &[]),
];
/// What reads or writes the recent models.
const RECENT_MODEL_ACCESS: &[&str] = &[
    "stored_recents",
    "push_recent",
    "recent_models",
    "push_recent_model",
];
/// The only places that may: the catalog ranks every model list by them, and
/// the storage layer keeps them.
const RECENT_MODEL_OWNERS: &[&str] = &[
    "makima-lua/src/orchestration/catalog.rs",
    "makima-storage/src/",
    "makima-store-remote/src/",
];
const FORBIDDEN_FRONTEND_CALLS: &[&str] = &["create_producer", "register_commands"];
const FORBIDDEN_FRONTEND_IDENTIFIERS: &[&str] = &[
    "BUILTIN_COMMANDS",
    "BuiltinId",
    "InvocationLifecycle",
    "McpPromptSink",
    "PromptSink",
    "resolve_model_arg",
    "resolve_theme_arg",
    "cmd_cd",
];
const CALL_FEED: &str = "makima-agent/src/calls/call_feed.rs";
/// Where a client makes the events again that a worker sent it.
const CALL_EVENTS_DECODED_IN: &str = "makima-lua/src/wire/convert/event.rs";
const CALL_EVENTS: &[&str] = &[
    "AgentEvent::ToolPending",
    "AgentEvent::ToolStart",
    "AgentEvent::ToolExecutionStart",
    "AgentEvent::ToolDone",
    "AgentEvent::ToolMoved",
    "AgentEvent::ToolBodyCleared",
    "AgentEvent::ToolSnapshot",
    "AgentEvent::ToolHeaderSnapshot",
    "AgentEvent::ToolAgentLink",
    "AgentEvent::LiveToolBuf",
];
const BATCH_TOOL: &str = "batch";
const BATCH_CONST: &str = "BATCH_TOOL_NAME";
/// The name itself with its re-export, the default tool list, and the page that
/// lists the tools.
const BATCH_KNOWN_IN: &[&str] = &[
    "makima-agent/src/tools/names.rs",
    "makima-agent/src/tools/mod.rs",
    "makima-config/src/lib.rs",
    "makima-docgen/src/gen_tools.rs",
];
const BTW_PLUGIN: &str = "btw";
/// The default plugin list, and the page that lists the commands.
const BTW_KNOWN_IN: &[&str] = &[
    "makima-config/src/lib.rs",
    "makima-docgen/src/gen_commands.rs",
];
const FORBIDDEN_ACP_IDENTIFIERS: &[&str] = &[
    "BuiltinId",
    "BuiltinOperation",
    "ProducerId",
    "CommandMailbox",
    "InvocationLifecycle",
];
const FORBIDDEN_RUST_USAGE_UI_IDENTIFIERS: &[&str] = &[
    "UsageWindow::label",
    "UsageWindow::short",
    "RefreshUsage",
    "ToggleUsage",
    "UsageFetchState",
    "UsageModal",
    "UsageModalContext",
    "usage_modal",
    "usage_readout",
    "usage_slot",
];
/// The retired Rust top and status bars, which the bundled `bars` plugin
/// draws now.
const FORBIDDEN_RUST_BAR_IDENTIFIERS: &[&str] = &[
    "StatusBar",
    "StatusBarContext",
    "UsageStats",
    "PermissionChip",
    "ModeChip",
    "ThinkingChip",
    "ModelChip",
    "AgentChip",
    "TasksHint",
    "AutoScrollChip",
    "subagent_label",
    "render_status_bar",
    "render_top_bar",
    "STORAGE_DISCONNECTED_LABEL",
    "MODEL_SWITCH_QUEUED",
];
/// Labels the retired Rust bars drew, rejected anywhere in a string literal.
const FORBIDDEN_RUST_BAR_LABELS: &[&str] = &[
    "[yolo]",
    "[normal]",
    "[fast]",
    "[workflow]",
    "[restricted]",
    "auto-scroll paused",
    "storage disconnected",
    "to see tasks",
    "[switch queued]",
    "[thinking",
    "retrying in",
    "Σ",
    "\\u{03a3}",
    "↳",
    "\\u{21b3}",
    "[BASH]",
];
/// `(file, label, reason)`: a string that holds a bar label but is no bar
/// presentation.
const ALLOWED_RUST_BAR_LABELS: &[(&str, &str, &str)] = &[
    (
        "makima-ui/src/event_loop/runtime.rs",
        "storage disconnected",
        "the notice for an action an outage stopped",
    ),
    (
        "makima-ui/src/components/permission_prompt.rs",
        "↳",
        "the mark of a wrapped row",
    ),
];
const BARS_PLUGIN: &str = "plugins/bars/init.lua";
/// Plugins own every word that tells an agent how to work: the prompt
/// templates and the texts the host sends to the model. Rust keeps their
/// names (`makima-agent/src/prompt.rs`).
const PROMPTS_PLUGIN: &str = "plugins/prompts/init.lua";
const MODEL_TEXT_ROOTS: &[&str] = &[
    "makima-agent/src",
    "makima-lua/src",
    "makima-acp/src",
    "makima-ui/src",
    "makima-client/src",
    "src",
];
/// How a text speaks to the model, or the headings of the moved templates.
const MODEL_INSTRUCTION_PHRASES: &[&str] = &[
    "You are ",
    "You must",
    "You just",
    "Your job",
    "Your previous response",
    "Please process",
    "Continue with the next step",
    "Continue from where",
    "The user sent a new message",
    "Reply with your complete final answer",
    "inspect with read or grep",
    "Most efficient tools",
    "Do not call it again",
    "Each replaces what the system prompt",
    "# Model identity",
    "# Tone and style",
    "# Tool usage",
];
/// `(file, phrase, reason)`: a string with a phrase of
/// [`MODEL_INSTRUCTION_PHRASES`] that is a fact about a host event.
const ALLOWED_MODEL_TEXTS: &[(&str, &str, &str)] = &[(
    "makima-agent/src/agent/tool_dispatch.rs",
    "You are ",
    "the refusal of a call the model repeated, which the host detects",
)];
/// `(file, reason)`: a string with `{{name}}` that is no prompt template.
const ALLOWED_SLOT_MARKERS: &[(&str, &str)] = &[(
    "makima-lua/src/docs_render.rs",
    "format escapes in the guide of the generated Lua API reference",
)];
const SLOT_MARKER_OPEN: &str = "{{";
const SLOT_MARKER_CLOSE: &str = "}}";
/// Built-in provider ids, which Rust must not name: every provider is
/// registered from Lua by `plugins/providers`.
const PROVIDER_IDS: &[&str] = &[
    "anthropic",
    "aperture",
    "bedrock",
    "copilot",
    "deepseek",
    "google",
    "llama-cpp",
    "mistral",
    "ollama",
    "openai",
    "openai-codex",
    "opencode",
    "opencode-go",
    "openrouter",
    "regolo",
    "requesty",
    "stencil",
    "synthetic",
    "tensorx",
    "vertex",
    "zai",
];
const VENDOR_MODEL_PREFIXES: &[&str] = &["claude-", "gpt-", "gemini-"];
const VENDOR_ENV_PREFIXES: &[&str] = &["AWS_", "CLAUDE_", "GEMINI_"];
const PROVIDER_MODULES: &str = "plugins/providers/providers";
const SHARED_HOSTS: &[&str] = &["127.0.0.1", "localhost", "makima.ln4.net"];
const NON_PROVIDER_HOST_VALUES: &[&str] = &[
    "Rewrite bash commands with [rtk](https://github.com/rtk-ai/rtk) when it is installed",
    "https://api.github.com/repos/lun-4/makima/releases/latest",
];
const URL_SCHEMES: &[&str] = &["https://", "http://"];
/// The live plugin host handle. The TUI calls `LuaPort` instead, whose calls
/// cross the worker protocol.
const HOST_HANDLE_TYPE: &str = "EventHandle";
/// What reads the project from the disk.
const PROJECT_FILE_TYPES: &[&str] = &["WalkBuilder", "PathDiscovery"];
const WALK_CRATE: &str = "ignore";
const UI_MANIFEST: &str = "makima-ui/Cargo.toml";
/// What only a worker has of a session: its agents, its lease, its writer and
/// what they run with. The TUI has the session's id and a `SessionClient`.
const LIVE_SESSION_TYPES: &[&str] = &[
    "AgentActorHandle",
    "AgentManagerHandle",
    "AgentOrchestration",
    "AgentRef",
    "ClaimedSessionLock",
    "CommandRegistry",
    "EventSender",
    "McpHandle",
    "ModeRegistry",
    "ModelCatalog",
    "ModelPreparer",
    "OrchestrationServices",
    "PermissionManager",
    "PinnedCommandTarget",
    "PreparedProvider",
    "PreparedSession",
    "ProviderRegistry",
    "ProviderSlot",
    "SessionControl",
    "SessionCoordinatorHandle",
    "SessionHandle",
    "SessionHost",
    "SessionPersistence",
    "SessionSource",
    "SessionWriter",
    "ToolRegistry",
    "TrustedTarget",
];
/// The channels between the two ends of the worker protocol, as (struct of
/// `WIRE_LINK`, field, type). They carry encoded lines.
const WIRE_CHANNELS: &[(&str, &str, &str)] = &[
    ("Outbound", "lines", "flume::Sender<String>"),
    ("Lines", "lines", "flume::Receiver<String>"),
    ("Connection", "lines", "Lines"),
    ("Connection", "out", "Outbound"),
    ("Peer", "lines", "Lines"),
    ("Peer", "out", "Outbound"),
];
const ENDLESS_WAITS: &[&str] = &["block_on", "recv", "recv_blocking"];
/// `(file, call, reason)`: every such call of the TUI.
const ALLOWED_WAITS: &[(&str, &str, &str)] = &[
    (
        "makima-ui/src/event_loop.rs",
        "block_on",
        "the last thing it does, with a limit of its own",
    ),
    (
        "makima-ui/src/event_loop/actions.rs",
        "block_on",
        "before a suspend stops the process, with a limit",
    ),
    (
        "makima-ui/src/event_loop/startup.rs",
        "block_on",
        "before there is a screen",
    ),
    (
        "makima-ui/src/event_loop/wake.rs",
        "block_on",
        "the wait for the next event, with a limit",
    ),
    (
        "makima-ui/src/image.rs",
        "block_on",
        "on the thread that reads an image from the web",
    ),
    ("makima-ui/src/input.rs", "recv", "on the thread that reads"),
    (
        "makima-ui/src/terminal.rs",
        "block_on",
        "while an editor has the terminal",
    ),
    (
        "makima-ui/src/terminal_image.rs",
        "recv",
        "on the thread that decodes",
    ),
    (
        "makima-ui/src/theme.rs",
        "block_on",
        "before there is a screen",
    ),
    (
        "ukai-tui/src/lib.rs",
        "block_on",
        "the wait for the next event",
    ),
    (
        "ukai-tui/src/shell.rs",
        "block_on",
        "for a task that was told to end",
    ),
    (
        "ukai-tui/src/shell.rs",
        "block_on",
        "for the last save, after the screen is gone",
    ),
];
/// `makima_client::Session` reads the journal and the states of agents for the TUI, and what is drawn from
/// types comes out of that.
const SECOND_READERS: &[&str] = &[
    "JournalReplica",
    "SessionJournal",
    "SessionJournalSnapshot",
    "StateNews",
    "StateReader",
];
const HOST_SOURCE: &str = "src/cmd/host.rs";
const SESSION_HOST: &[&str] = &["HostEnd", "Loopback", "ServedWorker", "SessionHost"];
const WIRE_LINK: &str = "makima-lua/src/wire/link.rs";
/// The ends of the protocol, with the parameter of `new` through which each
/// is connected.
const WIRE_ENDS: &[(&str, &str, &str, &str)] = &[
    (
        "makima-lua/src/wire/worker.rs",
        "Worker",
        "connections",
        "flume::Receiver<Connection>",
    ),
    ("makima-lua/src/wire/client.rs", "Client", "worker", "Peer"),
];
const PLUGIN_BUNDLE_CRATE: &str = "makima-plugins";
const ROOT_MANIFEST: &str = "Cargo.toml";
const SHARED_CORDIS_CRATES: &[&str] =
    &["cordis-graph", "cordis-runtime", "luau-check", "luau-host"];
const CORDIS_CRATES: &[&str] = &["cordis-graph", "cordis-runtime"];
const LUA_CRATES: &[&str] = &["mlua", "luau-host", "luau-check", "makima-lua"];
const UKAI_CLI_CRATE: &str = "ukai-cli";
const UKAI_FEATURE: &str = "feature = \"ukai\"";
const THIS_FILE: &str = "src/architecture_tests.rs";
const FILES_WITH_THE_UKAI_FEATURE: &[&str] = &[
    "makima-lua/src/api/mod.rs",
    "makima-lua/src/docs.rs",
    "makima-plugins/src/lib.rs",
    "src/cli.rs",
    "src/cmd/mod.rs",
    "src/main.rs",
];
const TOKIO_CRATES: &[&str] = &["tokio", "iroh"];
const NET_CRATE: &str = "ukai-net";
const UKAI_CRATE_PREFIX: &str = "ukai-";
/// What `scripts/without-ukai.sh` deletes, besides the crates of ukai.
const BESIDE_UKAI: &[&str] = &["cordis-", "luau-check"];
const PROTOCOL_MANIFEST: &str = "makima-protocol/Cargo.toml";
const DOMAIN_CRATE: &str = "makima-domain";
const WORKSPACE_CRATE_PREFIX: &str = "makima-";
const STORAGE_CRATE: &str = "makima-storage";
const STORAGE_SOURCE: &str = "makima-storage/src";
const STORE_REMOTE_CRATE: &str = "makima-store-remote";
const UKAI_DAEMON_CRATE: &str = "ukai-daemon";
const PHONE_CRATE: &str = "ukai-phone";
/// What only a machine has: its store, its workers and their plugins.
const MACHINE_CRATES: &[&str] = &[
    "luau-host",
    "makima-agent",
    "makima-lua",
    "makima-providers",
    "makima-storage",
    "makima-store-remote",
    "ukai-client",
    "ukai-daemon",
    "ukai-lua",
    "ukai-plugins",
];
const SQLITE_CRATE: &str = "rusqlite";
const WEBSOCKET_CRATES: &[&str] = &["async-tungstenite", "tungstenite"];
const RAW_STORES: &[&str] = &["SqliteStore", "RemoteStore"];
const RAW_STORE_OWNERS: &[&str] = &[
    STORAGE_SOURCE,
    "makima-store-remote/src",
    // Only in debug builds.
    "makima-agent/src/test_util",
    "makima-cli/src",
];
const STORE_DB_FILE: &str = "makima.db";
const UKAI_STORE_CRATE: &str = "ukai-store";
const UKAI_STORE_SOURCE: &str = "ukai-store/src";
const TABLE_SCAN_ROOTS: &[&str] = &["makima-lua/src", "makima-lua-macro/src"];
const TABLE_TYPES: &[&str] = &["Table", "LuaTable"];
const MLUA_CRATE: &str = "mlua";
const TABLE_CALLS: &[&str] = &[
    "create_table",
    "create_table_with_capacity",
    "create_table_from",
    "create_sequence_from",
    "as_table",
    "raw_get",
    "raw_set",
    "globals",
];
const LUA_CONVERSION_TRAITS: &[&str] = &["FromLua", "IntoLua", "FromLuaMulti", "IntoLuaMulti"];
const METHOD_REGISTRAR_PREFIX: &str = "add_";
const MODULE_SCOPE: &str = "<module>";
const WHOLE_FILE: &str = "*";
/// Files whose submodules are next to them.
const MODULE_ROOTS: &[&str] = &["lib", "main", "mod"];
const FORBIDDEN_ACP_COMMANDS: &[&str] = &[
    "/compact",
    "/new",
    "/clear",
    "/model",
    "/cd",
    "/btw",
    "/yolo",
    "/fast",
    "/workflow",
    "/tasks",
    "/help",
    "/theme",
    "/mcp",
    "/login",
    "/exit",
    "/reload",
    "/sessions",
];
/// Places in makima-lua that may name an mlua `Table` or build one, keyed by
/// (file, scope, reason). A scope is a fn, `Type::fn` inside an impl,
/// `scope:method` inside a UserData `add_*("method", ...)` call, or
/// [`WHOLE_FILE`]. Only what is not a structured value belongs here: Lua
/// module tables, free-form JSON walkers, sequences of userdata, VM plumbing.
/// A structured value gets a serde type instead (see `makima-lua/src/api/AGENTS.md`).
const TABLE_SITES: &[(&str, &str, &str)] = &[
    (
        "makima-lua-macro/src/lib.rs",
        "*",
        "generates Lua module tables and lua_fn registration",
    ),
    (
        "makima-lua/src/api/agent/handles/module_fns.rs",
        "list",
        "sequence of agent userdata handles",
    ),
    (
        "makima-lua/src/api/async.rs",
        "create_async_table",
        "module table",
    ),
    (
        "makima-lua/src/api/async.rs",
        "gather",
        "`{ok, value}` results hold arbitrary Lua values",
    ),
    (
        "makima-lua/src/api/compaction.rs",
        "raise_cancelled_as_table",
        "patches userdata method tables",
    ),
    (
        "makima-lua/src/api/compaction.rs",
        "raise_cancelled_for_methods",
        "patches userdata method tables",
    ),
    (
        "makima-lua/src/api/compaction.rs",
        "raise_cancelled_in_module",
        "patches module tables",
    ),
    (
        "makima-lua/src/api/compaction.rs",
        "wrap_cancelled_functions",
        "patches module tables",
    ),
    (
        "makima-lua/src/api/mod.rs",
        "*",
        "builds the `makima` global module table",
    ),
    (
        "makima-lua/src/api/split.rs",
        "split",
        "looks up `string.find` to run Lua patterns",
    ),
    (
        "makima-lua/src/api/state.rs",
        "create_state_table",
        "module table",
    ),
    (
        "makima-lua/src/api/state.rs",
        "DOCS",
        "`DocKind::Table`, a docs kind, not an mlua table",
    ),
    (
        "makima-lua/src/api/tool.rs",
        "create_api_table",
        "module table",
    ),
    (
        "makima-lua/src/api/tool/command.rs",
        "dense_sequence_values",
        "generic dense-sequence reader",
    ),
    (
        "makima-lua/src/api/treesitter/language.rs",
        "create_language_module",
        "module table",
    ),
    (
        "makima-lua/src/api/treesitter/language.rs",
        "get_filetypes",
        "Neovim treesitter shape: ranges, captures and node lists",
    ),
    (
        "makima-lua/src/api/treesitter/language_tree.rs",
        "children",
        "Neovim treesitter shape: ranges, captures and node lists",
    ),
    (
        "makima-lua/src/api/treesitter/language_tree.rs",
        "included_regions",
        "Neovim treesitter shape: ranges, captures and node lists",
    ),
    (
        "makima-lua/src/api/treesitter/language_tree.rs",
        "parse",
        "Neovim treesitter shape: ranges, captures and node lists",
    ),
    (
        "makima-lua/src/api/treesitter/language_tree.rs",
        "trees",
        "Neovim treesitter shape: ranges, captures and node lists",
    ),
    (
        "makima-lua/src/api/treesitter/mod.rs",
        "create_treesitter_table",
        "module table",
    ),
    (
        "makima-lua/src/api/treesitter/mod.rs",
        "get_range",
        "Neovim treesitter shape: ranges, captures and node lists",
    ),
    (
        "makima-lua/src/api/treesitter/mod.rs",
        "node_contains",
        "Neovim treesitter shape: ranges, captures and node lists",
    ),
    (
        "makima-lua/src/api/treesitter/node.rs",
        "children",
        "Neovim treesitter shape: ranges, captures and node lists",
    ),
    (
        "makima-lua/src/api/treesitter/node.rs",
        "field",
        "Neovim treesitter shape: ranges, captures and node lists",
    ),
    (
        "makima-lua/src/api/treesitter/node.rs",
        "named_children",
        "Neovim treesitter shape: ranges, captures and node lists",
    ),
    (
        "makima-lua/src/api/treesitter/query.rs",
        "CaptureEntry::to_lua_values",
        "Neovim treesitter shape: ranges, captures and node lists",
    ),
    (
        "makima-lua/src/api/treesitter/query.rs",
        "MatchEntry::to_lua_values",
        "Neovim treesitter shape: ranges, captures and node lists",
    ),
    (
        "makima-lua/src/api/treesitter/query.rs",
        "query_fields:captures",
        "Neovim treesitter shape: ranges, captures and node lists",
    ),
    (
        "makima-lua/src/api/ui/mod.rs",
        "create_ui_table",
        "module table",
    ),
    (
        "makima-lua/src/api/util/convert.rs",
        "*",
        "free-form JSON and state-value walkers",
    ),
    (
        "makima-lua/src/api/util/setup.rs",
        "DOCS",
        "`DocKind::Table`, a docs kind, not an mlua table",
    ),
    (
        "makima-lua/src/docs.rs",
        "DocKind",
        "`DocKind::Table`, a docs kind, not an mlua table",
    ),
    (
        "makima-lua/src/docs_render.rs",
        "*",
        "renders docs from virtual module tables",
    ),
    (
        "makima-lua/src/plugin_permissions.rs",
        "PluginPermissions::from_manifest",
        "`toml::Value::as_table`, not Lua",
    ),
    (
        "makima-lua/src/runtime/hooks.rs",
        "run_hook",
        "free-form slot value, decoded against the original by `lua_to_json_within`",
    ),
    (
        "makima-lua/src/runtime/modules.rs",
        "ModuleLoader",
        "module cache",
    ),
    (
        "makima-lua/src/runtime/modules.rs",
        "ModuleLoader::require",
        "module cache",
    ),
    (
        "makima-lua/src/runtime/plugins.rs",
        "LuaRuntime::build_env",
        "plugin environment table",
    ),
    (
        "makima-lua/src/runtime/plugins.rs",
        "LuaRuntime::create_require_fn",
        "`require` module cache",
    ),
    (
        "makima-lua/src/splash.rs",
        "register_version_api",
        "module table: installs `makima.version`",
    ),
];

#[test]
fn frontends_cannot_register_standard_commands() {
    for source in production_sources(FRONTEND_ROOTS).expect(SOURCE_SCAN_ERROR) {
        let path = source.path.to_string_lossy();
        for call in FORBIDDEN_FRONTEND_CALLS {
            assert!(
                !source.calls.iter().any(|name| name == call),
                "{path} calls forbidden standard-registration API `{call}`"
            );
        }
        for identifier in FORBIDDEN_FRONTEND_IDENTIFIERS {
            assert!(
                !source.identifiers.iter().any(|name| name == identifier),
                "{path} contains forbidden standard-registration identifier `{identifier}`"
            );
        }
    }
}

#[test]
fn rust_frontends_do_not_own_usage_presentation() {
    assert!(
        Path::new("plugins/usage/init.lua").is_file(),
        "bundled usage plugin is missing"
    );
    for source in production_sources(&["makima-ui/src", "makima-agent/src", "makima-commands/src"])
        .expect(SOURCE_SCAN_ERROR)
    {
        let path = source.path.to_string_lossy();
        for identifier in FORBIDDEN_RUST_USAGE_UI_IDENTIFIERS {
            assert!(
                !source.identifiers.iter().any(|name| name == identifier),
                "{path} contains retired Rust usage UI identifier `{identifier}`"
            );
        }
        assert!(
            !source.strings.iter().any(|value| value == "/usage"),
            "{path} contains retired Rust `/usage` command literal"
        );
    }
}

#[test]
fn rust_frontends_do_not_own_bar_presentation() {
    assert!(
        Path::new(BARS_PLUGIN).is_file(),
        "bundled bars plugin is missing"
    );
    for source in production_sources(TUI_ROOTS).expect(SOURCE_SCAN_ERROR) {
        let path = source.path.to_string_lossy();
        for identifier in FORBIDDEN_RUST_BAR_IDENTIFIERS {
            assert!(
                !source.identifiers.iter().any(|name| name == identifier),
                "{path} contains retired Rust bar identifier `{identifier}`"
            );
        }
        for label in FORBIDDEN_RUST_BAR_LABELS {
            let allowed = ALLOWED_RUST_BAR_LABELS
                .iter()
                .any(|(file, allowed, _)| source.path == Path::new(file) && allowed == label);
            assert!(
                allowed || !source.strings.iter().any(|value| value.contains(label)),
                "{path} contains retired Rust bar label `{label}`"
            );
        }
    }
}

#[test]
fn prompt_texts_live_in_plugins() {
    assert!(
        Path::new(PROMPTS_PLUGIN).is_file(),
        "bundled prompts plugin is missing"
    );
    for source in production_sources(MODEL_TEXT_ROOTS).expect(SOURCE_SCAN_ERROR) {
        let path = source.path.to_string_lossy();
        let markers_allowed = ALLOWED_SLOT_MARKERS
            .iter()
            .any(|(file, _)| source.path == Path::new(file));
        for value in &source.strings {
            assert!(
                markers_allowed || slot_marker(value).is_none(),
                "{path} holds a prompt template (`{}`); register it from a plugin",
                slot_marker(value).unwrap_or_default()
            );
            for phrase in MODEL_INSTRUCTION_PHRASES {
                let allowed = ALLOWED_MODEL_TEXTS
                    .iter()
                    .any(|(file, allowed, _)| source.path == Path::new(file) && allowed == phrase);
                assert!(
                    allowed || !value.contains(phrase),
                    "{path} tells the model how to work (`{phrase}`); give the text from a plugin"
                );
            }
        }
    }
}

#[test_case::test_case("before {{identity}} after", Some("{{identity}}") ; "marker")]
#[test_case::test_case("Bearer ${{{var}}}", None ; "format_escape")]
#[test_case::test_case("{{}} and {{Upper}}", None ; "no_slot_name")]
#[test_case::test_case("{{{x}}} then {{tone}}", Some("{{tone}}") ; "marker_after_escape")]
fn slot_markers_are_told_from_format_escapes(value: &str, expected: Option<&str>) {
    assert_eq!(slot_marker(value), expected);
}

/// The first `{{name}}` in {value} that is not a brace escaped in a format
/// string.
fn slot_marker(value: &str) -> Option<&str> {
    let mut rest = value;
    let mut offset = 0;
    while let Some(start) = rest.find(SLOT_MARKER_OPEN) {
        let begin = offset + start;
        let after = &value[begin + SLOT_MARKER_OPEN.len()..];
        let name_len = after
            .find(|c: char| !(c.is_ascii_lowercase() || c == '_'))
            .unwrap_or(after.len());
        let escaped = value[..begin].ends_with('{')
            || value[begin + SLOT_MARKER_OPEN.len() + name_len..]
                .strip_prefix(SLOT_MARKER_CLOSE)
                .is_some_and(|tail| tail.starts_with('}'));
        if name_len > 0 && after[name_len..].starts_with(SLOT_MARKER_CLOSE) && !escaped {
            return Some(&value[begin..begin + 2 * SLOT_MARKER_OPEN.len() + name_len]);
        }
        offset = begin + SLOT_MARKER_OPEN.len();
        rest = &value[offset..];
    }
    None
}

#[test]
fn makima_ui_reaches_the_plugin_host_only_through_its_port() {
    for source in production_sources(TUI_ROOTS).expect(SOURCE_SCAN_ERROR) {
        assert!(
            !source
                .identifiers
                .iter()
                .any(|name| name == HOST_HANDLE_TYPE),
            "{} names the live `{HOST_HANDLE_TYPE}`; call `LuaPort`",
            source.path.display()
        );
    }
}

/// The TUI has a session host beside it in its process and still reaches it only
/// over the worker protocol, as it does a worker of the daemon.
#[test]
fn one_module_starts_what_runs_sessions() {
    for source in
        production_sources(&["makima-ui/src", "ukai-tui/src", "src"]).expect(SOURCE_SCAN_ERROR)
    {
        if source.path == Path::new(HOST_SOURCE) {
            continue;
        }
        for identifier in SESSION_HOST {
            assert!(
                !source.identifiers.iter().any(|name| name == identifier),
                "{} names `{identifier}`; only {HOST_SOURCE} starts a session host",
                source.path.display()
            );
        }
    }
}

#[test]
fn the_tui_reads_a_session_once() {
    for source in production_sources(&["makima-ui/src"]).expect(SOURCE_SCAN_ERROR) {
        for reader in SECOND_READERS {
            assert!(
                !source.identifiers.iter().any(|name| name == reader),
                "{} names `{reader}`; ask `App::saved` or the `Outbox`",
                source.path.display()
            );
        }
    }
}

/// A client can only name the sessions that a host has open, wherever that runs.
#[test]
fn makima_ui_holds_no_live_session() {
    let mut found = Vec::new();
    for source in production_sources(TUI_ROOTS).expect(SOURCE_SCAN_ERROR) {
        let live = |name: &&&str| source.identifiers.iter().any(|used| used == **name);
        for name in LIVE_SESSION_TYPES.iter().filter(live) {
            found.push(format!("{}: {name}", source.path.display()));
        }
    }
    assert!(
        found.is_empty(),
        "makima-ui names what only the session worker has; name the session by its id and ask \
         through `LuaPort` or its `SessionClient`, with a new protocol message if there is none:\n{}",
        found.join("\n")
    );
}

/// The thread that draws also reads the keyboard, so it waits for nobody
/// without a limit. A worker's answer comes as `Unanswered` when it is late.
#[test]
fn makima_ui_waits_for_no_worker_without_a_limit() {
    let mut waits = Vec::new();
    for source in production_sources(TUI_ROOTS).expect(SOURCE_SCAN_ERROR) {
        let text = fs::read_to_string(&source.path).unwrap();
        let tree = parse_tree(&source.path, &text).unwrap();
        let mut called = Vec::new();
        collect_callees(tree.root_node(), text.as_bytes(), &mut called);
        for call in called
            .iter()
            .filter(|call| ENDLESS_WAITS.contains(&call.as_str()))
        {
            waits.push((source.path.to_string_lossy().into_owned(), call.clone()));
        }
    }
    let mut allowed: Vec<(String, String)> = ALLOWED_WAITS
        .iter()
        .filter(|(path, _, _)| has_ukai() || !is_of_ukai(path))
        .map(|(path, call, _)| ((*path).to_owned(), (*call).to_owned()))
        .collect();
    waits.sort();
    allowed.sort();
    assert_eq!(
        waits, allowed,
        "whoever waits here holds up the screen; take the answer with `App::once_answered`, or as \
         an `InternalEvent`, or say in ALLOWED_WAITS why this one cannot"
    );
}

/// The functions and methods that {node} calls outside of tests.
fn collect_callees(node: Node<'_>, text: &[u8], called: &mut Vec<String>) {
    if is_test_item(node, text) {
        return;
    }
    if node.kind() == "call_expression"
        && let Some(function) = node.child_by_field_name("function")
        && let Some(name) = callee_name(function, text)
    {
        called.push(name);
    }
    let mut cursor = node.walk();
    for child in node.children(&mut cursor) {
        collect_callees(child, text, called);
    }
}

/// The project is on the worker's disk, which may be another machine's.
#[test]
fn makima_ui_walks_no_project_files() {
    for source in production_sources(TUI_ROOTS).expect(SOURCE_SCAN_ERROR) {
        let walks = |name: &&String| PROJECT_FILE_TYPES.contains(&name.as_str());
        assert_eq!(
            source.identifiers.iter().find(walks),
            None,
            "{} looks for project files itself; ask through `LuaPort`",
            source.path.display()
        );
    }
    let manifest = fs::read_to_string(UI_MANIFEST).unwrap();
    assert!(
        !production_dependencies(&manifest).contains(&WALK_CRATE.to_owned()),
        "makima-ui depends on {WALK_CRATE}, which only a worker needs"
    );
}

/// Whatever crosses in one process has to cross between two as well.
#[test]
fn worker_and_client_exchange_only_encoded_lines() {
    let link = fs::read_to_string(WIRE_LINK).expect(SOURCE_SCAN_ERROR);
    let tree = parse_tree(Path::new(WIRE_LINK), &link).expect(SOURCE_SCAN_ERROR);
    for (owner, field, lines) in WIRE_CHANNELS {
        assert_eq!(
            struct_field(tree.root_node(), link.as_bytes(), owner, field).as_deref(),
            Some(*lines),
            "`{owner}::{field}` is a channel between worker and client; encode what it is to carry"
        );
    }
    for (path, end, parameter, connection) in WIRE_ENDS {
        let text = fs::read_to_string(path).expect(SOURCE_SCAN_ERROR);
        let tree = parse_tree(Path::new(path), &text).expect(SOURCE_SCAN_ERROR);
        let mut parameters = BTreeMap::new();
        collect_constructor(tree.root_node(), text.as_bytes(), end, &mut parameters);
        assert_eq!(
            parameters.get(*parameter).map(String::as_str),
            Some(*connection),
            "`{end}::new` gets to the other end through `{parameter}` alone"
        );
    }
}

/// The type of `{owner}::{field}`.
fn struct_field(node: Node<'_>, text: &[u8], owner: &str, field: &str) -> Option<String> {
    let mut cursor = node.walk();
    if node.kind() == "field_declaration" {
        return (field_text(node, "name", text)? == field)
            .then(|| field_text(node, "type", text))
            .flatten();
    }
    if node.kind() == "struct_item" && field_text(node, "name", text)? != owner {
        return None;
    }
    node.children(&mut cursor)
        .find_map(|child| struct_field(child, text, owner, field))
}

/// The parameters of `{owner}::new`, by name.
fn collect_constructor(
    node: Node<'_>,
    text: &[u8],
    owner: &str,
    parameters: &mut BTreeMap<String, String>,
) {
    let mut cursor = node.walk();
    if node.kind() == "function_item" {
        if field_text(node, "name", text).as_deref() == Some("new")
            && let Some(list) = node.child_by_field_name("parameters")
        {
            parameters.extend(list.named_children(&mut cursor).filter_map(|parameter| {
                let name = field_text(parameter, "pattern", text)?;
                Some((name, field_text(parameter, "type", text)?))
            }));
        }
        return;
    }
    if node.kind() == "impl_item" && field_text(node, "type", text).as_deref() != Some(owner) {
        return;
    }
    for child in node.children(&mut cursor) {
        collect_constructor(child, text, owner, parameters);
    }
}

#[test]
fn acp_is_command_agnostic_proxy() {
    for source in production_sources(&["makima-acp/src"]).expect(SOURCE_SCAN_ERROR) {
        let path = source.path.to_string_lossy();
        for identifier in FORBIDDEN_ACP_IDENTIFIERS {
            assert!(
                !source.identifiers.iter().any(|name| name == identifier),
                "{path} contains command-specific identifier `{identifier}`"
            );
        }
        for command in FORBIDDEN_ACP_COMMANDS {
            assert!(
                !source.strings.iter().any(|value| value == command),
                "{path} contains command-specific literal `{command}`"
            );
        }
    }
}

/// Every model list comes from `ProviderRegistry::listed_models`, so none can
/// show a provider that is logged out.
#[test]
fn model_lists_come_from_the_registry() {
    let sources =
        production_sources(&[FRONTEND_ROOTS, MODEL_LIST_CRATES].concat()).expect(SOURCE_SCAN_ERROR);
    for (name, sites) in MODEL_LIST_SITES {
        let mut used: Vec<_> = sources
            .iter()
            .filter(|source| {
                [&source.identifiers, &source.members, &source.generic_types]
                    .into_iter()
                    .flatten()
                    .any(|found| found == name)
            })
            .map(|source| source.path.to_string_lossy().into_owned())
            .collect();
        used.sort_unstable();
        let mut allowed: Vec<_> = sites.iter().map(|(path, _)| *path).collect();
        allowed.sort_unstable();
        assert_eq!(used, allowed, "`{name}` belongs in the listed files only");
    }
}

/// Only `ModelCatalog` keeps the recent models, so every surface lists the
/// models in the order it gives.
#[test]
fn only_the_catalog_keeps_the_recent_models() {
    let roots = workspace_source_roots();
    let roots: Vec<&str> = roots.iter().map(String::as_str).collect();
    let mut found: Vec<String> = production_sources(&roots)
        .expect(SOURCE_SCAN_ERROR)
        .into_iter()
        .filter(|source| {
            let path = source.path.to_string_lossy();
            let path = path.trim_start_matches("./");
            !RECENT_MODEL_OWNERS
                .iter()
                .any(|owner| path.starts_with(owner))
        })
        .filter(|source| {
            (source.identifiers.iter())
                .chain(&source.members)
                .any(|name| RECENT_MODEL_ACCESS.contains(&name.as_str()))
        })
        .map(|source| source.path.display().to_string())
        .collect();
    found.sort_unstable();
    assert!(
        found.is_empty(),
        "the recent models belong to `ModelCatalog`: {found:?}"
    );
}

/// Every host a bundled provider module names, less the shared ones.
fn provider_hosts() -> Vec<String> {
    let mut hosts = Vec::new();
    for entry in fs::read_dir(PROVIDER_MODULES).unwrap() {
        let module = fs::read_to_string(entry.unwrap().path()).unwrap();
        for rest in URL_SCHEMES
            .iter()
            .flat_map(|scheme| module.split(scheme).skip(1))
        {
            let host: String = rest
                .chars()
                .take_while(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-'))
                .collect();
            if host.contains('.')
                && !host.ends_with('.')
                && !SHARED_HOSTS.iter().any(|shared| host.ends_with(shared))
            {
                hosts.push(host);
            }
        }
    }
    hosts.sort();
    hosts.dedup();
    hosts
}

/// The `src` directory of the root package and of every workspace member.
fn workspace_source_roots() -> Vec<String> {
    let mut roots = vec!["src".to_owned()];
    for entry in fs::read_dir(".").unwrap() {
        let path = entry.unwrap().path();
        if path.join("Cargo.toml").is_file() && path.join("src").is_dir() {
            roots.push(path.join("src").to_string_lossy().into_owned());
        }
    }
    roots
}

fn provider_knowledge(value: &str, hosts: &[String]) -> Option<String> {
    let env_prefixes = PROVIDER_IDS
        .iter()
        .map(|id| format!("{}_", id.to_uppercase().replace('-', "_")))
        .chain(VENDOR_ENV_PREFIXES.iter().map(|prefix| prefix.to_string()));
    if let Some(id) = PROVIDER_IDS
        .iter()
        .find(|id| value == **id || value.starts_with(&format!("{id}/")))
    {
        Some(format!("provider id `{id}`"))
    } else if let Some(prefix) = VENDOR_MODEL_PREFIXES
        .iter()
        .find(|p| value.starts_with(**p))
    {
        Some(format!("model prefix `{prefix}`"))
    } else if let Some(prefix) = env_prefixes
        .into_iter()
        .find(|p| value.contains(p.as_str()))
    {
        Some(format!("env var prefix `{prefix}`"))
    } else if NON_PROVIDER_HOST_VALUES.contains(&value) {
        None
    } else {
        hosts
            .iter()
            .find(|host| value.contains(host.as_str()))
            .map(|host| format!("endpoint host `{host}`"))
    }
}

#[test]
fn rust_source_names_no_provider() {
    let hosts = provider_hosts();
    assert!(!hosts.is_empty(), "no hosts found in {PROVIDER_MODULES}");
    let roots = workspace_source_roots();
    let roots: Vec<&str> = roots.iter().map(String::as_str).collect();
    let mut found = Vec::new();
    for source in production_sources(&roots).expect(SOURCE_SCAN_ERROR) {
        for value in &source.strings {
            if let Some(knowledge) = provider_knowledge(value, &hosts) {
                found.push(format!(
                    "{}: {knowledge} in {value:?}",
                    source.path.display()
                ));
            }
        }
    }
    assert!(
        found.is_empty(),
        "provider knowledge in Rust:\n{}",
        found.join("\n")
    );
}

#[test]
fn makima_commands_dependency_direction_is_neutral() {
    let manifest = fs::read_to_string("makima-commands/Cargo.toml").unwrap();
    for dependency in [
        "makima-agent",
        "makima-ui",
        "makima-acp",
        "makima-lua",
        "makima-providers",
        "makima-config",
        "makima-storage",
    ] {
        assert!(
            !manifest.lines().any(|line| {
                line.split_once('=')
                    .is_some_and(|(name, _)| name.trim() == dependency)
            }),
            "makima-commands depends on `{dependency}`"
        );
    }
}

/// makima-lua takes the plugin bundle from the binary that boots it. A
/// dependency on makima-plugins would recompile makima-lua, and every crate
/// above it, on each plugin edit. Dev-dependencies only touch test builds.
#[test]
fn makima_lua_does_not_embed_plugins() {
    let manifest = fs::read_to_string("makima-lua/Cargo.toml").unwrap();
    assert!(
        !production_dependencies(&manifest).contains(&PLUGIN_BUNDLE_CRATE.to_owned()),
        "makima-lua must not depend on {PLUGIN_BUNDLE_CRATE} outside [dev-dependencies]; \
         pass the bundle in from the binary instead"
    );
}

/// Other programs speak the worker protocol, so its types mirror makima's
/// internal ones instead of importing them.
#[test]
fn makima_protocol_depends_only_on_makima_domain() {
    let manifest = fs::read_to_string(PROTOCOL_MANIFEST).unwrap();
    let makima_crates: Vec<String> = production_dependencies(&manifest)
        .into_iter()
        .filter(|name| name.starts_with(WORKSPACE_CRATE_PREFIX))
        .collect();
    assert_eq!(makima_crates, [DOMAIN_CRATE]);
}

/// These crates are shared with other Cordis hosts and move to their own repository later.
#[test]
fn shared_cordis_crates_depend_only_on_each_other() {
    if !has_ukai() {
        return;
    }
    let workspace = fs::read_to_string(ROOT_MANIFEST).unwrap();
    for name in SHARED_CORDIS_CRATES {
        let manifest = fs::read_to_string(format!("{name}/Cargo.toml")).unwrap();
        for dependency in production_dependencies(&manifest) {
            assert!(
                SHARED_CORDIS_CRATES.contains(&dependency.as_str())
                    || !workspace.contains(&format!("\n{dependency} = {{ path =")),
                "{name} depends on the workspace crate {dependency}"
            );
        }
    }
}

/// iroh needs tokio and everything else runs on smol, so both stay behind ukai-net's channels.
/// `ukai-web/net` has them too, but it runs in browsers and is a workspace of its own.
#[test]
fn only_ukai_net_depends_on_tokio() {
    for entry in fs::read_dir(".").unwrap() {
        let manifest = entry.unwrap().path().join("Cargo.toml");
        let Ok(text) = fs::read_to_string(&manifest) else {
            continue;
        };
        if manifest
            .parent()
            .is_some_and(|dir| dir.ends_with(NET_CRATE))
        {
            continue;
        }
        for dependency in production_dependencies(&text) {
            assert!(
                !TOKIO_CRATES.contains(&dependency.as_str()),
                "{} depends on {dependency}",
                manifest.display()
            );
        }
    }
}

/// SQLite, curl, Luau and `fork` do not belong on a phone.
#[test]
fn the_phone_carries_nothing_of_a_machine() {
    if !has_ukai() {
        return;
    }
    let manifests: BTreeMap<String, String> = workspace_manifests().into_iter().collect();
    let mut seen = BTreeSet::new();
    let mut left = vec![PHONE_CRATE.to_owned()];
    while let Some(name) = left.pop() {
        assert!(
            !MACHINE_CRATES.contains(&name.as_str()),
            "{PHONE_CRATE} depends on {name}, itself or through {seen:?}"
        );
        if let Some(manifest) = manifests.get(&name)
            && seen.insert(name)
        {
            left.extend(production_dependencies(manifest));
        }
    }
    assert!(seen.contains(NET_CRATE));
}

#[test]
fn cordis_knows_no_lua() {
    if !has_ukai() {
        return;
    }
    for name in CORDIS_CRATES {
        let manifest = fs::read_to_string(format!("{name}/Cargo.toml")).unwrap();
        for dependency in production_dependencies(&manifest) {
            assert!(
                !LUA_CRATES.contains(&dependency.as_str()),
                "{name} depends on {dependency}"
            );
        }
    }
}

/// makima makes sense with ukai deleted. The binary puts the two together, behind its feature `ukai`.
#[test]
fn nothing_of_makima_depends_on_ukai() {
    let mut checked = 0;
    for (name, manifest) in workspace_manifests() {
        if name == "." || name.starts_with(UKAI_CRATE_PREFIX) {
            continue;
        }
        let named = all_dependencies(&manifest).into_iter();
        let of_ukai: Vec<String> = named
            .filter(|dependency| dependency.starts_with(UKAI_CRATE_PREFIX))
            .collect();
        assert!(of_ukai.is_empty(), "{name} depends on {of_ukai:?}");
        checked += 1;
    }
    assert!(checked > 0, "no manifests found");
    let own = fs::read_to_string(ROOT_MANIFEST).unwrap();
    let of_ukai: Vec<String> = all_dependencies(&own)
        .into_iter()
        .filter(|dependency| dependency.starts_with(UKAI_CRATE_PREFIX))
        .collect();
    let expected: &[&str] = if has_ukai() { &[UKAI_CLI_CRATE] } else { &[] };
    assert_eq!(of_ukai, expected, "of the binary and its tests");
}

/// A build without ukai leaves whole modules out. Where that is asked everywhere, nobody can tell any
/// more what makima does without it.
#[test]
fn few_files_ask_for_the_feature_of_ukai() {
    let mut roots = workspace_source_roots();
    roots.retain(|root| !root.trim_start_matches("./").starts_with(UKAI_CRATE_PREFIX));
    let mut found = Vec::new();
    for root in roots {
        for path in rust_files(Path::new(&root)).unwrap() {
            let text = fs::read_to_string(&path).unwrap();
            if text.contains(UKAI_FEATURE) {
                let path = path.strip_prefix(".").unwrap_or(&path);
                found.push(path.to_string_lossy().into_owned());
            }
        }
    }
    found.sort();
    found.retain(|path| path != THIS_FILE);
    assert_eq!(found, FILES_WITH_THE_UKAI_FEATURE);
}

/// Of every kind, also those that are only for tests or optional.
fn all_dependencies(manifest: &str) -> Vec<String> {
    let shown = manifest.replace("dev-dependencies]", "dependencies]");
    production_dependencies(&shown)
}

/// The crates a manifest depends on outside its dev-dependencies.
/// `[workspace.dependencies]` only pins versions, so it does not count.
fn production_dependencies(manifest: &str) -> Vec<String> {
    let mut section = "";
    let mut names = Vec::new();
    for line in manifest.lines().map(str::trim) {
        if let Some(header) = line
            .strip_prefix('[')
            .and_then(|rest| rest.strip_suffix(']'))
        {
            section = header;
            if let Some((table, name)) = header.rsplit_once('.')
                && is_production_dependencies(table)
            {
                names.push(name.to_owned());
            }
            continue;
        }
        if is_production_dependencies(section)
            && let Some((name, _)) = line.split_once('=')
        {
            names.push(name.trim().to_owned());
        }
    }
    names
}

fn is_production_dependencies(section: &str) -> bool {
    section.ends_with("dependencies")
        && !section.ends_with("dev-dependencies")
        && section != "workspace.dependencies"
}

/// Every workspace manifest, keyed by its crate directory (`.` for the root).
fn workspace_manifests() -> Vec<(String, String)> {
    let mut manifests = vec![(".".to_owned(), fs::read_to_string("Cargo.toml").unwrap())];
    for entry in fs::read_dir(".").unwrap() {
        let path = entry.unwrap().path();
        let manifest = path.join("Cargo.toml");
        if manifest.is_file() {
            let name = path.file_name().unwrap().to_string_lossy().into_owned();
            manifests.push((name, fs::read_to_string(manifest).unwrap()));
        }
    }
    manifests
}

fn assert_only_owners_depend_on(owners: &[&str], dependencies: &[&str]) {
    let offenders: Vec<String> = workspace_manifests()
        .into_iter()
        .filter(|(name, manifest)| {
            !owners.contains(&name.as_str())
                && production_dependencies(manifest)
                    .iter()
                    .any(|dependency| dependencies.contains(&dependency.as_str()))
        })
        .map(|(name, _)| name)
        .collect();
    assert!(
        offenders.is_empty(),
        "only {owners:?} may depend on {dependencies:?}; also found in {offenders:?}"
    );
}

#[test]
fn only_the_stores_depend_on_rusqlite() {
    assert_only_owners_depend_on(&[STORAGE_CRATE, UKAI_STORE_CRATE], &[SQLITE_CRATE]);
}

#[test]
fn only_the_store_and_the_web_client_use_websockets() {
    assert_only_owners_depend_on(&[STORE_REMOTE_CRATE, UKAI_DAEMON_CRATE], WEBSOCKET_CRATES);
}

/// Everybody else gets the store of a state directory, which can be the one that
/// a daemon or another machine serves.
#[test]
fn only_a_setup_names_a_kind_of_store() {
    let roots = workspace_source_roots();
    let roots: Vec<&str> = roots.iter().map(String::as_str).collect();
    let mut found = Vec::new();
    for source in production_sources(&roots).expect(SOURCE_SCAN_ERROR) {
        let path = source.path.strip_prefix(".").unwrap_or(&source.path);
        let mut named = source.identifiers.iter();
        let allowed = |files: &[&str]| files.iter().any(|file| path.starts_with(file));
        if let Some(name) =
            named.find(|name| RAW_STORES.contains(&name.as_str()) && !allowed(RAW_STORE_OWNERS))
        {
            found.push(format!("{}: {name}", path.display()));
        }
    }
    assert!(
        found.is_empty(),
        "reach the store through `StateDir::store()`:\n{}",
        found.join("\n")
    );
}

/// SQLite locking does not hold across a shared mount, so `makima.db` is
/// reached through the `Store` trait, never opened by another crate.
#[test]
fn makima_db_opened_only_by_storage() {
    let roots = workspace_source_roots();
    let roots: Vec<&str> = roots.iter().map(String::as_str).collect();
    let mut found = Vec::new();
    for source in production_sources(&roots).expect(SOURCE_SCAN_ERROR) {
        let path = source.path.strip_prefix(".").unwrap_or(&source.path);
        if path.starts_with(STORAGE_SOURCE) {
            continue;
        }
        if source.strings.iter().any(|value| value == STORE_DB_FILE) {
            found.push(format!("{}: names {STORE_DB_FILE:?}", path.display()));
        }
        let uses_sqlite = source.identifiers.iter().any(|name| name == SQLITE_CRATE);
        if uses_sqlite && !path.starts_with(UKAI_STORE_SOURCE) {
            found.push(format!("{}: uses {SQLITE_CRATE}", path.display()));
        }
    }
    assert!(
        found.is_empty(),
        "only {STORAGE_SOURCE} may open {STORE_DB_FILE}:\n{}",
        found.join("\n")
    );
}

/// The events of a tool call. What is there to see of a call is in its feed, so
/// an event sent past it would tell of something that nobody can ask for later.
#[test]
fn only_the_call_feed_sends_the_events_of_a_call() {
    let roots = workspace_source_roots();
    let roots: Vec<&str> = roots.iter().map(String::as_str).collect();
    let sources = production_sources(&roots).expect(SOURCE_SCAN_ERROR);
    for event in CALL_EVENTS {
        let sent: Vec<_> = sources
            .iter()
            .flat_map(|source| {
                let built = source.built.iter();
                let sends = built.filter(|name| *name == event);
                let path = source.path.strip_prefix(".").unwrap_or(&source.path);
                sends.map(|_| path.to_string_lossy().into_owned())
            })
            .filter(|path| path != CALL_EVENTS_DECODED_IN)
            .collect();
        assert_eq!(sent, [CALL_FEED], "{event} is sent in one place");
    }
}

/// A tool declares what the host has to know of it, so that a plugin can bring
/// its own `batch`.
#[test]
fn rust_does_not_know_the_batch_tool() {
    let roots = workspace_source_roots();
    let roots: Vec<&str> = roots.iter().map(String::as_str).collect();
    let mut found = Vec::new();
    for source in production_sources(&roots).expect(SOURCE_SCAN_ERROR) {
        let path = source.path.strip_prefix(".").unwrap_or(&source.path);
        if BATCH_KNOWN_IN.iter().any(|known| path == Path::new(known)) {
            continue;
        }
        let names_it = source.strings.iter().any(|value| value == BATCH_TOOL)
            || source.identifiers.iter().any(|name| name == BATCH_CONST);
        if names_it {
            found.push(path.display().to_string());
        }
    }
    assert!(found.is_empty(), "{BATCH_TOOL} named in {found:?}");
}

/// `/btw` uses what every plugin can, so nothing on the way from a client to its
/// worker may know of it.
#[test]
fn rust_does_not_know_the_btw_plugin() {
    let roots = workspace_source_roots();
    let roots: Vec<&str> = roots.iter().map(String::as_str).collect();
    let mut found = Vec::new();
    for source in production_sources(&roots).expect(SOURCE_SCAN_ERROR) {
        let path = source.path.strip_prefix(".").unwrap_or(&source.path);
        if BTW_KNOWN_IN.iter().any(|known| path == Path::new(known)) {
            continue;
        }
        let mut names = source.strings.iter().chain(&source.identifiers);
        if names.any(|name| name.to_lowercase().contains(BTW_PLUGIN)) {
            found.push(path.display().to_string());
        }
    }
    assert!(found.is_empty(), "{BTW_PLUGIN} named in {found:?}");
}

struct Source {
    path: PathBuf,
    identifiers: Vec<String>,
    calls: Vec<String>,
    strings: Vec<String>,
    /// The files, without extension, of the modules only tests have.
    test_modules: Vec<PathBuf>,
    /// The structs and enum variants that an expression builds, by their path.
    built: Vec<String>,
    /// Names after a dot: methods and fields.
    members: Vec<String>,
    /// Types with arguments, without whitespace.
    generic_types: Vec<String>,
}

/// Whether this tree has ukai, which a build of makima alone deletes (`scripts/without-ukai.sh`).
fn has_ukai() -> bool {
    Path::new(UKAI_CLI_CRATE).is_dir()
}

fn is_of_ukai(path: &str) -> bool {
    let path = path.trim_start_matches("./");
    path.starts_with(UKAI_CRATE_PREFIX) || BESIDE_UKAI.iter().any(|beside| path.starts_with(beside))
}

fn production_sources(roots: &[&str]) -> Result<Vec<Source>, String> {
    let mut sources = Vec::new();
    for root in roots.iter().filter(|root| has_ukai() || !is_of_ukai(root)) {
        for path in rust_files(Path::new(root))? {
            sources.push(parse_source(path)?);
        }
    }
    let test_modules: Vec<PathBuf> = sources
        .iter()
        .flat_map(|source: &Source| source.test_modules.iter().cloned())
        .collect();
    sources.retain(|source| {
        let module = source.path.with_extension("");
        !test_modules.iter().any(|test| module.starts_with(test))
    });
    Ok(sources)
}

/// Where the file at {path} has its submodules.
fn module_dir(path: &Path) -> PathBuf {
    let is_root = path
        .file_stem()
        .is_some_and(|stem| MODULE_ROOTS.iter().any(|root| stem == *root));
    if is_root {
        path.with_file_name("")
    } else {
        path.with_extension("")
    }
}

fn rust_files(root: &Path) -> Result<Vec<PathBuf>, String> {
    let entries = fs::read_dir(root)
        .map_err(|error| format!("failed to read {}: {error}", root.display()))?;
    let mut files = Vec::new();
    for entry in entries {
        let entry = entry
            .map_err(|error| format!("failed to read an entry in {}: {error}", root.display()))?;
        let path = entry.path();
        let metadata = fs::metadata(&path)
            .map_err(|error| format!("failed to inspect {}: {error}", path.display()))?;
        if metadata.is_dir() {
            files.extend(rust_files(&path)?);
        } else if path.extension().is_some_and(|extension| extension == "rs")
            && path
                .file_name()
                .is_none_or(|name| name != "architecture_tests.rs" && name != "tests.rs")
            && !path
                .components()
                .any(|component| component.as_os_str() == "tests")
            && !path
                .file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.ends_with("_tests.rs"))
        {
            files.push(path);
        }
    }
    Ok(files)
}

fn parse_source(path: PathBuf) -> Result<Source, String> {
    let text = fs::read_to_string(&path)
        .map_err(|error| format!("failed to read {}: {error}", path.display()))?;
    parse_source_text(path, &text)
}

fn parse_tree(path: &Path, text: &str) -> Result<Tree, String> {
    let mut parser = Parser::new();
    parser
        .set_language(&tree_sitter_rust::LANGUAGE.into())
        .map_err(|error| format!("failed to initialize Rust parser: {error}"))?;
    let tree = parser
        .parse(text, None)
        .ok_or_else(|| format!("failed to parse {}", path.display()))?;
    if tree.root_node().has_error() {
        return Err(format!("syntax error while parsing {}", path.display()));
    }
    Ok(tree)
}

fn parse_source_text(path: PathBuf, text: &str) -> Result<Source, String> {
    let tree = parse_tree(&path, text)?;
    let mut source = Source {
        path,
        identifiers: Vec::new(),
        calls: Vec::new(),
        strings: Vec::new(),
        test_modules: Vec::new(),
        built: Vec::new(),
        members: Vec::new(),
        generic_types: Vec::new(),
    };
    collect(tree.root_node(), text.as_bytes(), false, &mut source);
    Ok(source)
}

fn collect(node: Node<'_>, text: &[u8], in_test: bool, source: &mut Source) {
    let in_test = in_test || is_test_item(node, text);
    if in_test {
        if node.kind() == "mod_item"
            && node.child_by_field_name("body").is_none()
            && let Some(name) = field_text(node, "name", text)
        {
            let module = module_dir(&source.path).join(name);
            source.test_modules.push(module);
        }
        return;
    }
    match node.kind() {
        "identifier" | "type_identifier" => {
            if let Ok(identifier) = node.utf8_text(text) {
                source.identifiers.push(identifier.to_owned());
            }
        }
        "call_expression" => {
            if let Some(function) = node.child_by_field_name("function") {
                source.calls.extend(terminal_identifier(function, text));
                source.built.extend(field_text(node, "function", text));
            }
        }
        "struct_expression" => source.built.extend(field_text(node, "name", text)),
        "field_identifier" => {
            if let Ok(member) = node.utf8_text(text) {
                source.members.push(member.to_owned());
            }
        }
        "generic_type" => {
            if let Ok(generic) = node.utf8_text(text) {
                source
                    .generic_types
                    .push(generic.split_whitespace().collect());
            }
        }
        "string_literal" | "raw_string_literal" => {
            if let Ok(literal) = node.utf8_text(text) {
                let value = literal.trim_start_matches('r').trim_matches('#');
                if let Some(value) = value.strip_prefix('"').and_then(|s| s.strip_suffix('"')) {
                    source.strings.push(value.to_owned());
                }
            }
        }
        _ => {}
    }
    let mut cursor = node.walk();
    for child in node.children(&mut cursor) {
        collect(child, text, in_test, source);
    }
}

fn is_test_item(node: Node<'_>, text: &[u8]) -> bool {
    if node.kind() == "attribute_item" {
        return false;
    }
    // The attributes of a field in a struct expression are its children.
    let mut cursor = node.walk();
    if node.kind().ends_with("field_initializer")
        && node
            .named_children(&mut cursor)
            .take_while(|child| child.kind() == "attribute_item")
            .any(|attribute| attribute.utf8_text(text).is_ok_and(attribute_is_test))
    {
        return true;
    }
    let mut sibling = node.prev_named_sibling();
    while let Some(attribute) = sibling {
        if attribute.kind() != "attribute_item" {
            break;
        }
        if attribute.utf8_text(text).is_ok_and(attribute_is_test) {
            return true;
        }
        sibling = attribute.prev_named_sibling();
    }
    false
}

fn attribute_is_test(attribute: &str) -> bool {
    let Some(attribute) = attribute.trim().strip_prefix("#[") else {
        return false;
    };
    let name_end = attribute.find(['(', ']', ' ']).unwrap_or(attribute.len());
    match &attribute[..name_end] {
        "test" | "test_case" => true,
        "cfg" => attribute[name_end..]
            .trim()
            .strip_prefix('(')
            .and_then(|value| value.strip_suffix(")]"))
            .is_some_and(|predicate| predicate.trim() == "test"),
        "cfg_attr" => attribute[name_end..]
            .trim()
            .strip_prefix('(')
            .and_then(|value| value.strip_suffix(")]"))
            .and_then(|value| value.split_once(','))
            .is_some_and(|(predicate, applied)| {
                predicate.trim() == "test" && matches!(applied.trim(), "test" | "test_case")
            }),
        _ => false,
    }
}

fn terminal_identifier(node: Node<'_>, text: &[u8]) -> Option<String> {
    if node.kind() == "identifier" {
        return node.utf8_text(text).ok().map(str::to_owned);
    }
    let mut cursor = node.walk();
    node.named_children(&mut cursor)
        .filter_map(|child| terminal_identifier(child, text))
        .last()
}

#[test]
fn lua_structured_values_are_serde_types() {
    let mut listed = BTreeMap::new();
    for (path, scope, reason) in TABLE_SITES {
        assert!(
            !reason.is_empty(),
            "{path} `{scope}` is listed without a reason"
        );
        assert!(
            listed.insert((*path, *scope), *reason).is_none(),
            "{path} `{scope}` is listed twice"
        );
    }
    let mut used = BTreeSet::new();
    let mut found = Vec::new();
    for root in TABLE_SCAN_ROOTS {
        for path in rust_files(Path::new(root)).expect(SOURCE_SCAN_ERROR) {
            let text = fs::read_to_string(&path).expect(SOURCE_SCAN_ERROR);
            let scan = scan_table_sites(&path, &text).expect(SOURCE_SCAN_ERROR);
            let path = path.to_string_lossy().into_owned();
            found.extend(
                scan.aliases
                    .iter()
                    .map(|alias| format!("{path}: `{alias}` renames a Table around this scan")),
            );
            found.extend(scan.globs.iter().map(|glob| {
                format!("{path}: `{glob}` imports mlua names by glob, hiding Table from this scan")
            }));
            let whole_file = listed_site(&path, WHOLE_FILE);
            for hit in scan.hits {
                match whole_file.or_else(|| listed_site(&path, &hit.scope)) {
                    Some(site) => {
                        used.insert(site);
                    }
                    None => found.push(format!(
                        "{path}:{} `{}` uses `{}`",
                        hit.line, hit.scope, hit.what
                    )),
                }
            }
        }
    }
    found.extend(
        listed
            .keys()
            .filter(|key| !used.contains(*key))
            .map(|(path, scope)| {
                format!(
                    "{path} `{scope}` is listed but no longer touches a Table; delete the entry"
                )
            }),
    );
    assert!(
        found.is_empty(),
        "Lua tables outside a serde type (see makima-lua/src/api/AGENTS.md, \"Structured values\"):\n{}",
        found.join("\n")
    );
}

fn listed_site(path: &str, scope: &str) -> Option<(&'static str, &'static str)> {
    TABLE_SITES
        .iter()
        .find(|(listed_path, listed_scope, _)| *listed_path == path && *listed_scope == scope)
        .map(|(listed_path, listed_scope, _)| (*listed_path, *listed_scope))
}

struct TableHit {
    scope: String,
    what: String,
    line: usize,
}

#[derive(Default)]
struct TableScan {
    hits: Vec<TableHit>,
    aliases: Vec<String>,
    globs: Vec<String>,
}

/// Every production place in one file that names an mlua `Table` or builds
/// one, by scope. A manual `FromLua`/`IntoLua` impl for a type the same file
/// defines is the sanctioned home for that and is skipped.
fn scan_table_sites(path: &Path, text: &str) -> Result<TableScan, String> {
    let tree = parse_tree(path, text)?;
    let text = text.as_bytes();
    let mut defined = HashSet::new();
    collect_defined_types(tree.root_node(), text, &mut defined);
    let mut scan = TableScan::default();
    collect_table_hits(
        tree.root_node(),
        text,
        &defined,
        MODULE_SCOPE,
        None,
        &mut scan,
    );
    Ok(scan)
}

fn collect_defined_types(node: Node<'_>, text: &[u8], defined: &mut HashSet<String>) {
    if is_test_item(node, text) {
        return;
    }
    if matches!(
        node.kind(),
        "struct_item" | "enum_item" | "union_item" | "type_item"
    ) && let Some(name) = field_text(node, "name", text)
    {
        defined.insert(name);
    }
    let mut cursor = node.walk();
    for child in node.children(&mut cursor) {
        collect_defined_types(child, text, defined);
    }
}

fn collect_table_hits(
    node: Node<'_>,
    text: &[u8],
    defined: &HashSet<String>,
    scope: &str,
    impl_type: Option<&str>,
    scan: &mut TableScan,
) {
    if is_test_item(node, text) {
        return;
    }
    let mut owned_scope = None;
    let mut impl_type = impl_type.map(str::to_owned);
    match node.kind() {
        "use_declaration" => {
            collect_table_aliases(node, text, scan);
            collect_mlua_globs(node, text, scan);
            return;
        }
        "impl_item" => {
            let self_type = node
                .child_by_field_name("type")
                .and_then(|ty| type_name(ty, text));
            let conversion = node
                .child_by_field_name("trait")
                .and_then(|tr| type_name(tr, text))
                .is_some_and(|tr| LUA_CONVERSION_TRAITS.contains(&tr.as_str()));
            if conversion && self_type.as_ref().is_some_and(|ty| defined.contains(ty)) {
                return;
            }
            impl_type = self_type;
        }
        "function_item" | "struct_item" | "enum_item" | "union_item" | "type_item"
        | "const_item" | "static_item" | "trait_item" => {
            if let Some(name) = field_text(node, "name", text) {
                owned_scope = Some(match &impl_type {
                    Some(ty) => format!("{ty}::{name}"),
                    None => name,
                });
            }
        }
        "call_expression" => {
            if let Some(method) = registered_method(node, text) {
                owned_scope = Some(format!("{scope}:{method}"));
            }
            if let Some(callee) = node
                .child_by_field_name("function")
                .and_then(|function| callee_name(function, text))
                && TABLE_CALLS.contains(&callee.as_str())
            {
                push_table_hit(node, scope, callee, scan);
            }
        }
        "identifier" | "type_identifier" => {
            if let Ok(name) = node.utf8_text(text)
                && (TABLE_TYPES.contains(&name)
                    || (node.kind() == "identifier" && TABLE_CALLS.contains(&name)))
            {
                push_table_hit(node, scope, name.to_owned(), scan);
            }
        }
        _ => {}
    }
    let scope = owned_scope.as_deref().unwrap_or(scope);
    let mut cursor = node.walk();
    for child in node.children(&mut cursor) {
        collect_table_hits(child, text, defined, scope, impl_type.as_deref(), scan);
    }
}

fn push_table_hit(node: Node<'_>, scope: &str, what: String, scan: &mut TableScan) {
    scan.hits.push(TableHit {
        scope: scope.to_owned(),
        what,
        line: node.start_position().row + 1,
    });
}

fn collect_table_aliases(node: Node<'_>, text: &[u8], scan: &mut TableScan) {
    if node.kind() == "use_as_clause"
        && node
            .child_by_field_name("path")
            .and_then(|path| path.utf8_text(text).ok())
            .is_some_and(|path| {
                path.rsplit("::")
                    .next()
                    .is_some_and(|name| TABLE_TYPES.contains(&name))
            })
        && let Ok(clause) = node.utf8_text(text)
    {
        scan.aliases.push(clause.to_owned());
    }
    let mut cursor = node.walk();
    for child in node.children(&mut cursor) {
        collect_table_aliases(child, text, scan);
    }
}

fn collect_mlua_globs(declaration: Node<'_>, text: &[u8], scan: &mut TableScan) {
    let from_mlua = declaration
        .child_by_field_name("argument")
        .and_then(|tree| tree.utf8_text(text).ok())
        .is_some_and(|tree| tree.trim_start_matches("::").split("::").next() == Some(MLUA_CRATE));
    if from_mlua && contains_wildcard(declaration) {
        scan.globs
            .extend(declaration.utf8_text(text).ok().map(str::to_owned));
    }
}

fn contains_wildcard(node: Node<'_>) -> bool {
    let mut cursor = node.walk();
    node.kind() == "use_wildcard" || node.children(&mut cursor).any(contains_wildcard)
}

/// The method a UserData `add_*("name", closure)` call registers: its literal
/// name, or the source of a non-literal one such as `MetaMethod::Index`.
fn registered_method(call: Node<'_>, text: &[u8]) -> Option<String> {
    let function = call.child_by_field_name("function")?;
    let registrar = match function.kind() {
        "field_expression" => field_text(function, "field", text)?,
        "generic_function" => field_text(function.child_by_field_name("function")?, "field", text)?,
        _ => return None,
    };
    if !registrar.starts_with(METHOD_REGISTRAR_PREFIX) {
        return None;
    }
    let name = call.child_by_field_name("arguments")?.named_child(0)?;
    let source = name.utf8_text(text).ok()?;
    Some(
        source
            .strip_prefix('"')
            .and_then(|literal| literal.strip_suffix('"'))
            .unwrap_or(source)
            .to_owned(),
    )
}

fn callee_name(function: Node<'_>, text: &[u8]) -> Option<String> {
    match function.kind() {
        "identifier" => function.utf8_text(text).ok().map(str::to_owned),
        "field_expression" => field_text(function, "field", text),
        "scoped_identifier" => field_text(function, "name", text),
        "generic_function" => callee_name(function.child_by_field_name("function")?, text),
        _ => None,
    }
}

fn type_name(node: Node<'_>, text: &[u8]) -> Option<String> {
    match node.kind() {
        "type_identifier" => node.utf8_text(text).ok().map(str::to_owned),
        "generic_type" | "reference_type" => type_name(node.child_by_field_name("type")?, text),
        "scoped_type_identifier" => field_text(node, "name", text),
        _ => None,
    }
}

fn field_text(node: Node<'_>, field: &str, text: &[u8]) -> Option<String> {
    node.child_by_field_name(field)?
        .utf8_text(text)
        .ok()
        .map(str::to_owned)
}

#[test_case::test_case("#[test]\nfn test_only() { \"provider/model\"; }", false ; "test")]
#[test_case::test_case("#[test_case(1)]\nfn test_only(_: u8) { \"provider/model\"; }", false ; "test_case")]
#[test_case::test_case("#[cfg(test)]\nmod tests { fn test_only() { \"provider/model\"; } }", false ; "cfg_test")]
#[test_case::test_case("#[cfg_attr(test, test)]\nfn test_only() { \"provider/model\"; }", false ; "cfg_attr_test")]
#[test_case::test_case("struct Own { #[cfg(test)] only: Is<\"provider/model\"> }", false ; "cfg_test_field")]
#[test_case::test_case("fn build() { Own { #[cfg(test)] only: \"provider/model\" } }", false ; "cfg_test_field_value")]
#[test_case::test_case("fn run() { #[cfg(test)] { \"provider/model\"; } }", false ; "cfg_test_block")]
#[test_case::test_case("fn build() { Own { #[cfg(test)] only: 1, kept: \"provider/model\" } }", true ; "field_after_cfg_test_field")]
#[test_case::test_case("#[cfg(not(test))]\nfn production() { \"provider/model\"; }", true ; "cfg_not_test")]
#[test_case::test_case("#[cfg(any(test, feature = \"extra\"))]\nfn production() { \"provider/model\"; }", true ; "cfg_may_be_production")]
#[test_case::test_case("#[cfg_attr(not(test), test)]\nfn production() { \"provider/model\"; }", true ; "cfg_attr_not_test")]
#[test_case::test_case("#[cfg_attr(test, inline)]\nfn production() { \"provider/model\"; }", true ; "cfg_attr_non_test")]
#[test_case::test_case("#[doc = \"test\"]\nfn production() { \"provider/model\"; }", true ; "non_test_attribute")]
fn source_scan_filters_only_test_attributes(source: &str, collected: bool) {
    let source = parse_source_text(PathBuf::from("attestation.rs"), source).unwrap();
    assert_eq!(
        source.strings.contains(&"provider/model".to_owned()),
        collected
    );
}

#[test_case::test_case("fn send() { tx(E::A { x: 1 }); }", 1 ; "struct_variant")]
#[test_case::test_case("fn send() { tx(E::A(1)); }", 1 ; "tuple_variant")]
#[test_case::test_case("fn read(e: E) { match e { E::A { x } => x, E::A(x) => x } }", 0 ; "patterns")]
#[test_case::test_case("#[test] fn send() { tx(E::A { x: 1 }); }", 0 ; "test_code")]
fn source_scan_tells_building_from_matching(source: &str, expected: usize) {
    let source = parse_source_text(PathBuf::from("fixture.rs"), source).unwrap();
    let built = source.built.iter().filter(|name| *name == "E::A");
    assert_eq!(built.count(), expected);
}

#[test]
fn source_scan_collects_members_and_generic_types() {
    let source = "fn f(list: Arc<Swap<Vec<\n Id>>>) { a.b.listed(|| c()); }";
    let source = parse_source_text(PathBuf::from("attestation.rs"), source).unwrap();
    assert_eq!(source.members, ["b", "listed"]);
    assert!(source.generic_types.contains(&"Swap<Vec<Id>>".to_owned()));
}

#[test]
fn source_scan_rejects_missing_roots() {
    let Err(error) = production_sources(&["missing-architecture-test-root"]) else {
        panic!("missing root was silently skipped");
    };

    assert!(error.contains("missing-architecture-test-root"), "{error}");
}

#[test]
fn source_scan_rejects_syntax_errors() {
    let path = PathBuf::from("broken.rs");
    let Err(error) = parse_source_text(path.clone(), "fn broken(") else {
        panic!("syntax error was silently accepted");
    };

    assert!(error.contains(path.to_str().unwrap()), "{error}");
}

#[test_case::test_case("fn read(t: Table) {}", &["read"] ; "table_param")]
#[test_case::test_case("fn read(v: Value) { if let Value::Table(t) = v {} }", &["read"] ; "value_table_pattern")]
#[test_case::test_case("fn read(v: Value) { v.as_table(); }", &["read"] ; "as_table_call")]
#[test_case::test_case("fn build(lua: &Lua) { lua.create_table(); }", &["build"] ; "create_table_call")]
#[test_case::test_case("fn build(lua: &Lua) { lua.globals(); }", &["build"] ; "globals_call")]
#[test_case::test_case("fn build() { quote!(lua.create_table()); }", &["build"] ; "inside_macro")]
#[test_case::test_case("fn build(lua: &Lua) { let get = |l: &Lua| l.create_table(); }", &["build"] ; "closure_in_fn")]
#[test_case::test_case("struct Own; impl FromLua for Own { fn from_lua(v: Value, _: &Lua) { if let Value::Table(t) = v {} } }", &[] ; "own_from_lua")]
#[test_case::test_case("struct Own; impl IntoLua for Own { fn into_lua(self, lua: &Lua) { lua.create_table(); } }", &[] ; "own_into_lua")]
#[test_case::test_case("impl FromLua for Foreign { fn from_lua(v: Value, _: &Lua) { v.as_table(); } }", &["Foreign::from_lua"] ; "foreign_from_lua")]
#[test_case::test_case("struct Own; impl Own { fn read(t: Table) {} }", &["Own::read"] ; "inherent_method")]
#[test_case::test_case("struct Own; impl UserData for Own { fn add_methods<M>(m: &mut M) { m.add_method(\"config\", |lua, _, ()| lua.create_table()); } }", &["Own::add_methods:config"] ; "userdata_method")]
#[test_case::test_case("struct Own; impl UserData for Own { fn add_methods<M>(m: &mut M) { m.add_meta_method(MetaMethod::Index, |_, _, t: Table| ()); } }", &["Own::add_methods:MetaMethod::Index"] ; "userdata_meta_method")]
#[test_case::test_case("struct Own { opts: Table }", &["Own"] ; "struct_field")]
#[test_case::test_case("use mlua::{Lua, Table};", &[] ; "plain_import")]
#[test_case::test_case("#[cfg(test)]\nmod tests { fn read(t: Table) { lua.create_table(); } }", &[] ; "test_module")]
fn table_scan_scopes(source: &str, expected: &[&str]) {
    let scan = scan_table_sites(Path::new("scan.rs"), source).unwrap();
    let scopes: BTreeSet<&str> = scan.hits.iter().map(|hit| hit.scope.as_str()).collect();
    assert_eq!(scopes, expected.iter().copied().collect());
}

#[test_case::test_case("use mlua::Table as LuaTable;" ; "direct")]
#[test_case::test_case("use mlua::{Lua, Table as T};" ; "in_list")]
fn table_scan_rejects_aliases(source: &str) {
    let scan = scan_table_sites(Path::new("scan.rs"), source).unwrap();
    assert_eq!(scan.aliases.len(), 1);
}

#[test_case::test_case("use mlua::prelude::LuaTable as Alias;" ; "prelude_alias")]
#[test_case::test_case("use mlua::{Lua, prelude::LuaTable as Alias};" ; "prelude_alias_in_list")]
fn table_scan_rejects_prelude_aliases(source: &str) {
    let scan = scan_table_sites(Path::new("scan.rs"), source).unwrap();
    assert_eq!(scan.aliases.len(), 1);
}

#[test_case::test_case("fn read(t: LuaTable) {}", &["read"] ; "lua_table_param")]
#[test_case::test_case("use mlua::prelude::LuaTable;\nfn read(t: LuaTable) {}", &["read"] ; "prelude_import_used")]
fn table_scan_flags_the_prelude_table_name(source: &str, expected: &[&str]) {
    let scan = scan_table_sites(Path::new("scan.rs"), source).unwrap();
    let scopes: BTreeSet<&str> = scan.hits.iter().map(|hit| hit.scope.as_str()).collect();
    assert_eq!(scopes, expected.iter().copied().collect());
}

#[test_case::test_case("use mlua::prelude::*;", 1 ; "prelude_glob")]
#[test_case::test_case("use mlua::*;", 1 ; "crate_glob")]
#[test_case::test_case("use mlua::{Lua, prelude::*};", 1 ; "glob_in_list")]
#[test_case::test_case("use mlua::{Lua, Value};", 0 ; "named_imports")]
#[test_case::test_case("use serde::de::*;", 0 ; "other_crate_glob")]
fn table_scan_rejects_mlua_globs(source: &str, expected: usize) {
    let scan = scan_table_sites(Path::new("scan.rs"), source).unwrap();
    assert_eq!(scan.globs.len(), expected);
}

const CI_WORKFLOW: &str = ".github/workflows/rust.yml";
const CI_CODE_FILTER: &str = "            code:\n";
const CI_NEXT_FILTER: &str = "            android:\n";

/// A change that the filter does not name skips every job, and CI is green.
#[test]
fn ci_looks_at_every_crate() {
    let quoted = |text: &str| -> Vec<String> {
        let parts = text.split('"').skip(1).step_by(2);
        parts.map(str::to_owned).collect()
    };
    let manifest = fs::read_to_string("Cargo.toml").unwrap();
    let (_, members) = manifest.split_once("members = [").unwrap();
    let members = quoted(members.split_once(']').unwrap().0);
    let workflow = fs::read_to_string(CI_WORKFLOW).unwrap();
    let (_, filters) = workflow.split_once(CI_CODE_FILTER).unwrap();
    let patterns = quoted(filters.split_once(CI_NEXT_FILTER).unwrap().0);
    let is_named = |member: &String| {
        let source = format!("{member}/src/");
        patterns.iter().any(|pattern| {
            pattern
                .split_once('*')
                .is_some_and(|(start, _)| source.starts_with(start))
        })
    };
    let missed: Vec<&String> = members.iter().filter(|member| !is_named(member)).collect();
    assert!(!members.is_empty() && missed.is_empty(), "{missed:?}");
}
