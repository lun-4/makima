use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fs;
use std::path::{Path, PathBuf};

use tree_sitter::{Node, Parser, Tree};

const FRONTEND_ROOTS: &[&str] = &["makima-ui/src", "makima-acp/src", "src"];
const SOURCE_SCAN_ERROR: &str = "failed to scan production Rust sources";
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
const BRIDGE_PROTOCOL: (&str, &str) = (
    "claude-agent-bridge/src/protocol.ts",
    "export const PROTOCOL_VERSION = ",
);
const PROVIDER_PROTOCOL: (&str, &str) = (
    "plugins/providers/providers/claude_agent.lua",
    "M.PROTOCOL_VERSION = ",
);
const PLUGIN_BUNDLE_CRATE: &str = "makima-plugins";
const TABLE_SCAN_ROOTS: &[&str] = &["makima-lua/src", "makima-lua-macro/src"];
const TABLE_TYPE: &str = "Table";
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
        "makima-lua/src/runtime/plugins.rs",
        "LuaRuntime::new",
        "VM globals setup",
    ),
];
/// TODO(#384): structured values still read or built by hand, tagged with the
/// work package that converts them. Delete an entry once its scope no longer
/// touches a `Table`; never add one. The scan fails on stale entries.
const TABLE_SITES_TODO: &[(&str, &str, &str)] = &[
    ("makima-lua/src/api/image.rs", "probe", "WP1"),
    ("makima-lua/src/api/perf.rs", "timings", "WP1"),
    ("makima-lua/src/api/ui/buf.rs", "blit", "WP1"),
    ("makima-lua/src/api/ui/buf.rs", "buf_from_reply", "WP1"),
    ("makima-lua/src/api/ui/buf.rs", "get_lines", "WP1"),
    ("makima-lua/src/api/ui/buf.rs", "inline_to_lua", "WP1"),
    ("makima-lua/src/api/ui/buf.rs", "line_to_lua", "WP1"),
    ("makima-lua/src/api/ui/buf.rs", "lines", "WP1"),
    ("makima-lua/src/api/ui/buf.rs", "parse_line", "WP1"),
    ("makima-lua/src/api/ui/buf.rs", "parse_span", "WP1"),
    ("makima-lua/src/api/ui/buf.rs", "parse_style", "WP1"),
    ("makima-lua/src/api/ui/buf.rs", "set_lines", "WP1"),
    ("makima-lua/src/api/ui/buf.rs", "span_to_lua", "WP1"),
    ("makima-lua/src/api/ui/mod.rs", "buf", "WP1"),
    ("makima-lua/src/api/ui/mod.rs", "highlight", "WP1"),
    ("makima-lua/src/api/ui/mod.rs", "markdown", "WP1"),
    (
        "makima-lua/src/api/ui/mod.rs",
        "markdown_lines_to_lua",
        "WP1",
    ),
    ("makima-lua/src/api/ui/mod.rs", "open_list_picker", "WP1"),
    ("makima-lua/src/api/ui/mod.rs", "open_win", "WP1"),
    ("makima-lua/src/api/ui/mod.rs", "parse_anchor", "WP1"),
    ("makima-lua/src/api/ui/mod.rs", "parse_border", "WP1"),
    ("makima-lua/src/api/ui/mod.rs", "parse_dimension", "WP1"),
    ("makima-lua/src/api/ui/mod.rs", "parse_footer", "WP1"),
    ("makima-lua/src/api/ui/mod.rs", "parse_split", "WP1"),
    ("makima-lua/src/api/ui/mod.rs", "parse_title_pos", "WP1"),
    ("makima-lua/src/api/ui/mod.rs", "post", "WP1"),
    (
        "makima-lua/src/api/ui/mod.rs",
        "segments_to_lua_lines",
        "WP1",
    ),
    (
        "makima-lua/src/api/ui/mod.rs",
        "set_root_status_content",
        "WP1",
    ),
    ("makima-lua/src/api/ui/mod.rs", "span_style_to_lua", "WP1"),
    ("makima-lua/src/api/ui/mod.rs", "terminal_size", "WP1"),
    ("makima-lua/src/api/ui/mod.rs", "truncate_text", "WP1"),
    ("makima-lua/src/api/ui/mod.rs", "try_parse_dimension", "WP1"),
    ("makima-lua/src/api/ui/win.rs", "event_table", "WP1"),
    ("makima-lua/src/api/ui/win.rs", "set_config", "WP1"),
    ("makima-lua/src/api/ui/win.rs", "tagged", "WP1"),
    ("makima-lua/src/api/ui/win.rs", "win_extra:recv", "WP1"),
    (
        "makima-lua/src/api/util/picker.rs",
        "PickerCallbackEntry",
        "WP1",
    ),
    (
        "makima-lua/src/api/util/picker.rs",
        "decode_picker_callbacks",
        "WP1",
    ),
    (
        "makima-lua/src/api/util/picker.rs",
        "decode_picker_item",
        "WP1",
    ),
    (
        "makima-lua/src/api/util/picker.rs",
        "decode_picker_items",
        "WP1",
    ),
    (
        "makima-lua/src/api/util/picker.rs",
        "decode_picker_opts",
        "WP1",
    ),
    (
        "makima-lua/src/api/util/picker.rs",
        "optional_string",
        "WP1",
    ),
    ("makima-lua/src/splash.rs", "frame_from_lua", "WP1"),
    ("makima-lua/src/splash.rs", "parse_segment", "WP1"),
    ("makima-lua/src/splash.rs", "parse_style", "WP1"),
    ("makima-lua/src/splash.rs", "register_version_api", "WP1"),
    (
        "makima-lua/src/api/interpreter.rs",
        "interpreter_run",
        "WP2",
    ),
    ("makima-lua/src/api/interpreter.rs", "required", "WP2"),
    ("makima-lua/src/api/tool.rs", "audiences_to_lua", "WP2"),
    ("makima-lua/src/api/tool.rs", "get_tool", "WP2"),
    ("makima-lua/src/api/tool.rs", "get_tools", "WP2"),
    ("makima-lua/src/api/tool.rs", "normalize_restore_ctx", "WP2"),
    ("makima-lua/src/api/tool.rs", "parse_audience", "WP2"),
    (
        "makima-lua/src/api/tool.rs",
        "parse_start_annotation",
        "WP2",
    ),
    ("makima-lua/src/api/tool.rs", "parse_timeout", "WP2"),
    ("makima-lua/src/api/tool.rs", "register_tool", "WP2"),
    (
        "makima-lua/src/api/tool.rs",
        "register_tool_from_lua",
        "WP2",
    ),
    ("makima-lua/src/api/tool.rs", "spec_opt", "WP2"),
    ("makima-lua/src/api/tool.rs", "tool_entry_to_lua", "WP2"),
    ("makima-lua/src/api/tool.rs", "wrap_header", "WP2"),
    ("makima-lua/src/api/tool.rs", "wrap_restore", "WP2"),
    (
        "makima-lua/src/api/tool/command.rs",
        "parse_argument_completion",
        "WP2",
    ),
    (
        "makima-lua/src/api/tool/command.rs",
        "parse_argument_kind",
        "WP2",
    ),
    (
        "makima-lua/src/api/tool/command.rs",
        "parse_arguments",
        "WP2",
    ),
    (
        "makima-lua/src/api/tool/command.rs",
        "register_command",
        "WP2",
    ),
    (
        "makima-lua/src/api/tool/command.rs",
        "register_command_from_lua",
        "WP2",
    ),
    (
        "makima-lua/src/api/tool/command.rs",
        "reject_unknown_keys",
        "WP2",
    ),
    (
        "makima-lua/src/api/tool/reply.rs",
        "ToolCallReply::extract_body_handle",
        "WP2",
    ),
    (
        "makima-lua/src/api/tool/reply.rs",
        "ToolCallReply::from_lua_value_with_limits",
        "WP2",
    ),
    (
        "makima-lua/src/api/tool/reply.rs",
        "coerce_tool_result",
        "WP2",
    ),
    ("makima-lua/src/api/tool/reply.rs", "extract_format", "WP2"),
    ("makima-lua/src/api/tool/reply.rs", "extract_image", "WP2"),
    (
        "makima-lua/src/api/tool/reply.rs",
        "extract_instructions",
        "WP2",
    ),
    (
        "makima-lua/src/api/tool/reply.rs",
        "extract_output_limits",
        "WP2",
    ),
    (
        "makima-lua/src/api/tool/reply.rs",
        "extract_tool_output",
        "WP2",
    ),
    (
        "makima-lua/src/api/tool/rules.rs",
        "register_permission_rule",
        "WP2",
    ),
    ("makima-lua/src/runtime/hooks.rs", "pre_tool_verdict", "WP2"),
    (
        "makima-lua/src/runtime/hooks.rs",
        "run_compaction_strategy",
        "WP2",
    ),
    ("makima-lua/src/runtime/hooks.rs", "run_hook", "WP2"),
    (
        "makima-lua/src/runtime/restore.rs",
        "extract_restore_reply",
        "WP2",
    ),
    ("makima-lua/src/runtime/restore.rs", "restore_item", "WP2"),
    (
        "makima-lua/src/runtime/task.rs",
        "permission_scopes_session",
        "WP2",
    ),
    (
        "makima-lua/src/runtime/task.rs",
        "set_lua_command_options",
        "WP2",
    ),
    (
        "makima-lua/src/runtime/tool_call.rs",
        "compute_mutable_path",
        "WP2",
    ),
    ("makima-lua/src/api/agent.rs", "call_tool", "WP3"),
    ("makima-lua/src/api/agent.rs", "callable_tools", "WP3"),
    ("makima-lua/src/api/agent.rs", "permission_prompt", "WP3"),
    ("makima-lua/src/api/agent.rs", "request_tools_json", "WP3"),
    ("makima-lua/src/api/agent.rs", "system_prompt", "WP3"),
    ("makima-lua/src/api/agent.rs", "tools", "WP3"),
    (
        "makima-lua/src/api/agent/handles/agent_methods.rs",
        "agent_compact",
        "WP3",
    ),
    (
        "makima-lua/src/api/agent/handles/agent_methods.rs",
        "agent_fork",
        "WP3",
    ),
    (
        "makima-lua/src/api/agent/handles/agent_methods.rs",
        "agent_replace_history",
        "WP3",
    ),
    (
        "makima-lua/src/api/agent/handles/agent_methods.rs",
        "agent_send",
        "WP3",
    ),
    (
        "makima-lua/src/api/agent/handles/agent_methods.rs",
        "agent_status",
        "WP3",
    ),
    (
        "makima-lua/src/api/agent/handles/agent_methods.rs",
        "agent_transcript",
        "WP3",
    ),
    (
        "makima-lua/src/api/agent/handles/agent_methods.rs",
        "replacement",
        "WP3",
    ),
    (
        "makima-lua/src/api/agent/handles/agent_methods.rs",
        "send_options",
        "WP3",
    ),
    (
        "makima-lua/src/api/agent/handles/module_fns.rs",
        "spawn",
        "WP3",
    ),
    (
        "makima-lua/src/api/agent/handles/projection.rs",
        "expect_table",
        "WP3",
    ),
    (
        "makima-lua/src/api/agent/handles/projection.rs",
        "result_table",
        "WP3",
    ),
    (
        "makima-lua/src/api/agent/handles/tickets.rs",
        "compaction_peek",
        "WP3",
    ),
    (
        "makima-lua/src/api/agent/handles/tickets.rs",
        "compaction_result",
        "WP3",
    ),
    (
        "makima-lua/src/api/agent/handles/tickets.rs",
        "compaction_wait",
        "WP3",
    ),
    (
        "makima-lua/src/api/agent/handles/tickets.rs",
        "ticket_result",
        "WP3",
    ),
    (
        "makima-lua/src/api/agent/handles/tickets.rs",
        "ticket_wait",
        "WP3",
    ),
    (
        "makima-lua/src/api/agent/handles/tickets.rs",
        "turn_result",
        "WP3",
    ),
    (
        "makima-lua/src/api/agent/handles/tickets.rs",
        "wait_for_ticket",
        "WP3",
    ),
    (
        "makima-lua/src/api/agent/handles/tickets.rs",
        "wait_for_ticket_inner",
        "WP3",
    ),
    (
        "makima-lua/src/api/agent/handles/tickets.rs",
        "wait_for_ticket_unguarded",
        "WP3",
    ),
    (
        "makima-lua/src/api/agent/handles/tool_lifecycle.rs",
        "RecordAccess::add_methods:write",
        "WP3",
    ),
    (
        "makima-lua/src/api/agent/handles/tool_lifecycle.rs",
        "register_methods:tool_transition",
        "WP3",
    ),
    ("makima-lua/src/api/agent/spawn.rs", "SessionOptions", "WP3"),
    (
        "makima-lua/src/api/agent/spawn.rs",
        "SessionOptions::parse",
        "WP3",
    ),
    (
        "makima-lua/src/api/agent/spawn.rs",
        "SessionTools::assemble",
        "WP3",
    ),
    (
        "makima-lua/src/api/agent/spawn.rs",
        "add_lua_local_tools",
        "WP3",
    ),
    ("makima-lua/src/api/agent/spawn.rs", "build_session", "WP3"),
    ("makima-lua/src/api/compaction.rs", "parse_reserve", "WP3"),
    ("makima-lua/src/api/compaction.rs", "register", "WP3"),
    ("makima-lua/src/api/mode.rs", "define", "WP3"),
    ("makima-lua/src/api/mode.rs", "eval_system_prompt", "WP3"),
    ("makima-lua/src/api/mode.rs", "list", "WP3"),
    ("makima-lua/src/api/mode.rs", "spec_from_table", "WP3"),
    ("makima-lua/src/api/session.rs", "new", "WP3"),
    ("makima-lua/src/api/session.rs", "notify", "WP3"),
    ("makima-lua/src/api/session.rs", "read", "WP3"),
    ("makima-lua/src/api/session.rs", "required_session", "WP3"),
    ("makima-lua/src/api/session.rs", "set_title", "WP3"),
    (
        "makima-lua/src/api/util/ctx.rs",
        "LuaCtx::add_methods:ask",
        "WP3",
    ),
    (
        "makima-lua/src/api/util/ctx.rs",
        "LuaCtx::add_methods:config",
        "WP3",
    ),
    (
        "makima-lua/src/api/util/ctx.rs",
        "LuaCtx::add_methods:find_instructions",
        "WP3",
    ),
    (
        "makima-lua/src/api/util/ctx.rs",
        "LuaCtx::add_methods:set_deadline",
        "WP3",
    ),
    (
        "makima-lua/src/api/util/ctx.rs",
        "LuaCtx::add_methods:tool_claim",
        "WP3",
    ),
    ("makima-lua/src/api/autocmd.rs", "create_autocmd", "WP4"),
    ("makima-lua/src/api/autocmd.rs", "dispatch_snapshot", "WP4"),
    ("makima-lua/src/api/autocmd.rs", "exec_autocmds", "WP4"),
    (
        "makima-lua/src/api/autocmd.rs",
        "parse_string_or_seq",
        "WP4",
    ),
    (
        "makima-lua/src/api/completion.rs",
        "collect_command_argument_items",
        "WP4",
    ),
    (
        "makima-lua/src/api/completion.rs",
        "command_argument_ctx",
        "WP4",
    ),
    (
        "makima-lua/src/api/completion.rs",
        "expand_references",
        "WP4",
    ),
    (
        "makima-lua/src/api/completion.rs",
        "register_completion_source",
        "WP4",
    ),
    ("makima-lua/src/api/keymap.rs", "set", "WP4"),
    ("makima-lua/src/api/match.rs", "compare", "WP4"),
    ("makima-lua/src/api/match.rs", "completion", "WP4"),
    ("makima-lua/src/api/match.rs", "fuzzy", "WP4"),
    ("makima-lua/src/api/match.rs", "nonnegative_integer", "WP4"),
    (
        "makima-lua/src/api/match.rs",
        "parse_completion_options",
        "WP4",
    ),
    ("makima-lua/src/api/match.rs", "ranking_from_table", "WP4"),
    ("makima-lua/src/api/match.rs", "set_ranking", "WP4"),
    ("makima-lua/src/api/options.rs", "parse_spec", "WP4"),
    ("makima-lua/src/api/options.rs", "register_options", "WP4"),
    ("makima-lua/src/api/provider.rs", "provider_contract", "WP4"),
    ("makima-lua/src/api/provider.rs", "register_provider", "WP4"),
    (
        "makima-lua/src/api/session_option.rs",
        "definition_table",
        "WP4",
    ),
    (
        "makima-lua/src/api/session_option.rs",
        "get_session_options",
        "WP4",
    ),
    (
        "makima-lua/src/api/session_option.rs",
        "parse_definition",
        "WP4",
    ),
    (
        "makima-lua/src/api/session_option.rs",
        "parse_values",
        "WP4",
    ),
    (
        "makima-lua/src/api/session_option.rs",
        "register_session_option",
        "WP4",
    ),
    (
        "makima-lua/src/api/session_option.rs",
        "required_category",
        "WP4",
    ),
    (
        "makima-lua/src/api/session_option.rs",
        "required_string",
        "WP4",
    ),
    ("makima-lua/src/api/slot.rs", "get_slots", "WP4"),
    (
        "makima-lua/src/api/state.rs",
        "LuaStateSlot::add_methods:delete",
        "WP4",
    ),
    (
        "makima-lua/src/api/state.rs",
        "LuaStateSlot::add_methods:set",
        "WP4",
    ),
    ("makima-lua/src/api/state.rs", "create_state_table", "WP4"),
    ("makima-lua/src/api/state.rs", "dispatch", "WP4"),
    ("makima-lua/src/api/state.rs", "expected_revision", "WP4"),
    ("makima-lua/src/api/state.rs", "mutate", "WP4"),
    ("makima-lua/src/api/store.rs", "collect", "WP4"),
    ("makima-lua/src/api/store.rs", "dispatch_changed", "WP4"),
    ("makima-lua/src/api/top.rs", "deliver_notice", "WP4"),
    ("makima-lua/src/api/top.rs", "notify", "WP4"),
    ("makima-lua/src/api/usage.rs", "fetch", "WP4"),
    (
        "makima-lua/src/provider.rs",
        "LuaProvider::call_auth",
        "WP4",
    ),
    (
        "makima-lua/src/provider.rs",
        "LuaProvider::call_extending_ctx",
        "WP4",
    ),
    ("makima-lua/src/provider.rs", "error_field", "WP4"),
    ("makima-lua/src/provider.rs", "instance_key_count", "WP4"),
    ("makima-lua/src/provider.rs", "prepare_instance", "WP4"),
    ("makima-lua/src/provider.rs", "returned_error", "WP4"),
    ("makima-lua/src/provider.rs", "table_error", "WP4"),
    (
        "makima-lua/src/runtime/plugins.rs",
        "LuaRuntime::compute_permission_scopes",
        "WP4",
    ),
    ("makima-lua/src/runtime/worker.rs", "spawn", "WP4"),
    ("makima-lua/src/api/fn.rs", "jobstart", "WP5"),
    ("makima-lua/src/api/fn.rs", "jobwait", "WP5"),
    ("makima-lua/src/api/fn.rs", "parse_command", "WP5"),
    ("makima-lua/src/api/fn.rs", "winrestview", "WP5"),
    ("makima-lua/src/api/fn.rs", "winsaveview", "WP5"),
    ("makima-lua/src/api/fs/mod.rs", "dir", "WP5"),
    ("makima-lua/src/api/fs/mod.rs", "glob", "WP5"),
    ("makima-lua/src/api/fs/mod.rs", "grep", "WP5"),
    ("makima-lua/src/api/fs/mod.rs", "metadata", "WP5"),
    ("makima-lua/src/api/fs/mod.rs", "mkdir", "WP5"),
    ("makima-lua/src/api/fs/mod.rs", "parents", "WP5"),
    ("makima-lua/src/api/fs/mod.rs", "rm", "WP5"),
    ("makima-lua/src/api/fs/mod.rs", "root", "WP5"),
    (
        "makima-lua/src/api/net.rs",
        "ResponseData::into_table",
        "WP5",
    ),
    ("makima-lua/src/api/net.rs", "extract_request_params", "WP5"),
    ("makima-lua/src/api/net.rs", "option", "WP5"),
    ("makima-lua/src/api/net.rs", "request", "WP5"),
    (
        "makima-lua/src/api/net/send.rs",
        "SendParams::from_table",
        "WP5",
    ),
    (
        "makima-lua/src/api/net/send.rs",
        "response_fields:headers",
        "WP5",
    ),
    ("makima-lua/src/api/net/send.rs", "send", "WP5"),
    ("makima-lua/src/api/net/send.rs", "timeout_field", "WP5"),
    ("makima-lua/src/api/treesitter/language.rs", "add", "WP5"),
    (
        "makima-lua/src/api/treesitter/language.rs",
        "inspect",
        "WP5",
    ),
    (
        "makima-lua/src/api/treesitter/language.rs",
        "register",
        "WP5",
    ),
    ("makima-lua/src/api/treesitter/mod.rs", "get_node", "WP5"),
    (
        "makima-lua/src/api/treesitter/query.rs",
        "query_fields:info",
        "WP5",
    ),
    ("makima-lua/src/ctx.rs", "with_timeouts", "WP5"),
    ("makima-lua/src/api/agent.rs", "resolve_model", "identity"),
    (
        "makima-lua/src/api/agent/handles/agent_methods.rs",
        "agent_available_models",
        "identity",
    ),
    (
        "makima-lua/src/api/agent/handles/agent_methods.rs",
        "agent_config",
        "identity",
    ),
    (
        "makima-lua/src/api/agent/handles/agent_methods.rs",
        "agent_set_model",
        "identity",
    ),
    (
        "makima-lua/src/api/agent/handles/projection.rs",
        "selection_table",
        "identity",
    ),
    (
        "makima-lua/src/api/completion.rs",
        "collect_completion_items",
        "identity",
    ),
    ("makima-lua/src/api/model.rs", "info", "identity"),
    ("makima-lua/src/api/model.rs", "model_table", "identity"),
    ("makima-lua/src/api/model.rs", "thinking_levels", "identity"),
    (
        "makima-lua/src/api/session.rs",
        "confirm_default_thinking",
        "identity",
    ),
    (
        "makima-lua/src/api/session.rs",
        "set_default_thinking",
        "identity",
    ),
    (
        "makima-lua/src/api/util/selection.rs",
        "selection_from_lua",
        "identity",
    ),
    (
        "makima-lua/src/provider.rs",
        "LuaBackend::login",
        "identity",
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

/// The value assigned on the line of {path} that starts with {prefix}.
fn declared_value((path, prefix): (&str, &str)) -> String {
    let text = fs::read_to_string(path).unwrap_or_else(|error| panic!("read {path}: {error}"));
    text.lines()
        .find_map(|line| line.strip_prefix(prefix))
        .unwrap_or_else(|| panic!("{path} declares no `{prefix}`"))
        .trim()
        .to_owned()
}

/// The bridge and the Lua provider are two ends of one socket protocol, in
/// languages that cannot share a constant.
#[test]
fn claude_agent_bridge_and_provider_speak_one_protocol_version() {
    assert_eq!(
        declared_value(BRIDGE_PROTOCOL),
        declared_value(PROVIDER_PROTOCOL)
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
    let mut section = "";
    let mut found = Vec::new();
    for line in manifest.lines().map(str::trim) {
        if let Some(header) = line
            .strip_prefix('[')
            .and_then(|rest| rest.strip_suffix(']'))
        {
            section = header;
            if header.ends_with(&format!("dependencies.{PLUGIN_BUNDLE_CRATE}"))
                && !header.contains("dev-dependencies")
            {
                found.push(line);
            }
            continue;
        }
        let in_dependencies =
            section.ends_with("dependencies") && !section.ends_with("dev-dependencies");
        if in_dependencies
            && line
                .split_once('=')
                .is_some_and(|(name, _)| name.trim() == PLUGIN_BUNDLE_CRATE)
        {
            found.push(line);
        }
    }
    assert!(
        found.is_empty(),
        "makima-lua must not depend on {PLUGIN_BUNDLE_CRATE} outside [dev-dependencies]; \
         pass the bundle in from the binary instead: {found:?}"
    );
}

struct Source {
    path: PathBuf,
    identifiers: Vec<String>,
    calls: Vec<String>,
    strings: Vec<String>,
}

fn production_sources(roots: &[&str]) -> Result<Vec<Source>, String> {
    let mut sources = Vec::new();
    for root in roots {
        for path in rust_files(Path::new(root))? {
            sources.push(parse_source(path)?);
        }
    }
    Ok(sources)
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
    };
    collect(tree.root_node(), text.as_bytes(), false, &mut source);
    Ok(source)
}

fn collect(node: Node<'_>, text: &[u8], in_test: bool, source: &mut Source) {
    let in_test = in_test || is_test_item(node, text);
    if in_test {
        return;
    }
    match node.kind() {
        "identifier" | "type_identifier" => {
            if let Ok(identifier) = node.utf8_text(text) {
                source.identifiers.push(identifier.to_owned());
            }
        }
        "call_expression" => {
            if let Some(function) = node.child_by_field_name("function")
                && let Some(name) = terminal_identifier(function, text)
            {
                source.calls.push(name);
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
    if !node.kind().ends_with("_item") || node.kind() == "attribute_item" {
        return false;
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
    for (path, scope, reason) in TABLE_SITES.iter().chain(TABLE_SITES_TODO) {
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
        .chain(TABLE_SITES_TODO)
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
                && (name == TABLE_TYPE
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
            .is_some_and(|path| path.rsplit("::").next() == Some(TABLE_TYPE))
        && let Ok(clause) = node.utf8_text(text)
    {
        scan.aliases.push(clause.to_owned());
    }
    let mut cursor = node.walk();
    for child in node.children(&mut cursor) {
        collect_table_aliases(child, text, scan);
    }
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
