//! Which tools the host knows by name. The tools themselves are Lua plugins;
//! every Rust rule that treats one of them specially names it from here.

use makima_config::{DEFAULT_BUILTINS, EDIT_SUB_TOOLS, FILE_WRITE_TOOLS};
use makima_providers::Model;

pub const BASH_TOOL_NAME: &str = "bash";
pub const BATCH_TOOL_NAME: &str = "batch";
pub const CODE_EXECUTION_TOOL_NAME: &str = "code_execution";
pub const EDIT_TOOL_NAME: &str = "edit";
pub const GLOB_TOOL_NAME: &str = "glob";
pub const GREP_TOOL_NAME: &str = "grep";
pub const MEMORY_TOOL_NAME: &str = "memory";
pub const MULTIEDIT_TOOL_NAME: &str = "multiedit";
pub const QUESTION_TOOL_NAME: &str = "question";
pub const READ_TOOL_NAME: &str = "read";
pub const TASK_SPAWN_TOOL_NAME: &str = "task_spawn";
pub const TODOWRITE_TOOL_NAME: &str = "todo_write";
pub const VIEW_IMAGE_TOOL_NAME: &str = "view_image";
pub const WRITE_TOOL_NAME: &str = "write";

/// Every tool the bundled plugins can register, for telling one whose plugin or
/// option is off from a name that does not exist.
pub const BUNDLED_TOOLS: &[&str] = &[
    "bash",
    "batch",
    "code_execution",
    "edit",
    "edit_lines",
    "glob",
    "goal",
    "grep",
    "index",
    "insert_lines",
    "list",
    "memory",
    "multiedit",
    "plan_submit",
    "question",
    "read",
    "skill",
    "task_despawn",
    "task_list",
    "task_send",
    "task_spawn",
    "task_stop",
    "task_wait",
    "todo_write",
    "view_image",
    "webfetch",
    "websearch",
    "write",
];

/// The tools the system prompt calls the most efficient.
pub const EFFICIENT_TOOLS: [&str; 3] = [
    BATCH_TOOL_NAME,
    CODE_EXECUTION_TOOL_NAME,
    TASK_SPAWN_TOOL_NAME,
];

/// GPT models sometimes emit `functions.<name>`, a Codex training habit; the
/// batch plugin mirrors the rule in Lua.
const FUNCTIONS_PREFIX: &str = "functions.";

/// The name a tool is registered under, for a name a model produced.
pub fn canonical_tool_name(name: &str) -> &str {
    name.strip_prefix(FUNCTIONS_PREFIX).unwrap_or(name)
}

pub fn is_file_write_tool(name: &str) -> bool {
    FILE_WRITE_TOOLS.contains(&name)
}

pub fn is_builtin_tool(name: &str) -> bool {
    DEFAULT_BUILTINS.contains(&name) || EDIT_SUB_TOOLS.contains(&name)
}

pub fn all_builtin_tool_names() -> Vec<&'static str> {
    DEFAULT_BUILTINS
        .iter()
        .chain(EDIT_SUB_TOOLS)
        .copied()
        .collect()
}

/// One gate for every definitions builder (main loop, headless, Lua): a model
/// without vision never learns `view_image` exists.
pub fn capability_exclusions(model: &Model) -> &'static [&'static str] {
    if model.supports_vision() {
        &[]
    } else {
        &[VIEW_IMAGE_TOOL_NAME]
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use test_case::test_case;

    use super::*;

    #[test]
    fn all_builtin_names_no_duplicates() {
        let names = all_builtin_tool_names();
        let mut seen = HashSet::new();
        for name in &names {
            assert!(seen.insert(name), "duplicate builtin tool name: {name}");
        }
    }

    #[test_case("functions.read", "read" ; "codex_prefix_is_stripped")]
    #[test_case("read", "read" ; "plain_name_is_kept")]
    #[test_case("mcp.functions.x", "mcp.functions.x" ; "inner_prefix_is_kept")]
    fn canonical_tool_name_cases(name: &str, expected: &str) {
        assert_eq!(canonical_tool_name(name), expected);
    }
}
