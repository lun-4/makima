//! Every config file and directory makima reads, by name. The project ones sit
//! under [`PROJECT_DIR`] in the project root, the global ones in the platform
//! config dir.

use std::path::PathBuf;

use makima_storage::paths;

pub const PROJECT_DIR: &str = ".makima";
pub const ENV_FILE: &str = ".env";
pub const PERMISSIONS_FILE: &str = "permissions.toml";
pub const INIT_FILE: &str = "init.lua";
pub const MCP_FILE: &str = "mcp.toml";
pub const PROVIDERS_FILE: &str = "providers.toml";
pub const COMMANDS_DIR: &str = "commands";
/// Claude Code's command directory, read in the home and project dirs alike.
pub const CLAUDE_COMMANDS_DIR: &str = ".claude/commands";

pub fn global_config_dir() -> Option<PathBuf> {
    paths::config_dir().ok()
}

/// `name` in the global config dir, if that file exists.
pub fn existing_global_file(name: &str) -> Option<PathBuf> {
    paths::find_config_path(name)
}
