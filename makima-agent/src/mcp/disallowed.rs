//! MCP names in `--disallowed-tools`. Every spelling the flag accepts blocks
//! under one key: `server.tool` for a tool, `server.*` for a whole server.
//! `tools::ToolFilter` holds the keys, so whatever it filters (the offer, the
//! `tool_search` catalog and dispatch) treats every spelling alike.

use makima_config::{is_valid_server_name, is_valid_wire_name};
use tracing::warn;

use super::config::{McpConfig, McpConfigErrors, McpServerStatus};
use super::{McpHandle, SEPARATOR, WIRE_SEPARATOR};
use crate::tools::ToolRegistry;

/// Claude Code's spelling: `mcp__server__tool`, or `mcp__server` for the whole server.
const CLAUDE_CODE_PREFIX: &str = "mcp__";
/// The server whose own tools have wire names that start like Claude Code's.
const CLAUDE_CODE_SERVER: &str = "mcp";
const WHOLE_SERVER: &str = "*";
const NO_SERVERS: &str = "none";
const SERVER_NAME_HINT: &str = "Server names hold only ASCII letters, digits and '-'";
pub const MCP_CONFIG_ERR: &str = "MCP config error";
pub const UNKNOWN_SERVER_ERR: &str =
    "--disallowed-tools names an MCP server that is not configured";
pub const AMBIGUOUS_NAME_ERR: &str =
    "--disallowed-tools has a name with two meanings, because an MCP server is named 'mcp'";
pub const UNKNOWN_TOOL_WARNING: &str =
    "--disallowed-tools names a tool that its MCP server does not publish";

/// The key that `name` blocks under when it names an MCP tool (`server.tool`,
/// `server__tool`, `mcp__server__tool`) or a whole server (`server.*`,
/// `server__*`, `mcp__server`, `mcp__server__*`). `None` for any other name.
/// A server part with `_` still makes a key, so that it fails as an unknown
/// server; any other character outside a server name makes it no MCP name. So
/// does a tool part that no server can publish, like `get*`.
pub fn blocked_mcp_key(name: &str) -> Option<String> {
    let (server, tool) = match name.strip_prefix(CLAUDE_CODE_PREFIX) {
        Some(rest) => rest
            .split_once(WIRE_SEPARATOR)
            .unwrap_or((rest, WHOLE_SERVER)),
        None => [SEPARATOR, WIRE_SEPARATOR]
            .into_iter()
            .filter_map(|separator| name.split_once(separator))
            .min_by_key(|(server, _)| server.len())?,
    };
    is_mcp_pair(server, tool).then(|| format!("{server}{SEPARATOR}{tool}"))
}

/// The one line that names `tools` as unknown to their servers.
pub fn unknown_tools_warning(tools: &[&str]) -> String {
    format!("{UNKNOWN_TOOL_WARNING}: '{}'", tools.join("', '"))
}

fn is_mcp_pair(server: &str, tool: &str) -> bool {
    !server.is_empty()
        && (tool == WHOLE_SERVER || is_valid_wire_name(tool))
        && server
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

/// Whether `blocked` holds the key of `qualified` (`server.tool`, or
/// `tool_search`) or the key of its whole server.
pub(crate) fn is_blocked(blocked: &[String], qualified: &str) -> bool {
    let server = qualified.split_once(SEPARATOR).map(|(server, _)| server);
    blocked.iter().any(|key| {
        key == qualified || server.is_some_and(|server| whole_server(key) == Some(server))
    })
}

fn whole_server(key: &str) -> Option<&str> {
    key.strip_suffix(WHOLE_SERVER)?.strip_suffix(SEPARATOR)
}

/// The server of an MCP key. `disabled_tools` holds other names too, some
/// with a dot, and those have none.
fn key_server(key: &str) -> Option<&str> {
    key.split_once(SEPARATOR)
        .filter(|(server, tool)| is_mcp_pair(server, tool))
        .map(|(server, _)| server)
}

/// The MCP keys in `blocked` that need a server behind them. A blocked name
/// that `registry` has is that tool, so the key it also reads as needs none.
fn server_keys<'a>(blocked: &'a [String], registry: &ToolRegistry) -> Vec<&'a str> {
    let registered: Vec<String> = blocked
        .iter()
        .filter(|name| registry.has(name))
        .filter_map(|name| blocked_mcp_key(name))
        .collect();
    blocked
        .iter()
        .filter(|key| key_server(key).is_some() && !registered.contains(key))
        .map(String::as_str)
        .collect()
}

/// Fails on a key in `blocked` whose server `config` does not configure. A
/// broken `mcp.toml` may be why a server is missing, so `config_errors`
/// come along in the error. Also fails on an ambiguous name, see
/// [`check_claude_code_names`].
pub fn check_configured_servers(
    blocked: &[String],
    registry: &ToolRegistry,
    config: &McpConfig,
    config_errors: &McpConfigErrors,
) -> Result<(), String> {
    if config.mcp.contains_key(CLAUDE_CODE_SERVER) {
        check_claude_code_names(blocked, registry)?;
    }
    let keys = server_keys(blocked, registry);
    check_blocked_servers(&keys, config.mcp.keys().map(String::as_str)).map_err(|error| {
        if config_errors.is_empty() {
            error
        } else {
            format!("{error}\n{MCP_CONFIG_ERR}: {config_errors}")
        }
    })
}

/// Fails on a name in Claude Code's spelling that is also the wire name of a
/// tool of [`CLAUDE_CODE_SERVER`]: `mcp__srv__get` is `srv.get` in the one and
/// `mcp.srv__get` in the other. For use when that server is configured.
fn check_claude_code_names(blocked: &[String], registry: &ToolRegistry) -> Result<(), String> {
    let mut ambiguous: Vec<String> = blocked
        .iter()
        .filter(|name| !registry.has(name))
        .filter_map(|name| {
            let tool = name.strip_prefix(CLAUDE_CODE_PREFIX)?;
            // The snake_case form of a name is in `blocked` without its key.
            let key = blocked_mcp_key(name).filter(|key| blocked.contains(key))?;
            is_valid_wire_name(tool).then(|| {
                format!("'{name}' means '{key}' or '{CLAUDE_CODE_SERVER}{SEPARATOR}{tool}'")
            })
        })
        .collect();
    if ambiguous.is_empty() {
        return Ok(());
    }
    ambiguous.sort_unstable();
    ambiguous.dedup();
    Err(format!(
        "{AMBIGUOUS_NAME_ERR}: {}. Name the intended one with a dot",
        ambiguous.join(", ")
    ))
}

/// Fails on one of `keys` whose server is not one of `servers`. A disabled
/// server counts, so blocking its tools stays valid once it is turned on.
fn check_blocked_servers<'a>(
    keys: &[&str],
    servers: impl IntoIterator<Item = &'a str>,
) -> Result<(), String> {
    let mut known: Vec<&str> = servers.into_iter().collect();
    let mut unknown: Vec<&str> = keys
        .iter()
        .copied()
        .filter(|key| key_server(key).is_some_and(|server| !known.contains(&server)))
        .collect();
    if unknown.is_empty() {
        return Ok(());
    }
    unknown.sort_unstable();
    unknown.dedup();
    known.sort_unstable();
    let known = if known.is_empty() {
        NO_SERVERS.to_owned()
    } else {
        known.join(", ")
    };
    let mut message = format!(
        "{UNKNOWN_SERVER_ERR}: '{}'. Configured servers: {known}",
        unknown.join("', '")
    );
    if unknown
        .iter()
        .filter_map(|key| key_server(key))
        .any(|server| !is_valid_server_name(server))
    {
        message.push_str(". ");
        message.push_str(SERVER_NAME_HINT);
    }
    Err(message)
}

impl McpHandle {
    /// The `server.tool` keys in `blocked` whose server runs without
    /// publishing that tool. A server's tools are known only once it
    /// connects, so this is the check startup could not make.
    pub fn unknown_blocked_tools<'a>(
        &self,
        blocked: &'a [String],
        registry: &ToolRegistry,
    ) -> Vec<&'a str> {
        let state = self.published.load();
        let running = |server: &str| {
            state
                .snapshot
                .infos
                .iter()
                .any(|info| info.name == server && info.status == McpServerStatus::Running)
        };
        let mut unknown: Vec<&str> = server_keys(blocked, registry)
            .into_iter()
            .filter(|key| {
                whole_server(key).is_none()
                    && key_server(key).is_some_and(&running)
                    && !state.index.tools.contains_key(*key)
            })
            .collect();
        unknown.sort_unstable();
        unknown.dedup();
        unknown
    }

    /// Waits for the first connect pass to end, then logs and returns the
    /// warning about the unknown blocked tools, if there are any.
    pub async fn blocked_tools_warning(
        &self,
        blocked: &[String],
        registry: &ToolRegistry,
    ) -> Option<String> {
        self.ready().await;
        let unknown = self.unknown_blocked_tools(blocked, registry);
        if unknown.is_empty() {
            return None;
        }
        warn!(tools = ?unknown, "{UNKNOWN_TOOL_WARNING}");
        Some(unknown_tools_warning(&unknown))
    }
}

#[cfg(test)]
mod tests {
    use test_case::test_case;

    use super::super::test_support::stub_session;
    use super::*;
    use crate::tools::test_support::mock_tool;
    use crate::tools::{ToolAudience, ToolSource};

    const SERVER: &str = "srv";
    const OTHER_SERVER: &str = "other";
    const STUB_TOOL: &str = "stub.get";
    const STUB_MISSING_TOOL: &str = "stub.missing";
    const REGISTERED_TOOL: &str = "stub__native";
    const REGISTERED_KEY: &str = "stub.native";

    /// A registry with a plugin's {REGISTERED_TOOL}.
    fn registry() -> ToolRegistry {
        let registry = ToolRegistry::new();
        let source = ToolSource::Lua {
            plugin: SERVER.into(),
        };
        registry
            .register(mock_tool(REGISTERED_TOOL, ToolAudience::MAIN), source)
            .unwrap();
        registry
    }

    fn check(blocked: &[&str], servers: &[&'static str]) -> Result<(), String> {
        let blocked: Vec<String> = blocked.iter().map(|key| (*key).to_owned()).collect();
        check_blocked_servers(&server_keys(&blocked, &registry()), servers.iter().copied())
    }

    #[test_case("srv.get", "srv.get" ; "qualified")]
    #[test_case("srv__get", "srv.get" ; "wire")]
    #[test_case("mcp__srv__get", "srv.get" ; "claude_code")]
    #[test_case("srv__get__all", "srv.get__all" ; "wire_tool_with_separator")]
    #[test_case("srv.tool__x", "srv.tool__x" ; "qualified_tool_with_separator")]
    #[test_case("srv.*", "srv.*" ; "qualified_server")]
    #[test_case("srv__*", "srv.*" ; "wire_server")]
    #[test_case("mcp__srv", "srv.*" ; "claude_code_server")]
    #[test_case("mcp__srv__*", "srv.*" ; "claude_code_server_star")]
    #[test_case("mcp__my_srv__get", "my_srv.get" ; "claude_code_invalid_server")]
    fn mcp_names_normalize_to_one_key(name: &str, key: &str) {
        assert_eq!(blocked_mcp_key(name).as_deref(), Some(key));
    }

    #[test_case("bash" ; "native")]
    #[test_case("code_execution" ; "snake_case")]
    #[test_case("tool_search" ; "tool_search")]
    #[test_case("mcp__" ; "empty_prefix")]
    #[test_case("srv." ; "empty_tool")]
    #[test_case("__get" ; "empty_server")]
    #[test_case("Bash(./run.sh:*)" ; "claude_code_rule")]
    #[test_case("srv__tool.with.dots" ; "wire_tool_with_dots")]
    #[test_case("srv.tool.with.dots" ; "qualified_tool_with_dots")]
    #[test_case("srv.get*" ; "tool_glob")]
    #[test_case("mcp__srv__get mcp__srv__other" ; "space_separated")]
    #[test_case("srv.get " ; "trailing_space")]
    #[test_case("mcp__srv__get(id:*)" ; "claude_code_mcp_rule")]
    fn other_names_have_no_key(name: &str) {
        assert_eq!(blocked_mcp_key(name), None);
    }

    #[test_case(&["srv.get"], "srv.get", true ; "tool")]
    #[test_case(&["srv.*"], "srv.get", true ; "whole_server")]
    #[test_case(&["srv.other"], "srv.get", false ; "other_tool")]
    #[test_case(&["other.*"], "srv.get", false ; "other_server")]
    #[test_case(&["sr.*"], "srv.get", false ; "server_prefix")]
    #[test_case(&["tool_search"], "tool_search", true ; "search")]
    #[test_case(&["srv.*"], "tool_search", false ; "server_spares_search")]
    fn blocked_keys_match(blocked: &[&str], qualified: &str, expected: bool) {
        let blocked: Vec<String> = blocked.iter().map(|key| (*key).to_owned()).collect();
        assert_eq!(is_blocked(&blocked, qualified), expected);
    }

    #[test_case(&["srv.get", "srv.*", "bash"] ; "known_server")]
    #[test_case(&["other.get"] ; "second_server")]
    #[test_case(&["Bash(./run.sh:*)", ".hidden", "my srv.get"] ; "dotted_names_that_are_no_mcp_key")]
    #[test_case(&[REGISTERED_TOOL, REGISTERED_KEY] ; "registry_tool_with_a_separator")]
    fn known_servers_pass(blocked: &[&str]) {
        check(blocked, &[SERVER, OTHER_SERVER]).unwrap();
    }

    #[test_case(&["nope.get", "srv.get"], "'nope.get'", false ; "unknown")]
    #[test_case(&["my_srv.get"], "'my_srv.get'", true ; "invalid_server_name")]
    #[test_case(&[REGISTERED_KEY], "'stub.native'", false ; "key_of_a_registry_tool_alone")]
    fn unknown_servers_fail(blocked: &[&str], rejected: &str, hint: bool) {
        let message = check(blocked, &[SERVER]).unwrap_err();
        assert!(
            message.starts_with(&format!("{UNKNOWN_SERVER_ERR}: {rejected}.")),
            "{message}"
        );
        assert!(message.contains(SERVER), "{message}");
        assert_eq!(message.contains(SERVER_NAME_HINT), hint, "{message}");
    }

    #[test]
    fn unknown_blocked_tools_are_the_ones_a_running_server_lacks() {
        let mcp = stub_session(&[(STUB_TOOL, "")]);
        let blocked: Vec<String> = [
            STUB_TOOL,
            STUB_MISSING_TOOL,
            STUB_MISSING_TOOL,
            "stub.*",
            "other.missing",
            "bash",
            REGISTERED_TOOL,
            REGISTERED_KEY,
        ]
        .map(str::to_owned)
        .into();
        assert_eq!(
            mcp.unknown_blocked_tools(&blocked, &registry()),
            [STUB_MISSING_TOOL]
        );
    }
}
