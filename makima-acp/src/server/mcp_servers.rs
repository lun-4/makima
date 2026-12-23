//! The MCP servers an ACP session starts: the project's and the ones the client injects.

use crate::AcpParams;
use agent_client_protocol_schema::McpServer;
use makima_agent::mcp;
use makima_agent::mcp::McpHandle;
use makima_agent::mcp::config::RawHttpFields;
use makima_agent::mcp::config::RawStdioFields;
use makima_agent::mcp::config::RawTransport;
use makima_agent::tools::ToolRegistry;
use makima_config::MAX_SERVER_NAME_LEN;
use makima_config::ProjectConfig;
use std::collections::HashMap;
use std::iter;
use std::path::Path;
use tracing::warn;

pub(super) fn injected_servers(servers: &[McpServer]) -> Vec<(String, RawTransport)> {
    servers
        .iter()
        .filter_map(|server| match server {
            McpServer::Http(http) => Some((
                server_name(&http.name),
                RawTransport::Http(RawHttpFields {
                    url: http.url.clone(),
                    headers: pairs(&http.headers, |h| (&h.name, &h.value)),
                    oauth: None,
                }),
            )),
            McpServer::Stdio(stdio) => Some((
                server_name(&stdio.name),
                RawTransport::Stdio(RawStdioFields {
                    command: iter::once(stdio.command.to_string_lossy().into_owned())
                        .chain(stdio.args.iter().cloned())
                        .collect(),
                    environment: pairs(&stdio.env, |e| (&e.name, &e.value)),
                }),
            )),
            _ => {
                warn!("ignoring injected MCP server, only http and stdio are supported");
                None
            }
        })
        .collect()
}

/// Clients name their servers freely, makima names them like `mcp.toml` does.
pub(super) fn server_name(name: &str) -> String {
    name.chars()
        .take(MAX_SERVER_NAME_LEN)
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
        .collect()
}

pub(super) fn pairs<T>(
    items: &[T],
    split: impl Fn(&T) -> (&String, &String),
) -> HashMap<String, String> {
    items
        .iter()
        .map(|item| {
            let (name, value) = split(item);
            (name.clone(), value.clone())
        })
        .collect()
}

/// MCP is per session: its effective cwd selects project config and the client may inject servers.
/// Returns as soon as the config is read, the first prompt waits for the tools. Fails when
/// `blocked` names a server this session has not got, which only the merge can tell.
pub(super) async fn start_mcp(
    cwd: &Path,
    servers: &[McpServer],
    project_config: ProjectConfig,
    params: &AcpParams,
    blocked: &[String],
) -> Result<Option<McpHandle>, String> {
    let (handle, errors) = mcp::start_with_extra_and_commands(
        cwd,
        project_config,
        injected_servers(servers),
        params.command_registry.clone(),
        blocked,
        ToolRegistry::global(),
    )
    .await?;
    if !errors.is_empty() {
        warn!(%errors, "MCP config errors");
    }
    if let Some(handle) = handle.clone() {
        let blocked = blocked.to_vec();
        smol::spawn(async move {
            handle
                .warn_unknown_blocked_tools(&blocked, ToolRegistry::global())
                .await;
        })
        .detach();
    }
    Ok(handle)
}
