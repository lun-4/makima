use std::collections::HashMap;
use std::io::{Error as IoError, ErrorKind, Result as IoResult};
use std::path::{Path, PathBuf};

use makima_agent::mcp::config::RawTransport;
use makima_agent::mcp::foreign::{ForeignServer, config_files, discover_with};
use makima_lua_macro::{lua_fn, lua_table};
use mlua::{Lua, Result as LuaResult};
use serde::Serialize;

use super::fs::{LineWindow, backend};
use super::util::lua_serde::into_lua_serde;
use super::util::pair::{Pair, err_pair};
use crate::plugin_permissions::PluginPermissions;

const NO_HOME_ERR: &str = "cannot resolve the home directory";

/// One server as `mcp.toml` writes it, and where it came from.
#[derive(Serialize)]
struct Inheritable {
    name: String,
    origin: String,
    project: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    command: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    environment: Option<HashMap<String, String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    headers: Option<HashMap<String, String>>,
}

into_lua_serde!(Inheritable);

fn non_empty(map: HashMap<String, String>) -> Option<HashMap<String, String>> {
    (!map.is_empty()).then_some(map)
}

impl From<ForeignServer> for Inheritable {
    fn from(server: ForeignServer) -> Self {
        let mut inheritable = Self {
            name: server.name,
            origin: server.origin.to_string_lossy().into_owned(),
            project: server.project,
            command: None,
            environment: None,
            url: None,
            headers: None,
        };
        match server.config.transport {
            RawTransport::Stdio(fields) => {
                inheritable.command = Some(fields.command);
                inheritable.environment = non_empty(fields.environment);
            }
            RawTransport::Http(fields) => {
                inheritable.url = Some(fields.url);
                inheritable.headers = non_empty(fields.headers);
            }
        }
        inheritable
    }
}

/// The MCP servers the user's other coding agents would start in {cwd}, read
/// the way makima reads them when `plugins.inherit.mcp` is on: from their
/// config under the home directory, never from a file a repository ships. A
/// server one of them turned off is not among them, and neither is one they
/// keep for another project.
///
/// @param cwd string Project directory.
/// @return (table[]?, string?) Servers, or nil and an error. Each has `name`, `origin` (the file that declares it), `project` (true when only {cwd} has it), and either `command` (array) with an optional `environment`, or `url` with optional `headers`.
/// @example
/// for _, server in ipairs(makima.mcp.inheritable(makima.uv.cwd()) or {}) do
///   print(server.name, server.origin)
/// end
#[lua_fn(guard = FsRead)]
async fn inheritable(lua: Lua, cwd: String) -> LuaResult<Pair<Vec<Inheritable>>> {
    let Some(home) = makima_storage::paths::home() else {
        return Ok(err_pair(NO_HOME_ERR));
    };
    let fs = backend(&lua)?;
    let mut texts: HashMap<PathBuf, IoResult<String>> = HashMap::new();
    for path in config_files(&home) {
        let text = fs.read(path.clone(), LineWindow::default()).await;
        texts.insert(path, text);
    }
    let servers = discover_with(&home, Path::new(&cwd), |path| {
        texts
            .remove(path)
            .unwrap_or_else(|| Err(IoError::from(ErrorKind::NotFound)))
    });
    Ok((
        Some(servers.into_iter().map(Inheritable::from).collect()),
        None,
    ))
}

lua_table! {
    /// MCP servers from elsewhere. makima's own come from `mcp.toml`, and
    /// `/mcp` shows them.
    ///
    /// ```lua
    /// local servers = makima.mcp.inheritable(makima.uv.cwd())
    /// ```
    "makima.mcp" => pub(crate) fn create_mcp_table(perms: &PluginPermissions), DOCS [
        inheritable(perms),
    ]
}
