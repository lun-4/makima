use std::collections::HashMap;
use std::io::{Error as IoError, ErrorKind, Result as IoResult};
use std::path::{Path, PathBuf};

use makima_agent::mcp::config::{
    RawHttpFields, RawStdioFields, RawTransport, add_servers, declared_servers,
};
use makima_agent::mcp::foreign::{ForeignServer, config_files, discover_with};
use makima_lua_macro::{lua_fn, lua_table};
use mlua::{Lua, Result as LuaResult};
use serde::{Deserialize, Serialize};

use super::fs::{LineWindow, backend};
use super::util::lua_serde::{from_lua_serde, into_lua_serde};
use super::util::pair::{Pair, err_pair, pair, try_pair};
use crate::plugin_permissions::PluginPermissions;

const NO_HOME_ERR: &str = "cannot resolve the home directory";
const NO_ENDPOINT_ERR: &str = "has neither a command nor a url";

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

/// A server to add to `mcp.toml`, in the shape `inheritable` gives.
#[derive(Deserialize)]
struct Copied {
    name: String,
    command: Option<Vec<String>>,
    #[serde(default)]
    environment: HashMap<String, String>,
    url: Option<String>,
    #[serde(default)]
    headers: HashMap<String, String>,
}

from_lua_serde!(Copied);

impl Copied {
    fn into_entry(self) -> Result<(String, RawTransport), String> {
        let transport = match (self.command, self.url) {
            (Some(command), _) => RawTransport::Stdio(RawStdioFields {
                command,
                environment: self.environment,
            }),
            (None, Some(url)) => RawTransport::Http(RawHttpFields {
                url,
                headers: self.headers,
                oauth: None,
            }),
            (None, None) => return Err(format!("{} {NO_ENDPOINT_ERR}", self.name)),
        };
        Ok((self.name, transport))
    }
}

#[derive(Serialize)]
struct Merged {
    text: String,
    added: Vec<String>,
}

into_lua_serde!(Merged);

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

/// Adds servers to the text of an `mcp.toml`. A server the file already
/// declares stays as it is, in whatever way the file writes it. Nothing is
/// read or written: the caller saves the text.
///
/// @param text string The file as it is, or "" for a new one.
/// @param servers table[] Servers in the shape `inheritable` gives them (`name`, and `command` with an optional `environment`, or `url` with optional `headers`). Values are written as they are, `${VAR}` included.
/// @return (table?, string?) `{ text, added }`, where `added` names the servers that are new, or nil and an error when the text is not valid TOML.
/// @example
/// local merged = makima.mcp.merge("", { { name = "docs", command = { "docs-mcp" } } })
/// print(merged.text)
#[lua_fn]
fn merge(_lua: &Lua, text: String, servers: Vec<Copied>) -> LuaResult<Pair<Merged>> {
    let entries = try_pair!(
        servers
            .into_iter()
            .map(Copied::into_entry)
            .collect::<Result<Vec<_>, _>>()
    );
    Ok(pair(
        add_servers(&text, &entries).map(|(text, added)| Merged { text, added }),
    ))
}

/// The servers the text of an `mcp.toml` declares under `[mcp]`.
///
/// @param text string The file.
/// @return (string[]?, string?) Server names, or nil and an error when the text is not valid TOML.
/// @example
/// local names = makima.mcp.declared('[mcp.docs]\ncommand = ["docs-mcp"]')
#[lua_fn]
fn declared(_lua: &Lua, text: String) -> LuaResult<Pair<Vec<String>>> {
    Ok(pair(declared_servers(&text)))
}

lua_table! {
    /// MCP servers from elsewhere. makima's own come from `mcp.toml`, and
    /// `/mcp` shows them.
    ///
    /// ```lua
    /// local servers = makima.mcp.inheritable(makima.uv.cwd())
    /// ```
    "makima.mcp" => pub(crate) fn create_mcp_table(perms: &PluginPermissions), DOCS [
        inheritable(perms), merge, declared,
    ]
}
