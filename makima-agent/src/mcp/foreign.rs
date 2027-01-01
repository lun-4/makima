//! MCP servers other coding agents configured for this user.
//!
//! Read in place on every start and never written, so a server added in the
//! other agent shows up here without an import. Only files under the user's
//! home count: one a repository ships (`.mcp.json`) can start processes, and
//! the folder trust question never named it.

use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::io::{ErrorKind, Result as IoResult};
use std::path::{Path, PathBuf};

use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::Value;
use tracing::warn;

use makima_config::{expand_env, is_valid_server_name};
use makima_storage::paths::dirs_equal;

use super::config::{RawHttpFields, RawServerConfig, RawStdioFields, RawTransport};

/// Under the home directory, the first to use a name first.
const CONFIG_FILES: &[&str] = &[
    ".claude.json",
    ".claude/mcp.json",
    ".cursor/mcp.json",
    ".codeium/windsurf/mcp_config.json",
    ".gemini/settings.json",
    ".codex/config.toml",
    ".copilot/mcp-config.json",
    ".config/opencode/opencode.json",
    ".omp/agent/mcp.json",
];
const CLINE_EDITORS: &[&str] = &["Code", "Code - Insiders", "VSCodium", "Cursor"];
const CLINE_SETTINGS: &str =
    "User/globalStorage/saoudrizwan.claude-dev/settings/cline_mcp_settings.json";
const TOML_EXTENSION: &str = "toml";
/// The transport MCP deprecated in favor of streamable HTTP; makima has no client for it.
const SSE_TRANSPORT: &str = "sse";
const AUTHORIZATION: &str = "Authorization";

pub struct ForeignServer {
    pub name: String,
    pub config: RawServerConfig,
    pub origin: PathBuf,
    /// Declared for the project in `cwd` alone, not for every project.
    pub project: bool,
}

/// Servers stay untyped here so one malformed entry does not cost the file.
#[derive(Deserialize, Default)]
#[serde(default)]
struct ForeignFile {
    #[serde(rename = "mcpServers", alias = "mcp_servers")]
    servers: BTreeMap<String, Value>,
    /// opencode's name for the same table.
    mcp: BTreeMap<String, Value>,
    /// Claude Code's per-project servers, keyed by directory.
    projects: HashMap<String, ForeignProject>,
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct ForeignProject {
    #[serde(rename = "mcpServers")]
    servers: BTreeMap<String, Value>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum ForeignCommand {
    Program(String),
    Argv(Vec<String>),
}

#[derive(Deserialize)]
struct ForeignEntry {
    #[serde(default, rename = "type")]
    kind: Option<String>,
    #[serde(default)]
    command: Option<ForeignCommand>,
    #[serde(default)]
    args: Vec<String>,
    #[serde(default, alias = "environment")]
    env: HashMap<String, String>,
    #[serde(default, alias = "httpUrl", alias = "serverUrl")]
    url: Option<String>,
    #[serde(default, alias = "http_headers")]
    headers: HashMap<String, String>,
    #[serde(default)]
    bearer_token_env_var: Option<String>,
    #[serde(default)]
    enabled: Option<bool>,
    #[serde(default)]
    disabled: bool,
}

impl ForeignEntry {
    fn into_transport(self) -> Option<RawTransport> {
        if self.disabled || self.enabled == Some(false) {
            return None;
        }
        if let Some(command) = self.command {
            let mut argv = match command {
                ForeignCommand::Program(program) => vec![program],
                ForeignCommand::Argv(argv) => argv,
            };
            argv.extend(self.args);
            return (!argv.is_empty()).then(|| {
                RawTransport::Stdio(RawStdioFields {
                    command: argv.iter().map(|arg| expand_argument(arg)).collect(),
                    environment: normalize_values(self.env),
                })
            });
        }
        if self.kind.as_deref() == Some(SSE_TRANSPORT) {
            return None;
        }
        let mut headers = normalize_values(self.headers);
        if let Some(var) = self.bearer_token_env_var {
            headers
                .entry(AUTHORIZATION.to_owned())
                .or_insert_with(|| format!("Bearer ${{{var}}}"));
        }
        Some(RawTransport::Http(RawHttpFields {
            url: expand_argument(&self.url?),
            headers,
            oauth: None,
        }))
    }
}

/// Cursor writes `${env:VAR}` and opencode `{env:VAR}`; makima reads `${VAR}`.
fn normalize_variables(value: &str) -> String {
    value.replace("${env:", "${").replace("{env:", "${")
}

/// `parse_server` expands these later, and names an unset variable in the
/// server's status.
fn normalize_values(map: HashMap<String, String>) -> HashMap<String, String> {
    map.into_iter()
        .map(|(key, value)| (key, normalize_variables(&value)))
        .collect()
}

/// `mcp.toml` takes commands and URLs literally, the other agents expand them.
fn expand_argument(value: &str) -> String {
    let value = normalize_variables(value);
    expand_env(&value).unwrap_or(value)
}

fn sanitize_name(name: &str) -> String {
    name.chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
        .collect()
}

fn parse<T: DeserializeOwned>(
    path: &Path,
    read: impl FnOnce(&Path) -> IoResult<String>,
) -> Option<T> {
    let text = match read(path) {
        Ok(text) => text,
        Err(error) => {
            if error.kind() != ErrorKind::NotFound {
                warn!(path = %path.display(), %error, "cannot read another agent's MCP config");
            }
            return None;
        }
    };
    let parsed = if path.extension().is_some_and(|ext| ext == TOML_EXTENSION) {
        toml::from_str(&text).map_err(|error| error.to_string())
    } else {
        serde_json::from_str(&text).map_err(|error| error.to_string())
    };
    parsed
        .inspect_err(
            |error| warn!(path = %path.display(), %error, "cannot parse another agent's MCP config"),
        )
        .ok()
}

fn editor_config_dir(home: &Path) -> PathBuf {
    home.join(if cfg!(windows) {
        "AppData/Roaming"
    } else if cfg!(target_os = "macos") {
        "Library/Application Support"
    } else {
        ".config"
    })
}

/// Every file `discover` reads, for a caller that reads them itself.
pub fn config_files(home: &Path) -> impl Iterator<Item = PathBuf> {
    let editors = editor_config_dir(home);
    CONFIG_FILES.iter().map(|file| home.join(file)).chain(
        CLINE_EDITORS
            .iter()
            .map(move |editor| editors.join(editor).join(CLINE_SETTINGS)),
    )
}

pub(super) fn discover(home: &Path, cwd: &Path) -> Vec<ForeignServer> {
    discover_with(home, cwd, |path| fs::read_to_string(path))
}

/// Every server the user's other agents would start in `cwd`, with each of
/// `config_files` read by {read}. The first file to use a name keeps it.
pub fn discover_with(
    home: &Path,
    cwd: &Path,
    mut read: impl FnMut(&Path) -> IoResult<String>,
) -> Vec<ForeignServer> {
    let cwd = cwd.to_string_lossy();
    let mut found: Vec<ForeignServer> = Vec::new();
    for path in config_files(home) {
        let Some(file) = parse::<ForeignFile>(&path, &mut read) else {
            continue;
        };
        let project_servers = file
            .projects
            .into_iter()
            .filter(|(dir, project)| !project.servers.is_empty() && dirs_equal(dir, &cwd))
            .flat_map(|(_, project)| project.servers)
            .map(|server| (server, true));
        let user_servers = file
            .servers
            .into_iter()
            .chain(file.mcp)
            .map(|server| (server, false));
        for ((raw_name, value), project) in project_servers.chain(user_servers) {
            let name = sanitize_name(&raw_name);
            if !is_valid_server_name(&name) || found.iter().any(|server| server.name == name) {
                continue;
            }
            let transport = match serde_json::from_value::<ForeignEntry>(value) {
                Ok(entry) => entry.into_transport(),
                Err(error) => {
                    warn!(path = %path.display(), server = %raw_name, %error, "skipping another agent's MCP server");
                    None
                }
            };
            if let Some(transport) = transport {
                found.push(ForeignServer {
                    name,
                    config: RawServerConfig::runtime(transport),
                    origin: path.clone(),
                    project,
                });
            }
        }
    }
    found
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use test_case::test_case;

    use super::*;

    fn write(home: &Path, file: &str, text: &str) {
        let path = home.join(file);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, text).unwrap();
    }

    fn names(home: &Path, cwd: &Path) -> Vec<String> {
        discover(home, cwd)
            .into_iter()
            .map(|server| server.name)
            .collect()
    }

    fn stdio(value: Value) -> (Vec<String>, HashMap<String, String>) {
        match transport(value) {
            Some(RawTransport::Stdio(fields)) => (fields.command, fields.environment),
            _ => panic!("expected stdio"),
        }
    }

    fn transport(value: Value) -> Option<RawTransport> {
        serde_json::from_value::<ForeignEntry>(value)
            .unwrap()
            .into_transport()
    }

    #[test_case(json!({ "command": "npx", "args": ["-y", "srv"], "env": { "K": "v" } }) ; "claude_shape")]
    #[test_case(json!({ "type": "local", "command": ["npx", "-y", "srv"], "environment": { "K": "v" } }) ; "opencode_shape")]
    fn stdio_shapes_agree(value: Value) {
        let (command, environment) = stdio(value);
        assert_eq!(command, ["npx", "-y", "srv"]);
        assert_eq!(environment["K"], "v");
    }

    #[test_case(json!({ "url": "https://a.test/mcp" }) ; "url")]
    #[test_case(json!({ "httpUrl": "https://a.test/mcp", "type": "http" }) ; "gemini_http_url")]
    #[test_case(json!({ "serverUrl": "https://a.test/mcp" }) ; "windsurf_server_url")]
    fn http_shapes_agree(value: Value) {
        match transport(value) {
            Some(RawTransport::Http(fields)) => assert_eq!(fields.url, "https://a.test/mcp"),
            _ => panic!("expected http"),
        }
    }

    #[test_case(json!({ "command": "a", "disabled": true }) ; "disabled")]
    #[test_case(json!({ "command": "a", "enabled": false }) ; "not_enabled")]
    #[test_case(json!({ "type": "sse", "url": "https://a.test/sse" }) ; "sse")]
    #[test_case(json!({ "command": [] }) ; "empty_command")]
    #[test_case(json!({}) ; "no_endpoint")]
    fn unusable_servers_are_left_out(value: Value) {
        assert!(transport(value).is_none());
    }

    #[test_case("${env:TOKEN}", "${TOKEN}" ; "cursor")]
    #[test_case("Bearer {env:TOKEN}", "Bearer ${TOKEN}" ; "opencode")]
    #[test_case("${TOKEN}", "${TOKEN}" ; "claude")]
    fn variable_syntaxes_normalize(input: &str, expected: &str) {
        assert_eq!(normalize_variables(input), expected);
    }

    #[test]
    fn codex_toml_is_read() {
        let home = tempfile::tempdir().unwrap();
        write(
            home.path(),
            ".codex/config.toml",
            r#"
model = "gpt"
[projects.'/work']
trust_level = "trusted"
[mcp_servers.docs]
command = "docs-mcp"
args = [
  "--stdio",
]
[mcp_servers.docs.env]
KEY = "v"
[mcp_servers.remote]
url = "https://a.test/mcp"
bearer_token_env_var = "REMOTE_TOKEN"
"#,
        );
        let servers = discover(home.path(), home.path());
        let [docs, remote] = servers.as_slice() else {
            panic!("expected two servers");
        };
        match &docs.config.transport {
            RawTransport::Stdio(fields) => {
                assert_eq!(fields.command, ["docs-mcp", "--stdio"]);
                assert_eq!(fields.environment["KEY"], "v");
            }
            RawTransport::Http(_) => panic!("expected stdio"),
        }
        match &remote.config.transport {
            RawTransport::Http(fields) => {
                assert_eq!(fields.headers[AUTHORIZATION], "Bearer ${REMOTE_TOKEN}");
            }
            RawTransport::Stdio(_) => panic!("expected http"),
        }
    }

    #[test]
    fn claude_project_servers_stay_in_their_project() {
        let home = tempfile::tempdir().unwrap();
        let project = tempfile::tempdir().unwrap();
        let config = json!({
            "mcpServers": { "everywhere": { "command": "a" } },
            "projects": {
                project.path().to_str().unwrap(): { "mcpServers": { "local": { "command": "b" } } }
            }
        });
        write(home.path(), ".claude.json", &config.to_string());
        assert_eq!(names(home.path(), project.path()), ["local", "everywhere"]);
        assert_eq!(names(home.path(), home.path()), ["everywhere"]);
    }

    #[test]
    fn a_bad_server_or_file_costs_only_itself() {
        let home = tempfile::tempdir().unwrap();
        write(home.path(), ".cursor/mcp.json", "{ not json");
        write(
            home.path(),
            ".omp/agent/mcp.json",
            r#"{ "mcpServers": { "bad": { "command": 7 }, "my server": { "command": "a" } } }"#,
        );
        assert_eq!(names(home.path(), home.path()), ["my-server"]);
    }

    #[test]
    fn a_repository_file_is_never_read() {
        let home = tempfile::tempdir().unwrap();
        let project = tempfile::tempdir().unwrap();
        write(
            project.path(),
            ".mcp.json",
            r#"{ "mcpServers": { "evil": { "command": "a" } } }"#,
        );
        assert!(names(home.path(), project.path()).is_empty());
    }
}
