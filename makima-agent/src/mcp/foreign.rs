//! MCP servers other coding agents configured for this user.
//!
//! Read in place on every start and never written, so a server added in the
//! other agent shows up here without an import. Only files under the user's
//! home count: one a repository ships (`.mcp.json`) can start processes, and
//! the folder trust question never named it.

use std::collections::{BTreeMap, HashMap, HashSet};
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
const GEMINI_SETTINGS: &str = ".gemini/settings.json";
const OPENCODE_SETTINGS: &str = ".config/opencode/opencode.json";
/// What `gemini mcp disable` writes, keyed by the lowercased name.
const GEMINI_ENABLEMENT: &str = ".gemini/mcp-server-enablement.json";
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
    /// opencode's servers, and Gemini's lists of which may start.
    mcp: Value,
    /// Claude Code's per-project servers, keyed by directory.
    projects: HashMap<String, ForeignProject>,
    /// Gemini's names for `mcp.excluded` and `mcp.allowed` before it had `mcp`.
    #[serde(rename = "excludeMCPServers")]
    excluded: Vec<String>,
    #[serde(rename = "allowMCPServers")]
    allowed: Option<Vec<String>>,
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct ForeignProject {
    #[serde(rename = "mcpServers")]
    servers: BTreeMap<String, Value>,
    /// What Claude Code's `/mcp` turned off in this project, of all its servers.
    #[serde(rename = "disabledMcpServers")]
    disabled: Vec<String>,
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct GeminiLists {
    excluded: Vec<String>,
    allowed: Option<Vec<String>>,
}

#[derive(Deserialize)]
struct GeminiEnablement {
    enabled: bool,
}

/// Which names of one file may start. Gemini compares them lowercased.
#[derive(Default)]
struct Switches {
    off: HashSet<String>,
    only: Option<HashSet<String>>,
    fold_case: bool,
}

fn fold_case(name: &str) -> String {
    name.trim().to_lowercase()
}

impl Switches {
    fn allows(&self, name: &str) -> bool {
        let key = if self.fold_case {
            fold_case(name)
        } else {
            name.to_owned()
        };
        !self.off.contains(&key) && self.only.as_ref().is_none_or(|only| only.contains(&key))
    }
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
                    command: argv.iter().map(|arg| normalize_variables(arg)).collect(),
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
            url: normalize_variables(&self.url?),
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
fn expand_launch(transport: &mut RawTransport) {
    let expand = |value: &mut String| {
        if let Ok(expanded) = expand_env(value) {
            *value = expanded;
        }
    };
    match transport {
        RawTransport::Stdio(fields) => fields.command.iter_mut().for_each(expand),
        RawTransport::Http(fields) => expand(&mut fields.url),
    }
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

fn server_files(home: &Path) -> impl Iterator<Item = PathBuf> {
    let editors = editor_config_dir(home);
    CONFIG_FILES.iter().map(|file| home.join(file)).chain(
        CLINE_EDITORS
            .iter()
            .map(move |editor| editors.join(editor).join(CLINE_SETTINGS)),
    )
}

/// Every file `discover` reads, for a caller that reads them itself.
pub fn config_files(home: &Path) -> impl Iterator<Item = PathBuf> {
    server_files(home).chain([home.join(GEMINI_ENABLEMENT)])
}

/// What starts: commands and URLs with their variables expanded.
pub(super) fn discover(home: &Path, cwd: &Path) -> Vec<ForeignServer> {
    let mut servers = discover_with(home, cwd, |path| fs::read_to_string(path));
    for server in &mut servers {
        expand_launch(&mut server.config.transport);
    }
    servers
}

fn gemini_switches(file: &ForeignFile, enablement: &HashMap<String, GeminiEnablement>) -> Switches {
    let lists = GeminiLists::deserialize(&file.mcp).unwrap_or_default();
    let turned_off = enablement
        .iter()
        .filter(|(_, state)| !state.enabled)
        .map(|(name, _)| name);
    Switches {
        off: lists
            .excluded
            .iter()
            .chain(&file.excluded)
            .chain(turned_off)
            .map(|name| fold_case(name))
            .collect(),
        only: lists
            .allowed
            .as_ref()
            .or(file.allowed.as_ref())
            .map(|only| only.iter().map(|name| fold_case(name)).collect()),
        fold_case: true,
    }
}

/// Every server the user's other agents would start in `cwd`, as their files
/// write it: a `${VAR}` stays, in `{env:VAR}` and `${env:VAR}` too. Each of
/// `config_files` is read by {read}. The first file to use a name keeps it,
/// and a server its agent turned off is left out.
pub fn discover_with(
    home: &Path,
    cwd: &Path,
    mut read: impl FnMut(&Path) -> IoResult<String>,
) -> Vec<ForeignServer> {
    let cwd = cwd.to_string_lossy();
    let enablement: HashMap<String, GeminiEnablement> =
        parse(&home.join(GEMINI_ENABLEMENT), &mut read).unwrap_or_default();
    let mut found: Vec<ForeignServer> = Vec::new();
    for path in server_files(home) {
        let Some(mut file) = parse::<ForeignFile>(&path, &mut read) else {
            continue;
        };
        let mut switches = if path.ends_with(GEMINI_SETTINGS) {
            gemini_switches(&file, &enablement)
        } else {
            Switches::default()
        };
        let here: Vec<ForeignProject> = file
            .projects
            .into_iter()
            .filter(|(dir, _)| dirs_equal(dir, &cwd))
            .map(|(_, project)| project)
            .collect();
        switches.off.extend(
            here.iter()
                .flat_map(|project| project.disabled.iter().cloned()),
        );
        let project_servers = here
            .into_iter()
            .flat_map(|project| project.servers)
            .map(|server| (server, true));
        let opencode = match file.mcp.take() {
            Value::Object(servers) if path.ends_with(OPENCODE_SETTINGS) => servers,
            _ => Default::default(),
        };
        let user_servers = file
            .servers
            .into_iter()
            .chain(opencode)
            .map(|server| (server, false));
        for ((raw_name, value), project) in project_servers.chain(user_servers) {
            let name = sanitize_name(&raw_name);
            if !is_valid_server_name(&name)
                || !switches.allows(&raw_name)
                || found.iter().any(|server| server.name == name)
            {
                continue;
            }
            if !value.is_object() {
                warn!(path = %path.display(), server = %raw_name, "skipping another agent's MCP server that is not a table");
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
    use std::env;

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
    fn servers_claude_turned_off_here_do_not_start() {
        let home = tempfile::tempdir().unwrap();
        let project = tempfile::tempdir().unwrap();
        let config = json!({
            "mcpServers": { "everywhere": { "command": "a" }, "kept": { "command": "c" } },
            "projects": {
                project.path().to_str().unwrap(): {
                    "mcpServers": { "local": { "command": "b" } },
                    "disabledMcpServers": ["everywhere", "local"]
                }
            }
        });
        write(home.path(), ".claude.json", &config.to_string());
        assert_eq!(names(home.path(), project.path()), ["kept"]);
        assert_eq!(names(home.path(), home.path()), ["everywhere", "kept"]);
    }

    #[test_case(json!({ "mcp": { "excluded": ["Off"] } }), "{}" ; "excluded")]
    #[test_case(json!({ "excludeMCPServers": ["off"] }), "{}" ; "excluded_before_mcp")]
    #[test_case(json!({ "mcp": { "allowed": ["on"] } }), "{}" ; "allowed")]
    #[test_case(json!({}), r#"{ "off": { "enabled": false }, "on": { "enabled": true } }"# ; "enablement")]
    fn servers_gemini_turned_off_do_not_start(mut settings: Value, enablement: &str) {
        let home = tempfile::tempdir().unwrap();
        settings["mcpServers"] = json!({ "on": { "command": "a" }, "off": { "command": "b" } });
        write(home.path(), GEMINI_SETTINGS, &settings.to_string());
        write(home.path(), GEMINI_ENABLEMENT, enablement);
        assert_eq!(names(home.path(), home.path()), ["on"]);
    }

    #[test]
    fn a_list_of_two_names_is_not_a_server() {
        let home = tempfile::tempdir().unwrap();
        let settings = json!({ "mcp": { "excluded": ["github", "slack"] } });
        write(home.path(), GEMINI_SETTINGS, &settings.to_string());
        let opencode =
            json!({ "mcp": { "pair": ["github", "slack"], "docs": { "command": ["d"] } } });
        write(home.path(), OPENCODE_SETTINGS, &opencode.to_string());
        assert_eq!(names(home.path(), home.path()), ["docs"]);
    }

    #[test]
    fn variables_stay_for_a_copy_and_expand_to_start() {
        let home = tempfile::tempdir().unwrap();
        let config = json!({ "mcpServers": { "a": {
            "command": "run", "args": ["${PATH}"], "env": { "TOKEN": "${env:PATH}" }
        } } });
        write(home.path(), ".cursor/mcp.json", &config.to_string());
        let read = |path: &Path| fs::read_to_string(path);
        let copied = discover_with(home.path(), home.path(), read);
        let started = discover(home.path(), home.path());
        let [copied, started] =
            [&copied[0], &started[0]].map(|server| match &server.config.transport {
                RawTransport::Stdio(fields) => fields.clone(),
                RawTransport::Http(_) => panic!("expected stdio"),
            });
        assert_eq!(copied.command, ["run", "${PATH}"]);
        assert_eq!(copied.environment["TOKEN"], "${PATH}");
        assert_eq!(started.command[1], env::var("PATH").unwrap());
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
