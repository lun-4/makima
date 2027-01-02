use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet};
use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::Deserialize;
use toml_edit::{Array, DocumentMut, InlineTable, Item, Table, Value};

use super::error::McpError;
use super::foreign::{self, ForeignServer};
use crate::tools::is_builtin_tool;
use makima_config::locations::{MCP_FILE, existing_global_file, global_config_dir};
use makima_config::{GatedFile, ProjectConfig, expand_env, is_valid_server_name};

const MCP_SECTION: &str = "mcp";
const INHERITED_SECTION: &str = "inherited";
const NO_CONFIG_DIR: &str = "cannot resolve the config dir";
const IMPORTED_COMMENT: &str = "# imported by makima /inherit";
const DEFAULT_TIMEOUT_MS: u64 = 30_000;
pub(super) const MAX_TIMEOUT_MS: u64 = 300_000;

#[derive(Debug, Clone)]
pub enum McpConfigError {
    Read { path: PathBuf, error: String },
    Parse { path: PathBuf, error: String },
}

/// Generates a compacted but still human-meaningful version of a path.
fn compact_path(path: &Path, base_path: &Path) -> String {
    let mut path_string = path.to_string_lossy().into_owned();

    if let Ok(stripped) = path.strip_prefix(base_path) {
        path_string = format!(".{}{}", std::path::MAIN_SEPARATOR, stripped.display());
    };
    if !path_string.starts_with('.')
        && let Some(home) = makima_storage::paths::home()
        && let Ok(stripped) = path.strip_prefix(&home)
    {
        path_string = format!("~{}{}", std::path::MAIN_SEPARATOR, stripped.display());
    };

    path_string
}

/// Wraps a `Vec` of `McpConfigError`s for compact display.
#[derive(Clone, Debug)]
pub struct McpConfigErrors {
    errors: Vec<McpConfigError>,
    initial_wd: PathBuf,
}

impl McpConfigErrors {
    pub fn new(working_directory: PathBuf) -> Self {
        McpConfigErrors {
            errors: Vec::new(),
            initial_wd: working_directory,
        }
    }

    fn add_error(&mut self, e: McpConfigError) {
        self.errors.push(e);
    }

    pub fn is_empty(&self) -> bool {
        self.errors.is_empty()
    }
}

impl std::fmt::Display for McpConfigErrors {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut shown = self
            .errors
            .iter()
            .take(2)
            .map(|e: &McpConfigError| match e {
                McpConfigError::Read { path, .. } => {
                    format!("failed to read {}", compact_path(path, &self.initial_wd))
                }
                McpConfigError::Parse { path, .. } => {
                    format!("failed to parse {}", compact_path(path, &self.initial_wd))
                }
            });
        if let Some(first) = shown.next() {
            write!(f, "{}", first)?;
            for rest in shown {
                write!(f, "; {}", rest)?;
            }
        }
        let hidden = self.errors.len().saturating_sub(2);
        if hidden > 0 {
            write!(f, "; ... ({} more)", hidden)?;
        }
        Ok(())
    }
}

fn default_true() -> bool {
    true
}

fn default_timeout() -> u64 {
    DEFAULT_TIMEOUT_MS
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum McpServerStatus {
    Connecting,
    Running,
    Disabled,
    Failed(String),
    NeedsAuth { url: Option<String> },
}

impl McpServerStatus {
    pub fn is_active(&self) -> bool {
        matches!(self, Self::Running | Self::Connecting)
    }
}

#[derive(Clone, Debug)]
pub struct McpServerInfo {
    pub name: String,
    pub transport_kind: &'static str,
    pub tool_count: usize,
    pub prompt_count: usize,
    pub status: McpServerStatus,
    pub config_path: PathBuf,
    /// Another agent's config declares it, not `mcp.toml`.
    pub inherited: bool,
    pub url: Option<String>,
    pub oauth: Option<OauthClientConfig>,
}

#[derive(Deserialize, Default)]
pub struct McpConfig {
    /// Defer tools behind `tool_search` only when more than this many
    /// non-`always_load` tools exist. `None` means the built-in default;
    /// 0 always defers, a large value disables deferral.
    #[serde(default)]
    pub defer_tools: Option<usize>,
    #[serde(default)]
    pub mcp: HashMap<String, RawServerConfig>,
    /// `/mcp` choices about inherited servers, kept here because the files
    /// that declare them are never written.
    #[serde(default, rename = "inherited")]
    pub inherited_toggles: HashMap<String, InheritedToggle>,
    #[serde(skip)]
    pub origins: HashMap<String, PathBuf>,
    /// Names in `mcp` that came from another agent's config.
    #[serde(skip)]
    pub inherited: HashSet<String>,
}

#[derive(Deserialize)]
pub struct InheritedToggle {
    pub enabled: bool,
}

#[derive(Deserialize, Clone)]
pub struct RawServerConfig {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_timeout")]
    pub timeout: u64,
    #[serde(default)]
    pub always_load: bool,
    #[serde(flatten)]
    pub transport: RawTransport,
}

impl RawServerConfig {
    /// Server declared at runtime instead of in `mcp.toml`.
    pub(super) fn runtime(transport: RawTransport) -> Self {
        Self {
            enabled: true,
            timeout: DEFAULT_TIMEOUT_MS,
            always_load: false,
            transport,
        }
    }
}

#[derive(Deserialize, Clone)]
#[serde(untagged)]
pub enum RawTransport {
    Stdio(RawStdioFields),
    Http(RawHttpFields),
}

#[derive(Deserialize, Clone)]
pub struct RawStdioFields {
    pub command: Vec<String>,
    #[serde(default)]
    pub environment: HashMap<String, String>,
}

#[derive(Deserialize, Clone)]
pub struct RawHttpFields {
    pub url: String,
    #[serde(default)]
    pub headers: HashMap<String, String>,
    #[serde(default)]
    pub oauth: Option<OauthClientConfig>,
}

#[derive(Clone, Debug)]
pub struct ServerConfig {
    pub name: String,
    pub timeout: Duration,
    /// Skip deferral: every tool from this server enters the context upfront
    /// instead of being discoverable through `tool_search`.
    pub always_load: bool,
    pub transport: Transport,
}

/// Static OAuth client used when the server has no registration endpoint.
#[derive(Deserialize, Clone, Debug)]
pub struct OauthClientConfig {
    pub client_id: String,
    #[serde(default)]
    pub client_secret: Option<String>,
    /// Fixed loopback port so the redirect URI can be pre-registered.
    #[serde(default)]
    pub callback_port: Option<u16>,
    /// Loopback path of the redirect URI (defaults to `/mcp/oauth/callback`).
    #[serde(default)]
    pub callback_path: Option<String>,
    /// Loopback hostname of the redirect URI (defaults to `127.0.0.1`).
    #[serde(default)]
    pub callback_hostname: Option<String>,
}

#[derive(Clone, Debug)]
pub enum Transport {
    Stdio {
        program: String,
        args: Vec<String>,
        environment: HashMap<String, String>,
    },
    Http {
        url: String,
        headers: HashMap<String, String>,
        oauth: Option<OauthClientConfig>,
    },
}

pub(super) use makima_config::is_valid_wire_name as is_valid_tool_name;

impl McpConfig {
    pub fn is_empty(&self) -> bool {
        self.mcp.is_empty()
    }

    pub fn preliminary_infos(&self, disabled: &[String]) -> Vec<McpServerInfo> {
        self.mcp
            .iter()
            .map(|(name, raw)| {
                let status = if !raw.enabled || disabled.contains(name) {
                    McpServerStatus::Disabled
                } else {
                    McpServerStatus::Connecting
                };
                McpServerInfo {
                    name: name.clone(),
                    transport_kind: transport_kind(&raw.transport),
                    tool_count: 0,
                    prompt_count: 0,
                    status,
                    config_path: self.origins.get(name).cloned().unwrap_or_default(),
                    inherited: self.inherited.contains(name),
                    url: match &raw.transport {
                        RawTransport::Http(h) => Some(h.url.clone()),
                        _ => None,
                    },
                    oauth: match &raw.transport {
                        RawTransport::Http(h) => h.oauth.clone(),
                        _ => None,
                    },
                }
            })
            .collect()
    }
}

/// Erroring (not dropping) surfaces the variable name in the server's status
/// instead of an untraceable 401 later.
fn expand_map(
    server: &str,
    kind: &str,
    map: HashMap<String, String>,
) -> Result<HashMap<String, String>, McpError> {
    map.into_iter()
        .map(|(key, value)| {
            let expanded = expand_env(&value).map_err(|var| {
                McpError::Config(format!(
                    "server '{server}' {kind} '{key}': environment variable '{var}' is unset or empty"
                ))
            })?;
            Ok((key, expanded))
        })
        .collect()
}

pub fn parse_server(name: String, server: RawServerConfig) -> Result<ServerConfig, McpError> {
    if !is_valid_server_name(&name) {
        return Err(McpError::Config(format!(
            "server name '{name}' must be ASCII alphanumeric + hyphens"
        )));
    }
    if is_builtin_tool(&name) {
        return Err(McpError::Config(format!(
            "server name '{name}' conflicts with built-in tool"
        )));
    }
    if server.timeout == 0 || server.timeout > MAX_TIMEOUT_MS {
        return Err(McpError::Config(format!(
            "server '{name}' timeout must be 1..={MAX_TIMEOUT_MS}"
        )));
    }
    let transport = match server.transport {
        RawTransport::Stdio(cfg) => {
            let mut cmd = cfg.command.into_iter();
            let program = cmd
                .next()
                .ok_or_else(|| McpError::Config(format!("server '{name}' has empty command")))?;
            Transport::Stdio {
                program,
                args: cmd.collect(),
                environment: expand_map(&name, "environment", cfg.environment)?,
            }
        }
        RawTransport::Http(cfg) => {
            if !cfg.url.starts_with("http://") && !cfg.url.starts_with("https://") {
                return Err(McpError::Config(format!(
                    "server '{name}' url must start with http:// or https://"
                )));
            }
            if let Some(path) = &cfg.oauth.as_ref().and_then(|o| o.callback_path.as_ref())
                && (path.is_empty() || !path.starts_with('/'))
            {
                return Err(McpError::Config(format!(
                    "server '{name}' oauth.callback_path must start with '/'"
                )));
            }
            Transport::Http {
                url: cfg.url,
                headers: expand_map(&name, "header", cfg.headers)?,
                oauth: cfg.oauth,
            }
        }
    };
    Ok(ServerConfig {
        name,
        timeout: Duration::from_millis(server.timeout),
        always_load: server.always_load,
        transport,
    })
}

pub fn transport_kind(raw: &RawTransport) -> &'static str {
    match raw {
        RawTransport::Stdio(_) => "stdio",
        RawTransport::Http(_) => "http",
    }
}

/// Call order is precedence: the caller merges global first, project last,
/// so a project's servers and `defer_tools` beat the global ones.
fn merge_config(merged: &mut McpConfig, errors: &mut McpConfigErrors, path: &Path) {
    match read_config(path) {
        Ok(None) => {}
        Ok(Some(cfg)) => {
            tracing::info!(
                path = %path.display(),
                servers = cfg.mcp.len(),
                "loaded mcp config"
            );
            for name in cfg.mcp.keys() {
                merged.origins.insert(name.clone(), path.to_path_buf());
            }
            merged.defer_tools = cfg.defer_tools.or(merged.defer_tools);
            merged.inherited_toggles.extend(cfg.inherited_toggles);
            merged.mcp.extend(cfg.mcp);
        }
        Err(e) => errors.add_error(e),
    }
}

/// {inherit} is `plugins.inherit.mcp`: also take the servers of the user's
/// other coding agents.
pub fn load_config(
    cwd: &Path,
    project_config: ProjectConfig,
    inherit: bool,
) -> (McpConfig, McpConfigErrors) {
    let home = inherit.then(makima_storage::paths::home).flatten();
    load_config_with(
        cwd,
        existing_global_file(MCP_FILE).as_deref(),
        project_config,
        home.as_deref(),
    )
}

fn load_config_with(
    cwd: &Path,
    global_path: Option<&Path>,
    project_config: ProjectConfig,
    inherit_from: Option<&Path>,
) -> (McpConfig, McpConfigErrors) {
    let (mut config, errors) = load_config_inner(cwd, global_path, project_config);
    if let Some(home) = inherit_from {
        merge_inherited(&mut config, foreign::discover(home, cwd));
    }
    (config, errors)
}

/// Makima's own config wins on name, so an inherited server can never swap out
/// credentials the user configured here.
fn merge_inherited(config: &mut McpConfig, servers: Vec<ForeignServer>) {
    for ForeignServer {
        name,
        config: mut server,
        origin,
        ..
    } in servers
    {
        let Entry::Vacant(slot) = config.mcp.entry(name) else {
            continue;
        };
        let name = slot.key().clone();
        server.enabled = config
            .inherited_toggles
            .get(&name)
            .is_none_or(|toggle| toggle.enabled);
        tracing::info!(server = %name, origin = %origin.display(), enabled = server.enabled, "inherited MCP server");
        slot.insert(server);
        config.origins.insert(name.clone(), origin);
        config.inherited.insert(name);
    }
}

fn load_config_inner(
    cwd: &Path,
    global_path: Option<&Path>,
    project_config: ProjectConfig,
) -> (McpConfig, McpConfigErrors) {
    let mut merged = McpConfig::default();
    let mut errors = McpConfigErrors::new(cwd.to_path_buf());

    if let Some(global_path) = global_path {
        merge_config(&mut merged, &mut errors, global_path);
    }
    if let Some(project_path) = project_config.gated_path(GatedFile::Mcp) {
        merge_config(&mut merged, &mut errors, &project_path);
    }
    (merged, errors)
}

pub fn persist_enabled(
    config_path: &Path,
    server_name: &str,
    enabled: bool,
) -> Result<(), McpError> {
    write_enabled(config_path, MCP_SECTION, server_name, enabled)
}

/// The choice goes to the global `mcp.toml`: the file that declares the server
/// belongs to another agent.
pub fn persist_inherited_enabled(server_name: &str, enabled: bool) -> Result<(), McpError> {
    let dir = global_config_dir().ok_or_else(|| McpError::Config(NO_CONFIG_DIR.into()))?;
    write_enabled(&dir.join(MCP_FILE), INHERITED_SECTION, server_name, enabled)
}

fn write_enabled(
    config_path: &Path,
    section: &str,
    server_name: &str,
    enabled: bool,
) -> Result<(), McpError> {
    let content = match fs::read_to_string(config_path) {
        Ok(content) => content,
        Err(error) if error.kind() == ErrorKind::NotFound => String::new(),
        Err(error) => {
            return Err(McpError::Config(format!(
                "cannot read {}: {error}",
                config_path.display()
            )));
        }
    };
    let mut doc: DocumentMut = content
        .parse()
        .map_err(|e| McpError::Config(format!("failed to parse {}: {e}", config_path.display())))?;

    let servers = doc
        .entry(section)
        .or_insert_with(|| toml_edit::Item::Table(toml_edit::Table::new()));
    let server = servers
        .as_table_like_mut()
        .ok_or_else(|| McpError::Config(format!("[{section}] is not a table")))?
        .entry(server_name)
        .or_insert_with(|| toml_edit::Item::Table(toml_edit::Table::new()));
    server
        .as_table_like_mut()
        .ok_or_else(|| McpError::Config(format!("[{section}.{server_name}] is not a table")))?;
    server["enabled"] = toml_edit::value(enabled);

    if let Some(parent) = config_path.parent() {
        fs::create_dir_all(parent)
            .map_err(|e| McpError::Config(format!("cannot create dir: {e}")))?;
    }
    fs::write(config_path, doc.to_string())
        .map_err(|e| McpError::Config(format!("cannot write {}: {e}", config_path.display())))?;
    Ok(())
}

fn parse_document(text: &str) -> Result<DocumentMut, McpError> {
    text.parse()
        .map_err(|error| McpError::Config(format!("not valid TOML: {error}")))
}

/// The servers `[mcp]` of {text} declares, however the file writes them.
pub fn declared_servers(text: &str) -> Result<Vec<String>, McpError> {
    let doc = parse_document(text)?;
    Ok(doc
        .get(MCP_SECTION)
        .and_then(Item::as_table_like)
        .map(|servers| servers.iter().map(|(name, _)| name.to_owned()).collect())
        .unwrap_or_default())
}

fn string_table(values: &HashMap<String, String>) -> InlineTable {
    let mut sorted: Vec<_> = values.iter().collect();
    sorted.sort();
    sorted
        .into_iter()
        .map(|(key, value)| (key.as_str(), Value::from(value.as_str())))
        .collect()
}

/// {text} with each of {servers} it does not declare yet added under `[mcp]`,
/// and the names that were added. What is there stays as it was.
pub fn add_servers(
    text: &str,
    servers: &[(String, RawTransport)],
) -> Result<(String, Vec<String>), McpError> {
    let mut doc = parse_document(text)?;
    let section = doc.entry(MCP_SECTION).or_insert_with(|| {
        let mut table = Table::new();
        table.set_implicit(true);
        Item::Table(table)
    });
    let declared = section
        .as_table_like_mut()
        .ok_or_else(|| McpError::Config(format!("[{MCP_SECTION}] is not a table")))?;
    let mut added = Vec::new();
    for (name, transport) in servers {
        if declared.contains_key(name) {
            continue;
        }
        let mut table = Table::new();
        table
            .decor_mut()
            .set_prefix(format!("\n{IMPORTED_COMMENT}\n"));
        match transport {
            RawTransport::Stdio(fields) => {
                table.insert(
                    "command",
                    toml_edit::value(Array::from_iter(&fields.command)),
                );
                if !fields.environment.is_empty() {
                    table.insert(
                        "environment",
                        toml_edit::value(string_table(&fields.environment)),
                    );
                }
            }
            RawTransport::Http(fields) => {
                table.insert("url", toml_edit::value(&fields.url));
                if !fields.headers.is_empty() {
                    table.insert("headers", toml_edit::value(string_table(&fields.headers)));
                }
            }
        }
        declared.insert(name, Item::Table(table));
        added.push(name.clone());
    }
    let text = doc.to_string();
    toml::from_str::<McpConfig>(&text)
        .map_err(|error| McpError::Config(format!("the merged file would not load: {error}")))?;
    Ok((text, added))
}

fn read_config(path: &Path) -> Result<Option<McpConfig>, McpConfigError> {
    let content = match fs::read_to_string(path) {
        Ok(c) => c,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            tracing::info!(
                path = %path.display(),
                "no mcp config to read"
            );
            return Ok(None);
        }
        Err(e) => {
            tracing::error!(
                path = %path.display(),
                error = %e,
                "failed to read mcp config"
            );
            return Err(McpConfigError::Read {
                path: path.into(),
                error: e.to_string(),
            });
        }
    };
    toml::from_str(&content)
        .inspect_err(|e| {
            tracing::warn!(
                path = %path.display(),
                error = %e,
                "failed to parse mcp config")
        })
        .map_err(|e| McpConfigError::Parse {
            path: path.into(),
            error: e.to_string(),
        })
        .map(Some)
}

#[cfg(test)]
mod tests {
    use super::*;
    use test_case::test_case;

    const WINDOWS_ENV_KEY: &str = "ProgramFiles(x86)";
    const UNSET_HEADER_VAR: &str = "MAKIMA_TEST_MCP_UNSET_84421";
    const EMPTY_HEADER_VAR: &str = "MAKIMA_TEST_MCP_EMPTY_84421";
    const OAUTH_URL: &str = "https://mcp.acme.example.com/mcp";
    const OAUTH_CLIENT: &str = "acme-client";
    const VALID_SERVER: &str = "valid";
    const READ_ERROR: &str = "read_error";
    const PARSE_ERROR: &str = "parse_error";
    const LOADED: &str = "loaded";

    fn stdio_raw(cmd: &[&str]) -> RawServerConfig {
        RawServerConfig {
            enabled: true,
            timeout: DEFAULT_TIMEOUT_MS,
            always_load: false,
            transport: RawTransport::Stdio(RawStdioFields {
                command: cmd.iter().map(|s| s.to_string()).collect(),
                environment: HashMap::new(),
            }),
        }
    }

    fn http_raw(url: &str) -> RawServerConfig {
        RawServerConfig {
            enabled: true,
            timeout: DEFAULT_TIMEOUT_MS,
            always_load: false,
            transport: RawTransport::Http(RawHttpFields {
                url: url.to_string(),
                headers: HashMap::new(),
                oauth: None,
            }),
        }
    }

    #[test_case("srv",       stdio_raw(&[]),            "empty command"        ; "empty_command")]
    #[test_case("bash",      stdio_raw(&["echo"]),      "conflicts with built-in" ; "builtin_name_collision")]
    #[test_case("bad name!", stdio_raw(&["echo"]),      "ASCII alphanumeric"   ; "invalid_server_name")]
    #[test_case("srv",       http_raw("ftp://bad.com"), "http://"              ; "invalid_http_url")]
    fn parse_server_rejects(name: &str, cfg: RawServerConfig, expected_msg: &str) {
        let err = parse_server(name.into(), cfg).unwrap_err();
        assert!(err.to_string().contains(expected_msg), "got: {err}");
    }

    /// `mcp__` also starts Claude Code's spelling of a tool, which is for
    /// `--disallowed-tools` to sort out, not a reason to refuse the server.
    fn copied(name: &str, environment: &[(&str, &str)]) -> (String, RawTransport) {
        let environment = environment
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect();
        let fields = RawStdioFields {
            command: vec![name.to_owned()],
            environment,
        };
        (name.to_owned(), RawTransport::Stdio(fields))
    }

    fn stdio_of(config: &McpConfig, name: &str) -> RawStdioFields {
        match &config.mcp[name].transport {
            RawTransport::Stdio(fields) => fields.clone(),
            RawTransport::Http(_) => panic!("expected stdio"),
        }
    }

    #[test_case("[mcp.\"github\"]\ncommand = [\"g\"]\n" ; "quoted_name")]
    #[test_case("[mcp]\ngithub = { command = [\"g\"] }\n" ; "inline_table")]
    #[test_case("mcp.github.command = [\"g\"]\n" ; "dotted_keys")]
    fn a_declared_server_is_not_added_twice(existing: &str) {
        let servers = [
            copied("github", &[]),
            copied("fresh", &[(WINDOWS_ENV_KEY, "C:\\x")]),
        ];
        let (text, added) = add_servers(existing, &servers).unwrap();
        assert_eq!(added, ["fresh"]);
        let config: McpConfig = toml::from_str(&text).unwrap();
        assert_eq!(stdio_of(&config, "github").command, ["g"]);
        assert_eq!(
            stdio_of(&config, "fresh").environment[WINDOWS_ENV_KEY],
            "C:\\x"
        );
        let mut declared = declared_servers(&text).unwrap();
        declared.sort();
        assert_eq!(declared, ["fresh", "github"]);
    }

    #[test]
    fn a_file_that_is_not_toml_gets_no_servers() {
        assert!(add_servers("[mcp\n", &[copied("a", &[])]).is_err());
    }

    #[test]
    fn parse_server_accepts_the_name_mcp() {
        parse_server("mcp".into(), stdio_raw(&["echo"])).unwrap();
    }

    #[test_case(UNSET_HEADER_VAR, None ; "unset")]
    #[test_case(EMPTY_HEADER_VAR, Some("") ; "empty")]
    fn header_with_missing_var_fails_the_server_with_its_name(var: &str, value: Option<&str>) {
        if let Some(value) = value {
            unsafe { std::env::set_var(var, value) };
        }
        let config: McpConfig = toml::from_str(&format!(
            "[mcp.remote]\nurl = \"https://mcp.example.com/mcp\"\nheaders = {{ Authorization = \"Bearer ${{{var}}}\" }}\n"
        ))
        .unwrap();
        let err = parse_server("remote".into(), config.mcp["remote"].clone()).unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains(var), "got: {msg}");
        assert!(msg.contains("Authorization"), "got: {msg}");
    }

    #[test]
    fn stdio_environment_expands_from_the_process_env() {
        unsafe { std::env::set_var("MAKIMA_TEST_MCP_ENV_84421", "tok") };
        let config: McpConfig = toml::from_str(
            r#"
[mcp.local]
command = ["server"]
environment = { GITHUB_TOKEN = "${MAKIMA_TEST_MCP_ENV_84421}" }
"#,
        )
        .unwrap();
        let parsed = parse_server("local".into(), config.mcp["local"].clone()).unwrap();
        match parsed.transport {
            Transport::Stdio { environment, .. } => {
                assert_eq!(environment["GITHUB_TOKEN"], "tok");
            }
            _ => panic!("expected Stdio"),
        }
    }

    #[test_case(0               ; "zero")]
    #[test_case(MAX_TIMEOUT_MS + 1 ; "over_max")]
    fn invalid_timeout_rejected(timeout: u64) {
        let mut cfg = stdio_raw(&["echo"]);
        cfg.timeout = timeout;
        let err = parse_server("srv".into(), cfg).unwrap_err();
        assert!(err.to_string().contains("timeout"));
    }

    #[test]
    fn toml_deferral_fields_deserialize_and_default() {
        let config: McpConfig = toml::from_str(
            r#"
defer_tools = 30

[mcp.github]
command = ["gh", "mcp-server"]
always_load = true

[mcp.other]
command = ["other"]
"#,
        )
        .unwrap();
        assert_eq!(config.defer_tools, Some(30));
        assert!(config.mcp["github"].always_load);
        assert!(!config.mcp["other"].always_load);
        let parsed = parse_server("github".into(), config.mcp["github"].clone()).unwrap();
        assert!(parsed.always_load);

        let bare: McpConfig = toml::from_str("[mcp.srv]\ncommand = [\"x\"]").unwrap();
        assert_eq!(bare.defer_tools, None);
    }

    #[test]
    fn parse_splits_command_into_program_and_args() {
        let result = parse_server("srv".into(), stdio_raw(&["npx", "-y", "server"])).unwrap();
        match &result.transport {
            Transport::Stdio { program, args, .. } => {
                assert_eq!(program, "npx");
                assert_eq!(args, &["-y", "server"]);
            }
            _ => panic!("expected Stdio"),
        }
    }

    #[test]
    fn toml_deserialization() {
        let toml_str = r#"
[mcp.filesystem]
command = ["npx", "-y", "@modelcontextprotocol/server-filesystem", "/tmp"]

[mcp.github]
command = ["gh", "mcp-server"]
environment = { GITHUB_TOKEN = "tok" }
timeout = 10000
enabled = false

[mcp.remote]
url = "https://mcp.example.com/mcp"
headers = { Authorization = "Bearer tok123" }
"#;
        let config: McpConfig = toml::from_str(toml_str).unwrap();
        assert_eq!(config.mcp.len(), 3);

        assert!(matches!(
            config.mcp["filesystem"].transport,
            RawTransport::Stdio(_)
        ));

        let gh_cfg = &config.mcp["github"];
        assert!(!gh_cfg.enabled);
        assert_eq!(gh_cfg.timeout, 10000);
        match &gh_cfg.transport {
            RawTransport::Stdio(s) => assert_eq!(s.environment["GITHUB_TOKEN"], "tok"),
            _ => panic!("expected Stdio"),
        }

        match &config.mcp["remote"].transport {
            RawTransport::Http(h) => {
                assert_eq!(h.url, "https://mcp.example.com/mcp");
                assert_eq!(h.headers["Authorization"], "Bearer tok123");
            }
            _ => panic!("expected Http"),
        }
    }

    #[test_case(r#", client_secret = "s3cret", callback_port = 3118, callback_path = "/callback""#, Some("s3cret"), Some(3118), Some("/callback") ; "all_fields")]
    #[test_case("", None, None, None ; "secret_port_and_path_optional")]
    fn oauth_client_config_parses(
        extra_fields: &str,
        secret: Option<&str>,
        port: Option<u16>,
        path: Option<&str>,
    ) {
        let config: McpConfig = toml::from_str(&format!(
            "[mcp.acme]\nurl = \"{OAUTH_URL}\"\noauth = {{ client_id = \"{OAUTH_CLIENT}\"{extra_fields} }}\n"
        ))
        .unwrap();
        let parsed = parse_server("acme".into(), config.mcp["acme"].clone()).unwrap();
        let Transport::Http { url, oauth, .. } = parsed.transport else {
            panic!("expected Http");
        };
        assert_eq!(url, OAUTH_URL);
        let oauth = oauth.unwrap();
        assert_eq!(oauth.client_id, OAUTH_CLIENT);
        assert_eq!(oauth.client_secret.as_deref(), secret);
        assert_eq!(oauth.callback_port, port);
        assert_eq!(oauth.callback_path.as_deref(), path);
    }

    #[test]
    fn oauth_callback_path_must_start_with_slash() {
        let config: McpConfig = toml::from_str(
            "[mcp.acme]\nurl = \"https://mcp.acme.example.com/mcp\"\noauth = { client_id = \"acme-client\", callback_path = \"callback\" }\n",
        )
        .unwrap();
        let err = parse_server("acme".into(), config.mcp["acme"].clone()).unwrap_err();
        assert!(err.to_string().contains("callback_path"));
    }

    #[test]
    fn project_config_overrides_global() {
        let dir = tempfile::tempdir().unwrap();
        let global_dir = dir.path().join("global");
        fs::create_dir_all(&global_dir).unwrap();
        fs::write(
            global_dir.join(MCP_FILE),
            r#"[mcp.srv]
command = ["global"]
timeout = 5000
"#,
        )
        .unwrap();

        let project_dir = dir.path().join("project");
        fs::create_dir_all(&project_dir).unwrap();
        let project_makima_dir = project_dir.join(makima_config::PROJECT_DIR);
        fs::create_dir_all(&project_makima_dir).unwrap();
        fs::write(
            project_makima_dir.join(MCP_FILE),
            r#"[mcp.srv]
command = ["project"]
"#,
        )
        .unwrap();

        let (global_only, errors) = load_config_inner(
            &project_dir,
            Some(&global_dir.join(MCP_FILE)),
            ProjectConfig::discover(&project_dir),
        );
        assert!(errors.is_empty());
        let global = parse_server("srv".to_owned(), global_only.mcp["srv"].clone()).unwrap();
        match global.transport {
            Transport::Stdio { program, .. } => assert_eq!(program, "global"),
            _ => panic!("expected Stdio"),
        }

        let (merged, errors) = load_config_inner(
            &project_dir,
            Some(&global_dir.join(MCP_FILE)),
            ProjectConfig::for_project(&project_dir),
        );
        assert!(errors.is_empty());

        let all: Vec<_> = merged
            .mcp
            .into_iter()
            .filter(|(_, v)| v.enabled)
            .map(|(name, cfg)| parse_server(name, cfg))
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(all.len(), 1);
        match &all[0].transport {
            Transport::Stdio { program, .. } => assert_eq!(program, "project"),
            _ => panic!("expected Stdio"),
        }
    }

    #[test]
    fn persist_enabled_round_trip() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("mcp.toml");

        persist_enabled(&path, "srv", false).unwrap();
        let doc: toml_edit::DocumentMut = fs::read_to_string(&path).unwrap().parse().unwrap();
        assert_eq!(doc["mcp"]["srv"]["enabled"].as_bool(), Some(false));

        fs::write(
            &path,
            r#"[mcp.srv]
command = ["echo"]
timeout = 5000
enabled = true
"#,
        )
        .unwrap();
        persist_enabled(&path, "srv", false).unwrap();
        let doc: toml_edit::DocumentMut = fs::read_to_string(&path).unwrap().parse().unwrap();
        assert_eq!(doc["mcp"]["srv"]["enabled"].as_bool(), Some(false));
        assert!(doc["mcp"]["srv"]["command"].is_array());
        assert_eq!(doc["mcp"]["srv"]["timeout"].as_integer(), Some(5000));
    }

    fn foreign_server(name: &str, program: &str) -> ForeignServer {
        ForeignServer {
            name: name.into(),
            config: stdio_raw(&[program]),
            origin: PathBuf::from("/other/mcp.json"),
            project: false,
        }
    }

    #[test]
    fn inherited_servers_never_replace_configured_ones() {
        let mut config: McpConfig =
            toml::from_str("[mcp.srv]\ncommand = [\"mine\"]\nenabled = false\n").unwrap();
        merge_inherited(
            &mut config,
            vec![
                foreign_server("srv", "theirs"),
                foreign_server("new", "theirs"),
            ],
        );
        assert!(!config.mcp["srv"].enabled);
        assert!(!config.inherited.contains("srv"));
        assert!(config.mcp["new"].enabled);
        assert!(config.inherited.contains("new"));
        assert_eq!(config.origins["new"], PathBuf::from("/other/mcp.json"));
    }

    #[test]
    fn a_toggled_off_inherited_server_stays_off() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(MCP_FILE);
        write_enabled(&path, INHERITED_SECTION, "srv", false).unwrap();

        let (mut config, errors) =
            load_config_inner(dir.path(), Some(&path), ProjectConfig::discover(dir.path()));
        assert!(errors.is_empty(), "{errors:?}");
        merge_inherited(&mut config, vec![foreign_server("srv", "theirs")]);
        assert!(!config.mcp["srv"].enabled);
    }

    #[test_case(false ; "off_by_default")]
    #[test_case(true ; "plugins_inherit_mcp")]
    fn other_agents_servers_come_only_when_inherited(inherit: bool) {
        const THEIRS: &str = "theirs";
        let home = tempfile::tempdir().unwrap();
        fs::write(
            home.path().join(".claude.json"),
            format!(r#"{{ "mcpServers": {{ "{THEIRS}": {{ "command": "a" }} }} }}"#),
        )
        .unwrap();
        let (config, errors) = load_config_with(
            home.path(),
            None,
            ProjectConfig::discover(home.path()),
            inherit.then_some(home.path()),
        );
        assert!(errors.is_empty(), "{errors:?}");
        assert_eq!(config.mcp.contains_key(THEIRS), inherit);
        assert_eq!(config.inherited.contains(THEIRS), inherit);
    }

    #[test]
    fn preliminary_infos_statuses() {
        let mut off = stdio_raw(&["echo"]);
        off.enabled = false;
        let config = McpConfig {
            mcp: [
                ("enabled".into(), stdio_raw(&["echo"])),
                ("disabled-config".into(), off),
                ("disabled-runtime".into(), stdio_raw(&["echo"])),
            ]
            .into(),
            origins: [("enabled".into(), PathBuf::from("/test.toml"))].into(),
            ..Default::default()
        };
        let mut infos = config.preliminary_infos(&["disabled-runtime".into()]);
        infos.sort_by(|a, b| a.name.cmp(&b.name));
        assert_eq!(infos.len(), 3);
        assert_eq!(infos[0].status, McpServerStatus::Disabled);
        assert_eq!(infos[1].status, McpServerStatus::Disabled);
        assert_eq!(infos[2].status, McpServerStatus::Connecting);
        assert_eq!(infos[2].config_path, PathBuf::from("/test.toml"));
    }

    #[test_case("defer_tools = 7\n", Some(7) ; "project_overrides_global")]
    #[test_case("", Some(5) ; "global_survives_unset_project")]
    fn merge_config_defer_tools_precedence(project_toml: &str, expected: Option<usize>) {
        let dir = tempfile::tempdir().unwrap();
        let global = dir.path().join("global.toml");
        let project = dir.path().join("project.toml");
        fs::write(&global, "defer_tools = 5\n[mcp.srv]\ncommand = [\"a\"]").unwrap();
        fs::write(
            &project,
            format!("{project_toml}[mcp.srv]\ncommand = [\"b\"]"),
        )
        .unwrap();

        let mut merged = McpConfig::default();
        let mut errors = McpConfigErrors::new(dir.path().to_path_buf());
        merge_config(&mut merged, &mut errors, &global);
        merge_config(&mut merged, &mut errors, &project);

        assert!(errors.is_empty());
        assert_eq!(merged.defer_tools, expected);
        assert_eq!(merged.origins["srv"], project, "later config must win");
    }

    #[test_case(None => READ_ERROR ; "directory_path")]
    #[test_case(Some("this is not valid toml {{") => PARSE_ERROR ; "invalid_toml")]
    #[test_case(Some("[mcp.valid]\ncommand = [\"echo\", \"hello\"]\n") => LOADED ; "valid_toml")]
    fn read_config_outcome(contents: Option<&str>) -> &'static str {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(MCP_FILE);
        match contents {
            Some(contents) => fs::write(&path, contents).unwrap(),
            None => fs::create_dir(&path).unwrap(),
        }
        match read_config(&path) {
            Err(McpConfigError::Read { .. }) => READ_ERROR,
            Err(McpConfigError::Parse { .. }) => PARSE_ERROR,
            Ok(Some(config)) if config.mcp.contains_key(VALID_SERVER) => LOADED,
            Ok(_) => panic!("valid config did not load its server"),
        }
    }
}
