use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use makima_storage::paths;
use serde::Deserialize;

use crate::locations::{PERMISSIONS_FILE, PROJECT_DIR, global_config_dir};
use crate::project::{self, GatedFile, ProjectConfig};
use crate::{ConfigError, MAX_SERVER_NAME_LEN};

const OLD_MCP_PREFIX: &str = "mcp:";
const INVALID_TOOL_SECTION: &str = "invalid tool name; a tool section uses only letters, digits, `-` and `_`, and MCP servers go under [mcp.<server>]";
const OLD_MCP_SECTION: &str =
    "the `mcp:<server>__<tool>` section form is gone; list the tool under [mcp.<server>] instead";
pub const UNTRUSTED_PROJECT_WRITE: &str =
    "folder is not trusted, so nothing was saved to .makima/permissions.toml";

#[derive(Default)]
struct PermissionsFileConfig {
    default: Option<DefaultEffect>,
    tools: HashMap<String, ToolPermissions>,
    mcp_rules: Vec<PermissionRule>,
    mcp_defaults: HashMap<ToolKey, DefaultEffect>,
}

impl PermissionsFileConfig {
    /// An untrusted project may only restrict the agent, never widen it: keep
    /// explicit deny scopes and drop allow scopes plus every default, so the
    /// repository cannot set a fallback effect of its own.
    fn restrict_to_deny_scopes(&mut self) {
        self.default = None;
        self.mcp_defaults.clear();
        self.mcp_rules.retain(|rule| rule.effect == Effect::Deny);
        for perms in self.tools.values_mut() {
            perms.allow = None;
            perms.default = None;
        }
    }
}

fn rule_error(path: &Path, section: &str, key: &str, reason: impl Into<String>) -> ConfigError {
    ConfigError::PermissionRule {
        path: path.to_path_buf(),
        section: section.into(),
        key: key.into(),
        reason: reason.into(),
    }
}

fn expected(what: &str, got: &toml::Value) -> String {
    format!("expected {what}, got {}", got.type_str())
}

impl PermissionsFileConfig {
    fn parse(path: &Path, table: &toml::Table) -> Result<Self, ConfigError> {
        let mut config = Self::default();
        for (key, value) in table {
            match key.as_str() {
                "default" => {
                    config.default = Some(
                        default_effect(value)
                            .map_err(|reason| rule_error(path, "", key, reason))?,
                    );
                }
                "mcp" => {
                    let servers = value.as_table().ok_or_else(|| {
                        rule_error(path, "", key, expected("a table of MCP servers", value))
                    })?;
                    for (server, value) in servers {
                        config.parse_mcp_server(path, server, value)?;
                    }
                }
                tool => {
                    config
                        .tools
                        .insert(tool.to_owned(), ToolPermissions::parse(path, tool, value)?);
                }
            }
        }
        Ok(config)
    }

    fn parse_mcp_server(
        &mut self,
        path: &Path,
        server: &str,
        value: &toml::Value,
    ) -> Result<(), ConfigError> {
        let section = format!("mcp.{server}");
        let table = value
            .as_table()
            .ok_or_else(|| rule_error(path, "mcp", server, expected("a table", value)))?;
        if !is_valid_server_name(server) {
            return Err(rule_error(
                path,
                "mcp",
                server,
                "invalid server name; use only alphanumeric characters and hyphens",
            ));
        }
        for (key, value) in table {
            let effect = match key.as_str() {
                "allow" => Effect::Allow,
                "deny" => Effect::Deny,
                "default" => {
                    let effect = default_effect(value)
                        .map_err(|reason| rule_error(path, &section, key, reason))?;
                    self.mcp_defaults.insert(
                        ToolKey::McpServer {
                            server: server.into(),
                        },
                        effect,
                    );
                    continue;
                }
                _ => return Err(rule_error(path, &section, key, "unknown key")),
            };
            let tools = string_list(value, "an array of tool names")
                .map_err(|reason| rule_error(path, &section, key, reason))?;
            for tool in tools {
                let key_error = |reason: String| rule_error(path, &section, key, reason);
                let tool = match tool.as_str() {
                    "*" => ToolKey::McpServer {
                        server: server.into(),
                    },
                    tool => ToolKey::parse(&format!("{server}.{tool}"))
                        .map_err(|error| key_error(error.to_string()))?,
                };
                self.mcp_rules.push(PermissionRule {
                    tool,
                    scope: None,
                    effect,
                });
            }
        }
        Ok(())
    }
}

fn default_effect(value: &toml::Value) -> Result<DefaultEffect, String> {
    value
        .clone()
        .try_into()
        .map_err(|_| format!("expected \"allow\", \"deny\" or \"prompt\", got {value}"))
}

fn string_list(value: &toml::Value, what: &str) -> Result<Vec<String>, String> {
    value
        .as_array()
        .ok_or_else(|| expected(what, value))?
        .iter()
        .map(|item| {
            item.as_str()
                .map(str::to_owned)
                .ok_or_else(|| expected(what, item))
        })
        .collect()
}

#[derive(Default)]
struct ToolPermissions {
    allow: Option<ScopeSet>,
    deny: Option<ScopeSet>,
    default: Option<DefaultEffect>,
}

impl ToolPermissions {
    fn parse(path: &Path, tool: &str, value: &toml::Value) -> Result<Self, ConfigError> {
        let table = value
            .as_table()
            .ok_or_else(|| rule_error(path, "", tool, expected("a table", value)))?;
        if tool != "*" && !is_valid_wire_name(tool) {
            let reason = if tool.starts_with(OLD_MCP_PREFIX) {
                OLD_MCP_SECTION
            } else {
                INVALID_TOOL_SECTION
            };
            return Err(rule_error(path, "", tool, reason));
        }
        let mut permissions = Self::default();
        for (key, value) in table {
            let error = |reason: String| rule_error(path, tool, key, reason);
            match key.as_str() {
                "allow" => permissions.allow = Some(ScopeSet::parse(value).map_err(error)?),
                "deny" => permissions.deny = Some(ScopeSet::parse(value).map_err(error)?),
                "default" if tool == "*" => {
                    return Err(error("use the top-level `default` instead".into()));
                }
                "default" => permissions.default = Some(default_effect(value).map_err(error)?),
                _ => return Err(error("unknown key".into())),
            }
        }
        Ok(permissions)
    }
}

enum ScopeSet {
    All(bool),
    Scopes(Vec<String>),
}

impl ScopeSet {
    fn parse(value: &toml::Value) -> Result<Self, String> {
        const EXPECTED: &str = "a boolean or an array of scope patterns";
        match value {
            toml::Value::Boolean(all) => Ok(Self::All(*all)),
            _ => string_list(value, EXPECTED).map(Self::Scopes),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Effect {
    Allow,
    Deny,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DefaultEffect {
    Allow,
    Deny,
    #[default]
    Prompt,
}

impl From<Effect> for DefaultEffect {
    fn from(e: Effect) -> Self {
        match e {
            Effect::Allow => DefaultEffect::Allow,
            Effect::Deny => DefaultEffect::Deny,
        }
    }
}

impl DefaultEffect {
    fn as_str(self) -> &'static str {
        match self {
            Self::Allow => "allow",
            Self::Deny => "deny",
            Self::Prompt => "prompt",
        }
    }
}

#[derive(Debug, Clone)]
pub enum PermissionTarget {
    Global,
    Project(ProjectConfig),
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum ToolKey {
    Wildcard,
    Native(Arc<str>),
    McpServer { server: Arc<str> },
    McpTool { server: Arc<str>, tool: Arc<str> },
}

/// NOTE: `ToolKey` deliberately does not implement `serde::Deserialize`.
/// Use `ToolKey::parse(&str)` at deserialization boundaries — it performs
/// validation (wire format, server name, length) that a blanket Deserialize
/// would skip. All current deserialization paths go through `parse`.
impl serde::Serialize for ToolKey {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

/// Check if a name matches the LLM wire format: `^[a-zA-Z0-9_-]{1,64}$`.
/// Tool names with dots, over 64 chars, or special characters are rejected.
pub fn is_valid_wire_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 64
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

impl ToolKey {
    /// Parse a qualified tool name into a `ToolKey`.
    ///
    /// Returns `Err` for malformed input (empty names, empty server/tool parts,
    /// tool names that don't match the wire format `^[a-zA-Z0-9_-]{1,64}$`).
    /// Use this at config/dispatch boundaries where input is untrusted.
    pub fn parse(name: &str) -> Result<Self, ToolKeyParseError> {
        if name.is_empty() {
            return Err(ToolKeyParseError::EmptyName);
        }
        if name == "*" {
            return Ok(Self::Wildcard);
        }
        match name.split_once('.') {
            Some(("", _)) | Some((_, "")) => {
                Err(ToolKeyParseError::MalformedParts(name.to_string()))
            }
            Some((server, "*")) => {
                if !is_valid_server_name(server) {
                    return Err(ToolKeyParseError::InvalidServerName(server.to_string()));
                }
                Ok(Self::McpServer {
                    server: server.into(),
                })
            }
            Some((server, tool)) => {
                if !is_valid_server_name(server) {
                    return Err(ToolKeyParseError::InvalidServerName(server.to_string()));
                }
                if !is_valid_wire_name(tool) {
                    return Err(ToolKeyParseError::InvalidToolName(tool.to_string()));
                }
                // Wire format is server__tool — check total length fits LLM API limits
                let wire_len = server.len() + 2 + tool.len();
                if wire_len > 64 {
                    return Err(ToolKeyParseError::WireNameTooLong {
                        server: server.to_string(),
                        tool: tool.to_string(),
                        len: wire_len,
                    });
                }
                Ok(Self::McpTool {
                    server: server.into(),
                    tool: tool.into(),
                })
            }
            None => {
                if !is_valid_wire_name(name) {
                    return Err(ToolKeyParseError::InvalidToolName(name.to_string()));
                }
                Ok(Self::Native(name.into()))
            }
        }
    }

    /// Create a `ToolKey` from a known-valid native tool name.
    ///
    /// # Panics
    ///
    /// Panics if `name` is empty or contains dots. Use `ToolKey::parse` for
    /// untrusted input or MCP tool names.
    pub fn native(name: &str) -> Self {
        match name {
            "*" => Self::Wildcard,
            _ => {
                assert!(!name.is_empty(), "native tool name must not be empty");
                assert!(
                    !name.contains('.'),
                    "native tool name must not contain dots: {name:?} - use ToolKey::parse for MCP tools"
                );
                Self::Native(name.into())
            }
        }
    }

    pub fn is_mcp(&self) -> bool {
        matches!(self, Self::McpServer { .. } | Self::McpTool { .. })
    }
}

impl std::fmt::Display for ToolKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Wildcard => write!(f, "*"),
            Self::Native(name) => write!(f, "{name}"),
            Self::McpServer { server } => write!(f, "{server}.*"),
            Self::McpTool { server, tool } => write!(f, "{server}.{tool}"),
        }
    }
}

/// Error returned when a tool key string fails validation.
#[derive(Debug, thiserror::Error)]
pub enum ToolKeyParseError {
    #[error("tool name is empty")]
    EmptyName,
    #[error("malformed tool key: empty server or tool part in {0:?}")]
    MalformedParts(String),
    #[error("invalid server name {0:?}: must match [a-zA-Z0-9-]{{1,64}}")]
    InvalidServerName(String),
    #[error("invalid tool name {0:?}: must match [a-zA-Z0-9_-]{{1,64}}")]
    InvalidToolName(String),
    #[error("wire name {server}__{tool} is {len} chars, max 64")]
    WireNameTooLong {
        server: String,
        tool: String,
        len: usize,
    },
}

#[derive(Debug, Clone)]
pub struct PermissionRule {
    pub tool: ToolKey,
    pub scope: Option<String>,
    pub effect: Effect,
}

#[derive(Debug, Clone, Default)]
pub struct PermissionsConfig {
    pub default: DefaultEffect,
    pub tool_defaults: HashMap<ToolKey, DefaultEffect>,
    pub rules: Vec<PermissionRule>,
    pub yolo: bool,
}

impl PermissionsConfig {
    /// The rules and defaults of tool sections that {registered} does not
    /// name, as they read in the file. Such a section still loads: a global
    /// rule may be for a tool only some projects register.
    pub fn unmatched_rules(&self, registered: impl Fn(&str) -> bool) -> Vec<String> {
        let unmatched = |tool: &ToolKey| match tool {
            ToolKey::Native(name) if !registered(name) => Some(Arc::clone(name)),
            _ => None,
        };
        let rules = self.rules.iter().filter_map(|rule| {
            let tool = unmatched(&rule.tool)?;
            let effect = DefaultEffect::from(rule.effect).as_str();
            Some(match &rule.scope {
                Some(scope) => format!("[{tool}] {effect} {scope:?}"),
                None => format!("[{tool}] {effect} = true"),
            })
        });
        let defaults = self.tool_defaults.iter().filter_map(|(tool, effect)| {
            Some(format!(
                "[{}] default = {:?}",
                unmatched(tool)?,
                effect.as_str()
            ))
        });
        let mut unmatched: Vec<_> = rules.chain(defaults).collect();
        unmatched.sort();
        unmatched
    }
}

fn push_rules(
    rules: &mut Vec<PermissionRule>,
    tools: &HashMap<String, ToolPermissions>,
    effect: Effect,
) {
    for (tool, perms) in tools {
        let scope_set = match effect {
            Effect::Deny => &perms.deny,
            Effect::Allow => &perms.allow,
        };
        let Some(scope_set) = scope_set else {
            continue;
        };
        match scope_set {
            ScopeSet::All(true) => rules.push(PermissionRule {
                tool: ToolKey::native(tool),
                scope: None,
                effect,
            }),
            ScopeSet::Scopes(scopes) => {
                for s in scopes {
                    rules.push(PermissionRule {
                        tool: ToolKey::native(tool),
                        scope: Some(s.clone()),
                        effect,
                    });
                }
            }
            ScopeSet::All(false) => {}
        }
    }
}

pub fn is_valid_server_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= MAX_SERVER_NAME_LEN
        && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
}

fn child_table<'a>(
    table: &'a mut toml_edit::Table,
    key: &str,
) -> Result<&'a mut toml_edit::Table, String> {
    table
        .entry(key)
        .or_insert_with(|| toml_edit::Item::Table(toml_edit::Table::new()))
        .as_table_mut()
        .ok_or_else(|| format!("[{key}] is not a table"))
}

fn push_unique(table: &mut toml_edit::Table, key: &str, value: &str) -> Result<(), String> {
    let arr = table
        .entry(key)
        .or_insert_with(|| toml_edit::Item::Value(toml_edit::Value::Array(toml_edit::Array::new())))
        .as_array_mut()
        .ok_or_else(|| format!("{key} is not an array"))?;
    if !arr.iter().any(|v| v.as_str() == Some(value)) {
        arr.push(value);
        arr.set_trailing("\n");
        arr.set_trailing_comma(true);
        for item in arr.iter_mut() {
            item.decor_mut().set_prefix("\n    ");
        }
    }
    Ok(())
}

fn build_permissions(
    global: PermissionsFileConfig,
    project: PermissionsFileConfig,
) -> PermissionsConfig {
    let global_default = global.default.unwrap_or(DefaultEffect::Prompt);
    let default = match project.default {
        Some(DefaultEffect::Allow) => global_default,
        Some(d) => d,
        None => global_default,
    };

    let mut tool_defaults = HashMap::new();
    for (tool, perms) in &global.tools {
        if let Some(d) = perms.default {
            tool_defaults.insert(ToolKey::native(tool), d);
        }
    }
    for (key, d) in &global.mcp_defaults {
        tool_defaults.insert(key.clone(), *d);
    }
    for (tool, perms) in &project.tools {
        if let Some(d) = perms.default
            && d != DefaultEffect::Allow
        {
            tool_defaults.insert(ToolKey::native(tool), d);
        }
    }
    for (key, d) in &project.mcp_defaults {
        if *d != DefaultEffect::Allow {
            tool_defaults.insert(key.clone(), *d);
        }
    }

    let mut rules = Vec::new();
    for rule in &global.mcp_rules {
        if rule.effect == Effect::Deny {
            rules.push(rule.clone());
        }
    }
    for rule in &global.mcp_rules {
        if rule.effect == Effect::Allow {
            rules.push(rule.clone());
        }
    }
    for tools in [&global.tools, &project.tools] {
        push_rules(&mut rules, tools, Effect::Deny);
        push_rules(&mut rules, tools, Effect::Allow);
    }
    for rule in &project.mcp_rules {
        if rule.effect == Effect::Deny {
            rules.push(rule.clone());
        }
    }
    for rule in &project.mcp_rules {
        if rule.effect == Effect::Allow {
            rules.push(rule.clone());
        }
    }
    PermissionsConfig {
        default,
        tool_defaults,
        rules,
        yolo: false,
    }
}

/// Fails on any permission rule that does not parse, so a typo can never
/// silently drop a deny.
pub fn load_permissions(project_config: &ProjectConfig) -> Result<PermissionsConfig, ConfigError> {
    let global_dir = global_config_dir();
    if let Some(global_dir) = &global_dir {
        refuse_old_home_permissions(paths::home().as_deref(), global_dir, project_config)?;
    }
    load_permissions_inner(global_dir.as_deref(), project_config)
}

/// `~/.makima/permissions.toml` was the global file before the platform
/// config dir. Ignoring it would drop its denies without a word, so it stops
/// startup unless `~/.makima` is the project's own directory.
fn refuse_old_home_permissions(
    home: Option<&Path>,
    global_dir: &Path,
    project_config: &ProjectConfig,
) -> Result<(), ConfigError> {
    let Some(home) = home else {
        return Ok(());
    };
    let old = home.join(PROJECT_DIR).join(PERMISSIONS_FILE);
    if project_config.config_root() == paths::canonicalize_clean(home) || !old.exists() {
        return Ok(());
    }
    Err(ConfigError::OldHomePermissions {
        old,
        new: global_dir.join(PERMISSIONS_FILE),
    })
}

fn load_permissions_inner(
    global_dir: Option<&Path>,
    project_config: &ProjectConfig,
) -> Result<PermissionsConfig, ConfigError> {
    let global_perms = match global_dir {
        Some(dir) => read_permissions_file(&dir.join(PERMISSIONS_FILE))?,
        None => PermissionsFileConfig::default(),
    };

    // The one deliberate exception to the gate: read at any trust level so a
    // repository can narrow the agent inside it, then stripped down to its deny
    // scopes when nobody vouched for the folder.
    if project_config.is_ignored() {
        return Ok(build_permissions(
            global_perms,
            PermissionsFileConfig::default(),
        ));
    }
    let mut project_perms =
        read_permissions_file(&project_config.project_file(GatedFile::Permissions))
            .map_err(|error| ConfigError::ProjectPermissions(Box::new(error)))?;
    if !project_config.is_trusted() {
        project_perms.restrict_to_deny_scopes();
    }

    Ok(build_permissions(global_perms, project_perms))
}

fn read_permissions_file(path: &Path) -> Result<PermissionsFileConfig, ConfigError> {
    let file_error = |reason: String| ConfigError::PermissionsFile {
        path: path.to_path_buf(),
        reason,
    };
    let content = match fs::read_to_string(path) {
        Ok(content) => content,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(PermissionsFileConfig::default());
        }
        Err(error) => return Err(file_error(error.to_string())),
    };
    let table: toml::Table =
        toml::from_str(&content).map_err(|error| file_error(error.to_string()))?;
    PermissionsFileConfig::parse(path, &table)
}

pub fn append_permission_rule(
    tool: &ToolKey,
    scope: Option<&str>,
    effect: Effect,
    target: &PermissionTarget,
) -> Result<(), String> {
    append_permission_rule_with_global(tool, scope, effect, target, global_config_dir())
}

fn append_permission_rule_with_global(
    tool: &ToolKey,
    scope: Option<&str>,
    effect: Effect,
    target: &PermissionTarget,
    global: Option<PathBuf>,
) -> Result<(), String> {
    match target {
        PermissionTarget::Global => append_global_permission(tool, scope, effect, global),
        PermissionTarget::Project(project_config) => {
            append_project_permission(tool, scope, effect, project_config)
        }
    }
}

fn append_global_permission(
    tool: &ToolKey,
    scope: Option<&str>,
    effect: Effect,
    global: Option<PathBuf>,
) -> Result<(), String> {
    let path = global
        .ok_or_else(|| "cannot determine home directory".to_string())?
        .join(PERMISSIONS_FILE);
    let labels = FileLabels {
        file: "permissions",
        dir: "config",
    };
    append_to_file(&path, &labels, tool, scope, effect)
}

fn append_project_permission(
    tool: &ToolKey,
    scope: Option<&str>,
    effect: Effect,
    project_config: &ProjectConfig,
) -> Result<(), String> {
    if !project_config.is_trusted() {
        return Err(UNTRUSTED_PROJECT_WRITE.to_string());
    }
    let path = project_config.project_file(GatedFile::Permissions);
    let file = format!("{PROJECT_DIR}/{PERMISSIONS_FILE}");
    let labels = FileLabels {
        file: &file,
        dir: PROJECT_DIR,
    };
    append_to_file(&path, &labels, tool, scope, effect)?;
    project::record_written_file(project_config, PERMISSIONS_FILE);
    Ok(())
}

struct FileLabels<'a> {
    file: &'a str,
    dir: &'a str,
}

fn append_to_file(
    path: &Path,
    labels: &FileLabels,
    tool: &ToolKey,
    scope: Option<&str>,
    effect: Effect,
) -> Result<(), String> {
    let FileLabels { file, dir } = labels;
    let content = match fs::read_to_string(path) {
        Ok(content) => content,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => String::new(),
        Err(error) => return Err(format!("cannot read {file}: {error}")),
    };
    let mut doc: toml_edit::DocumentMut = content
        .parse()
        .map_err(|e| format!("failed to parse {file}: {e}"))?;

    insert_permission_entry(&mut doc, tool, scope, effect)?;

    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(|e| format!("cannot create {dir} dir: {e}"))?;
    }
    makima_storage::atomic_write(path, doc.to_string().as_bytes())
        .map_err(|e| format!("cannot write {file}: {e}"))
}

fn insert_permission_entry(
    doc: &mut toml_edit::DocumentMut,
    tool_key: &ToolKey,
    scope: Option<&str>,
    effect: Effect,
) -> Result<(), String> {
    let key = match effect {
        Effect::Allow => "allow",
        Effect::Deny => "deny",
    };

    match tool_key {
        // MCP scopes are always wildcarded, so `scope` is ignored for MCP keys.
        ToolKey::McpTool { server, tool } => {
            let server_table = child_table(child_table(doc.as_table_mut(), "mcp")?, server)?;
            push_unique(server_table, key, tool)?;
        }
        ToolKey::McpServer { server } => {
            let server_table = child_table(child_table(doc.as_table_mut(), "mcp")?, server)?;
            server_table.insert("default", toml_edit::value(key));
        }
        ToolKey::Wildcard => {
            // Wildcard rules are config-only; runtime never writes them.
            return Err("cannot write wildcard permission rule to config".to_string());
        }
        ToolKey::Native(name) => {
            let tool_table = child_table(doc.as_table_mut(), name)?;
            match scope {
                Some(s) => push_unique(tool_table, key, s)?,
                None => {
                    tool_table.insert(key, toml_edit::value(true));
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
