use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use globset::{GlobBuilder, GlobSet, GlobSetBuilder};
use makima_config_macro::ConfigSection;
use makima_domain::{
    DEFAULT_CONNECT_TIMEOUT_SECS, DEFAULT_LOW_SPEED_TIMEOUT_SECS, DEFAULT_MAX_RETRIES,
    DEFAULT_MAX_TIMEOUT_RETRIES, DEFAULT_RETRY_BASE_MS, DEFAULT_RETRY_MAX_MS,
    DEFAULT_STREAM_TIMEOUT_SECS, ModelPatternError, ModelPolicy, RetryPolicy, StoredThinking,
    ThinkingParseError, Timeouts,
};
use makima_storage::paths;
use serde::{Deserialize, Serialize};
use serde_json::{Map as JsonMap, Value as JsonValue};
use strum::VariantArray;
use thiserror::Error;

pub const NO_PROJECT_HINT: &str = "pass --no-project to start without the project's .makima files";

pub mod defaults;
pub mod env;
pub mod locations;
pub mod permissions;
pub mod project;
pub mod providers;

pub use defaults::SessionDefaults;
pub use env::{expand_env, load_env_files};
pub use locations::PROJECT_DIR;
pub use permissions::{
    DefaultEffect, Effect, PermissionRule, PermissionTarget, PermissionsConfig, ToolKey,
    ToolKeyParseError, UNTRUSTED_PROJECT_WRITE, append_permission_rule, is_valid_server_name,
    is_valid_wire_name, load_permissions,
};
pub use project::{GatedFile, ProjectConfig, policy_grant};

pub const DEFAULT_MAX_OUTPUT_BYTES: usize = 50 * 1024;
pub const DEFAULT_MAX_OUTPUT_LINES: usize = 2000;
pub const DEFAULT_MAX_LINE_BYTES: usize = 1000;
pub const DEFAULT_MAX_NESTED_OUTPUT_BYTES: usize = 1024 * 1024;
pub const DEFAULT_FLASH_DURATION_MS: u64 = 1500;
pub const DEFAULT_TYPEWRITER_MS_PER_CHAR: u64 = 4;
pub const DEFAULT_MOUSE_SCROLL_LINES: u32 = 3;
pub const DEFAULT_MAX_INPUT_LINES: u32 = 20;
pub const DEFAULT_AUTOCOMPLETE_HEIGHT: f64 = 0.7;
pub const DEFAULT_THINKING_LINES: i64 = 3;
pub const MIN_THINKING_LINES: i64 = -1;

pub const MIN_MAX_INPUT_LINES: u32 = 1;

pub const MAX_SERVER_NAME_LEN: usize = 64;

pub const DEFAULT_MAX_CONTINUATION_TURNS: u32 = 3;
pub const DEFAULT_MAX_CONCURRENT_AGENT_TURNS: usize = 16;
pub const DEFAULT_MAX_AGENT_DEPTH: usize = 4;
pub const DEFAULT_MAX_CHILDREN_PER_AGENT: usize = 16;
pub const DEFAULT_MAX_ACTIVE_AGENTS: usize = 64;
pub const DEFAULT_MAX_RETAINED_AGENTS: usize = 1024;
pub const DEFAULT_COMPACTION_BUFFER: CompactionBuffer = CompactionBuffer::Percent(20);
pub const DEFAULT_COMPACTION_STRATEGY: &str = "summary";
pub const DEFAULT_IDENTITY_NAME: &str = "makima";
pub const DEFAULT_BACKGROUND_WAIT_TIMEOUT_SECS: u64 = 600;
const DISABLE_AUTOCOMPACT_ENV: &str = "MAKIMA_DISABLE_AUTOCOMPACT";
/// What one turn asks to generate. A number of makima's own choosing rather than
/// "whatever the window can spare", because the latter ties the output cap to a
/// prompt estimate, and an estimate that reads low buys a rejection from every
/// server enforcing `prompt + max_tokens <= context_window`.
///
/// An answer allowance, not a ceiling on the request: a turn asks for more
/// where an effort level needs the room.
pub const DEFAULT_MAX_TURN_OUTPUT: u32 = 32_768;

pub const DEFAULT_MAX_LOG_BYTES_MB: u64 = 200;
pub const DEFAULT_MAX_LOG_FILES: u32 = 10;
pub const DEFAULT_INPUT_HISTORY_SIZE: usize = 100;

pub const MIN_OUTPUT_BYTES: usize = 1024;
pub const MIN_OUTPUT_LINES: usize = 10;
pub const MIN_LINE_BYTES: usize = 80;
pub const MIN_MAX_CONTINUATION_TURNS: u32 = 1;
pub const MIN_MAX_TURN_OUTPUT: u32 = 1_024;
pub const MIN_AGENT_LIMIT: usize = 1;
pub const MIN_COMPACTION_BUFFER: u32 = 1_000;
const MAX_COMPACTION_PERCENT: u8 = 99;
const COMPACTION_BUFFER_EXPECTED: &str =
    r#"a token count (e.g. 12000) or a percent of the context window (e.g. "20%")"#;
pub const MIN_MOUSE_SCROLL_LINES: u32 = 1;
pub const MIN_TOOL_OUTPUT_LINES: usize = 1;
pub const MIN_MAX_LOG_BYTES_MB: u64 = 1;
pub const MIN_MAX_LOG_FILES: u32 = 1;
pub const MIN_INPUT_HISTORY_SIZE: usize = 10;
pub const MIN_CONNECT_TIMEOUT_SECS: u64 = 1;
pub const MIN_LOW_SPEED_TIMEOUT_SECS: u64 = 1;
pub const MIN_STREAM_TIMEOUT_SECS: u64 = 10;

pub const MIN_RETRY_BASE_MS: u64 = 1;
pub const MIN_RETRY_MAX_MS: u64 = 1;

pub const DEFAULT_BUILTINS: &[&str] = &[
    "bars",
    "bash",
    "batch",
    "btw",
    "code_execution",
    "compaction",
    "edit",
    "glob",
    "goal",
    "grep",
    "history",
    "index",
    "list",
    "memory",
    "mode_plan_override",
    "model",
    "model_labels",
    "options",
    "perf",
    "plan_submit_tool",
    "providers",
    "question",
    "read",
    "resend",
    "sessions",
    "skill",
    "splashes",
    "splashes_default",
    "task",
    "thinking",
    "toasts",
    "todo_write",
    "usage",
    "view_image",
    "webfetch",
    "websearch",
    "write",
];

/// Bundled but not enabled by default. Users opt in with
/// `plugins.<name> = { enabled = true }` in `makima.setup`.
pub const OPT_IN_BUILTINS: &[&str] = &[];

/// These used to be their own `tools.<name>` tables and are now edit plugin
/// options; the config layer uses this list to reject the old form with a
/// pointer to the new one.
pub const EDIT_SUB_TOOLS: &[&str] = &["edit_lines", "insert_lines", "multiedit"];

pub const FILE_WRITE_TOOLS: &[&str] = &["write", "edit", "multiedit", "edit_lines", "insert_lines"];

/// A capability a lua plugin can hold. Declared in `plugin.toml`, recorded in
/// the package approval store, and named on every guarded `makima.*` function.
///
/// It lives here rather than in `makima-lua` so the tool layer can name the
/// permission a tool exposes without pulling in the lua runtime.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, VariantArray)]
pub enum Permission {
    FsRead,
    FsWrite,
    Net,
    Run,
    Env,
}

impl Permission {
    /// Derived from the enum, because reading a manifest, rendering the docs
    /// and sizing a permission set all walk this, and a hand-written list is
    /// the one place a new variant gets forgotten.
    pub const ALL: &'static [Permission] = <Permission as VariantArray>::VARIANTS;

    /// A permission set is an array this long, indexed by `Permission as
    /// usize`, which is the position in [`Permission::ALL`] since both follow
    /// declaration order.
    pub const COUNT: usize = Permission::ALL.len();

    /// Parses the name used in `plugin.toml` and in the approval store.
    ///
    /// Both use one spelling on purpose. If an approval were recorded under a
    /// different name from the request, `intersect` would silently never
    /// match, and every managed package would run with nothing granted.
    pub fn from_key(key: &str) -> Option<Self> {
        Permission::ALL
            .iter()
            .copied()
            .find(|p| p.manifest_key() == key)
    }

    pub const fn manifest_key(self) -> &'static str {
        match self {
            Permission::FsRead => "fs_read",
            Permission::FsWrite => "fs_write",
            Permission::Net => "net",
            Permission::Run => "run",
            Permission::Env => "env",
        }
    }

    /// What the permission covers, in the words the reference renders. The
    /// boundaries live here so there is one answer to "which guard does this
    /// function belong under".
    pub const fn describes(self) -> &'static str {
        match self {
            Permission::FsRead => {
                "reading files, and locating the directories makima keeps them in"
            }
            Permission::FsWrite => "creating, changing, and removing files",
            Permission::Net => "outbound network requests",
            Permission::Run => "starting processes",
            Permission::Env => "reading the process environment, where secrets live",
        }
    }
}

impl std::fmt::Display for Permission {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.manifest_key())
    }
}

#[derive(Debug, Clone, Copy)]
pub enum ConfigValue {
    Bool(bool),
    U64(u64),
    F64(f64),
    Str(&'static str),
}

impl ConfigValue {
    pub fn format_default(&self) -> String {
        match self {
            Self::Bool(b) => if *b { "true" } else { "false" }.to_string(),
            Self::U64(v) => v.to_string(),
            Self::F64(v) => v.to_string(),
            Self::Str(s) => (*s).to_string(),
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct ConfigField {
    pub name: &'static str,
    pub ty: &'static str,
    pub default: ConfigValue,
    pub min: Option<u64>,
    pub description: &'static str,
}

pub const TOP_LEVEL_FIELDS: &[ConfigField] = &[
    ConfigField {
        name: "always_yolo",
        ty: "bool",
        default: ConfigValue::Bool(false),
        min: None,
        description: "Start every session with YOLO mode (skip permission prompts, deny rules still apply)",
    },
    ConfigField {
        name: "always_automode",
        ty: "bool",
        default: ConfigValue::Bool(false),
        min: None,
        description: "Start every session with bash auto mode (classify every bash command)",
    },
    ConfigField {
        name: "always_fast",
        ty: "bool",
        default: ConfigValue::Bool(false),
        min: None,
        description: "Start every session with fast mode on models that offer it, ignored elsewhere",
    },
    ConfigField {
        name: "always_workflow",
        ty: "bool",
        default: ConfigValue::Bool(false),
        min: None,
        description: "Start every session with workflow mode (task tools callable inside code_execution)",
    },
    ConfigField {
        name: "always_thinking",
        ty: "bool | string",
        default: ConfigValue::Bool(false),
        min: None,
        description: "Start every session with extended thinking (true/\"adaptive\", \"off\", an effort level (\"minimal\" to \"max\"), or a token budget). The thinking setting last chosen for the main agent, saved as the default for new sessions, wins over it",
    },
];

#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("invalid config: {section}.{field} = {value} is below minimum ({min})")]
    BelowMinimum {
        section: &'static str,
        field: &'static str,
        value: u64,
        min: u64,
    },
    #[error("invalid config: always_thinking: {0}")]
    Thinking(#[from] ThinkingParseError),
    #[error(
        "invalid config: plugins.{tool} was removed; {tool} is provided by the edit plugin, \
         set plugins.edit = {{ {tool} = true|false }} instead"
    )]
    RemovedEditSubTool { tool: &'static str },
    #[error(
        "invalid config: plugins.{plugin}: no bundled plugin is named \"{plugin}\" \
         (bundled plugins: {valid})"
    )]
    UnknownPlugin { plugin: String, valid: String },
    #[error(
        "invalid config: the `tools` table in makima.setup was renamed to `plugins` \
         (plugins can provide more than tools).\n\n\
         Fix your config with:\n\n    \
         sed -i.bak 's/^\\( *\\)tools *=/\\1plugins =/' ~/.config/makima/init.lua\n\n\
         Run it on .makima/init.lua too if you keep a project config. \
         A .bak backup is left next to the file."
    )]
    RenamedToolsTable,
    #[error(
        "invalid config: ui.autocomplete_height = {value} must be finite and in the range (0, 1]"
    )]
    InvalidAutocompleteHeight { value: f64 },
    #[error("invalid config: ui.thinking_lines = {value} is below minimum ({MIN_THINKING_LINES})")]
    InvalidThinkingLines { value: i64 },
    #[error(
        "invalid config: ui.thinking_lines and ui.show_thinking cannot both be set; use ui.thinking_lines"
    )]
    ConflictingThinkingSettings,
    #[error("invalid config: provider.{field} contains invalid glob pattern `{pattern}`: {source}")]
    InvalidModelPattern {
        field: &'static str,
        pattern: String,
        #[source]
        source: globset::Error,
    },
    #[error("cannot load permissions from {}: {reason}", path.display())]
    PermissionsFile { path: PathBuf, reason: String },
    #[error("{0}; {NO_PROJECT_HINT}")]
    ProjectPermissions(Box<ConfigError>),
    #[error(
        "{} is no longer read, so its rules do not apply; move them to {} and delete it",
        old.display(),
        new.display()
    )]
    OldHomePermissions { old: PathBuf, new: PathBuf },
    #[error(
        "invalid permissions in {}: {}: {reason}",
        path.display(),
        rule_location(section, key)
    )]
    PermissionRule {
        path: PathBuf,
        section: String,
        key: String,
        reason: String,
    },
    #[error("invalid config: trust.paths contains invalid glob pattern `{pattern}`: {source}")]
    InvalidTrustPattern {
        pattern: String,
        #[source]
        source: globset::Error,
    },
}

fn rule_location(section: &str, key: &str) -> String {
    match section {
        "" => key.to_owned(),
        section => format!("[{section}] {key}"),
    }
}

fn check(
    section: &'static str,
    field: &'static str,
    value: u64,
    min: u64,
) -> Result<(), ConfigError> {
    if value < min {
        return Err(ConfigError::BelowMinimum {
            section,
            field,
            value,
            min,
        });
    }
    Ok(())
}

macro_rules! merge_option {
    ($self:ident, $overlay:ident, $($field:ident),+) => {
        $(if $overlay.$field.is_some() { $self.$field = $overlay.$field; })+
    };
}

#[derive(Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(untagged)]
pub enum AlwaysThinking {
    Toggle(bool),
    Budget(u32),
    Mode(String),
}

impl AlwaysThinking {
    fn resolve(self) -> Result<StoredThinking, ThinkingParseError> {
        match self {
            Self::Toggle(true) => Ok(StoredThinking::Adaptive),
            Self::Toggle(false) => Ok(StoredThinking::Off),
            Self::Budget(n) => StoredThinking::parse_setting(&n.to_string()),
            Self::Mode(s) => StoredThinking::parse_setting(&s),
        }
    }
}

#[derive(Deserialize, Default, Debug)]
#[serde(default, deny_unknown_fields)]
pub struct RawConfig {
    pub always_yolo: Option<bool>,
    pub always_automode: Option<bool>,
    pub always_fast: Option<bool>,
    pub always_workflow: Option<bool>,
    pub always_thinking: Option<AlwaysThinking>,
    #[serde(default)]
    pub ui: UiFileConfig,
    pub agent: AgentFileConfig,
    pub provider: ProviderFileConfig,
    pub storage: StorageFileConfig,
    pub net: NetFileConfig,
    pub trust: TrustFileConfig,
    pub plugins: HashMap<String, PluginFileConfig>,
    /// Renamed to `plugins`; kept so old configs fail with a pointer to the
    /// new name instead of a generic unknown-field error.
    tools: HashMap<String, PluginFileConfig>,
}

impl RawConfig {
    pub fn merge(&mut self, overlay: RawConfig) {
        merge_option!(
            self,
            overlay,
            always_yolo,
            always_automode,
            always_fast,
            always_workflow,
            always_thinking
        );
        self.ui.merge(overlay.ui);
        self.agent.merge(overlay.agent);
        self.provider.merge(overlay.provider);
        self.storage.merge(overlay.storage);
        self.net.merge(overlay.net);
        self.trust.merge(overlay.trust);
        for (name, plugin) in overlay.plugins {
            let entry = self.plugins.entry(name).or_default();
            if plugin.enabled.is_some() {
                entry.enabled = plugin.enabled;
            }
            entry.opts.extend(plugin.opts);
        }
        self.tools.extend(overlay.tools);
    }

    pub fn into_config(self) -> Result<Config, ConfigError> {
        self.validate_plugin_tables()?;
        let net = NetConfig::from_file(self.net);
        Ok(Config {
            always_yolo: self.always_yolo.unwrap_or(false),
            always_automode: self.always_automode.unwrap_or(false),
            session_defaults: SessionDefaults {
                fast: self.always_fast.unwrap_or(false),
                workflow: self.always_workflow.unwrap_or(false),
                thinking: self
                    .always_thinking
                    .map(AlwaysThinking::resolve)
                    .transpose()?,
            },
            ui: UiConfig::from_file(self.ui)?,
            agent: AgentConfig::from_file(self.agent),
            provider: ProviderConfig::from_file(self.provider)?,
            storage: StorageConfig::from_file(self.storage),
            net,
            trust: TrustConfig::from_file(self.trust)?,
            permissions: PermissionsConfig::default(),
            plugins: PluginsConfig::from_plugins(self.plugins),
        })
    }

    /// A `plugins.<name>` key that matches no bundled plugin is a typo or an
    /// old config, so fail loudly instead of letting it silently drift.
    fn validate_plugin_tables(&self) -> Result<(), ConfigError> {
        if !self.tools.is_empty() {
            return Err(ConfigError::RenamedToolsTable);
        }
        for &name in EDIT_SUB_TOOLS {
            if self.plugins.contains_key(name) {
                return Err(ConfigError::RemovedEditSubTool { tool: name });
            }
        }
        let mut unknown: Vec<&String> = self
            .plugins
            .keys()
            .filter(|name| {
                !DEFAULT_BUILTINS.contains(&name.as_str())
                    && !OPT_IN_BUILTINS.contains(&name.as_str())
            })
            .collect();
        unknown.sort();
        if let Some(&plugin) = unknown.first() {
            let mut valid: Vec<&str> = DEFAULT_BUILTINS.to_vec();
            valid.extend(OPT_IN_BUILTINS.iter().copied());
            valid.sort();
            return Err(ConfigError::UnknownPlugin {
                plugin: plugin.clone(),
                valid: valid.join(", "),
            });
        }
        Ok(())
    }
}

#[derive(Deserialize, Default, Debug)]
#[serde(default)]
pub struct PluginFileConfig {
    pub enabled: Option<bool>,
    /// Plugin-specific options passed through opaquely; each plugin declares
    /// and validates its own via `makima.api.register_options`.
    #[serde(flatten)]
    pub opts: JsonMap<String, JsonValue>,
}

#[derive(Deserialize, Default, Debug)]
#[serde(default, deny_unknown_fields)]
pub struct UiFileConfig {
    pub splash_animation: Option<bool>,
    pub scrollbar: Option<bool>,
    pub inline_images: Option<bool>,
    pub copy_markdown: Option<bool>,
    pub powerline_arrows: Option<bool>,
    pub notifications: Option<NotificationMethod>,
    pub flash_duration_ms: Option<u64>,
    pub typewriter_ms_per_char: Option<u64>,
    pub mouse_scroll_lines: Option<u32>,
    pub thinking_lines: Option<i64>,
    pub show_thinking: Option<bool>,
    pub theme: Option<String>,
    pub clock_format: Option<ClockFormat>,
    pub tool_output_lines: Option<ToolOutputLinesFile>,
    pub bell: Option<BellFileConfig>,
    pub max_input_lines: Option<u32>,
    pub autocomplete_height: Option<f64>,
}

impl UiFileConfig {
    fn merge(&mut self, overlay: UiFileConfig) {
        if overlay.thinking_lines.is_some() || overlay.show_thinking.is_some() {
            self.thinking_lines = None;
            self.show_thinking = None;
        }
        merge_option!(
            self,
            overlay,
            splash_animation,
            scrollbar,
            inline_images,
            copy_markdown,
            powerline_arrows,
            notifications,
            flash_duration_ms,
            typewriter_ms_per_char,
            mouse_scroll_lines,
            thinking_lines,
            show_thinking,
            theme,
            clock_format,
            max_input_lines,
            autocomplete_height
        );
        match (self.tool_output_lines.as_mut(), overlay.tool_output_lines) {
            (Some(base), Some(over)) => base.merge(over),
            (None, Some(over)) => self.tool_output_lines = Some(over),
            _ => {}
        }
        match (self.bell.as_mut(), overlay.bell) {
            (Some(base), Some(over)) => base.merge(over),
            (None, Some(over)) => self.bell = Some(over),
            _ => {}
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum NotificationMethod {
    #[default]
    Auto,
    Osc9,
    Bell,
    Off,
}

/// Which shell runs `bash` tool commands on Windows. Unix always uses bash.
/// The tool is named after bash and its prompts assume it, so `auto` picks
/// Git Bash when Git for Windows is installed and cmd.exe otherwise.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Shell {
    #[default]
    Auto,
    Cmd,
    Powershell,
}

#[derive(Deserialize, Default, Debug)]
#[serde(default, deny_unknown_fields)]
pub struct ToolOutputLinesFile {
    pub bash: Option<usize>,
    pub code_execution: Option<usize>,
    pub task_spawn: Option<usize>,
    pub index: Option<usize>,
    pub grep: Option<usize>,
    pub read: Option<usize>,
    pub write: Option<usize>,
    pub web: Option<usize>,
    pub other: Option<usize>,
}

impl ToolOutputLinesFile {
    fn merge(&mut self, overlay: ToolOutputLinesFile) {
        merge_option!(
            self,
            overlay,
            bash,
            code_execution,
            task_spawn,
            index,
            grep,
            read,
            write,
            web,
            other
        );
    }
}

#[derive(Deserialize, Default, Debug)]
#[serde(default, deny_unknown_fields)]
pub struct BellFileConfig {
    pub turn_complete: Option<bool>,
    pub ask: Option<bool>,
    pub permission: Option<bool>,
}

impl BellFileConfig {
    fn merge(&mut self, overlay: BellFileConfig) {
        merge_option!(self, overlay, turn_complete, ask, permission);
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompactionBuffer {
    Tokens(u32),
    Percent(u8),
}

impl CompactionBuffer {
    pub fn resolve(self, context_window: u32) -> u32 {
        match self {
            Self::Tokens(n) => n,
            Self::Percent(p) => (u64::from(context_window) * u64::from(p) / 100) as u32,
        }
    }
}

impl Serialize for CompactionBuffer {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Tokens(n) => s.serialize_u32(*n),
            Self::Percent(p) => s.collect_str(&format_args!("{p}%")),
        }
    }
}

impl<'de> Deserialize<'de> for CompactionBuffer {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct BufferVisitor;

        impl serde::de::Visitor<'_> for BufferVisitor {
            type Value = CompactionBuffer;

            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str(COMPACTION_BUFFER_EXPECTED)
            }

            fn visit_u64<E: serde::de::Error>(self, v: u64) -> Result<Self::Value, E> {
                u32::try_from(v)
                    .ok()
                    .filter(|n| *n >= MIN_COMPACTION_BUFFER)
                    .map(CompactionBuffer::Tokens)
                    .ok_or_else(|| {
                        E::custom(format!(
                            "compaction_buffer must be at least {MIN_COMPACTION_BUFFER} tokens"
                        ))
                    })
            }

            fn visit_i64<E: serde::de::Error>(self, v: i64) -> Result<Self::Value, E> {
                self.visit_u64(u64::try_from(v).unwrap_or(0))
            }

            fn visit_str<E: serde::de::Error>(self, s: &str) -> Result<Self::Value, E> {
                s.strip_suffix('%')
                    .and_then(|n| n.trim().parse::<u8>().ok())
                    .filter(|p| (1..=MAX_COMPACTION_PERCENT).contains(p))
                    .map(CompactionBuffer::Percent)
                    .ok_or_else(|| {
                        E::custom(format!(
                            "invalid compaction_buffer {s:?}: expected {COMPACTION_BUFFER_EXPECTED}"
                        ))
                    })
            }
        }

        d.deserialize_any(BufferVisitor)
    }
}

#[derive(Deserialize, Default, Debug)]
#[serde(default, deny_unknown_fields)]
pub struct AgentFileConfig {
    pub max_output_bytes: Option<usize>,
    pub max_output_lines: Option<usize>,
    pub max_line_bytes: Option<usize>,
    pub max_nested_output_bytes: Option<usize>,
    pub max_continuation_turns: Option<u32>,
    pub max_turn_output: Option<u32>,
    pub max_concurrent_agent_turns: Option<usize>,
    pub max_agent_depth: Option<usize>,
    pub max_children_per_agent: Option<usize>,
    #[serde(alias = "max_live_agents")]
    pub max_active_agents: Option<usize>,
    pub max_retained_agents: Option<usize>,
    pub compaction_buffer: Option<CompactionBuffer>,
    pub compaction_instructions: Option<String>,
    pub post_compaction_instructions: Option<String>,
    pub compaction_strategy: Option<String>,
    pub identity_name: Option<String>,
    pub stale_read_check: Option<bool>,
    pub rtk: Option<bool>,
    pub shell: Option<Shell>,
    pub background_wait_timeout_secs: Option<u64>,
}

impl AgentFileConfig {
    fn merge(&mut self, overlay: AgentFileConfig) {
        merge_option!(
            self,
            overlay,
            max_output_bytes,
            max_output_lines,
            max_line_bytes,
            max_nested_output_bytes,
            max_continuation_turns,
            max_turn_output,
            max_concurrent_agent_turns,
            max_agent_depth,
            max_children_per_agent,
            max_active_agents,
            max_retained_agents,
            compaction_buffer,
            compaction_instructions,
            post_compaction_instructions,
            compaction_strategy,
            identity_name,
            stale_read_check,
            rtk,
            shell,
            background_wait_timeout_secs
        );
    }
}

#[derive(Deserialize, Default, Debug)]
#[serde(default, deny_unknown_fields)]
pub struct ProviderFileConfig {
    pub default_model: Option<String>,
    pub allowed_models: Option<Vec<String>>,
    pub excluded_models: Option<Vec<String>>,
    pub connect_timeout_secs: Option<u64>,
    pub low_speed_timeout_secs: Option<u64>,
    pub stream_timeout_secs: Option<u64>,
    pub retry_base_ms: Option<u64>,
    pub retry_max_ms: Option<u64>,
    pub max_retries: Option<u32>,
    pub max_timeout_retries: Option<u32>,
}

impl ProviderFileConfig {
    fn merge(&mut self, overlay: ProviderFileConfig) {
        merge_option!(
            self,
            overlay,
            default_model,
            allowed_models,
            excluded_models,
            connect_timeout_secs,
            low_speed_timeout_secs,
            stream_timeout_secs,
            retry_base_ms,
            retry_max_ms,
            max_retries,
            max_timeout_retries
        );
    }
}

#[derive(Deserialize, Default, Debug)]
#[serde(default, deny_unknown_fields)]
pub struct StorageFileConfig {
    pub max_log_bytes_mb: Option<u64>,
    pub max_log_files: Option<u32>,
    pub input_history_size: Option<usize>,
}

impl StorageFileConfig {
    fn merge(&mut self, overlay: StorageFileConfig) {
        merge_option!(
            self,
            overlay,
            max_log_bytes_mb,
            max_log_files,
            input_history_size
        );
    }
}

#[derive(Deserialize, Default, Debug)]
#[serde(default, deny_unknown_fields)]
pub struct NetFileConfig {
    pub allowed_private_hosts: Option<Vec<String>>,
}

impl NetFileConfig {
    fn merge(&mut self, overlay: NetFileConfig) {
        merge_option!(self, overlay, allowed_private_hosts);
    }
}

/// Folder trust answered ahead of time. Only the global `init.lua` may set
/// this: a folder cannot vouch for itself, and `makima-lua` strips the table
/// from every other scope before it reaches here.
#[derive(Deserialize, Default, Debug)]
#[serde(default, deny_unknown_fields)]
pub struct TrustFileConfig {
    pub paths: Option<Vec<String>>,
    pub prompt: Option<bool>,
}

impl TrustFileConfig {
    fn merge(&mut self, overlay: TrustFileConfig) {
        merge_option!(self, overlay, paths, prompt);
    }

    /// Whether the file mentioned trust at all, so the scope that is not
    /// allowed to set it can warn about exactly the configs that tried.
    pub fn is_set(&self) -> bool {
        self.paths.is_some() || self.prompt.is_some()
    }
}

#[derive(Clone)]
pub struct Config {
    pub always_yolo: bool,
    pub always_automode: bool,
    pub session_defaults: SessionDefaults,
    pub ui: UiConfig,
    pub agent: AgentConfig,
    pub provider: ProviderConfig,
    pub storage: StorageConfig,
    pub net: NetConfig,
    pub trust: TrustConfig,
    pub permissions: PermissionsConfig,
    pub plugins: PluginsConfig,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
pub enum ClockFormat {
    #[serde(rename = "12h")]
    Hour12,
    #[serde(rename = "24h")]
    Hour24,
    #[default]
    #[serde(rename = "system")]
    System,
}

#[derive(Debug, Clone, ConfigSection)]
#[config(section = "ui")]
pub struct UiConfig {
    #[config(default = true, desc = "Show splash animation on startup")]
    pub splash_animation: bool,

    #[config(
        default = true,
        desc = "Show a draggable vertical scrollbar in scrollable areas"
    )]
    pub scrollbar: bool,

    #[config(
        default = true,
        desc = "Render inline images in terminals with graphics support (Kitty graphics and tmux passthrough are detected automatically without manual multiplexer flags), falling back to an [image] line when off"
    )]
    pub inline_images: bool,

    #[config(
        default = true,
        desc = "Copy messages as Markdown when selecting them with the mouse. When off, the text is copied as it is drawn"
    )]
    pub copy_markdown: bool,

    #[config(
        default = true,
        desc = "End message and tool labels in a Powerline arrow, which needs a Nerd Font or a terminal that draws the glyph itself. When off, they end in a plain `>`"
    )]
    pub powerline_arrows: bool,

    #[config(
        default = NotificationMethod::Auto,
        ty = "string",
        default_doc = "auto",
        desc = "Terminal notification method: auto, osc9, bell, or off"
    )]
    pub notifications: NotificationMethod,

    #[config(default = DEFAULT_FLASH_DURATION_MS, desc = "How long host notices stay up, and the double-Esc window (ms)")]
    pub flash_duration_ms: u64,

    #[config(default = DEFAULT_TYPEWRITER_MS_PER_CHAR, desc = "Typewriter effect speed (ms/char)")]
    pub typewriter_ms_per_char: u64,

    #[config(default = DEFAULT_MOUSE_SCROLL_LINES, min = MIN_MOUSE_SCROLL_LINES, desc = "Lines per mouse wheel scroll")]
    pub mouse_scroll_lines: u32,

    #[config(default = DEFAULT_MAX_INPUT_LINES, min = MIN_MAX_INPUT_LINES, desc = "Maximum visible input lines")]
    pub max_input_lines: u32,

    #[config(
        default = DEFAULT_AUTOCOMPLETE_HEIGHT,
        ty = "number",
        desc = "Fraction of terminal height used for slash command-argument suggestions; must be finite and in (0, 1]"
    )]
    pub autocomplete_height: f64,

    #[config(
        default = DEFAULT_THINKING_LINES,
        ty = "integer",
        default_doc = "3",
        desc = "Thinking display: -1 shows all lines, 0 shows only the header, and positive values show that many trailing rows. Legacy show_thinking values true and false map to -1 and 0; do not set both keys"
    )]
    pub thinking_lines: i64,

    #[config(default = ClockFormat::System, ty = "String", default_doc = "system", desc = "Clock format for timestamps: \"12h\", \"24h\", or \"system\" (follow the OS preference, 24h when unknown)")]
    pub clock_format: ClockFormat,

    #[config(skip, default = "None")]
    pub theme: Option<String>,

    #[config(skip, default = "ToolOutputLines::default()")]
    pub tool_output_lines: ToolOutputLines,

    #[config(skip, default = "BellConfig::default()")]
    pub bell: BellConfig,
}

impl UiConfig {
    pub fn flash_duration(&self) -> Duration {
        Duration::from_millis(self.flash_duration_ms)
    }

    fn from_file(f: UiFileConfig) -> Result<Self, ConfigError> {
        let thinking_lines = match (f.thinking_lines, f.show_thinking) {
            (Some(_), Some(_)) => return Err(ConfigError::ConflictingThinkingSettings),
            (Some(lines), None) => lines,
            (None, Some(true)) => -1,
            (None, Some(false)) => 0,
            (None, None) => DEFAULT_THINKING_LINES,
        };
        Ok(Self {
            splash_animation: f.splash_animation.unwrap_or(true),
            scrollbar: f.scrollbar.unwrap_or(true),
            inline_images: f.inline_images.unwrap_or(true),
            copy_markdown: f.copy_markdown.unwrap_or(true),
            powerline_arrows: f.powerline_arrows.unwrap_or(true),
            notifications: f.notifications.unwrap_or_default(),
            flash_duration_ms: f.flash_duration_ms.unwrap_or(DEFAULT_FLASH_DURATION_MS),
            typewriter_ms_per_char: f
                .typewriter_ms_per_char
                .unwrap_or(DEFAULT_TYPEWRITER_MS_PER_CHAR),
            mouse_scroll_lines: f.mouse_scroll_lines.unwrap_or(DEFAULT_MOUSE_SCROLL_LINES),
            max_input_lines: f.max_input_lines.unwrap_or(DEFAULT_MAX_INPUT_LINES),
            autocomplete_height: f.autocomplete_height.unwrap_or(DEFAULT_AUTOCOMPLETE_HEIGHT),
            thinking_lines,
            clock_format: f.clock_format.unwrap_or_default(),
            theme: f.theme,
            tool_output_lines: ToolOutputLines::from_file(f.tool_output_lines),
            bell: BellConfig::from_file(f.bell),
        })
    }

    pub fn validate_all(&self) -> Result<(), ConfigError> {
        self.validate()?;
        if self.thinking_lines < MIN_THINKING_LINES {
            return Err(ConfigError::InvalidThinkingLines {
                value: self.thinking_lines,
            });
        }
        if !self.autocomplete_height.is_finite()
            || !(0.0..=1.0).contains(&self.autocomplete_height)
            || self.autocomplete_height == 0.0
        {
            return Err(ConfigError::InvalidAutocompleteHeight {
                value: self.autocomplete_height,
            });
        }
        self.tool_output_lines.validate()?;
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ToolOutputLines {
    pub bash: usize,
    pub code_execution: usize,
    pub task_spawn: usize,
    pub index: usize,
    pub grep: usize,
    pub read: usize,
    pub write: usize,
    pub web: usize,
    pub other: usize,
}

impl ToolOutputLines {
    pub const DEFAULT: Self = Self {
        bash: 5,
        code_execution: 5,
        task_spawn: 5,
        index: 3,
        grep: 3,
        read: 3,
        write: 7,
        web: 3,
        other: 3,
    };

    pub const FIELD_DEFAULTS: &[(&'static str, usize)] = &[
        ("bash", Self::DEFAULT.bash),
        ("code_execution", Self::DEFAULT.code_execution),
        ("task_spawn", Self::DEFAULT.task_spawn),
        ("index", Self::DEFAULT.index),
        ("grep", Self::DEFAULT.grep),
        ("read", Self::DEFAULT.read),
        ("write", Self::DEFAULT.write),
        ("web", Self::DEFAULT.web),
        ("other", Self::DEFAULT.other),
    ];

    fn from_file(f: Option<ToolOutputLinesFile>) -> Self {
        let d = Self::DEFAULT;
        let f = f.unwrap_or_default();
        Self {
            bash: f.bash.unwrap_or(d.bash),
            code_execution: f.code_execution.unwrap_or(d.code_execution),
            task_spawn: f.task_spawn.unwrap_or(d.task_spawn),
            index: f.index.unwrap_or(d.index),
            grep: f.grep.unwrap_or(d.grep),
            read: f.read.unwrap_or(d.read),
            write: f.write.unwrap_or(d.write),
            web: f.web.unwrap_or(d.web),
            other: f.other.unwrap_or(d.other),
        }
    }

    fn fields(&self) -> [(&'static str, usize); 9] {
        [
            ("bash", self.bash),
            ("code_execution", self.code_execution),
            ("task_spawn", self.task_spawn),
            ("index", self.index),
            ("grep", self.grep),
            ("read", self.read),
            ("write", self.write),
            ("web", self.web),
            ("other", self.other),
        ]
    }

    pub fn validate(&self) -> Result<(), ConfigError> {
        for (name, value) in self.fields() {
            check(
                "ui.tool_output_lines",
                name,
                value as u64,
                MIN_TOOL_OUTPUT_LINES as u64,
            )?;
        }
        Ok(())
    }

    pub fn get(&self, name: &str) -> usize {
        match name {
            "bash" => self.bash,
            "code_execution" => self.code_execution,
            "task_spawn" => self.task_spawn,
            "index" => self.index,
            "grep" | "glob" => self.grep,
            "read" => self.read,
            "memory" => self.write,
            name if FILE_WRITE_TOOLS.contains(&name) => self.write,
            "webfetch" | "websearch" => self.web,
            _ => self.other,
        }
    }
}

impl Default for ToolOutputLines {
    fn default() -> Self {
        Self::DEFAULT
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct BellConfig {
    pub turn_complete: bool,
    pub ask: bool,
    pub permission: bool,
}

impl BellConfig {
    pub const DEFAULT: Self = Self {
        turn_complete: true,
        ask: true,
        permission: true,
    };

    pub const FIELD_DEFAULTS: &[(&'static str, bool)] = &[
        ("turn_complete", Self::DEFAULT.turn_complete),
        ("ask", Self::DEFAULT.ask),
        ("permission", Self::DEFAULT.permission),
    ];

    fn from_file(f: Option<BellFileConfig>) -> Self {
        let d = Self::DEFAULT;
        let f = f.unwrap_or_default();
        Self {
            turn_complete: f.turn_complete.unwrap_or(d.turn_complete),
            ask: f.ask.unwrap_or(d.ask),
            permission: f.permission.unwrap_or(d.permission),
        }
    }
}

impl Default for BellConfig {
    fn default() -> Self {
        Self::DEFAULT
    }
}

#[derive(Debug, Clone, ConfigSection, Serialize)]
#[config(section = "agent")]
pub struct AgentConfig {
    #[config(default = DEFAULT_MAX_OUTPUT_BYTES, min = MIN_OUTPUT_BYTES, desc = "Max tool output size (bytes)")]
    pub max_output_bytes: usize,

    #[config(default = DEFAULT_MAX_OUTPUT_LINES, min = MIN_OUTPUT_LINES, desc = "Max tool output lines")]
    pub max_output_lines: usize,

    #[config(default = DEFAULT_MAX_LINE_BYTES, min = MIN_LINE_BYTES, desc = "Max bytes of one line shown by read and grep; longer lines are cut, and write and edit_lines refuse to alter them")]
    pub max_line_bytes: usize,

    #[config(default = DEFAULT_MAX_NESTED_OUTPUT_BYTES, desc = "Max input and output (bytes) a session saves of the calls that one tool call makes, as in batch and code_execution. Past it, their rows stay and their bodies are not saved")]
    pub max_nested_output_bytes: usize,

    #[config(default = DEFAULT_MAX_CONTINUATION_TURNS, min = MIN_MAX_CONTINUATION_TURNS, desc = "Max automatic continuation turns")]
    pub max_continuation_turns: u32,

    #[config(default = DEFAULT_MAX_TURN_OUTPUT, min = MIN_MAX_TURN_OUTPUT, desc = "Output tokens one turn asks for, raised where an effort level needs the room and capped by the model's own limit")]
    pub max_turn_output: u32,

    #[config(default = DEFAULT_MAX_CONCURRENT_AGENT_TURNS, min = MIN_AGENT_LIMIT, desc = "Max agent turns running concurrently. When all are in use, the waiting agent closest to the main agent goes next. One temporary agent started by a command, such as `/btw`, may run beside them")]
    pub max_concurrent_agent_turns: usize,

    #[config(default = DEFAULT_MAX_AGENT_DEPTH, min = MIN_AGENT_LIMIT, desc = "Max nesting depth for durable child agents; temporary helpers nest within the live temporary cap instead")]
    pub max_agent_depth: usize,

    #[config(default = DEFAULT_MAX_CHILDREN_PER_AGENT, min = MIN_AGENT_LIMIT, desc = "Max direct children with outstanding work; temporary helpers work on their creator's slot")]
    pub max_children_per_agent: usize,

    #[config(default = DEFAULT_MAX_ACTIVE_AGENTS, min = MIN_AGENT_LIMIT, desc = "Max agents with outstanding work in one outer session, and max live temporary agents; temporary helpers work on their creator's slot")]
    pub max_active_agents: usize,

    #[config(default = DEFAULT_MAX_RETAINED_AGENTS, min = MIN_AGENT_LIMIT, desc = "Max non-retired durable agent identities in one outer session; imported legacy and temporary agents are exempt")]
    pub max_retained_agents: usize,

    #[config(default = DEFAULT_COMPACTION_BUFFER, ty = "u32 | string", default_doc = "20%", desc = "Context reserved for compaction: token count or percent of the context window (e.g. \"20%\")")]
    pub compaction_buffer: CompactionBuffer,

    #[config(
        ty = "String",
        default = "None",
        desc = "Extra instructions appended to the compaction summary prompt"
    )]
    pub compaction_instructions: Option<String>,

    #[config(
        ty = "String",
        default = "None",
        desc = "Extra instructions the agent receives after any compaction (e.g. re-read plan.md)"
    )]
    pub post_compaction_instructions: Option<String>,

    #[config(
        ty = "String",
        default = "DEFAULT_COMPACTION_STRATEGY.to_owned()",
        default_doc = "summary",
        desc = "Compaction strategy new agents use, by its `makima.compaction` name: `summary`, `instruct`, `auto` or a plugin's. A child inherits its parent's choice and a resumed agent keeps its saved one"
    )]
    pub compaction_strategy: String,

    #[config(
        ty = "String",
        default = "DEFAULT_IDENTITY_NAME.to_owned()",
        default_doc = "makima",
        desc = "Name the agent gives itself in the default identity prompt (a plugin's identity slot replaces that text whole). The default assistant label shows it lowercased"
    )]
    pub identity_name: String,

    #[config(
        default = true,
        desc = "Require re-reading a file that changed on disk before editing it"
    )]
    pub stale_read_check: bool,

    #[config(
        default = true,
        desc = "Rewrite bash commands with [rtk](https://github.com/rtk-ai/rtk) when it is installed"
    )]
    pub rtk: bool,

    #[config(
        default = Shell::Auto,
        ty = "string",
        default_doc = "auto",
        desc = "Windows shell for the bash tool: auto (Git Bash from GIT_INSTALL_ROOT, else cmd), cmd, or powershell; Unix ignores it"
    )]
    pub shell: Shell,

    #[config(
        default = DEFAULT_BACKGROUND_WAIT_TIMEOUT_SECS,
        desc = "Seconds a headless run (`--print`, SDK mode, ACP) waits for background calls while no agent runs a turn, before it interrupts them and exits; 0 waits without a limit"
    )]
    pub background_wait_timeout_secs: u64,

    /// Off when `MAKIMA_DISABLE_AUTOCOMPACT` is `1` or `true`; a manual
    /// `/compact` still compacts.
    #[config(skip, default = "true")]
    #[serde(skip)]
    pub auto_compact: bool,

    #[config(skip, default = "None")]
    pub max_turns: Option<u32>,

    #[config(skip, default = "Vec::new()")]
    pub allowed_tools: Vec<String>,

    /// Only from the CLI's `--disallowed-tools`. A disabled plugin never
    /// registers its tool, so its name stays free for another plugin to claim.
    #[config(skip, default = "Vec::new()")]
    pub disabled_tools: Vec<String>,
}

fn auto_compact_from_env() -> bool {
    std::env::var(DISABLE_AUTOCOMPACT_ENV).map_or(true, |value| value != "1" && value != "true")
}

impl AgentConfig {
    /// How long a headless run waits for background calls while no agent
    /// runs a turn, or `None` to wait as long as they run.
    pub fn background_wait_limit(&self) -> Option<Duration> {
        (self.background_wait_timeout_secs > 0)
            .then(|| Duration::from_secs(self.background_wait_timeout_secs))
    }

    fn from_file(file: AgentFileConfig) -> Self {
        Self {
            max_output_bytes: file.max_output_bytes.unwrap_or(DEFAULT_MAX_OUTPUT_BYTES),
            max_output_lines: file.max_output_lines.unwrap_or(DEFAULT_MAX_OUTPUT_LINES),
            max_line_bytes: file.max_line_bytes.unwrap_or(DEFAULT_MAX_LINE_BYTES),
            max_nested_output_bytes: file
                .max_nested_output_bytes
                .unwrap_or(DEFAULT_MAX_NESTED_OUTPUT_BYTES),
            max_continuation_turns: file
                .max_continuation_turns
                .unwrap_or(DEFAULT_MAX_CONTINUATION_TURNS),
            max_turn_output: file.max_turn_output.unwrap_or(DEFAULT_MAX_TURN_OUTPUT),
            max_concurrent_agent_turns: file
                .max_concurrent_agent_turns
                .unwrap_or(DEFAULT_MAX_CONCURRENT_AGENT_TURNS),
            max_agent_depth: file.max_agent_depth.unwrap_or(DEFAULT_MAX_AGENT_DEPTH),
            max_children_per_agent: file
                .max_children_per_agent
                .unwrap_or(DEFAULT_MAX_CHILDREN_PER_AGENT),
            max_active_agents: file.max_active_agents.unwrap_or(DEFAULT_MAX_ACTIVE_AGENTS),
            max_retained_agents: file
                .max_retained_agents
                .unwrap_or(DEFAULT_MAX_RETAINED_AGENTS),
            compaction_buffer: file.compaction_buffer.unwrap_or(DEFAULT_COMPACTION_BUFFER),
            compaction_instructions: file.compaction_instructions,
            post_compaction_instructions: file.post_compaction_instructions,
            compaction_strategy: file
                .compaction_strategy
                .unwrap_or_else(|| DEFAULT_COMPACTION_STRATEGY.to_owned()),
            identity_name: file
                .identity_name
                .unwrap_or_else(|| DEFAULT_IDENTITY_NAME.to_owned()),
            stale_read_check: file.stale_read_check.unwrap_or(true),
            rtk: file.rtk.unwrap_or(true),
            shell: file.shell.unwrap_or_default(),
            background_wait_timeout_secs: file
                .background_wait_timeout_secs
                .unwrap_or(DEFAULT_BACKGROUND_WAIT_TIMEOUT_SECS),
            auto_compact: auto_compact_from_env(),
            max_turns: None,
            allowed_tools: Vec::new(),
            disabled_tools: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, ConfigSection)]
#[config(section = "provider", fields_only)]
pub struct ProviderConfig {
    #[config(ty = "String", desc = "Default model identifier, as `provider/model`")]
    pub default_model: Option<String>,

    #[config(
        ty = "string[]",
        default_doc = "[]",
        desc = "Glob patterns for permitted qualified model specs; empty permits all models"
    )]
    pub allowed_models: Vec<String>,

    #[config(
        ty = "string[]",
        default_doc = "[]",
        desc = "Glob patterns for excluded qualified model specs; exclusions take precedence"
    )]
    pub excluded_models: Vec<String>,

    #[config(skip)]
    pub model_policy: ModelPolicy,

    #[config(key = "connect_timeout_secs", ty = "u64", default = DEFAULT_CONNECT_TIMEOUT_SECS,
             min = MIN_CONNECT_TIMEOUT_SECS, val = "self.connect_timeout.as_secs()",
             desc = "HTTP connect timeout (seconds)")]
    pub connect_timeout: Duration,

    #[config(key = "low_speed_timeout_secs", ty = "u64", default = DEFAULT_LOW_SPEED_TIMEOUT_SECS,
             min = MIN_LOW_SPEED_TIMEOUT_SECS, val = "self.low_speed_timeout.as_secs()",
             desc = "Low speed timeout (seconds with less than 1 byte received)")]
    pub low_speed_timeout: Duration,

    #[config(key = "stream_timeout_secs", ty = "u64", default = DEFAULT_STREAM_TIMEOUT_SECS,
             min = MIN_STREAM_TIMEOUT_SECS, val = "self.stream_timeout.as_secs()",
             desc = "Streaming response timeout (seconds)")]
    pub stream_timeout: Duration,

    #[config(key = "retry_base_ms", ty = "u64", default = DEFAULT_RETRY_BASE_MS,
             min = MIN_RETRY_BASE_MS,
             desc = "Base delay between retries (milliseconds, grows per attempt)")]
    pub retry_base_ms: u64,

    #[config(key = "retry_max_ms", ty = "u64", default = DEFAULT_RETRY_MAX_MS,
             min = MIN_RETRY_MAX_MS,
             desc = "Cap on the guessed retry backoff (milliseconds)")]
    pub retry_max_ms: u64,

    #[config(key = "max_retries", ty = "u32", default = DEFAULT_MAX_RETRIES,
             desc = "Max retries on a rate limit the server sent no Retry-After for, 0 to never retry them")]
    pub max_retries: u32,

    #[config(key = "max_timeout_retries", ty = "u32", default = DEFAULT_MAX_TIMEOUT_RETRIES,
             desc = "Max retries on stream timeouts")]
    pub max_timeout_retries: u32,
}

impl Default for ProviderConfig {
    fn default() -> Self {
        Self {
            default_model: None,
            allowed_models: Vec::new(),
            excluded_models: Vec::new(),
            model_policy: ModelPolicy::default(),
            connect_timeout: Duration::from_secs(DEFAULT_CONNECT_TIMEOUT_SECS),
            low_speed_timeout: Duration::from_secs(DEFAULT_LOW_SPEED_TIMEOUT_SECS),
            stream_timeout: Duration::from_secs(DEFAULT_STREAM_TIMEOUT_SECS),
            retry_base_ms: DEFAULT_RETRY_BASE_MS,
            retry_max_ms: DEFAULT_RETRY_MAX_MS,
            max_retries: DEFAULT_MAX_RETRIES,
            max_timeout_retries: DEFAULT_MAX_TIMEOUT_RETRIES,
        }
    }
}

impl ProviderConfig {
    fn from_file(f: ProviderFileConfig) -> Result<Self, ConfigError> {
        let allowed_models = f.allowed_models.unwrap_or_default();
        let excluded_models = f.excluded_models.unwrap_or_default();
        let model_policy = ModelPolicy::new(&allowed_models, &excluded_models)?;
        Ok(Self {
            default_model: f.default_model,
            allowed_models,
            excluded_models,
            model_policy,
            connect_timeout: Duration::from_secs(
                f.connect_timeout_secs
                    .unwrap_or(DEFAULT_CONNECT_TIMEOUT_SECS),
            ),
            low_speed_timeout: Duration::from_secs(
                f.low_speed_timeout_secs
                    .unwrap_or(DEFAULT_LOW_SPEED_TIMEOUT_SECS),
            ),
            stream_timeout: Duration::from_secs(
                f.stream_timeout_secs.unwrap_or(DEFAULT_STREAM_TIMEOUT_SECS),
            ),
            retry_base_ms: f.retry_base_ms.unwrap_or(DEFAULT_RETRY_BASE_MS),
            retry_max_ms: f.retry_max_ms.unwrap_or(DEFAULT_RETRY_MAX_MS),
            max_retries: f.max_retries.unwrap_or(DEFAULT_MAX_RETRIES),
            max_timeout_retries: f.max_timeout_retries.unwrap_or(DEFAULT_MAX_TIMEOUT_RETRIES),
        })
    }
}

impl From<&ProviderConfig> for Timeouts {
    fn from(config: &ProviderConfig) -> Self {
        Self {
            connect: config.connect_timeout,
            low_speed: config.low_speed_timeout,
            stream: config.stream_timeout,
            retry: RetryPolicy {
                base_delay: Duration::from_millis(config.retry_base_ms),
                max_delay: Duration::from_millis(config.retry_max_ms),
                max_retries: config.max_retries,
                max_timeout_retries: config.max_timeout_retries,
            },
        }
    }
}

impl From<ModelPatternError> for ConfigError {
    fn from(error: ModelPatternError) -> Self {
        Self::InvalidModelPattern {
            field: error.field,
            pattern: error.pattern,
            source: error.source,
        }
    }
}

#[derive(Debug, Clone, Copy, ConfigSection)]
#[config(section = "storage", fields_only)]
pub struct StorageConfig {
    #[config(key = "max_log_bytes_mb", ty = "u64", default = DEFAULT_MAX_LOG_BYTES_MB,
             min = MIN_MAX_LOG_BYTES_MB, val = "self.max_log_bytes / (1024 * 1024)",
             desc = "Max total log size (MB)")]
    pub max_log_bytes: u64,

    #[config(default = DEFAULT_MAX_LOG_FILES, min = MIN_MAX_LOG_FILES,
             desc = "Max number of log files to keep")]
    pub max_log_files: u32,

    #[config(default = DEFAULT_INPUT_HISTORY_SIZE, min = MIN_INPUT_HISTORY_SIZE,
             desc = "Number of input history entries to retain")]
    pub input_history_size: usize,
}

impl Default for StorageConfig {
    fn default() -> Self {
        Self {
            max_log_bytes: DEFAULT_MAX_LOG_BYTES_MB * 1024 * 1024,
            max_log_files: DEFAULT_MAX_LOG_FILES,
            input_history_size: DEFAULT_INPUT_HISTORY_SIZE,
        }
    }
}

impl StorageConfig {
    fn from_file(f: StorageFileConfig) -> Self {
        Self {
            max_log_bytes: f.max_log_bytes_mb.unwrap_or(DEFAULT_MAX_LOG_BYTES_MB) * 1024 * 1024,
            max_log_files: f.max_log_files.unwrap_or(DEFAULT_MAX_LOG_FILES),
            input_history_size: f.input_history_size.unwrap_or(DEFAULT_INPUT_HISTORY_SIZE),
        }
    }
}

/// Escape hatches for the SSRF guard in `makima.net`, which every HTTP tool
/// goes through. The model picks the URL, so private and metadata addresses
/// are refused unless the user named the host here.
#[derive(Debug, Clone, ConfigSection)]
#[config(section = "net")]
pub struct NetConfig {
    #[config(
        ty = "string[]",
        default = "Vec::new()",
        default_doc = "[]",
        desc = "Hosts allowed to resolve to a private or loopback address, as `host`, `host:port`, or a CIDR range. Plain `http://` is kept for them instead of being upgraded to `https://`"
    )]
    pub allowed_private_hosts: Vec<String>,
}

impl NetConfig {
    fn from_file(f: NetFileConfig) -> Self {
        Self {
            allowed_private_hosts: f.allowed_private_hosts.unwrap_or_default(),
        }
    }
}

/// Compiled `trust.paths`, matched against the canonical project root the
/// trust store keys on. The patterns are kept next to the [`GlobSet`] so a
/// grant can name the one that produced it.
///
/// Reading this from the global `init.lua` adds no power: that file already
/// runs arbitrary Lua in this process. Ask through
/// [`project::policy_grant`](crate::project::policy_grant) so a match is
/// recorded like any other yes.
#[derive(Debug, Clone)]
pub struct TrustConfig {
    matcher: GlobSet,
    patterns: Vec<String>,
    pub prompt: bool,
}

impl Default for TrustConfig {
    fn default() -> Self {
        Self {
            matcher: GlobSet::empty(),
            patterns: Vec::new(),
            prompt: true,
        }
    }
}

impl TrustConfig {
    pub fn from_file(f: TrustFileConfig) -> Result<Self, ConfigError> {
        let patterns = f.paths.unwrap_or_default();
        Ok(Self {
            matcher: Self::compile(&patterns)?,
            patterns,
            prompt: f.prompt.unwrap_or(true),
        })
    }

    /// `literal_separator` is on, unlike [`ModelPolicy`]: a path is segmented,
    /// so `~/src/*` must mean the projects directly under it and `~/src/**`
    /// the whole tree.
    fn compile(patterns: &[String]) -> Result<GlobSet, ConfigError> {
        let mut globset = GlobSetBuilder::new();
        for pattern in patterns {
            let glob = GlobBuilder::new(&expand_home(pattern))
                .literal_separator(true)
                .build()
                .map_err(|source| ConfigError::InvalidTrustPattern {
                    pattern: pattern.clone(),
                    source,
                })?;
            globset.add(glob);
        }
        globset
            .build()
            .map_err(|source| ConfigError::InvalidTrustPattern {
                pattern: String::new(),
                source,
            })
    }

    /// The pattern as the user wrote it, not the expanded form, since it is
    /// what they would search their `init.lua` for.
    pub(crate) fn matched_pattern(&self, root: &Path) -> Option<&str> {
        let matched = *self.matcher.matches(root).first()?;
        self.patterns.get(matched).map(String::as_str)
    }
}

/// Globs are matched against absolute canonical paths, so a leading `~` has to
/// become one. An unknown home leaves the pattern alone, where it simply
/// matches nothing. `~user` is not a home reference and is left alone too.
fn expand_home(pattern: &str) -> String {
    let Some(rest) = pattern
        .strip_prefix('~')
        .filter(|rest| rest.is_empty() || rest.starts_with('/'))
    else {
        return pattern.to_owned();
    };
    match paths::home() {
        Some(home) => format!("{}{rest}", home.display()),
        None => pattern.to_owned(),
    }
}

#[derive(Debug, Clone, Default)]
pub struct PluginsConfig {
    pub enabled: bool,
    pub names: Vec<String>,
    /// Per-plugin option tables, without `enabled`. Each plugin validates its
    /// own via `makima.api.register_options` at load time.
    pub opts: HashMap<String, JsonMap<String, JsonValue>>,
}

impl PluginsConfig {
    pub fn from_plugins(plugins: HashMap<String, PluginFileConfig>) -> Self {
        let mut all: Vec<String> = DEFAULT_BUILTINS
            .iter()
            .filter(|name| plugins.get(**name).and_then(|t| t.enabled).unwrap_or(true))
            .map(|s| s.to_string())
            .collect();

        let mut extra: Vec<&String> = plugins
            .iter()
            .filter(|(name, cfg)| {
                !DEFAULT_BUILTINS.contains(&name.as_str()) && cfg.enabled.unwrap_or(false)
            })
            .map(|(name, _)| name)
            .collect();
        extra.sort();
        all.extend(extra.into_iter().cloned());

        let opts = plugins
            .iter()
            .filter(|(_, cfg)| !cfg.opts.is_empty())
            .map(|(name, cfg)| (name.clone(), cfg.opts.clone()))
            .collect();

        Self {
            enabled: true,
            names: all,
            opts,
        }
    }
}

impl Config {
    pub fn validate(&self) -> Result<(), ConfigError> {
        self.ui.validate_all()?;
        self.agent.validate()?;
        self.provider.validate()?;
        self.storage.validate()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests;
