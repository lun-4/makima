use std::net::SocketAddr;
use std::path::PathBuf;

use clap::{Parser, Subcommand, ValueEnum};
use color_eyre::Result;
use color_eyre::eyre::bail;

use makima_agent::mcp::blocked_mcp_key;
use makima_agent::tools::{BUILTIN_TOOLS, is_builtin_tool};
use makima_config::AgentConfig;
use makima_config::project::TrustMode;
use makima_providers::ModelId;

use crate::cmd::stats::StatsArgs;
use crate::print::OutputFormat;
use makima_cli::DEFAULT_LISTEN;
use makima_cli::storage_setup::{
    StorageServer, parse_advertise, parse_storage_server, select_from_env,
};

pub const STORE_FLAG: &str = "--storage-server";
const BUDGET_ERR: &str = "must be a number of US dollars above 0";

pub fn flag_name(arg: &str) -> &str {
    arg.split_once('=').map_or(arg, |(name, _)| name)
}

#[derive(Clone, ValueEnum, Default)]
pub enum PromptVariant {
    #[default]
    System,
    Research,
    General,
}

#[derive(Clone, ValueEnum, Default)]
pub enum InputFormat {
    #[default]
    Text,
    StreamJson,
}

#[derive(Parser)]
#[command(name = "makima", version, about = "AI coding agent for the terminal")]
pub struct Cli {
    #[command(subcommand)]
    pub command: Option<Command>,

    /// Non-interactive mode. Runs the prompt and exits. Compatible with Claude Code's --print flag
    #[arg(long)]
    pub print: bool,

    /// Initial prompt. Seeds the TUI, or runs headless with --print. Piped stdin is appended after it, or used alone without it
    #[arg(short, long)]
    pub prompt: Option<String>,

    /// Attach an image to the prompt in --print mode as vision content (repeatable)
    #[arg(long = "image", value_name = "PATH")]
    pub images: Vec<PathBuf>,

    /// Model as provider/model-id. Defaults to the saved, configured, or auto-detected model
    #[arg(short, long)]
    pub model: Option<ModelId>,

    /// Include full turn-by-turn messages in --print output
    #[arg(long)]
    pub verbose: bool,

    /// Continue the most recent session in this directory
    #[arg(short = 'l', long = "last")]
    pub last_session: bool,

    /// Continue a session by ID. With no ID (TUI only), open the session picker for this directory
    #[arg(short = 'c', long = "continue", num_args = 0..=1, value_name = "ID")]
    pub continue_session: Option<Option<String>>,

    /// Output format for --print mode
    #[arg(long, value_enum, default_value_t = OutputFormat::Text)]
    pub output_format: OutputFormat,

    /// Input format (text or stream-json for SDK mode)
    #[arg(long, value_enum, default_value_t = InputFormat::Text)]
    pub input_format: InputFormat,

    /// Skip loading custom commands from .makima/commands, .claude/commands, etc.
    #[arg(long)]
    pub no_commands: bool,

    /// Skip user `init.lua` files (global and project) but keep the Lua
    /// host and every builtin plugin running, so tools and the default
    /// keymap still load. Use this to recover from a broken `init.lua`
    /// or keymap override. Only Lua `init.lua` files are affected;
    /// `permissions.toml`, custom commands, and env files load as usual.
    #[arg(long)]
    pub no_plugins: bool,

    /// Run plugin Lua on the interpreter with full debug info (no native codegen)
    #[arg(long)]
    pub no_jit: bool,

    /// Skip all permission prompts (allow everything)
    #[arg(long, alias = "dangerously-skip-permissions")]
    pub yolo: bool,

    /// Gate every bash command through the auto-mode classifier
    #[arg(long)]
    pub automode: bool,

    /// Load shared project `.makima` config for this run without asking and
    /// without recording an answer. For containers and CI, where the state
    /// directory is thrown away anyway. Only use it on a project you trust.
    #[arg(long, conflicts_with = "no_project")]
    pub trust: bool,

    /// Load nothing from the project's `.makima` directory: no init.lua,
    /// permissions.toml, mcp.toml, .env, commands or skills, whatever the
    /// folder's trust. Use it to work in a repository whose `.makima` files
    /// are broken or that you do not want to run.
    #[arg(long)]
    pub no_project: bool,

    /// Exit after the agent completes (for automation workflows)
    #[arg(long)]
    pub exit_on_done: bool,

    /// Pre-approve tools (comma-separated). Accepts PascalCase (Claude Code) or snake_case.
    #[arg(long, value_delimiter = ',', visible_alias = "allowedTools")]
    pub allowed_tools: Vec<String>,

    /// Disallowed tools (comma-separated). Name an MCP tool as `server.tool`,
    /// `server__tool` or `mcp__server__tool`, and a whole server as `server.*`
    /// or `mcp__server`.
    #[arg(long, value_delimiter = ',', visible_alias = "disallowedTools")]
    pub disallowed_tools: Vec<String>,

    /// Session ID for SDK mode
    #[arg(long)]
    pub session_id: Option<String>,

    /// Fork the loaded session under a new ID
    #[arg(long)]
    pub fork_session: bool,

    /// Maximum number of agent turns
    #[arg(long)]
    pub max_turns: Option<u32>,

    /// US dollars a headless run may spend. Once its agents together reach
    /// it, no new request is sent, and a run that still needs one fails.
    #[arg(long, value_name = "USD", value_parser = parse_budget)]
    pub max_budget_usd: Option<f64>,

    /// Seconds a headless run waits for background calls while no agent runs
    /// a turn, before it interrupts them and exits; 0 waits without a limit.
    /// Overrides `agent.background_wait_timeout_secs`
    #[arg(long, value_name = "SECS")]
    pub background_timeout: Option<u64>,

    /// System prompt override
    #[arg(long)]
    pub system_prompt: Option<String>,

    /// Append to system prompt
    #[arg(long)]
    pub append_system_prompt: Option<String>,

    /// Permission mode for SDK
    #[arg(long)]
    pub permission_mode: Option<String>,

    /// Include partial streaming messages in SDK output
    #[arg(long)]
    pub include_partial_messages: bool,

    /// Where sessions and state are stored: auto (the local makima.db, or the host's `makima storage serve` when the state dir is shared with it), off (always the local makima.db), or a ws:// url of a storage server. Overrides MAKIMA_STORAGE_SERVER
    #[arg(long, global = true, value_name = "auto|off|ws://...", value_parser = parse_storage_server)]
    pub storage_server: Option<StorageServer>,

    /// Permission prompt tool (accepted for compat, used in SDK mode)
    #[arg(long, hide = true)]
    pub permission_prompt_tool: Option<String>,

    // Accepted but ignored, so Claude Code SDK callers don't break.
    #[arg(long, hide = true)]
    pub fallback_model: Option<String>,
    #[arg(long, hide = true)]
    pub settings: Option<String>,
    #[arg(long, hide = true)]
    pub setting_sources: Option<String>,
    #[arg(long, hide = true)]
    pub add_dir: Option<String>,
    #[arg(long, hide = true)]
    pub strict_mcp_config: bool,
    #[arg(long, hide = true)]
    pub include_hook_events: bool,
    #[arg(long, hide = true)]
    pub mcp_config: Option<String>,
    #[arg(long, hide = true)]
    pub tools: Option<String>,
    #[arg(long, hide = true)]
    pub betas: Option<String>,
    #[arg(long, hide = true)]
    pub max_thinking_tokens: Option<String>,
    #[arg(long, hide = true)]
    pub effort: Option<String>,
    #[arg(long, hide = true)]
    pub json_schema: Option<String>,
    #[arg(long, hide = true)]
    pub thinking: Option<String>,
    #[arg(long, hide = true)]
    pub thinking_display: Option<String>,
}

impl Cli {
    /// How this run reaches the project's shared config.
    pub fn trust_mode(&self) -> TrustMode {
        if self.no_project {
            TrustMode::Ignore
        } else if self.trust {
            TrustMode::Session
        } else {
            TrustMode::Consult
        }
    }

    pub fn is_worker(&self) -> bool {
        matches!(self.command, Some(Command::Worker { .. }))
    }

    /// The flags that say how a session runs, as a worker takes them. Names
    /// every flag, so that a new one has to say whether it is one of them.
    pub fn worker_args(&self) -> Vec<String> {
        let Self {
            no_commands,
            no_plugins,
            no_jit,
            yolo,
            automode,
            trust,
            no_project,
            allowed_tools,
            disallowed_tools,
            background_timeout,
            system_prompt,
            append_system_prompt,
            storage_server,
            // Of the first session alone.
            model: _,
            last_session: _,
            continue_session: _,
            // The TUI's own.
            command: _,
            prompt: _,
            exit_on_done: _,
            // Of the modes without a TUI.
            print: _,
            images: _,
            verbose: _,
            output_format: _,
            input_format: _,
            session_id: _,
            fork_session: _,
            max_turns: _,
            max_budget_usd: _,
            permission_mode: _,
            include_partial_messages: _,
            permission_prompt_tool: _,
            // Ignored everywhere.
            fallback_model: _,
            settings: _,
            setting_sources: _,
            add_dir: _,
            strict_mcp_config: _,
            include_hook_events: _,
            mcp_config: _,
            tools: _,
            betas: _,
            max_thinking_tokens: _,
            effort: _,
            json_schema: _,
            thinking: _,
            thinking_display: _,
        } = self;
        let switches = [
            ("--no-commands", no_commands),
            ("--no-plugins", no_plugins),
            ("--no-jit", no_jit),
            ("--yolo", yolo),
            ("--automode", automode),
            ("--trust", trust),
            ("--no-project", no_project),
        ];
        let mut args: Vec<String> = switches
            .into_iter()
            .filter(|(_, set)| **set)
            .map(|(flag, _)| flag.to_owned())
            .collect();
        let mut value = |flag: &str, value: &str| args.push(format!("{flag}={value}"));
        for tool in allowed_tools {
            value("--allowed-tools", tool);
        }
        for tool in disallowed_tools {
            value("--disallowed-tools", tool);
        }
        if let Some(secs) = background_timeout {
            value("--background-timeout", &secs.to_string());
        }
        if let Some(prompt) = system_prompt {
            value("--system-prompt", prompt);
        }
        if let Some(prompt) = append_system_prompt {
            value("--append-system-prompt", prompt);
        }
        if let Some(server) = storage_server {
            value("--storage-server", &server.to_string());
        }
        args
    }

    /// The flags of this run that say how a session works, by name. One that
    /// runs already does not hear of them.
    pub fn session_flags(&self) -> Vec<String> {
        let model = self.model.as_ref().map(|_| "--model".to_owned());
        let others = self.worker_args();
        let others = others.iter().map(|arg| flag_name(arg).to_owned());
        let mut flags: Vec<String> = model.into_iter().chain(others).collect();
        flags.retain(|flag| flag != STORE_FLAG);
        // Those of one tool each come in a row.
        flags.dedup();
        flags
    }

    pub fn warn_ignored_flags(&self) {
        let ignored = [
            ("fallback-model", self.fallback_model.is_some()),
            ("settings", self.settings.is_some()),
            ("setting-sources", self.setting_sources.is_some()),
            ("add-dir", self.add_dir.is_some()),
            ("strict-mcp-config", self.strict_mcp_config),
            ("include-hook-events", self.include_hook_events),
            ("mcp-config", self.mcp_config.is_some()),
            ("tools", self.tools.is_some()),
            ("betas", self.betas.is_some()),
            ("max-thinking-tokens", self.max_thinking_tokens.is_some()),
            ("effort", self.effort.is_some()),
            ("json-schema", self.json_schema.is_some()),
            ("thinking", self.thinking.is_some()),
            ("thinking-display", self.thinking_display.is_some()),
        ];
        for (flag, set) in &ignored {
            if *set {
                eprintln!("warning: --{flag} is accepted but ignored");
            }
        }
    }

    /// `--allowed-tools` replaces the allowlist and rejects an unknown name;
    /// `--disallowed-tools` adds to the denylist unchecked, because plugins
    /// have yet to register their tools and MCP servers have yet to list
    /// theirs. A name goes in under each of its readings: `srv__get` can be a
    /// plugin's own tool or the tool `get` of a server `srv`.
    pub fn apply_tool_flags(&self, agent: &mut AgentConfig) -> Result<()> {
        if !self.allowed_tools.is_empty() {
            agent.allowed_tools = self
                .allowed_tools
                .iter()
                .map(|t| normalize_tool_name(t))
                .collect::<Result<Vec<_>>>()?;
        }
        agent
            .disabled_tools
            .extend(self.disallowed_tools.iter().flat_map(|name| {
                match blocked_mcp_key(name) {
                    // No plugin tool has a dot in its name, and the snake_case
                    // of `srv.getAll` would be the key of another tool.
                    Some(key) if name.contains('.') => vec![key],
                    key => tool_name_forms(name).into_iter().chain(key).collect(),
                }
            }));
        Ok(())
    }

    /// `--storage-server`, else `MAKIMA_STORAGE_SERVER`, else auto.
    pub fn storage_selection(&self) -> Result<StorageServer> {
        select_from_env(self.storage_server.clone())
    }

    pub fn is_sdk_mode(&self) -> bool {
        self.print && matches!(self.input_format, InputFormat::StreamJson)
    }
}

#[derive(Subcommand)]
pub enum Command {
    /// Manage API authentication
    Auth {
        #[command(subcommand)]
        action: AuthAction,
    },
    /// List all available models
    Models {
        /// Refetch the models.dev catalog, ignoring its 24h cache
        #[arg(long)]
        refresh: bool,
    },
    /// List stored sessions as JSON
    Sessions {
        #[arg(long)]
        json: bool,
    },
    /// Show token usage and cost per day, week, month or session
    Stats(StatsArgs),
    /// Run the index tool on a file to see how it looks like
    Index { path: String },
    /// Manage MCP server authentication
    Mcp {
        #[command(subcommand)]
        action: McpAction,
    },
    /// Update makima to the latest version
    Update {
        /// Skip confirmation prompt
        #[arg(short = 'y', long)]
        yes: bool,
        /// Disable syntax highlighting
        #[arg(long)]
        no_color: bool,
    },
    /// Rollback to the previous version
    Rollback,
    /// Run as an ACP (Agent Client Protocol) server over stdio
    Acp {
        /// Model as provider/model-id
        #[arg(short, long)]
        model: Option<ModelId>,
        /// Skip all permission prompts
        #[arg(long)]
        yolo: bool,
        /// Gate every bash command through the auto-mode classifier
        #[arg(long)]
        automode: bool,
    },
    /// Show the rendered system prompt or tool definitions
    Prompt {
        /// Prompt variant: system (default), research, general
        #[arg(value_enum, default_value_t = PromptVariant::System)]
        variant: PromptVariant,
        /// Append the plan mode reminder to the system prompt
        #[arg(long)]
        plan: bool,
        /// Show tool definitions (JSON) instead of prompt text
        #[arg(long)]
        tools: bool,
        /// With --tools: show only tool names, one per line
        #[arg(long, requires = "tools")]
        names: bool,
    },
    /// Manage projects that may load automatic shared project configuration
    Trust {
        #[command(subcommand)]
        action: TrustAction,
    },
    #[cfg(feature = "ukai")]
    #[command(flatten)]
    Ukai(crate::ukai::Command),
    /// Manage the session store (makima.db)
    Storage {
        #[command(subcommand)]
        action: StorageAction,
    },
    /// Run one thread for the daemon that started this process, which learns on
    /// stdout where to connect
    #[command(hide = true)]
    Worker {
        /// The version of whoever starts it
        #[arg(long)]
        started_by: Option<String>,
    },
}

#[derive(Subcommand)]
pub enum StorageAction {
    /// Serve this machine's makima.db to makimas in VMs that share the state dir
    Serve {
        /// Address to listen on
        #[arg(long, default_value = DEFAULT_LISTEN)]
        listen: SocketAddr,
        /// The ws:// url clients connect to, when it differs from the listen address (required to listen on 0.0.0.0 or ::)
        #[arg(long, value_name = "WS_URL", value_parser = parse_advertise)]
        advertise: Option<String>,
    },
    /// Print a session's journal as JSONL
    Export {
        /// Session ID
        session_id: String,
    },
    /// Delete the logs and state files the import archived under sessions/archive/
    PruneArchive {
        /// Skip the confirmation prompt
        #[arg(long)]
        yes: bool,
    },
}

#[derive(Subcommand)]
pub enum TrustAction {
    /// Trust a project to load automatic shared .makima configuration
    Add {
        /// Project to trust. Defaults to the current directory
        path: Option<PathBuf>,
        /// Skip the confirmation prompt
        #[arg(long)]
        yes: bool,
    },
    /// Remove a stored project trust decision
    Remove {
        /// Project to remove. Defaults to the current directory
        path: Option<PathBuf>,
    },
    /// List stored project trust decisions
    List,
}

#[derive(Subcommand)]
pub enum McpAction {
    /// Authenticate with an MCP server
    Auth {
        /// Server name from config
        server: String,
    },
    /// Remove stored OAuth credentials for an MCP server
    Logout {
        /// Server name from config
        server: String,
    },
}

#[derive(Subcommand)]
pub enum AuthAction {
    /// Authenticate with a provider (interactive if no provider specified)
    Login {
        /// Provider slug (e.g. zai, openai, deepseek). Omit for interactive selection.
        provider: Option<String>,
    },
    /// Remove stored credentials for a provider
    Logout {
        /// Provider slug (e.g. openai, deepseek)
        provider: String,
    },
    /// Show authentication status for all providers
    Status,
}

/// The names a tool from the command line may be registered under: as written,
/// which can have capitals for a plugin's tool, or Claude Code's PascalCase in
/// snake_case.
pub fn tool_name_forms(name: &str) -> [String; 2] {
    [name.to_owned(), snake_case(name)]
}

/// A cap of zero, or one that is no number, would never let a run start or
/// never stop it.
fn parse_budget(value: &str) -> Result<f64, String> {
    value
        .parse()
        .ok()
        .filter(|usd: &f64| usd.is_finite() && *usd > 0.0)
        .ok_or_else(|| BUDGET_ERR.to_owned())
}

fn snake_case(name: &str) -> String {
    let mut result = String::with_capacity(name.len() + 4);
    for (i, c) in name.chars().enumerate() {
        if c.is_ascii_uppercase() {
            if i > 0 {
                result.push('_');
            }
            result.push(c.to_ascii_lowercase());
        } else {
            result.push(c);
        }
    }
    result
}

fn normalize_tool_name(name: &str) -> Result<String> {
    let result = snake_case(name);
    if !is_builtin_tool(&result) {
        bail!(
            "unknown tool '{}'. Valid tools: {}",
            name,
            BUILTIN_TOOLS.join(", ")
        );
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::error::ErrorKind;
    use test_case::test_case;

    const PROMPT: &str = "hello";
    const PROMPT_EQUALS_ARG: &str = "--prompt=hello";
    const SESSION_ID: &str = "abc";

    #[test_case("Read", "read")]
    #[test_case("Bash", "bash")]
    #[test_case("CodeExecution", "code_execution")]
    #[test_case("code_execution", "code_execution"; "snake_passthrough")]
    #[test_case("task_spawn", "task_spawn"; "tool_not_named_after_its_plugin")]
    #[test_case("TaskWait", "task_wait")]
    #[test_case("plan_submit", "plan_submit"; "plan_submit")]
    fn normalize_tool_name_valid_inputs(input: &str, expected: &str) {
        assert_eq!(normalize_tool_name(input).unwrap(), expected);
    }

    #[test_case("NonExistentTool"; "no_such_tool")]
    #[test_case("bars"; "plugin_without_a_tool")]
    #[test_case("Task"; "plugin_whose_tools_have_other_names")]
    fn normalize_tool_name_rejects_unknown(name: &str) {
        let result = normalize_tool_name(name);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("unknown tool"));
    }

    #[test]
    fn normalize_tool_name_multi_edit_rejects_snake_variant() {
        assert!(normalize_tool_name("MultiEdit").is_err());
    }

    #[test_case(&["makima"] => (None, false, false) ; "no_session_flags")]
    #[test_case(&["makima", "-c"] => (Some(None), false, false) ; "short_bare_continue_opens_picker")]
    #[test_case(&["makima", "--continue"] => (Some(None), false, false) ; "long_bare_continue_opens_picker")]
    #[test_case(&["makima", "-c", SESSION_ID] => (Some(Some(SESSION_ID.into())), false, false) ; "short_continue_with_id")]
    #[test_case(&["makima", "--continue", SESSION_ID] => (Some(Some(SESSION_ID.into())), false, false) ; "long_continue_with_id")]
    #[test_case(&["makima", "-c", "--yolo"] => (Some(None), false, true) ; "bare_continue_does_not_swallow_a_following_flag")]
    #[test_case(&["makima", "-l"] => (None, true, false) ; "short_last")]
    #[test_case(&["makima", "--last"] => (None, true, false) ; "long_last")]
    fn session_flags_parse(args: &[&str]) -> (Option<Option<String>>, bool, bool) {
        let cli = Cli::parse_from(args);
        (cli.continue_session, cli.last_session, cli.yolo)
    }

    #[test_case(&["makima", "-p", PROMPT] => (Some(PROMPT.into()), false) ; "short_prompt")]
    #[test_case(&["makima", "--prompt", PROMPT] => (Some(PROMPT.into()), false) ; "long_prompt")]
    #[test_case(&["makima", PROMPT_EQUALS_ARG] => (Some(PROMPT.into()), false) ; "long_equals_prompt")]
    #[test_case(&["makima", "--print"] => (None, true) ; "print_is_long_only_flag")]
    #[test_case(&["makima", "--print", "-p", PROMPT] => (Some(PROMPT.into()), true) ; "print_with_prompt")]
    fn prompt_flags_parse(args: &[&str]) -> (Option<String>, bool) {
        let cli = Cli::parse_from(args);
        (cli.prompt, cli.print)
    }

    #[test_case(&["makima", "-p"] => ErrorKind::InvalidValue ; "bare_short_p_needs_a_prompt")]
    #[test_case(&["makima", "--resume"] => ErrorKind::UnknownArgument ; "legacy_resume")]
    #[test_case(&["makima", "--session"] => ErrorKind::UnknownArgument ; "legacy_session")]
    #[test_case(&["makima", "--continue-last"] => ErrorKind::UnknownArgument ; "legacy_continue_last")]
    #[test_case(&["makima", "-s"] => ErrorKind::UnknownArgument ; "legacy_short_s")]
    #[test_case(&["makima", "resume"] => ErrorKind::InvalidSubcommand ; "misremembered_subcommand")]
    #[test_case(&["makima", "fix the bug"] => ErrorKind::InvalidSubcommand ; "bare_prompt")]
    fn invalid_arguments_are_rejected(args: &[&str]) -> ErrorKind {
        Cli::try_parse_from(args)
            .err()
            .unwrap_or_else(|| panic!("{args:?} must be rejected"))
            .kind()
    }

    #[test_case(&["makima", "-c", SESSION_ID, "--prompt=hello", "--exit-on-done", "--storage-server=off"], &[] ; "those_of_the_tui")]
    #[test_case(&["makima", "-l", "-m", "openai/gpt-5", "--yolo", "--disallowed-tools=bash,write"], &["--model", "--yolo", "--disallowed-tools"] ; "those_of_the_session")]
    fn flags_that_a_running_session_does_not_hear_of(args: &[&str], expected: &[&str]) {
        assert_eq!(Cli::parse_from(args).session_flags(), expected);
    }

    /// The daemon keeps them for a thread as they were on the command line, for every worker that the
    /// thread will ever have. Where one does not parse any more, the thread does not start, which is
    /// better than one that may do more than the user allowed. So a flag that gets another name keeps
    /// this one too.
    #[test_case("--trust" ; "of a folder that is trusted")]
    #[test_case("--no-project" ; "of one whose settings do not count")]
    fn flags_that_were_kept_for_a_thread_still_parse(of_the_folder: &str) {
        let kept = [
            "--no-commands",
            "--no-plugins",
            "--no-jit",
            "--yolo",
            "--automode",
            of_the_folder,
            "--allowed-tools=read",
            "--allowed-tools=grep",
            "--disallowed-tools=bash",
            "--background-timeout=7",
            "--system-prompt=-be brief",
            "--append-system-prompt=-be brief",
        ];
        let args = ["makima"].iter().chain(&kept).chain(&["worker"]);
        let worker = Cli::try_parse_from(args).unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(worker.worker_args(), kept, "and they are still written so");
    }

    /// What a worker reads from its arguments is what the user told the TUI.
    #[test]
    fn worker_args_carry_the_flags_that_sessions_run_with() {
        const PROMPT_TEXT: &str = "-be brief";
        let cli = Cli::parse_from([
            "makima",
            "--no-commands",
            "--no-plugins",
            "--no-jit",
            "--yolo",
            "--automode",
            "--trust",
            "--allowed-tools=read,grep",
            "--disallowed-tools=bash",
            "--background-timeout=7",
            &format!("--system-prompt={PROMPT_TEXT}"),
            &format!("--append-system-prompt={PROMPT_TEXT}"),
            "--storage-server=off",
            "--model=openai/gpt-5",
            "--exit-on-done",
            "--prompt=hello",
        ]);
        let args = ["makima".to_owned()].into_iter().chain(cli.worker_args());
        let worker = Cli::parse_from(args.chain(["worker".to_owned()]));

        assert!(worker.no_commands && worker.no_plugins && worker.no_jit);
        assert!(worker.yolo && worker.automode && worker.trust);
        assert_eq!(worker.allowed_tools, ["read", "grep"]);
        assert_eq!(worker.disallowed_tools, ["bash"]);
        assert_eq!(worker.background_timeout, Some(7));
        assert_eq!(worker.system_prompt.as_deref(), Some(PROMPT_TEXT));
        assert_eq!(worker.append_system_prompt.as_deref(), Some(PROMPT_TEXT));
        assert_eq!(worker.storage_server, Some(StorageServer::Off));
        assert_eq!(worker.model, None, "the session has one");
        assert_eq!(worker.prompt, None);
        assert!(!worker.exit_on_done);
    }

    const BARE_URL: &str = "ws://10.0.0.1:7744";
    const SLASH_URL: &str = "ws://10.0.0.1:7744/";
    const OTHER_PATH_URL: &str = "ws://10.0.0.1:7744/v2/store";
    const URL: &str = "ws://10.0.0.1:7744/v1/store";

    #[test_case(&[] => Some(None); "absent")]
    #[test_case(&["--storage-server", "auto"] => Some(Some(StorageServer::Auto)); "auto")]
    #[test_case(&["--storage-server", "off"] => Some(Some(StorageServer::Off)); "off")]
    #[test_case(&["--storage-server", URL] => Some(Some(StorageServer::Url(URL.to_owned()))); "ws_url")]
    #[test_case(&["sessions", "--json", "--storage-server", "off"] => Some(Some(StorageServer::Off)); "global_after_subcommand")]
    #[test_case(&["--storage-server", "wss://x/v1/store"] => None; "tls_url_is_invalid")]
    #[test_case(&["--storage-server", "ws://"] => None; "bare_scheme_is_invalid")]
    #[test_case(&["--storage-server", "on"] => None; "unknown_word_is_invalid")]
    #[test_case(&["--storage-server", BARE_URL] => Some(Some(StorageServer::Url(URL.to_owned()))); "bare_host_gets_the_store_path")]
    #[test_case(&["--storage-server", SLASH_URL] => Some(Some(StorageServer::Url(URL.to_owned()))); "root_path_gets_the_store_path")]
    #[test_case(&["--storage-server", OTHER_PATH_URL] => None; "other_path_is_invalid")]
    fn storage_server_flag_parses(args: &[&str]) -> Option<Option<StorageServer>> {
        Cli::try_parse_from(std::iter::once("makima").chain(args.iter().copied()))
            .ok()
            .map(|cli| cli.storage_server)
    }
}
