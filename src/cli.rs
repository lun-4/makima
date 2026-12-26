use std::ffi::OsString;
use std::net::{Ipv4Addr, SocketAddr};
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
use crate::storage_setup::{StorageServer, parse_storage_server, select_from_env};

const STORE_FLAG: &str = "--storage-server";
pub const DEFAULT_LISTEN: &str = "127.0.0.1:7744";
pub const DEFAULT_WEB: &str = "127.0.0.1:7745";

fn flag_name(arg: &str) -> &str {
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
    pub max_budget_usd: Option<String>,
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

    /// The flags that every worker of this TUI runs with. Names every flag, so
    /// that a new one has to say whether it is the worker's.
    pub fn is_owned_worker(&self) -> bool {
        matches!(self.command, Some(Command::Worker { owned: true, .. }))
    }

    pub fn worker_args(&self) -> Vec<OsString> {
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
            // See `first_worker_args`.
            model: _,
            last_session: _,
            continue_session: _,
            // The TUI's own.
            command: _,
            prompt: _,
            exit_on_done: _,
            // Without a TUI there is no worker.
            print: _,
            images: _,
            verbose: _,
            output_format: _,
            input_format: _,
            session_id: _,
            fork_session: _,
            max_turns: _,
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
            max_budget_usd: _,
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
        let mut args: Vec<OsString> = switches
            .into_iter()
            .filter(|(_, set)| **set)
            .map(|(flag, _)| flag.into())
            .collect();
        let mut value = |flag: &str, value: &str| args.push(format!("{flag}={value}").into());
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

    /// Of [`Self::worker_args`], those that also hold for later workers of a session that a daemon
    /// has by then. What allows more counts for one run, and the daemon has a store of its own.
    pub fn lasting_args(&self) -> Vec<String> {
        const NOT_LASTING: [&str; 3] = ["--yolo", "--trust", STORE_FLAG];
        let args = self.worker_args().into_iter();
        args.map(|arg| arg.to_string_lossy().into_owned())
            .filter(|arg| !NOT_LASTING.contains(&flag_name(arg)))
            .collect()
    }

    /// The flags for the worker of the first tab alone: later tabs start on
    /// the saved model, with a session of their own.
    pub fn first_worker_args(&self) -> Vec<OsString> {
        let mut args = Vec::new();
        if let Some(model) = &self.model {
            args.push(format!("--model={model}").into());
        }
        if let Some(Some(id)) = &self.continue_session {
            args.push(format!("--continue={id}").into());
        } else if self.last_session {
            args.push("--last".into());
        }
        args
    }

    /// The flags of this run that say how a session works, by name. One that
    /// runs already does not hear of them.
    pub fn session_flags(&self) -> Vec<String> {
        let model = self.model.as_ref().map(|_| "--model".to_owned());
        let others = self.worker_args().into_iter().map(|arg| {
            let arg = arg.to_string_lossy();
            flag_name(&arg).to_owned()
        });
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
            ("max-budget-usd", self.max_budget_usd.is_some()),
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
    /// Run this machine's ukai daemon
    Daemon {
        /// Address the session store listens on
        #[arg(long, default_value = DEFAULT_LISTEN)]
        listen: SocketAddr,
        /// The ws:// url clients connect to, when it differs from the listen address (required to listen on 0.0.0.0 or ::)
        #[arg(long, value_name = "WS_URL", value_parser = parse_advertise)]
        advertise: Option<String>,
        /// Reach other machines through your own iroh relay, or `off` for direct connections only
        #[arg(long, value_name = "URL|off")]
        relay: Option<String>,
        /// Do not publish this machine's address or look others up by id
        #[arg(long)]
        no_discovery: bool,
        /// Do not look for your other machines on the local network, or answer them there
        #[arg(long)]
        no_local_discovery: bool,
        /// Where browsers of this machine find the web client, on 127.0.0.1, or `off`
        #[arg(long, value_name = "ADDR|off", default_value = DEFAULT_WEB, value_parser = parse_web)]
        web: WebAddress,
        /// Where phones find the web client: the https:// address of the files that `makima ukai web --export` wrote
        #[arg(long, value_name = "URL", value_parser = parse_phone_page)]
        phone_page: Option<String>,
        /// Where copies of projects land on this machine (default: `projects` in makima's data directory)
        #[arg(long, value_name = "DIR")]
        projects_dir: Option<PathBuf>,
        #[command(subcommand)]
        action: Option<DaemonAction>,
    },
    /// Open the threads of all your machines, through this machine's ukai daemon
    Ukai {
        #[command(subcommand)]
        action: Option<UkaiAction>,
    },
    /// Manage the session store (makima.db)
    Storage {
        #[command(subcommand)]
        action: StorageAction,
    },
    /// Run the sessions of one tab for the process that started this one, which
    /// learns on stdout where to connect
    #[command(hide = true)]
    Worker {
        /// What a blank session starts on without a saved model that can be used
        #[arg(long)]
        beside_model: Option<ModelId>,
        /// Whoever started this can answer the folder trust question
        #[arg(long)]
        ask_trust: bool,
        /// A daemon runs this worker, on the store that it serves
        #[arg(long)]
        owned: bool,
    },
}

#[derive(Subcommand)]
pub enum DaemonAction {
    /// Join the machines of whoever printed the ticket
    Enroll {
        #[arg(
            required_unless_present = "print_ticket",
            conflicts_with = "print_ticket"
        )]
        ticket: Option<String>,
        /// Print a ticket for another machine; it works once, for 10 minutes
        #[arg(long)]
        print_ticket: bool,
    },
    /// Shut a machine out for good, for example a stolen one
    Revoke {
        /// Node ID, as `makima ukai nodes` prints it
        node: String,
        /// Keep a machine that the revoked one had introduced
        #[arg(long, value_name = "NODE")]
        keep: Vec<String>,
        /// Undo a revocation that the revoked machine had made
        #[arg(long, value_name = "NODE")]
        decline: Vec<String>,
        /// Skip the confirmation prompt
        #[arg(short = 'y', long)]
        yes: bool,
    },
}

#[derive(Subcommand)]
pub enum UkaiAction {
    /// Manage the projects your machines share
    Project {
        #[command(subcommand)]
        action: ProjectAction,
    },
    /// List your machines
    Nodes,
    /// Print an address that opens the web client in a browser of this machine; it works once
    Web {
        /// End every browser session of this machine instead
        #[arg(long)]
        log_out: bool,
        /// Write the web client's files to a folder, to put on a web server for your phone
        #[arg(long, value_name = "DIR", conflicts_with = "log_out")]
        export: Option<PathBuf>,
    },
    /// Show a QR code and a command that add a phone or a machine; they work once, for 10 minutes
    #[command(alias = "phone")]
    Invite,
    /// Start and use threads on any of your machines
    Thread {
        #[command(subcommand)]
        action: ThreadAction,
    },
    /// List the models that a machine's providers offer
    Models {
        /// The machine, this one by default
        #[arg(long, value_name = "NODE")]
        on: Option<String>,
        /// Ask the providers again instead of using a list that is up to an hour old
        #[arg(long)]
        refresh: bool,
    },
    /// List the entries of the daemon's composition, with what is wrong with them
    Plugins,
    /// Run a command of a plugin, or list them all
    Command {
        name: Option<String>,
        /// Passed on as they are, with a space between them
        #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
        arguments: Vec<String>,
    },
    /// Check ukai.luau and your plugins without running them; needs no daemon
    Check,
    /// Let go of an entry that could not clean up. It stays off until its source or ukai.luau changes,
    /// and no other spawner stands in for one of yours
    ForceRelease {
        /// As `makima ukai plugins` shows it, for example group/child
        entry: String,
    },
    /// Read ukai.luau and your plugins again
    ReloadPlugins {
        /// Go on, and reload whenever a file changes
        #[arg(long)]
        watch: bool,
        /// Go on without a ukai.luau that is gone. Workers then start without a sandbox of yours,
        /// and copies without your transfer policy
        #[arg(long, conflicts_with = "watch")]
        use_defaults: bool,
    },
}

#[derive(Subcommand)]
pub enum ThreadAction {
    /// List the threads of all your machines
    List,
    /// Start a thread. `@project:<NAME>` and `@node:<NAME>` in the message choose where
    Start {
        message: String,
        /// Its id; without one the thread gets an empty folder of its own
        #[arg(long, value_name = "ID")]
        project: Option<String>,
        /// The machine, the project's primary by default
        #[arg(long, value_name = "NODE")]
        on: Option<String>,
        /// As in provider/model
        #[arg(long)]
        model: Option<String>,
        /// Copy the project from this machine when its primary is offline
        #[arg(long, value_name = "NODE")]
        from: Option<String>,
        /// Do not ask before a big copy
        #[arg(long)]
        yes: bool,
    },
    /// Send a message to a thread
    Send { thread: String, message: String },
    /// Print what was said in a thread, also when its folder is gone
    Show { thread: String },
    /// End the worker of a thread; the next message starts another one
    Stop { thread: String },
    /// Delete a thread and everything said in it
    Delete { thread: String },
}

#[derive(Subcommand)]
pub enum ProjectAction {
    /// Make a folder of this machine a project
    Add {
        /// Defaults to the current directory
        path: Option<PathBuf>,
        /// Defaults to the folder's name
        #[arg(long)]
        name: Option<String>,
    },
    /// List projects with their primary and copies
    List,
    /// Forget a project; its folders stay
    Remove {
        /// Project ID
        project: String,
    },
    /// Point a project at its primary folder after you moved it
    Relocate {
        /// Project ID
        project: String,
        path: PathBuf,
    },
    /// Copy a project to another machine, straight from its primary
    Copy {
        /// Project ID
        project: String,
        /// Node ID of the machine that gets the copy
        #[arg(long, value_name = "NODE")]
        to: String,
        /// Copy from this machine's copy instead, for example while the primary is offline
        #[arg(long, value_name = "NODE")]
        from: Option<String>,
        /// Copy more than 1 GiB without asking
        #[arg(short = 'y', long)]
        yes: bool,
    },
    /// Make a copy the primary; the old primary becomes a copy, and both folders stay
    MakePrimary {
        /// Project ID
        project: String,
        /// Node ID of the machine that has the copy
        #[arg(long, value_name = "NODE")]
        on: String,
    },
    /// Remove a copy; its folder is deleted if ukai made it
    RemoveCopy {
        /// Project ID
        project: String,
        /// Node ID of the machine that has the copy
        #[arg(long, value_name = "NODE")]
        on: String,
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

/// `None` serves no web client.
#[derive(Clone, Copy, Debug)]
pub struct WebAddress(pub Option<SocketAddr>);

fn parse_web(value: &str) -> Result<WebAddress, String> {
    if value == "off" {
        return Ok(WebAddress(None));
    }
    let address: SocketAddr = value
        .parse()
        .map_err(|_| format!("expected an address like {DEFAULT_WEB} or off, got '{value}'"))?;
    if address.ip() != Ipv4Addr::LOCALHOST {
        return Err("the web client is served on 127.0.0.1 only".to_owned());
    }
    Ok(WebAddress(Some(address)))
}

const LOCAL_HOSTS: [&str; 2] = ["127.0.0.1", "localhost"];

/// A browser gives a page the keys and the network that this needs on https alone, and on the
/// machine itself.
fn parse_phone_page(value: &str) -> Result<String, String> {
    let is_safe = match value.split_once("://") {
        Some(("https", rest)) => !rest.is_empty(),
        Some(("http", rest)) => {
            let authority = rest.split('/').next().unwrap_or_default();
            let (host, port) = authority.split_once(':').unwrap_or((authority, "80"));
            LOCAL_HOSTS.contains(&host) && port.parse::<u16>().is_ok()
        }
        _ => false,
    };
    if is_safe && !value.contains(['#', '?']) {
        return Ok(value.to_owned());
    }
    Err(format!(
        "expected an https:// address without ? and #, got '{value}'"
    ))
}

fn parse_advertise(value: &str) -> Result<String, String> {
    match parse_storage_server(value)? {
        StorageServer::Url(url) => Ok(url),
        StorageServer::Auto | StorageServer::Off => {
            Err(format!("expected a ws:// url, got '{value}'"))
        }
    }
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

    #[test_case("https://phone.example/ukai/", true)]
    #[test_case("http://127.0.0.1:8080/ukai", true)]
    #[test_case("http://localhost", true)]
    #[test_case("http://127.0.0.1.evil.example/", false)]
    #[test_case("http://localhost.evil.example", false)]
    #[test_case("http://localhost:80@evil.example/", false)]
    #[test_case("http://phone.example/", false)]
    #[test_case("https://phone.example/?a", false)]
    #[test_case("https://", false)]
    fn the_phone_page_is_on_https_or_on_this_machine(page: &str, accepted: bool) {
        assert_eq!(parse_phone_page(page).is_ok(), accepted);
    }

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

    #[test_case("invite")]
    #[test_case("phone")]
    fn a_device_is_invited_by_either_name(name: &str) {
        let cli = Cli::parse_from(["makima", "ukai", name]);
        let Some(Command::Ukai { action }) = cli.command else {
            panic!("not a ukai command");
        };
        assert!(matches!(action, Some(UkaiAction::Invite)));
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
        let program = [OsString::from("makima")];
        let args = program.into_iter().chain(cli.worker_args());
        let worker = Cli::parse_from(args.chain(["worker".into()]));

        assert!(worker.no_commands && worker.no_plugins && worker.no_jit);
        assert!(worker.yolo && worker.automode && worker.trust);
        assert_eq!(worker.allowed_tools, ["read", "grep"]);
        assert_eq!(worker.disallowed_tools, ["bash"]);
        assert_eq!(worker.background_timeout, Some(7));
        assert_eq!(worker.system_prompt.as_deref(), Some(PROMPT_TEXT));
        assert_eq!(worker.append_system_prompt.as_deref(), Some(PROMPT_TEXT));
        assert_eq!(worker.storage_server, Some(StorageServer::Off));
        assert_eq!(worker.model, None, "a later tab starts on the saved model");
        assert_eq!(worker.prompt, None);
        assert!(!worker.exit_on_done);
    }

    #[test_case(&["--disallowed-tools=bash,write", "--allowed-tools=read"], &["--allowed-tools=read", "--disallowed-tools=bash", "--disallowed-tools=write"] ; "tools")]
    #[test_case(&["--no-project", "--no-plugins", "--no-commands"], &["--no-commands", "--no-plugins", "--no-project"] ; "what_is_not_loaded")]
    #[test_case(&["--system-prompt=a=b", "--append-system-prompt=c"], &["--system-prompt=a=b", "--append-system-prompt=c"] ; "prompts")]
    #[test_case(&["--yolo", "--trust", "--storage-server=off", "--model=openai/gpt-5"], &[] ; "not_what_counts_for_one_run")]
    fn a_session_keeps_what_restricts_it(given: &[&str], expected: &[&str]) {
        let cli = Cli::parse_from(["makima"].iter().chain(given));
        assert_eq!(cli.lasting_args(), expected);
    }

    #[test_case(&["--model=openai/gpt-5"], &["--model=openai/gpt-5"]; "model")]
    #[test_case(&["-c", SESSION_ID], &["--continue=abc"]; "session")]
    #[test_case(&["-l"], &["--last"]; "last session")]
    #[test_case(&["-c"], &[]; "the picker is the tui's")]
    fn first_worker_opens_what_the_user_named(given: &[&str], expected: &[&str]) {
        let cli = Cli::parse_from(["makima"].iter().chain(given));
        assert_eq!(cli.first_worker_args(), expected);
    }
}
