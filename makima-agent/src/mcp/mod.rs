//! MCP client: manages transports and routes tool calls to servers.
//!
//! Tool names are namespaced as `server.tool` so two servers can both expose `search`
//! without colliding. Names are deduped via `Arc<str>` in a small cache.
//!
//! All mutable state lives in the `run` task, which owns `McpManagerInner` exclusively.
//! Commands come in through a channel (one at a time, no interleaving). Reads go through
//! two lock-free `ArcSwap`s: a `ToolIndex` for tool calls and an `McpSnapshot` for the UI.
//! This way a slow tool call never blocks a toggle and vice versa.
//!
//! Servers connect inside `run`, not in `start`, so a slow `initialize` never delays the
//! caller's first frame. Whoever needs the tools waits on `McpHandle::ready`. Connects
//! land alongside commands, so one slow server holds up neither a fast one nor a shutdown.
//!
//! `McpSnapshotReader` is a read-only handle. Outside code physically cannot publish a
//! snapshot, so the "only `run` publishes" invariant is enforced by the type system.

pub mod config;
mod disallowed;
pub mod error;
pub mod http;
pub mod oauth;
pub mod protocol;
pub mod stdio;
mod tool_search;
pub mod transport;

use makima_domain::LockExt;
use std::borrow::Cow;
use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet};
use std::convert::Infallible;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arc_swap::ArcSwap;
use event_listener::{Event, EventListener};
use futures::future::join_all;
use makima_commands::{
    AgentTurn, CommandBehavior, CommandContent, CommandDocs, CommandError, CommandFuture,
    CommandInvocation, CommandOutcome, CommandRegistry, CommandSpec, Producer, ProducerPrecedence,
    PromptReference, Registration, TargetCapabilities, TargetCapability,
};
use makima_config::ProjectConfig;
use makima_providers::{ContentBlock, Message};
use makima_storage::StateDir;
use serde_json::{Value, json};
use tracing::{info, warn};

use self::config::{
    McpConfig, McpConfigErrors, McpServerInfo, McpServerStatus, OauthClientConfig, RawServerConfig,
    RawTransport, ServerConfig, Transport, load_config, parse_server, transport_kind,
};
pub(crate) use self::disallowed::is_blocked;
pub use self::disallowed::{
    AMBIGUOUS_NAME_ERR, MCP_CONFIG_ERR, UNKNOWN_SERVER_ERR, UNKNOWN_TOOL_WARNING, blocked_mcp_key,
    check_configured_servers, unknown_tools_warning,
};
use self::error::McpError;
use self::http::HttpTransport;
use self::stdio::StdioTransport;
#[cfg(test)]
pub(crate) use self::tool_search::SEARCH_EMPTY_QUERY;
pub use self::tool_search::TOOL_SEARCH_TOOL_NAME;
use self::tool_search::{SearchQuery, render_results, split_loads, tool_search_definition};
use self::transport::McpTransport;
use crate::tools::schema::sanitize_tool_input_schema;
use crate::tools::{CallOrigin, ToolFilter, ToolRegistry};

const SEPARATOR: &str = ".";
const WIRE_SEPARATOR: &str = "__";
/// Follows the number of servers whose tools a turn goes without.
pub const MCP_SERVERS_NOT_READY: &str =
    "MCP servers are not ready; their tools are unavailable for this turn";
pub const UNKNOWN_MCP: &str = "unknown_mcp";
const PROMPT_SEPARATOR: &str = ":";
/// Below this many deferrable tools, a search round-trip plus its
/// prompt-cache miss cost more than a handful of upfront definitions.
/// Overridden by `defer_tools` in mcp.toml.
const DEFAULT_DEFER_TOOLS: usize = 10;

/// Convert internal qualified name (`server.tool`) to wire format (`server__tool`)
/// for LLM provider APIs that reject dots in tool names.
///
/// Lossless: server names can't contain `__` (only alphanumeric + `-`),
/// so the first `__` in the wire name is always the separator boundary. A name
/// without a dot stays as it is.
pub fn wire_tool_name(qualified: &str) -> Cow<'_, str> {
    match qualified.split_once(SEPARATOR) {
        Some((server, tool)) => Cow::Owned(format!("{server}{WIRE_SEPARATOR}{tool}")),
        None => Cow::Borrowed(qualified),
    }
}

/// Convert wire format (`server__tool`) back to internal qualified name (`server.tool`).
///
/// Only the first `__` is the separator — tool names may contain underscores.
pub fn internal_tool_name(wire: &str) -> String {
    wire.replacen(WIRE_SEPARATOR, SEPARATOR, 1)
}
const MCP_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(2);

struct McpToolDef {
    qualified_name: Arc<str>,
    raw_name: String,
    description: String,
    input_schema: Value,
}

struct McpPromptDef {
    qualified_name: String,
    raw_name: String,
    description: String,
    arguments: Vec<protocol::PromptArgument>,
    identity: Arc<()>,
}

impl McpPromptDef {
    fn from_info(server_name: &str, info: protocol::PromptInfo) -> Self {
        Self {
            qualified_name: format!("{server_name}{SEPARATOR}{}", info.name),
            raw_name: info.name,
            description: info.description.unwrap_or_default(),
            arguments: info.arguments,
            identity: Arc::new(()),
        }
    }

    fn to_info(&self, server_name: &str) -> McpPromptInfo {
        McpPromptInfo {
            display_name: format!("{server_name}{PROMPT_SEPARATOR}{}", self.raw_name),
            qualified_name: self.qualified_name.clone(),
            description: self.description.clone(),
            arguments: self
                .arguments
                .iter()
                .map(|a| McpPromptArg {
                    name: a.name.clone(),
                    description: a.description.clone().unwrap_or_default(),
                    required: a.required,
                })
                .collect(),
        }
    }
}

/// Entry index, its `attempt`, and how the connect ended.
type Connected = (usize, u64, Result<StartResult, McpError>);

struct ServerEntry {
    name: String,
    config: Option<ServerConfig>,
    transport_kind: &'static str,
    origin: PathBuf,
    status: McpServerStatus,
    transport: Option<Arc<dyn McpTransport>>,
    tools: Vec<McpToolDef>,
    prompts: Vec<McpPromptDef>,
    /// Names the latest connect. A result from an older one may already be
    /// queued when a command replaces it.
    attempt: u64,
    /// Held, not detached: dropping a pending connect drops the transport it
    /// owns, which kills the child process group it just spawned.
    connect: Option<smol::Task<()>>,
    /// Earlier transports that end beside the command loop, each closing once it ended. A server may
    /// run only once, so the next connect waits for them.
    ending: Vec<flume::Receiver<Infallible>>,
}

impl ServerEntry {
    /// Ends {transport} without holding up the commands behind it, as a server may take its time.
    fn end_beside(&mut self, transport: Option<Arc<dyn McpTransport>>) {
        self.ending.retain(|ending| !ending.is_disconnected());
        let Some(transport) = transport else {
            return;
        };
        let (ended, ending) = flume::bounded::<Infallible>(0);
        smol::spawn(async move {
            shutdown_transport(Some(transport)).await;
            drop(ended);
        })
        .detach();
        self.ending.push(ending);
    }

    /// Also abandons a connect in flight.
    fn clear_connection(&mut self) -> Option<Arc<dyn McpTransport>> {
        self.attempt += 1;
        self.connect = None;
        self.tools.clear();
        self.prompts.clear();
        self.transport.take()
    }

    fn populate(&mut self, result: StartResult) {
        let StartResult {
            transport,
            tool_infos,
            prompt_infos,
        } = result;
        self.tools = tool_infos
            .into_iter()
            .filter(|info| {
                if !config::is_valid_tool_name(&info.name) {
                    warn!(tool = %info.name, server = %self.name, "skipping tool with invalid name");
                    return false;
                }
                // Wire format is server__tool — check total length fits LLM API limits
                let wire_len = self.name.len() + 2 + info.name.len();
                if wire_len > 64 {
                    warn!(
                        tool = %info.name,
                        server = %self.name,
                        wire_len,
                        "skipping tool — wire name exceeds 64 char LLM API limit"
                    );
                    return false;
                }
                true
            })
            .map(|info| McpToolDef {
                qualified_name: Arc::from(format!("{}{SEPARATOR}{}", self.name, info.name)),
                raw_name: info.name,
                description: info.description,
                input_schema: info.input_schema,
            })
            .collect();
        self.prompts = prompt_infos
            .into_iter()
            .map(|info| McpPromptDef::from_info(&self.name, info))
            .collect();
        self.transport = Some(transport);
        self.status = McpServerStatus::Running;
    }
}

struct McpManagerInner {
    entries: Vec<ServerEntry>,
    generation: u64,
    command_context: Option<McpCommandContext>,
    command_producer: Option<Producer>,
    changed: Arc<Event>,
}

#[derive(Default)]
struct McpPublishedState {
    index: ToolIndex,
    snapshot: Arc<McpSnapshot>,
}

#[derive(Default)]
struct ToolIndex {
    tools: HashMap<Arc<str>, ToolRef>,
    prompts: HashMap<String, PromptRef>,
    descriptors: Arc<[ToolDescriptor]>,
}

/// One published MCP tool. Wire name and search text are derived from
/// `definition` on demand: searches are model-paced and rare, so nothing
/// to cache.
struct ToolDescriptor {
    qualified_name: Arc<str>,
    always_load: bool,
    definition: Value,
}

impl ToolDescriptor {
    fn wire_name(&self) -> &str {
        self.definition["name"].as_str().unwrap_or_default()
    }
}

#[derive(Clone)]
struct ToolRef {
    raw_name: String,
    transport: Arc<dyn McpTransport>,
}

impl ToolRef {
    /// The same tool on the same connection.
    fn is_same(&self, other: &Self) -> bool {
        self.raw_name == other.raw_name && Arc::ptr_eq(&self.transport, &other.transport)
    }
}

#[derive(Clone)]
pub struct McpPublishedBinding {
    published: Arc<ArcSwap<McpPublishedState>>,
    state: Arc<McpPublishedState>,
}

impl McpPublishedBinding {
    pub(crate) fn connecting_count(&self) -> usize {
        self.state
            .snapshot
            .infos
            .iter()
            .filter(|info| info.status == McpServerStatus::Connecting)
            .count()
    }
}

#[derive(Clone)]
pub struct McpToolBinding {
    qualified_name: Arc<str>,
    tool: ToolRef,
}

impl McpToolBinding {
    pub fn qualified_name(&self) -> &Arc<str> {
        &self.qualified_name
    }

    /// The server half of `server.tool`.
    pub fn server(&self) -> &str {
        self.qualified_name
            .split_once(SEPARATOR)
            .map_or(&*self.qualified_name, |(server, _)| server)
    }

    /// The same tool on the same connection.
    pub fn same_binding(&self, other: &Self) -> bool {
        self.qualified_name == other.qualified_name && self.tool.is_same(&other.tool)
    }
}

struct PromptRef {
    raw_name: String,
    transport: Arc<dyn McpTransport>,
    identity: Arc<()>,
}

#[derive(Clone)]
pub struct McpPromptBinding {
    qualified_name: String,
    raw_name: String,
    transport: Arc<dyn McpTransport>,
    identity: Arc<()>,
}

#[derive(Clone)]
pub struct McpPromptInfo {
    pub display_name: String,
    pub qualified_name: String,
    pub description: String,
    pub arguments: Vec<McpPromptArg>,
}

#[derive(Clone)]
pub struct McpPromptArg {
    pub name: String,
    pub description: String,
    pub required: bool,
}

#[derive(Clone)]
struct McpCommandContext {
    published: Arc<ArcSwap<McpPublishedState>>,
}

#[derive(Clone)]
struct McpPromptBehavior {
    prompt: McpPromptInfo,
    identity: Arc<()>,
    published: Arc<ArcSwap<McpPublishedState>>,
}

impl CommandBehavior for McpPromptBehavior {
    fn execute(
        &self,
        invocation: CommandInvocation,
    ) -> CommandFuture<Result<CommandOutcome, CommandError>> {
        let arguments = parse_prompt_args(&self.prompt, &invocation.arguments);
        let missing: Vec<_> = self
            .prompt
            .arguments
            .iter()
            .filter(|argument| argument.required && !arguments.contains_key(&argument.name))
            .map(|argument| format!("<{}>", argument.name))
            .collect();
        if !missing.is_empty() {
            let message = format!("Usage: /{} {}", self.prompt.display_name, missing.join(" "));
            return Box::pin(async move { Err(CommandError::Producer(Arc::from(message))) });
        }
        let live = self.published.load();
        if !live
            .index
            .prompts
            .get(&self.prompt.qualified_name)
            .is_some_and(|prompt| Arc::ptr_eq(&prompt.identity, &self.identity))
        {
            return Box::pin(async {
                Err(CommandError::Producer(Arc::from(
                    "MCP prompt is no longer available",
                )))
            });
        }
        let name = format!("/{}", self.prompt.display_name);
        let display_text = if invocation.arguments.trim().is_empty() {
            name
        } else {
            format!("{name} {}", invocation.arguments)
        };
        let mut arguments: Vec<(Arc<str>, Arc<str>)> = arguments
            .into_iter()
            .map(|(name, value)| (Arc::from(name), Arc::from(value)))
            .collect();
        arguments.sort_by(|left, right| left.0.cmp(&right.0));
        let turn = AgentTurn {
            content: CommandContent {
                text: Arc::from(display_text),
                attachments: invocation.content.attachments,
            },
            prompt: Some(PromptReference {
                qualified_name: Arc::from(self.prompt.qualified_name.clone()),
                arguments: arguments.into(),
            }),
        };
        Box::pin(async move { Ok(CommandOutcome::AgentTurn(turn)) })
    }
}

fn parse_prompt_args(prompt: &McpPromptInfo, args: &str) -> HashMap<String, String> {
    let mut result = HashMap::new();
    let mut remaining = args.trim();
    let Some(last_idx) = prompt.arguments.len().checked_sub(1) else {
        return result;
    };
    for (index, argument) in prompt.arguments.iter().enumerate() {
        if remaining.is_empty() {
            break;
        }
        if index == last_idx {
            result.insert(argument.name.clone(), remaining.to_owned());
        } else if let Some((word, rest)) = remaining.split_once(char::is_whitespace) {
            result.insert(argument.name.clone(), word.to_owned());
            remaining = rest.trim_start();
        } else {
            result.insert(argument.name.clone(), remaining.to_owned());
            break;
        }
    }
    result
}

#[derive(Clone, Default)]
pub struct McpSnapshot {
    pub infos: Vec<McpServerInfo>,
    pub prompts: Vec<McpPromptInfo>,
    pub pids: Vec<u32>,
    pub generation: u64,
}

/// The command of the prompt {qualified_name}, as the user types it.
pub(crate) fn prompt_command(qualified_name: &str) -> String {
    format!(
        "/{}",
        qualified_name.replacen(SEPARATOR, PROMPT_SEPARATOR, 1)
    )
}

impl McpSnapshot {
    /// Tells the user why {command}, which nobody has registered, is not
    /// there; `None` when it does not name a prompt of a known server.
    pub fn missing_command(&self, command: &str) -> Option<String> {
        let (server, prompt) = command.strip_prefix('/')?.split_once(PROMPT_SEPARATOR)?;
        self.infos
            .iter()
            .any(|info| info.name == server)
            .then(|| self.missing_prompt(&format!("{server}{SEPARATOR}{prompt}")))
    }

    /// Tells the user why the prompt {qualified_name} is not there.
    pub fn missing_prompt(&self, qualified_name: &str) -> String {
        let server = qualified_name
            .split_once(SEPARATOR)
            .map_or(qualified_name, |(server, _)| server);
        let status = self
            .infos
            .iter()
            .find(|info| info.name == server)
            .map(|info| &info.status);
        let reason = match status {
            None => "is not configured".into(),
            Some(McpServerStatus::Connecting) => "is still connecting".into(),
            Some(McpServerStatus::Running) => "has no such prompt".into(),
            Some(McpServerStatus::Disabled) => "is turned off".into(),
            Some(McpServerStatus::NeedsAuth { .. }) => "needs a login".into(),
            Some(McpServerStatus::Failed(error)) => format!("did not start: {error}"),
        };
        format!(
            "{} is not available: the MCP server '{server}' {reason}",
            prompt_command(qualified_name)
        )
    }
}

/// Read-only view of the latest published `McpSnapshot`. Handing this out instead of the
/// raw `ArcSwap` keeps outside code from publishing snapshots of its own.
#[derive(Clone)]
pub struct McpSnapshotReader(Arc<ArcSwap<McpPublishedState>>);

impl McpSnapshotReader {
    pub fn empty() -> Self {
        Self(Arc::new(
            ArcSwap::from_pointee(McpPublishedState::default()),
        ))
    }

    pub fn from_snapshot(snapshot: McpSnapshot) -> Self {
        Self(Arc::new(ArcSwap::from_pointee(McpPublishedState {
            snapshot: Arc::new(snapshot),
            ..McpPublishedState::default()
        })))
    }

    pub fn load(&self) -> Arc<McpSnapshot> {
        Arc::clone(&self.0.load().snapshot)
    }
}

pub enum McpCommand {
    /// Connects to the servers, if nobody said so yet.
    Begin,
    Toggle {
        server: String,
        enabled: bool,
    },
    Reconnect {
        server: String,
    },
    /// Stops every server until the next [`Self::Begin`]. {ready} is dropped once they are up again.
    Rest {
        ack: flume::Sender<()>,
        ready: flume::Sender<Infallible>,
    },
    /// Drain every running transport and stop the loop. The loop sends `()` on `ack` once
    /// every shutdown has finished, so callers can wait with a timeout.
    Shutdown {
        ack: flume::Sender<()>,
    },
}

impl McpCommand {
    /// Whoever turns a server on or off wants them to run.
    fn begins(&self) -> bool {
        !matches!(self, Self::Shutdown { .. } | Self::Rest { .. })
    }
}

#[derive(Clone)]
pub struct McpHandle {
    cmd_tx: flume::Sender<McpCommand>,
    published: Arc<ArcSwap<McpPublishedState>>,
    changed: Arc<Event>,
    /// Never changes after startup, so it lives here instead of being
    /// copied into every republished `ToolIndex`.
    defer_tools: usize,
    /// Nothing is ever sent on it. `run` drops the sender once the first
    /// connect pass has published, and that disconnect is the signal.
    /// Another one once the servers [rested](Self::rest).
    ready_rx: Arc<ArcSwap<flume::Receiver<Infallible>>>,
}

/// One session's view of MCP: the shared handle plus the deferred tools
/// this session loaded. Loads are per session, so a subagent's searches
/// never bloat the parent's context.
///
/// `extend_tools` output must never be stored: recompute it every request
/// or the `tool_search` catalog goes stale.
#[derive(Clone)]
pub struct McpSession {
    handle: McpHandle,
    loaded: Arc<Mutex<HashSet<Arc<str>>>>,
}

impl std::ops::Deref for McpSession {
    type Target = McpHandle;
    fn deref(&self) -> &McpHandle {
        &self.handle
    }
}

impl McpSession {
    /// `history` seeds the loaded set when resuming: tools the model was
    /// already calling stay declared across restarts. A pure string scan,
    /// so it is safe before servers connect, and unknown names are inert.
    pub fn new(handle: McpHandle, history: &[Message]) -> Self {
        let loaded = history
            .iter()
            .flat_map(|m| &m.content)
            .filter_map(|block| match block {
                ContentBlock::ToolUse { name, .. } if name.contains(WIRE_SEPARATOR) => {
                    Some(internal_tool_name(name).into())
                }
                _ => None,
            })
            .collect();
        Self {
            handle,
            loaded: Arc::new(Mutex::new(loaded)),
        }
    }

    /// A view over the same handle with no loads, for a new (sub)session.
    pub fn fresh(&self) -> Self {
        Self::new(self.handle.clone(), &[])
    }

    /// Append this request's MCP definitions: loaded and `always_load`
    /// tools in full, the rest as names inside one `tool_search` catalog.
    /// Names already in the array are skipped, and so are tools `filter`
    /// blocks. With `tool_search` blocked, nothing is deferred.
    ///
    /// The `defer_tools` threshold is measured against every tool `filter`
    /// lets through, not what's left deferred, so loading tools mid-session
    /// can never flip the remainder into the context.
    pub fn extend_tools(&self, filter: &ToolFilter, tools: &mut Value) {
        self.extend_tools_from(&self.handle.published.load(), filter, tools);
    }

    fn extend_tools_from(&self, state: &McpPublishedState, filter: &ToolFilter, tools: &mut Value) {
        let Some(arr) = tools.as_array_mut() else {
            debug_assert!(false, "tools must be a JSON array");
            return;
        };
        let existing: HashSet<String> = arr
            .iter()
            .filter_map(|t| t["name"].as_str().map(String::from))
            .collect();
        let offered: Vec<&ToolDescriptor> = state
            .index
            .descriptors
            .iter()
            .filter(|d| filter.matches_mcp(&d.qualified_name))
            .collect();
        let defer = filter.matches_mcp(TOOL_SEARCH_TOOL_NAME)
            && offered.iter().filter(|d| !d.always_load).count() > self.handle.defer_tools;
        let loaded = self.lock_loaded();
        let mut deferred: Vec<&ToolDescriptor> = Vec::new();
        for d in offered {
            if existing.contains(d.wire_name()) {
                continue;
            }
            if !defer || d.always_load || loaded.contains(&*d.qualified_name) {
                arr.push(d.definition.clone());
            } else {
                deferred.push(d);
            }
        }
        drop(loaded);
        if !deferred.is_empty() {
            if existing.contains(TOOL_SEARCH_TOOL_NAME) {
                warn!(
                    deferred = deferred.len(),
                    "a tool named {TOOL_SEARCH_TOOL_NAME} already exists; deferred MCP tools stay hidden"
                );
            } else {
                arr.push(tool_search_definition(&deferred));
            }
        }
    }

    /// Rank deferred tools against `query` keywords (exact name first, then
    /// name hits over description hits). A model-originated search marks the
    /// top `MAX_SEARCH_LOADS` loaded so their definitions join the next
    /// request; a nested one only reports the names, which the sandbox can
    /// already call.
    pub fn search_tools(
        &self,
        filter: &ToolFilter,
        query: &str,
        origin: CallOrigin,
    ) -> Result<String, String> {
        self.search_tools_from(&self.handle.published.load(), None, filter, query, origin)
    }

    fn search_tools_from(
        &self,
        state: &McpPublishedState,
        current: Option<&McpPublishedState>,
        filter: &ToolFilter,
        query: &str,
        origin: CallOrigin,
    ) -> Result<String, String> {
        let query = SearchQuery::parse(query)?;
        let current_tools = current.map(|state| &state.index.tools);
        let candidates = state
            .index
            .descriptors
            .iter()
            .filter(|d| !d.always_load && filter.matches_mcp(&d.qualified_name))
            .filter(|d| {
                current_tools.is_none_or(|tools| {
                    tools.get(&d.qualified_name).is_some_and(|tool| {
                        state
                            .index
                            .tools
                            .get(&d.qualified_name)
                            .is_some_and(|pinned| tool.is_same(pinned))
                    })
                })
            });
        let matches = query.rank(candidates);
        let (hits, overflow) = split_loads(&matches);
        if origin.is_model() {
            let mut loaded = self.lock_loaded();
            for hit in hits {
                loaded.insert(Arc::clone(&hit.descriptor.qualified_name));
            }
        }
        info!(
            query = %query.text,
            hits = hits.len(),
            overflow = overflow.len(),
            origin = ?origin,
            "MCP tool search"
        );
        Ok(render_results(query.raw, hits, overflow, origin))
    }

    /// Every published tool's wire name, deferred ones included. Whoever
    /// enumerates callable names has to see past the `tool_search` catalog that
    /// `extend_tools` hides deferred tools behind.
    pub fn published_binding(&self) -> McpPublishedBinding {
        McpPublishedBinding {
            published: Arc::clone(&self.handle.published),
            state: self.handle.published.load_full(),
        }
    }

    pub fn published_is_current(&self, binding: &McpPublishedBinding) -> bool {
        Arc::ptr_eq(&self.handle.published, &binding.published)
    }

    pub fn extend_bound_tools(
        &self,
        binding: &McpPublishedBinding,
        filter: &ToolFilter,
        tools: &mut Value,
    ) {
        self.extend_tools_from(&binding.state, filter, tools);
    }

    pub fn search_bound_tools(
        &self,
        binding: &McpPublishedBinding,
        filter: &ToolFilter,
        query: &str,
        origin: CallOrigin,
    ) -> Result<String, String> {
        self.search_tools_from(
            &binding.state,
            Some(&self.handle.published.load()),
            filter,
            query,
            origin,
        )
    }

    pub fn tool_bindings(&self, binding: &McpPublishedBinding) -> Vec<McpToolBinding> {
        let state = &binding.state;
        state
            .index
            .tools
            .iter()
            .map(|(name, tool)| McpToolBinding {
                qualified_name: Arc::clone(name),
                tool: tool.clone(),
            })
            .collect()
    }

    pub fn binding_is_current(&self, binding: &McpToolBinding) -> bool {
        let state = self.handle.published.load();
        state
            .index
            .tools
            .get(&binding.qualified_name)
            .is_some_and(|current| current.is_same(&binding.tool))
    }

    pub async fn call_bound_tool(
        &self,
        binding: &McpToolBinding,
        args: &Value,
    ) -> Result<String, McpError> {
        if !self.binding_is_current(binding) {
            return Err(McpError::UnknownTool {
                name: binding.qualified_name.to_string(),
            });
        }
        transport::call_tool(
            binding.tool.transport.as_ref(),
            &binding.tool.raw_name,
            args,
        )
        .await
    }

    pub fn wire_names(&self) -> Vec<String> {
        self.handle
            .published
            .load()
            .index
            .descriptors
            .iter()
            .map(|d| d.wire_name().to_owned())
            .collect()
    }

    /// Invoked on every MCP dispatch: a deferred tool the model calls by
    /// catalog name gets its full definition on the next request.
    ///
    /// Nested calls are ignored: history holds none to replay, so a script
    /// fanning out over deferred tools would otherwise leave a resumed session
    /// with a different tool array than the live one.
    pub fn mark_loaded(&self, qualified_name: &str, origin: CallOrigin) {
        if origin.is_model() {
            self.lock_loaded().insert(Arc::from(qualified_name));
        }
    }

    fn lock_loaded(&self) -> std::sync::MutexGuard<'_, HashSet<Arc<str>>> {
        self.loaded.lock_unpoisoned()
    }
}

impl McpHandle {
    pub fn send(&self, cmd: McpCommand) {
        if let Err(e) = self.cmd_tx.try_send(cmd) {
            warn!(error = %e, "MCP command loop is gone");
        }
    }

    /// Resolves once every enabled server has connected or failed. Await it
    /// before building a request's tool list, or an early prompt ships without
    /// the MCP tools.
    pub async fn ready(&self) {
        let ready = self.ready_rx.load_full();
        let _ = ready.recv_async().await;
    }

    pub fn spawn_oauth_for_needs_auth(&self) {
        let snapshot = self.reader().load().clone();
        for info in snapshot.infos.iter() {
            let McpServerStatus::NeedsAuth { ref url } = info.status else {
                continue;
            };
            let Some(ref server_url) = info.url else {
                continue;
            };
            let handle = self.clone();
            let server_name = info.name.clone();
            let server_url = server_url.clone();
            let www_auth = url.clone();
            let oauth = info.oauth.clone();
            smol::spawn(async move {
                let storage = match StateDir::resolve() {
                    Ok(s) => s,
                    Err(e) => {
                        warn!(server = %server_name, error = %e, "cannot resolve storage for OAuth");
                        return;
                    }
                };
                if let Err(e) = oauth::authenticate(
                    &server_name,
                    &server_url,
                    www_auth.as_deref(),
                    &storage,
                    oauth::Interaction::Background,
                    oauth,
                )
                .await
                {
                    warn!(server = %server_name, error = %e, "background OAuth failed");
                    return;
                }
                handle.send(McpCommand::Reconnect {
                    server: server_name.clone(),
                });
                info!(server = %server_name, "MCP server authenticated via OAuth");
            })
            .detach();
        }
    }

    pub fn reader(&self) -> McpSnapshotReader {
        McpSnapshotReader(Arc::clone(&self.published))
    }

    /// Wakes on the next snapshot. Listen before reading, so one between the
    /// two is not missed.
    pub fn changed(&self) -> EventListener {
        self.changed.listen()
    }

    pub fn has_tool(&self, name: &str) -> bool {
        self.published.load().index.tools.contains_key(name)
    }

    /// Where wire names (`server__tool`, what providers send) and internal names
    /// (`server.tool`, what the index holds) meet. Returns the interned qualified
    /// name every other MCP entry point takes, or `None` when no server publishes
    /// it. Deferred tools resolve too: hidden from the tool array is not the same
    /// as uncallable.
    pub fn resolve(&self, name: &str) -> Option<Arc<str>> {
        let published = self.published.load();
        let tools = &published.index.tools;
        let interned = |n: &str| tools.get_key_value(n).map(|(k, _)| Arc::clone(k));
        interned(name).or_else(|| {
            name.contains(WIRE_SEPARATOR)
                .then(|| interned(&internal_tool_name(name)))
                .flatten()
        })
    }

    pub fn prompt_binding(&self, qualified_name: &str) -> Option<McpPromptBinding> {
        let state = self.published.load();
        let prompt = state.index.prompts.get(qualified_name)?;
        Some(McpPromptBinding {
            qualified_name: qualified_name.to_owned(),
            raw_name: prompt.raw_name.clone(),
            transport: Arc::clone(&prompt.transport),
            identity: Arc::clone(&prompt.identity),
        })
    }

    pub async fn get_bound_prompt(
        &self,
        binding: &McpPromptBinding,
        arguments: &HashMap<String, String>,
    ) -> Result<Vec<protocol::PromptMessage>, McpError> {
        if !self.prompt_is_current(binding) {
            return Err(McpError::UnknownPrompt {
                name: binding.qualified_name.clone(),
            });
        }
        transport::get_prompt(binding.transport.as_ref(), &binding.raw_name, arguments).await
    }

    pub fn prompt_is_current(&self, binding: &McpPromptBinding) -> bool {
        self.published
            .load()
            .index
            .prompts
            .get(&binding.qualified_name)
            .is_some_and(|prompt| {
                Arc::ptr_eq(&prompt.identity, &binding.identity)
                    && Arc::ptr_eq(&prompt.transport, &binding.transport)
                    && prompt.raw_name == binding.raw_name
            })
    }

    /// Whatever is sent from now on comes after it, whether anybody waits or not.
    pub fn rest(&self) -> impl Future<Output = ()> + Send + use<> {
        let (ready, ready_rx) = flume::bounded(0);
        self.ready_rx.store(Arc::new(ready_rx));
        let (ack, ended) = flume::bounded(1);
        self.send(McpCommand::Rest { ack, ready });
        wait_for_end(ended)
    }

    pub async fn shutdown(&self) {
        let (ack, ended) = flume::bounded(1);
        self.send(McpCommand::Shutdown { ack });
        wait_for_end(ended).await;
    }
}

async fn wait_for_end(ended: flume::Receiver<()>) {
    let finished = futures_lite::future::or(
        async {
            let _ = ended.recv_async().await;
            true
        },
        async {
            smol::Timer::after(MCP_SHUTDOWN_TIMEOUT).await;
            false
        },
    )
    .await;
    if !finished {
        warn!("MCP shutdown timed out after {MCP_SHUTDOWN_TIMEOUT:?}");
    }
}

/// Returns as soon as the config is read, so nothing with a screen waits on a
/// slow `initialize`. Await `McpHandle::ready` before touching the tool index.
/// The prompts of a server become commands in {registry} while it runs.
pub async fn start(
    cwd: &Path,
    project_config: ProjectConfig,
    registry: CommandRegistry,
) -> (Option<McpHandle>, McpConfigErrors) {
    let (handle, errors) = prepare(cwd, project_config, registry).await;
    if let Some(handle) = &handle {
        handle.send(McpCommand::Begin);
    }
    (handle, errors)
}

/// As [`start`], but no server runs before [`McpCommand::Begin`]: some can only
/// run once, and the one before may still be there.
pub async fn prepare(
    cwd: &Path,
    project_config: ProjectConfig,
    registry: CommandRegistry,
) -> (Option<McpHandle>, McpConfigErrors) {
    tracing::info!(cwd = %cwd.display(), "starting MCP");
    let cwd = cwd.to_owned();
    let (config, config_errors) = smol::unblock(move || load_config(&cwd, project_config)).await;
    (prepare_with_config(config, Some(registry)), config_errors)
}

/// `start` plus servers declared at runtime. `mcp.toml` wins on name, so a
/// runtime server can never swap out the credentials the user configured or
/// revive one they disabled.
///
/// Fails before starting anything when `blocked` (the config's
/// `disabled_tools`) names a server that is neither configured nor declared,
/// or has a name that a server named `mcp` makes ambiguous. A name that is a
/// tool in `tools` passes.
pub async fn start_with_extra_and_commands(
    cwd: &Path,
    project_config: ProjectConfig,
    extra: Vec<(String, RawTransport)>,
    registry: CommandRegistry,
    blocked: &[String],
    tools: &ToolRegistry,
) -> Result<(Option<McpHandle>, McpConfigErrors), String> {
    let owned_cwd = cwd.to_owned();
    let (mut config, config_errors) =
        smol::unblock(move || load_config(&owned_cwd, project_config)).await;
    for (name, transport) in extra {
        match config.mcp.entry(name) {
            Entry::Vacant(slot) => {
                slot.insert(RawServerConfig::runtime(transport));
            }
            Entry::Occupied(slot) => {
                warn!(server = slot.key(), "runtime MCP server already configured");
            }
        }
    }
    check_configured_servers(blocked, tools, &config, &config_errors)?;
    Ok((
        start_with_config_inner(config, Some(registry)),
        config_errors,
    ))
}

pub fn start_with_config(config: McpConfig) -> Option<McpHandle> {
    start_with_config_inner(config, None)
}

fn start_with_config_inner(
    config: McpConfig,
    commands: Option<CommandRegistry>,
) -> Option<McpHandle> {
    let handle = prepare_with_config(config, commands)?;
    handle.send(McpCommand::Begin);
    Some(handle)
}

fn prepare_with_config(config: McpConfig, commands: Option<CommandRegistry>) -> Option<McpHandle> {
    if config.is_empty() {
        tracing::info!("no MCP servers configured, skipping");
        return None;
    }

    let defer_tools = config.defer_tools.unwrap_or(DEFAULT_DEFER_TOOLS);
    let published = Arc::new(ArcSwap::from_pointee(McpPublishedState::default()));
    let (command_context, command_producer) = commands.map_or((None, None), |registry| {
        (
            Some(McpCommandContext {
                published: Arc::clone(&published),
            }),
            Some(registry.create_producer(ProducerPrecedence::Mcp)),
        )
    });
    let inner = parse_entries(config, command_context, command_producer);
    publish(&inner, &published);

    let (cmd_tx, cmd_rx) = flume::unbounded();
    let (ready_tx, ready_rx) = flume::bounded(0);
    let handle = McpHandle {
        cmd_tx,
        published: Arc::clone(&published),
        changed: Arc::clone(&inner.changed),
        defer_tools,
        ready_rx: Arc::new(ArcSwap::from_pointee(ready_rx)),
    };

    info!(total = inner.entries.len(), "MCP servers connecting");

    smol::spawn(run(inner, published, cmd_rx, ready_tx)).detach();
    Some(handle)
}

/// Connect results ride the same loop as commands, so a `Shutdown` arriving
/// mid-connect never waits for a slow `initialize`.
enum Step {
    Connected(Connected),
    Command(McpCommand),
    /// Every handle is gone.
    Closed,
}

async fn run(
    mut inner: McpManagerInner,
    published: Arc<ArcSwap<McpPublishedState>>,
    cmd_rx: flume::Receiver<McpCommand>,
    ready_tx: flume::Sender<Infallible>,
) {
    let (connected_tx, connected_rx) = flume::unbounded();
    let mut has_begun = false;
    let mut ready = Some(ready_tx);

    let mut ack: Option<flume::Sender<()>> = None;
    loop {
        release_ready(&inner, &mut ready);
        let step = futures_lite::future::or(
            async {
                match connected_rx.recv_async().await {
                    Ok(connected) => Step::Connected(connected),
                    Err(_) => futures_lite::future::pending().await,
                }
            },
            async {
                match cmd_rx.recv_async().await {
                    Ok(cmd) => Step::Command(cmd),
                    Err(_) => Step::Closed,
                }
            },
        )
        .await;

        if !has_begun && matches!(step, Step::Command(ref command) if command.begins()) {
            has_begun = true;
            for (index, entry) in inner.entries.iter_mut().enumerate() {
                if entry.status == McpServerStatus::Connecting {
                    begin_connect(entry, index, &connected_tx);
                }
            }
        }
        match step {
            Step::Command(McpCommand::Begin) => {}
            Step::Connected(connected) => apply_connected(&mut inner, connected),
            Step::Command(McpCommand::Toggle { server, enabled }) => {
                handle_toggle(&mut inner, &published, &connected_tx, &server, enabled).await;
            }
            Step::Command(McpCommand::Reconnect { server }) => {
                handle_reconnect(&mut inner, &published, &connected_tx, &server).await;
            }
            Step::Command(McpCommand::Rest { ack, ready: again }) => {
                has_begun = false;
                ready = Some(again);
                let mut transports = Vec::new();
                for entry in &mut inner.entries {
                    transports.extend(entry.clear_connection());
                    if entry.status != McpServerStatus::Disabled && entry.config.is_some() {
                        entry.status = McpServerStatus::Connecting;
                    }
                }
                shutdown_transports(transports).await;
                wait_for_endings(&mut inner).await;
                // Whoever waited for it looks at once.
                inner.generation += 1;
                publish(&inner, &published);
                let _ = ack.try_send(());
                continue;
            }
            Step::Command(McpCommand::Shutdown { ack: tx }) => {
                ack = Some(tx);
                break;
            }
            Step::Closed => break,
        }
        inner.generation += 1;
        publish(&inner, &published);
    }
    shutdown_all(&mut inner).await;
    inner.generation += 1;
    publish(&inner, &published);
    if let Some(producer) = inner.command_producer.take() {
        producer.remove();
    }
    if let Some(tx) = ack {
        let _ = tx.try_send(());
    }
}

/// Nothing left in `Connecting` means every server landed and the last publish
/// already carried its tools, so waiters can go.
fn release_ready(inner: &McpManagerInner, ready: &mut Option<flume::Sender<Infallible>>) {
    if ready.is_none()
        || inner
            .entries
            .iter()
            .any(|e| e.status == McpServerStatus::Connecting)
    {
        return;
    }
    drop(ready.take());
    info!(
        running = inner
            .entries
            .iter()
            .filter(|e| e.transport.is_some())
            .count(),
        total = inner.entries.len(),
        "MCP servers initialized"
    );
}

async fn handle_toggle(
    inner: &mut McpManagerInner,
    published: &ArcSwap<McpPublishedState>,
    connected_tx: &flume::Sender<Connected>,
    server_name: &str,
    enabled: bool,
) {
    if let Some(path) = inner
        .entries
        .iter()
        .find(|e| e.name == server_name)
        .map(|e| e.origin.clone())
    {
        spawn_persist_enabled(path, server_name.to_owned(), enabled);
    }

    if enabled {
        restart_server(inner, published, connected_tx, server_name).await;
    } else if let Some(entry) = inner.entries.iter_mut().find(|e| e.name == server_name) {
        let old = entry.clear_connection();
        entry.end_beside(old);
        entry.status = McpServerStatus::Disabled;
        publish_next(inner, published);
    }

    info!(server = server_name, enabled, "MCP server toggled");
}

/// Restart the server with its stored config. Fresh OAuth tokens are picked up
/// from storage by the transport, so no credentials travel through the command.
async fn handle_reconnect(
    inner: &mut McpManagerInner,
    published: &ArcSwap<McpPublishedState>,
    connected_tx: &flume::Sender<Connected>,
    server_name: &str,
) {
    let Some(entry) = inner.entries.iter().find(|e| e.name == server_name) else {
        warn!(server = server_name, "reconnect for unknown server");
        return;
    };
    if entry.status == McpServerStatus::Disabled {
        info!(
            server = server_name,
            "ignoring reconnect for disabled server"
        );
        return;
    }
    restart_server(inner, published, connected_tx, server_name).await;
}

async fn shutdown_all(inner: &mut McpManagerInner) {
    let mut transports = Vec::new();
    for entry in &mut inner.entries {
        transports.extend(entry.clear_connection());
        if entry.status != McpServerStatus::Disabled {
            entry.status = McpServerStatus::Failed("shutdown".into());
        }
    }
    shutdown_transports(transports).await;
    wait_for_endings(inner).await;
    info!("MCP command loop shutting down");
}

/// Nothing runs any more once this returns.
async fn wait_for_endings(inner: &mut McpManagerInner) {
    let endings = inner
        .entries
        .iter_mut()
        .flat_map(|entry| entry.ending.drain(..));
    for ending in endings.collect::<Vec<_>>() {
        let _ = ending.recv_async().await;
    }
}

/// Tear the old transport down and wipe tools/prompts *before* starting the new one. That way
/// a failed start leaves the entry empty instead of holding zombie tool references into a dead
/// transport.
async fn restart_server(
    inner: &mut McpManagerInner,
    published: &ArcSwap<McpPublishedState>,
    connected_tx: &flume::Sender<Connected>,
    server_name: &str,
) {
    let Some(index) = inner.entries.iter().position(|e| e.name == server_name) else {
        warn!(server = server_name, "restart for unknown server");
        return;
    };
    let entry = &mut inner.entries[index];
    if entry.config.is_none() {
        warn!(
            server = server_name,
            "cannot restart a server with an invalid config"
        );
        return;
    }
    let old = entry.clear_connection();
    entry.end_beside(old);
    entry.status = McpServerStatus::Connecting;
    publish_next(inner, published);
    begin_connect(&mut inner.entries[index], index, connected_tx);
}

fn publish_next(inner: &mut McpManagerInner, published: &ArcSwap<McpPublishedState>) {
    inner.generation += 1;
    publish(inner, published);
}

async fn shutdown_transport(transport: Option<Arc<dyn McpTransport>>) {
    if let Some(transport) = transport {
        kill_process_groups(&transport.child_pids());
        transport.shutdown().await;
    }
}

/// All at the same time, as whoever waits for that does not wait long, and one server may take its time.
async fn shutdown_transports(transports: Vec<Arc<dyn McpTransport>>) {
    let ending = transports.into_iter().map(Some).map(shutdown_transport);
    join_all(ending).await;
}

fn status_from_err(e: &McpError) -> McpServerStatus {
    if let McpError::HttpError {
        status: 401,
        reason,
        ..
    } = e
    {
        McpServerStatus::NeedsAuth {
            url: Some(reason.clone()),
        }
    } else {
        McpServerStatus::Failed(e.to_string())
    }
}

struct StartResult {
    transport: Arc<dyn McpTransport>,
    tool_infos: Vec<protocol::ToolInfo>,
    prompt_infos: Vec<protocol::PromptInfo>,
}

async fn start_server(config: &ServerConfig) -> Result<StartResult, McpError> {
    let transport: Arc<dyn McpTransport> = match &config.transport {
        Transport::Stdio {
            program,
            args,
            environment,
        } => Arc::new(StdioTransport::spawn(
            &config.name,
            program,
            args,
            environment,
            config.timeout,
        )?),
        Transport::Http { url, headers, .. } => Arc::new(HttpTransport::new(
            &config.name,
            url,
            headers,
            config.timeout,
            StateDir::resolve().ok(),
        )?),
    };
    let capabilities = transport::initialize(transport.as_ref()).await?;
    // Asymmetric on purpose: sloppy servers omit `capabilities` yet serve
    // tools/list fine, so always ask (fatal only when tools were declared).
    // Prompts only when declared: undeclared endpoints may answer junk,
    // and junk must not take down the server's tools.
    let tool_infos = match transport::list_tools(transport.as_ref()).await {
        Ok(tools) => tools,
        Err(e) if !capabilities.tools => {
            warn!(server = config.name, error = %e, "tools/list failed; server declared no tools");
            Vec::new()
        }
        Err(e) => return Err(e),
    };
    let prompt_infos = if capabilities.prompts {
        transport::list_prompts(transport.as_ref()).await?
    } else {
        Vec::new()
    };
    info!(
        server = config.name,
        tool_count = tool_infos.len(),
        prompt_count = prompt_infos.len(),
        "MCP server initialized"
    );
    Ok(StartResult {
        transport,
        tool_infos,
        prompt_infos,
    })
}

fn parse_entries(
    config: McpConfig,
    command_context: Option<McpCommandContext>,
    command_producer: Option<Producer>,
) -> McpManagerInner {
    let origins = config.origins;
    let mut entries = Vec::with_capacity(config.mcp.len());

    for (name, raw) in config.mcp {
        let transport_kind = transport_kind(&raw.transport);
        let origin = origins.get(&name).cloned().unwrap_or_default();
        let disabled = !raw.enabled;
        let (config, status) = match parse_server(name.clone(), raw) {
            Ok(sc) if disabled => (Some(sc), McpServerStatus::Disabled),
            Ok(sc) => (Some(sc), McpServerStatus::Connecting),
            Err(e) => {
                warn!(server = %name, error = %e, "invalid MCP server config");
                (None, McpServerStatus::Failed(e.to_string()))
            }
        };
        entries.push(ServerEntry {
            name,
            config,
            transport_kind,
            origin,
            status,
            transport: None,
            tools: Vec::new(),
            prompts: Vec::new(),
            attempt: 0,
            connect: None,
            ending: Vec::new(),
        });
    }

    // Config maps are unordered; a stable order keeps the tool_search
    // catalog and tools array byte-identical across runs (prompt cache).
    entries.sort_by(|a, b| a.name.cmp(&b.name));

    McpManagerInner {
        entries,
        generation: 0,
        command_context,
        command_producer,
        changed: Arc::default(),
    }
}

/// Runs in its own task and reports back to `run`, so a fast server's tools are
/// published without waiting for the slowest.
fn begin_connect(entry: &mut ServerEntry, index: usize, tx: &flume::Sender<Connected>) {
    let Some(config) = entry.config.clone() else {
        return;
    };
    let attempt = entry.attempt;
    let tx = tx.clone();
    let ending = entry.ending.clone();
    entry.connect = Some(smol::spawn(async move {
        for ended in ending {
            let _ = ended.recv_async().await;
        }
        let result = start_server(&config).await;
        let _ = tx.send((index, attempt, result));
    }));
}

/// Dropping a superseded result kills the transport it carries.
fn apply_connected(inner: &mut McpManagerInner, (index, attempt, result): Connected) {
    let entry = &mut inner.entries[index];
    if entry.attempt != attempt {
        return;
    }
    match result {
        Ok(start) => entry.populate(start),
        Err(e) => {
            entry.status = status_from_err(&e);
            if !matches!(entry.status, McpServerStatus::NeedsAuth { .. }) {
                warn!(server = %entry.name, error = %e, "MCP server start failed");
            }
        }
    }
}

fn prompt_argument_hint(arguments: &[McpPromptArg]) -> Option<Arc<str>> {
    (!arguments.is_empty()).then(|| {
        arguments
            .iter()
            .map(|argument| {
                if argument.required {
                    format!("<{}>", argument.name)
                } else {
                    format!("[{}]", argument.name)
                }
            })
            .collect::<Vec<_>>()
            .join(" ")
            .into()
    })
}

fn prompt_registration(
    entry: &ServerEntry,
    prompt: &McpPromptDef,
    context: &McpCommandContext,
) -> Registration {
    let info = prompt.to_info(&entry.name);
    Registration {
        spec: CommandSpec {
            name: Arc::from(format!("/{}", info.display_name)),
            aliases: Arc::from([]),
            arguments: makima_commands::CommandArguments::raw(false),
            docs: CommandDocs {
                summary: Arc::from(info.description.as_str()),
                argument_hint: prompt_argument_hint(&info.arguments),
            },
            required_capabilities: TargetCapabilities::from_capability(
                TargetCapability::AgentTurns,
            ),
        },
        behavior: Arc::new(McpPromptBehavior {
            prompt: info,
            identity: Arc::clone(&prompt.identity),
            published: Arc::clone(&context.published),
        }),
        argument_completions: Vec::new(),
    }
}

/// The only place read-side state is updated. Every mutation in the command loop ends here.
fn publish(inner: &McpManagerInner, published: &ArcSwap<McpPublishedState>) {
    let mut tools = HashMap::new();
    let mut prompts = HashMap::new();
    let mut descriptors: Vec<ToolDescriptor> = Vec::new();
    let mut server_infos = Vec::with_capacity(inner.entries.len());
    let mut prompt_infos = Vec::new();
    let mut pids = Vec::new();

    for entry in &inner.entries {
        let url = entry
            .config
            .as_ref()
            .and_then(|c| transport_url(&c.transport));
        let oauth = entry
            .config
            .as_ref()
            .and_then(|c| transport_oauth(&c.transport));

        if let Some(ref transport) = entry.transport
            && entry.status != McpServerStatus::Disabled
        {
            let always_load = entry.config.as_ref().is_some_and(|c| c.always_load);
            for t in &entry.tools {
                tools.insert(
                    Arc::clone(&t.qualified_name),
                    ToolRef {
                        raw_name: t.raw_name.clone(),
                        transport: Arc::clone(transport),
                    },
                );
                let sanitized_schema = sanitize_tool_input_schema(t.input_schema.clone());
                descriptors.push(ToolDescriptor {
                    qualified_name: Arc::clone(&t.qualified_name),
                    always_load,
                    definition: json!({
                        "name": wire_tool_name(&t.qualified_name),
                        "description": t.description,
                        "input_schema": sanitized_schema,
                    }),
                });
            }
            for p in &entry.prompts {
                prompts.insert(
                    p.qualified_name.clone(),
                    PromptRef {
                        raw_name: p.raw_name.clone(),
                        transport: Arc::clone(transport),
                        identity: Arc::clone(&p.identity),
                    },
                );
                prompt_infos.push(p.to_info(&entry.name));
            }
            pids.extend(transport.child_pids());
        }

        server_infos.push(McpServerInfo {
            name: entry.name.clone(),
            transport_kind: entry.transport_kind,
            tool_count: entry.tools.len(),
            prompt_count: entry.prompts.len(),
            status: entry.status.clone(),
            config_path: entry.origin.clone(),
            url,
            oauth,
        });
    }

    let state = Arc::new(McpPublishedState {
        index: ToolIndex {
            tools,
            prompts,
            descriptors: descriptors.into(),
        },
        snapshot: Arc::new(McpSnapshot {
            infos: server_infos,
            prompts: prompt_infos,
            pids,
            generation: inner.generation,
        }),
    });
    let registrations = inner.command_context.as_ref().map(|context| {
        inner
            .entries
            .iter()
            .filter(|entry| entry.status == McpServerStatus::Running)
            .flat_map(|entry| {
                entry
                    .prompts
                    .iter()
                    .map(|prompt| prompt_registration(entry, prompt, context))
            })
            .collect()
    });
    published.store(Arc::clone(&state));
    inner.changed.notify(usize::MAX);
    if let (Some(producer), Some(registrations)) = (&inner.command_producer, registrations)
        && let Err(error) = producer.replace(registrations)
    {
        producer.replace(Vec::new()).ok();
        warn!(%error, "failed to publish MCP prompt commands");
    }
}

/// Sessions for dispatch-level tests. Always compiled, so tests outside this
/// crate can build a `ToolContext` that carries MCP.
pub mod test_support {
    use std::path::PathBuf;
    use std::sync::Arc;

    use arc_swap::ArcSwap;
    use serde_json::{Value, json};

    use super::config::McpServerStatus;
    use super::error::McpError;
    use super::transport::{self, McpTransport};
    use super::{
        McpCommand, McpHandle, McpManagerInner, McpPromptDef, McpPublishedState, McpSession,
        McpSnapshot, McpToolDef, SEPARATOR, ServerEntry, publish,
    };
    use flume::Receiver;

    /// A session whose one server connects, and publishes `tools`, once the
    /// returned closure runs. The receiver gets the commands sent to it.
    pub fn gated_session(
        tools: &[(&str, &str)],
    ) -> (McpSession, impl FnOnce(), Receiver<McpCommand>) {
        gated(&stub_session(tools))
    }

    /// [`gated_session`] that publishes what `connected` has.
    pub(crate) fn gated(
        connected: &McpSession,
    ) -> (McpSession, impl FnOnce() + use<>, Receiver<McpCommand>) {
        let published = connected.handle.published.load_full();
        let mut session = stub_session(&[]);
        let mut infos = session.reader().load().infos.clone();
        infos[0].status = McpServerStatus::Connecting;
        session.handle.published.store(Arc::new(McpPublishedState {
            snapshot: Arc::new(McpSnapshot {
                infos,
                ..Default::default()
            }),
            ..Default::default()
        }));
        let (cmd_tx, commands) = flume::unbounded();
        let (ready, ready_rx) = flume::bounded(0);
        session.handle.cmd_tx = cmd_tx;
        session.handle.ready_rx = Arc::new(ArcSwap::from_pointee(ready_rx));
        session.handle.defer_tools = usize::MAX;
        let target = Arc::clone(&session.handle.published);
        let changed = Arc::clone(&session.handle.changed);
        (
            session,
            move || {
                target.store(published);
                changed.notify(usize::MAX);
                drop(ready);
            },
            commands,
        )
    }

    const PROMPTS_GET: &str = "prompts/get";

    /// Goes through the real `publish` path, so it cannot drift from how the
    /// index is built in production. Tools are named `server.tool`.
    pub fn stub_session(tools: &[(&str, &str)]) -> McpSession {
        stub_session_answering(tools, None)
    }

    /// Like `stub_session`, but every `tools/call` succeeds with `text` as
    /// its only content block.
    pub fn stub_session_with_result(tools: &[(&str, &str)], text: &str) -> McpSession {
        stub_session_answering(tools, Some(Arc::from(text)))
    }

    /// Like `stub_session_with_result`, but its tools are sent upfront instead
    /// of deferred behind `tool_search`.
    pub fn stub_upfront_session_with_result(tools: &[(&str, &str)], text: &str) -> McpSession {
        let mut session = stub_session_with_result(tools, text);
        session.handle.defer_tools = usize::MAX;
        session
    }

    /// Serves one prompt, `server.prompt`, whose `prompts/get` answers one
    /// user message with `text`.
    pub fn stub_prompt_session(qualified: &str, text: &str) -> McpSession {
        stub_session_serving(&[], stub_transport(Some(Arc::from(text))), Some(qualified))
    }

    fn stub_session_answering(tools: &[(&str, &str)], result: Option<Arc<str>>) -> McpSession {
        stub_session_serving(tools, stub_transport(result), None)
    }

    fn stub_transport(result: Option<Arc<str>>) -> Arc<dyn McpTransport> {
        Arc::new(StubTransport {
            name: Arc::from("stub"),
            result,
        })
    }

    /// Like `stub_session`, but no call is ever answered. Each one that
    /// reaches the server is announced on `called`.
    #[cfg(test)]
    pub(crate) fn silent_session(tools: &[(&str, &str)], called: flume::Sender<()>) -> McpSession {
        let transport = SilentTransport {
            name: Arc::from("stub"),
            called,
        };
        stub_session_serving(tools, Arc::new(transport), None)
    }

    fn stub_session_serving(
        tools: &[(&str, &str)],
        transport: Arc<dyn McpTransport>,
        prompt: Option<&str>,
    ) -> McpSession {
        let entry = ServerEntry {
            name: "stub".into(),
            config: None,
            transport_kind: "stub",
            origin: PathBuf::new(),
            status: McpServerStatus::Running,
            transport: Some(transport),
            tools: tools
                .iter()
                .map(|(qualified, description)| McpToolDef {
                    qualified_name: Arc::from(*qualified),
                    raw_name: qualified
                        .split_once(SEPARATOR)
                        .map_or(*qualified, |(_, r)| r)
                        .into(),
                    description: (*description).into(),
                    input_schema: json!({}),
                })
                .collect(),
            prompts: prompt
                .into_iter()
                .map(|qualified| McpPromptDef {
                    qualified_name: qualified.into(),
                    raw_name: qualified
                        .split_once(SEPARATOR)
                        .map_or(qualified, |(_, raw)| raw)
                        .into(),
                    description: String::new(),
                    arguments: Vec::new(),
                    identity: Arc::new(()),
                })
                .collect(),
            attempt: 0,
            connect: None,
            ending: Vec::new(),
        };
        let inner = McpManagerInner {
            entries: vec![entry],
            generation: 0,
            command_context: None,
            command_producer: None,
            changed: Arc::default(),
        };
        let published = Arc::new(ArcSwap::from_pointee(McpPublishedState::default()));
        publish(&inner, &published);
        McpSession::new(
            McpHandle {
                cmd_tx: flume::unbounded().0,
                published,
                changed: Arc::clone(&inner.changed),
                defer_tools: 0,
                ready_rx: Arc::new(ArcSwap::from_pointee(flume::bounded(0).1)),
            },
            &[],
        )
    }

    #[cfg(test)]
    struct SilentTransport {
        name: Arc<str>,
        called: flume::Sender<()>,
    }

    #[cfg(test)]
    impl McpTransport for SilentTransport {
        fn send_request<'a>(
            &'a self,
            _method: &'a str,
            _params: Option<Value>,
        ) -> transport::BoxFuture<'a, Result<Value, McpError>> {
            Box::pin(async move {
                let _ = self.called.send(());
                std::future::pending().await
            })
        }
        fn send_notification<'a>(
            &'a self,
            _method: &'a str,
            _params: Option<Value>,
        ) -> transport::BoxFuture<'a, Result<(), McpError>> {
            Box::pin(async { Ok(()) })
        }
        fn shutdown<'a>(&'a self) -> transport::BoxFuture<'a, ()> {
            Box::pin(async {})
        }
        fn server_name(&self) -> &Arc<str> {
            &self.name
        }
    }

    /// Without a `result`, fails every call with `UnknownTool`, which is how a
    /// test proves the call reached MCP at all.
    struct StubTransport {
        name: Arc<str>,
        result: Option<Arc<str>>,
    }

    impl McpTransport for StubTransport {
        fn send_request<'a>(
            &'a self,
            method: &'a str,
            _params: Option<Value>,
        ) -> transport::BoxFuture<'a, Result<Value, McpError>> {
            Box::pin(async move {
                match &self.result {
                    Some(text) if method == PROMPTS_GET => Ok(json!({
                        "messages": [{ "role": "user", "content": { "type": "text", "text": &**text } }]
                    })),
                    Some(text) => Ok(json!({ "content": [{ "type": "text", "text": &**text }] })),
                    None => Err(McpError::UnknownTool {
                        name: method.into(),
                    }),
                }
            })
        }
        fn send_notification<'a>(
            &'a self,
            _method: &'a str,
            _params: Option<Value>,
        ) -> transport::BoxFuture<'a, Result<(), McpError>> {
            Box::pin(async { Ok(()) })
        }
        fn shutdown<'a>(&'a self) -> transport::BoxFuture<'a, ()> {
            Box::pin(async {})
        }
        fn server_name(&self) -> &Arc<str> {
            &self.name
        }
    }
}

#[cfg(test)]
pub(crate) fn tool_names(tools: &Value) -> Vec<&str> {
    tools
        .as_array()
        .expect("tools must be a JSON array")
        .iter()
        .filter_map(|t| t["name"].as_str())
        .collect()
}

fn transport_url(transport: &Transport) -> Option<String> {
    match transport {
        Transport::Http { url, .. } => Some(url.clone()),
        Transport::Stdio { .. } => None,
    }
}

fn transport_oauth(transport: &Transport) -> Option<OauthClientConfig> {
    match transport {
        Transport::Http { oauth, .. } => oauth.clone(),
        _ => None,
    }
}

fn spawn_persist_enabled(path: PathBuf, name: String, enabled: bool) {
    let log_name = name.clone();
    smol::spawn(async move {
        if let Err(e) = smol::unblock(move || config::persist_enabled(&path, &name, enabled)).await
        {
            warn!(error = %e, server = %log_name, "failed to persist MCP toggle");
        }
    })
    .detach();
}

#[cfg(unix)]
pub fn kill_process_groups(pids: &[u32]) {
    for &pid in pids {
        unsafe { libc::killpg(pid as i32, libc::SIGKILL) };
    }
}

#[cfg(not(unix))]
pub fn kill_process_groups(_pids: &[u32]) {}

#[cfg(test)]
mod tests;
