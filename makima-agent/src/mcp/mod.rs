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
pub mod error;
pub mod http;
pub mod oauth;
pub mod protocol;
pub mod stdio;
pub mod transport;

use makima_domain::LockExt;
use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet};
use std::convert::Infallible;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use arc_swap::ArcSwap;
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
use self::error::McpError;
use self::http::HttpTransport;
use self::stdio::StdioTransport;
use self::transport::McpTransport;
use crate::tools::CallOrigin;
use crate::tools::schema::sanitize_tool_input_schema;

const SEPARATOR: &str = ".";
const WIRE_SEPARATOR: &str = "__";
pub const UNKNOWN_MCP: &str = "unknown_mcp";
pub const TOOL_SEARCH_TOOL_NAME: &str = "tool_search";
/// Below this many deferrable tools, a search round-trip plus its
/// prompt-cache miss cost more than a handful of upfront definitions.
/// Overridden by `defer_tools` in mcp.toml.
const DEFAULT_DEFER_TOOLS: usize = 10;
/// Loads per search are capped so one broad query can't flood the context.
const MAX_SEARCH_LOADS: usize = 5;
const NAME_HIT_SCORE: usize = 2;
const DESCRIPTION_HIT_SCORE: usize = 1;
/// Overflow names shown to the model so it can re-search by exact name.
const MAX_OVERFLOW_NAMES: usize = 20;
const SEARCH_NO_MATCH: &str = "No deferred MCP tools matched";
const SEARCH_OVERFLOW_PREFIX: &str = "Also matched but not loaded: ";
/// A nested search loads nothing, so it must not promise a next request that
/// carries the matches.
const SEARCH_HEADER_MODEL: (&str, &str) = ("Loaded", ", callable from your next message:");
const SEARCH_HEADER_NESTED: (&str, &str) = ("Matched", ", callable here by name:");
pub(crate) const SEARCH_EMPTY_QUERY: &str = "query must not be empty";

/// Convert internal qualified name (`server.tool`) to wire format (`server__tool`)
/// for LLM provider APIs that reject dots in tool names.
///
/// Lossless: server names can't contain `__` (only alphanumeric + `-`),
/// so the first `__` in the wire name is always the separator boundary.
pub fn wire_tool_name(qualified: &str) -> String {
    qualified.replacen(SEPARATOR, WIRE_SEPARATOR, 1)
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
            display_name: format!("{server_name}:{}", self.raw_name),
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

struct ServerEntry {
    name: String,
    config: Option<ServerConfig>,
    transport_kind: &'static str,
    origin: PathBuf,
    status: McpServerStatus,
    transport: Option<Arc<dyn McpTransport>>,
    tools: Vec<McpToolDef>,
    prompts: Vec<McpPromptDef>,
}

impl ServerEntry {
    fn clear_connection(&mut self) -> Option<Arc<dyn McpTransport>> {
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
                qualified_name: intern(format!("{}{SEPARATOR}{}", self.name, info.name)),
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

struct ToolRef {
    raw_name: String,
    transport: Arc<dyn McpTransport>,
}

#[derive(Clone)]
pub struct McpPublishedBinding {
    published: Arc<ArcSwap<McpPublishedState>>,
    state: Arc<McpPublishedState>,
}

#[derive(Clone)]
pub struct McpToolBinding {
    qualified_name: Arc<str>,
    raw_name: String,
    transport: Arc<dyn McpTransport>,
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
        self.qualified_name == other.qualified_name
            && Arc::ptr_eq(&self.transport, &other.transport)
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

    pub fn load_full(&self) -> Arc<McpSnapshot> {
        self.load()
    }
}

pub enum McpCommand {
    Toggle {
        server: String,
        enabled: bool,
    },
    Reconnect {
        server: String,
    },
    /// Drain every running transport and stop the loop. The loop sends `()` on `ack` once
    /// every shutdown has finished, so callers can wait with a timeout.
    Shutdown {
        ack: flume::Sender<()>,
    },
}

#[derive(Clone)]
pub struct McpHandle {
    cmd_tx: flume::Sender<McpCommand>,
    published: Arc<ArcSwap<McpPublishedState>>,
    /// Never changes after startup, so it lives here instead of being
    /// copied into every republished `ToolIndex`.
    defer_tools: usize,
    /// Nothing is ever sent on it. `run` drops the sender once the first
    /// connect pass has published, and that disconnect is the signal.
    ready_rx: flume::Receiver<Infallible>,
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
    /// Names already in the array are skipped.
    ///
    /// The `defer_tools` threshold is measured against the full index, not
    /// what's left deferred, so loading tools mid-session can never flip
    /// the remainder into the context.
    pub fn extend_tools(&self, tools: &mut Value) {
        self.extend_tools_from(&self.handle.published.load(), tools);
    }

    fn extend_tools_from(&self, state: &McpPublishedState, tools: &mut Value) {
        let Some(arr) = tools.as_array_mut() else {
            debug_assert!(false, "tools must be a JSON array");
            return;
        };
        let existing: HashSet<String> = arr
            .iter()
            .filter_map(|t| t["name"].as_str().map(String::from))
            .collect();
        let idx = &state.index;
        let defer =
            idx.descriptors.iter().filter(|d| !d.always_load).count() > self.handle.defer_tools;
        let loaded = self.lock_loaded();
        let mut deferred: Vec<&ToolDescriptor> = Vec::new();
        for d in idx.descriptors.iter() {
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
    pub fn search_tools(&self, query: &str, origin: CallOrigin) -> Result<String, String> {
        self.search_tools_from(&self.handle.published.load(), None, query, origin)
    }

    fn search_tools_from(
        &self,
        state: &McpPublishedState,
        current: Option<&McpPublishedState>,
        query: &str,
        origin: CallOrigin,
    ) -> Result<String, String> {
        let q = query.trim().to_lowercase();
        let tokens: Vec<&str> = q
            .split(|c: char| !c.is_alphanumeric())
            .filter(|t| !t.is_empty())
            .collect();
        if tokens.is_empty() {
            return Err(SEARCH_EMPTY_QUERY.into());
        }
        let idx = &state.index;
        let current_tools = current.map(|state| &state.index.tools);
        let mut matches: Vec<(bool, usize, &ToolDescriptor)> = idx
            .descriptors
            .iter()
            .filter(|d| !d.always_load)
            .filter(|d| {
                current_tools.is_none_or(|tools| {
                    tools.get(&d.qualified_name).is_some_and(|tool| {
                        state
                            .index
                            .tools
                            .get(&d.qualified_name)
                            .is_some_and(|pinned| {
                                tool.raw_name == pinned.raw_name
                                    && Arc::ptr_eq(&tool.transport, &pinned.transport)
                            })
                    })
                })
            })
            .filter_map(|d| {
                let name = d.wire_name().to_lowercase();
                let haystack = build_haystack(&d.definition);
                // The catalog shows bare tool names, so exact match must
                // accept both `server__tool` and `tool`.
                let exact = name == q
                    || d.qualified_name
                        .split_once(SEPARATOR)
                        .is_some_and(|(_, raw)| raw.eq_ignore_ascii_case(&q));
                let score: usize = tokens
                    .iter()
                    .map(|t| {
                        if name.contains(t) {
                            NAME_HIT_SCORE
                        } else if haystack.contains(t) {
                            DESCRIPTION_HIT_SCORE
                        } else {
                            0
                        }
                    })
                    .sum();
                (exact || score > 0).then_some((exact, score, d))
            })
            .collect();
        matches.sort_by(|a, b| {
            (b.0, b.1)
                .cmp(&(a.0, a.1))
                .then_with(|| a.2.wire_name().cmp(b.2.wire_name()))
        });
        let (hits, overflow) = matches.split_at(matches.len().min(MAX_SEARCH_LOADS));
        if origin.is_model() {
            let mut loaded = self.lock_loaded();
            for (_, _, d) in hits {
                loaded.insert(Arc::clone(&d.qualified_name));
            }
        }
        info!(
            query = %q,
            hits = hits.len(),
            overflow = overflow.len(),
            origin = ?origin,
            "MCP tool search"
        );
        if hits.is_empty() {
            return Ok(format!(
                "{SEARCH_NO_MATCH} '{query}'. Try other keywords or an exact name from the catalog."
            ));
        }
        let plural = if hits.len() == 1 { "tool" } else { "tools" };
        let (verb, tail) = if origin.is_model() {
            SEARCH_HEADER_MODEL
        } else {
            SEARCH_HEADER_NESTED
        };
        let mut out = format!("{verb} {} {plural}{tail}", hits.len());
        for (_, _, d) in hits {
            out.push_str(&format!("\n- `{}`", d.wire_name()));
        }
        if !overflow.is_empty() {
            let shown = overflow.len().min(MAX_OVERFLOW_NAMES);
            let names: Vec<String> = overflow[..shown]
                .iter()
                .map(|(_, _, d)| format!("`{}`", d.wire_name()))
                .collect();
            out.push_str(&format!("\n{SEARCH_OVERFLOW_PREFIX}{}", names.join(", ")));
            if overflow.len() > shown {
                out.push_str(&format!(" and {} more", overflow.len() - shown));
            }
            out.push_str(". Search an exact tool name to load it.");
        }
        Ok(out)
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

    pub fn extend_bound_tools(&self, binding: &McpPublishedBinding, tools: &mut Value) {
        self.extend_tools_from(&binding.state, tools);
    }

    pub fn search_bound_tools(
        &self,
        binding: &McpPublishedBinding,
        query: &str,
        origin: CallOrigin,
    ) -> Result<String, String> {
        self.search_tools_from(
            &binding.state,
            Some(&self.handle.published.load()),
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
                raw_name: tool.raw_name.clone(),
                transport: Arc::clone(&tool.transport),
            })
            .collect()
    }

    pub fn binding_is_current(&self, binding: &McpToolBinding) -> bool {
        let state = self.handle.published.load();
        state
            .index
            .tools
            .get(&binding.qualified_name)
            .is_some_and(|current| {
                current.raw_name == binding.raw_name
                    && Arc::ptr_eq(&current.transport, &binding.transport)
            })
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
        transport::call_tool(binding.transport.as_ref(), &binding.raw_name, args).await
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
        let _ = self.ready_rx.recv_async().await;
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

    pub fn connecting_count(&self) -> usize {
        self.published
            .load()
            .snapshot
            .infos
            .iter()
            .filter(|info| info.status == McpServerStatus::Connecting)
            .count()
    }

    pub fn reader(&self) -> McpSnapshotReader {
        McpSnapshotReader(Arc::clone(&self.published))
    }

    pub fn has_tool(&self, name: &str) -> bool {
        self.published.load().index.tools.contains_key(name)
    }

    pub fn interned_name(&self, name: &str) -> Arc<str> {
        self.published
            .load()
            .index
            .tools
            .get_key_value(name)
            .map(|(k, _)| Arc::clone(k))
            .unwrap_or_else(|| Arc::from(UNKNOWN_MCP))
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

    pub async fn call_tool(&self, qualified_name: &str, args: &Value) -> Result<String, McpError> {
        let (raw_name, transport) = {
            let state = self.published.load();
            let Some(t) = state.index.tools.get(qualified_name) else {
                return Err(McpError::UnknownTool {
                    name: qualified_name.into(),
                });
            };
            (t.raw_name.clone(), Arc::clone(&t.transport))
        };
        transport::call_tool(transport.as_ref(), &raw_name, args).await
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

    pub async fn get_prompt(
        &self,
        qualified_name: &str,
        arguments: &HashMap<String, String>,
    ) -> Result<Vec<protocol::PromptMessage>, McpError> {
        let binding =
            self.prompt_binding(qualified_name)
                .ok_or_else(|| McpError::UnknownPrompt {
                    name: qualified_name.to_owned(),
                })?;
        self.get_bound_prompt(&binding, arguments).await
    }

    pub async fn shutdown(&self) {
        let (ack_tx, ack_rx) = flume::bounded(1);
        self.send(McpCommand::Shutdown { ack: ack_tx });
        let finished = futures_lite::future::or(
            async {
                let _ = ack_rx.recv_async().await;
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
}

/// Returns as soon as the config is read, so nothing with a screen waits on a
/// slow `initialize`. Await `McpHandle::ready` before touching the tool index.
pub async fn start(
    cwd: &Path,
    project_config: ProjectConfig,
) -> (Option<McpHandle>, McpConfigErrors) {
    start_inner(cwd, project_config, None).await
}

pub async fn start_with_commands(
    cwd: &Path,
    project_config: ProjectConfig,
    registry: CommandRegistry,
) -> (Option<McpHandle>, McpConfigErrors) {
    start_inner(cwd, project_config, Some(registry)).await
}

async fn start_inner(
    cwd: &Path,
    project_config: ProjectConfig,
    commands: Option<CommandRegistry>,
) -> (Option<McpHandle>, McpConfigErrors) {
    tracing::info!(cwd = %cwd.display(), "starting MCP");
    let cwd = cwd.to_owned();
    let (config, config_errors) = smol::unblock(move || load_config(&cwd, project_config)).await;
    (start_with_config_inner(config, commands), config_errors)
}

/// `start` for callers with no frame to protect, who want the tools up front.
pub async fn start_connected(
    cwd: &Path,
    project_config: ProjectConfig,
) -> (Option<McpHandle>, McpConfigErrors) {
    let (handle, config_errors) = start(cwd, project_config).await;
    if let Some(handle) = &handle {
        handle.ready().await;
    }
    (handle, config_errors)
}

/// `start` plus servers declared at runtime. `mcp.toml` wins on name, so a
/// runtime server can never swap out the credentials the user configured or
/// revive one they disabled.
pub async fn start_with_extra(
    cwd: &Path,
    project_config: ProjectConfig,
    extra: Vec<(String, RawTransport)>,
) -> (Option<McpHandle>, McpConfigErrors) {
    start_with_extra_inner(cwd, project_config, extra, None).await
}

pub async fn start_with_extra_and_commands(
    cwd: &Path,
    project_config: ProjectConfig,
    extra: Vec<(String, RawTransport)>,
    registry: CommandRegistry,
) -> (Option<McpHandle>, McpConfigErrors) {
    start_with_extra_inner(cwd, project_config, extra, Some(registry)).await
}

async fn start_with_extra_inner(
    cwd: &Path,
    project_config: ProjectConfig,
    extra: Vec<(String, RawTransport)>,
    commands: Option<CommandRegistry>,
) -> (Option<McpHandle>, McpConfigErrors) {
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
    (start_with_config_inner(config, commands), config_errors)
}

pub fn start_with_config(config: McpConfig) -> Option<McpHandle> {
    start_with_config_inner(config, None)
}

fn start_with_config_inner(
    config: McpConfig,
    commands: Option<CommandRegistry>,
) -> Option<McpHandle> {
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
        defer_tools,
        ready_rx,
    };

    info!(total = inner.entries.len(), "MCP servers connecting");

    smol::spawn(run(inner, published, cmd_rx, ready_tx)).detach();
    Some(handle)
}

/// Connect results ride the same loop as commands, so a `Shutdown` arriving
/// mid-connect never waits for a slow `initialize`.
enum Step {
    Connected(usize, Result<StartResult, McpError>),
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
    // Held, not detached: dropping a pending connect drops the transport it
    // owns, which kills the child process group it just spawned.
    let connects = spawn_connects(&inner, connected_tx);
    let mut ready = Some(ready_tx);

    let mut ack: Option<flume::Sender<()>> = None;
    loop {
        release_ready(&inner, &mut ready);
        let step = futures_lite::future::or(
            async {
                match connected_rx.recv_async().await {
                    Ok((i, result)) => Step::Connected(i, result),
                    // Every connect landed, so only commands wake us now.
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

        match step {
            Step::Connected(i, result) => {
                // A toggle or reconnect that ran mid-connect owns the entry
                // now, so a late result must not resurrect it. Dropping it
                // kills the transport it carries.
                if inner.entries[i].status == McpServerStatus::Connecting {
                    let _ = apply_start_result(&mut inner.entries[i], result, "start");
                }
            }
            Step::Command(McpCommand::Toggle { server, enabled }) => {
                handle_toggle(&mut inner, &published, &server, enabled).await;
            }
            Step::Command(McpCommand::Reconnect { server }) => {
                handle_reconnect(&mut inner, &published, &server).await;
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
    drop(connects);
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
        if let Err(e) = refresh_server(inner, published, server_name).await {
            warn!(server = %server_name, error = %e, "MCP server refresh failed");
        }
    } else if let Some(entry) = inner.entries.iter_mut().find(|e| e.name == server_name) {
        let old = entry.clear_connection();
        entry.status = McpServerStatus::Disabled;
        publish_next(inner, published);
        shutdown_transport(old).await;
    }

    info!(server = server_name, enabled, "MCP toggle complete");
}

/// Restart the server with its stored config. Fresh OAuth tokens are picked up
/// from storage by the transport, so no credentials travel through the command.
async fn handle_reconnect(
    inner: &mut McpManagerInner,
    published: &ArcSwap<McpPublishedState>,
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
    if let Err(e) = refresh_server(inner, published, server_name).await {
        warn!(server = %server_name, error = %e, "reconnect failed");
    }
    info!(server = server_name, "MCP reconnect complete");
}

async fn shutdown_all(inner: &mut McpManagerInner) {
    let mut transports = Vec::new();
    for entry in &mut inner.entries {
        if let Some(transport) = entry.clear_connection() {
            transports.push(transport);
        }
        if entry.status != McpServerStatus::Disabled {
            entry.status = McpServerStatus::Failed("shutdown".into());
        }
    }
    for transport in transports {
        shutdown_transport(Some(transport)).await;
    }
    info!("MCP command loop shutting down");
}

/// Tear the old transport down and wipe tools/prompts *before* starting the new one. That way
/// a failed start leaves the entry empty instead of holding zombie tool references into a dead
/// transport.
async fn refresh_server(
    inner: &mut McpManagerInner,
    published: &ArcSwap<McpPublishedState>,
    server_name: &str,
) -> Result<(), McpError> {
    let Some(idx) = inner.entries.iter().position(|e| e.name == server_name) else {
        return Err(McpError::Config(format!("unknown server '{server_name}'")));
    };

    let config = inner.entries[idx]
        .config
        .clone()
        .ok_or_else(|| McpError::Config(format!("server '{server_name}' has no config")))?;

    let old = {
        let entry = &mut inner.entries[idx];
        entry.status = McpServerStatus::Connecting;
        entry.clear_connection()
    };
    publish_next(inner, published);
    shutdown_transport(old).await;

    let result = start_server(&config).await;
    apply_start_result(&mut inner.entries[idx], result, "refresh")?;
    info!(
        server = server_name,
        tools = inner.entries[idx].tools.len(),
        "MCP server refreshed"
    );
    Ok(())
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
    }
}

/// One task per enabled server, each reporting back as it lands, so `run`
/// publishes a fast server's tools without waiting for the slowest.
fn spawn_connects(
    inner: &McpManagerInner,
    tx: flume::Sender<(usize, Result<StartResult, McpError>)>,
) -> Vec<smol::Task<()>> {
    inner
        .entries
        .iter()
        .enumerate()
        .filter(|(_, e)| e.status == McpServerStatus::Connecting)
        .filter_map(|(i, e)| e.config.clone().map(|c| (i, c)))
        .map(|(i, config)| {
            let tx = tx.clone();
            smol::spawn(async move {
                let _ = tx.send_async((i, start_server(&config).await)).await;
            })
        })
        .collect()
}

fn apply_start_result(
    entry: &mut ServerEntry,
    result: Result<StartResult, McpError>,
    action: &'static str,
) -> Result<(), McpError> {
    match result {
        Ok(start) => {
            entry.populate(start);
            Ok(())
        }
        Err(e) => {
            entry.status = status_from_err(&e);
            if !matches!(entry.status, McpServerStatus::NeedsAuth { .. }) {
                warn!(server = %entry.name, action, error = %e, "MCP server start failed");
            }
            Err(e)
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
                    format!("[<{}>]", argument.name)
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
            arguments: makima_commands::CommandArguments::Raw { required: false },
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
        McpHandle, McpManagerInner, McpPromptDef, McpPublishedState, McpSession, McpToolDef,
        SEPARATOR, ServerEntry, publish,
    };

    #[cfg(test)]
    use super::{McpCommand, McpSnapshot};
    #[cfg(test)]
    use flume::Receiver;

    #[cfg(test)]
    pub(crate) fn gated_session(
        tools: &[(&str, &str)],
    ) -> (McpSession, impl FnOnce(), Receiver<McpCommand>) {
        let published = stub_session(tools).handle.published.load_full();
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
        session.handle.ready_rx = ready_rx;
        session.handle.defer_tools = usize::MAX;
        let target = Arc::clone(&session.handle.published);
        (
            session,
            move || {
                target.store(published);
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

    /// Serves one prompt, `server.prompt`, whose `prompts/get` answers one
    /// user message with `text`.
    pub fn stub_prompt_session(qualified: &str, text: &str) -> McpSession {
        stub_session_serving(&[], Some(Arc::from(text)), Some(qualified))
    }

    fn stub_session_answering(tools: &[(&str, &str)], result: Option<Arc<str>>) -> McpSession {
        stub_session_serving(tools, result, None)
    }

    fn stub_session_serving(
        tools: &[(&str, &str)],
        result: Option<Arc<str>>,
        prompt: Option<&str>,
    ) -> McpSession {
        let entry = ServerEntry {
            name: "stub".into(),
            config: None,
            transport_kind: "stub",
            origin: PathBuf::new(),
            status: McpServerStatus::Running,
            transport: Some(Arc::new(StubTransport {
                name: Arc::from("stub"),
                result,
            })),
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
        };
        let inner = McpManagerInner {
            entries: vec![entry],
            generation: 0,
            command_context: None,
            command_producer: None,
        };
        let published = Arc::new(ArcSwap::from_pointee(McpPublishedState::default()));
        publish(&inner, &published);
        McpSession::new(
            McpHandle {
                cmd_tx: flume::unbounded().0,
                published,
                defer_tools: 0,
                ready_rx: flume::bounded(0).1,
            },
            &[],
        )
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
        fn transport_kind(&self) -> &'static str {
            "stub"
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

fn build_haystack(definition: &Value) -> String {
    let mut hay = definition["description"]
        .as_str()
        .unwrap_or_default()
        .to_lowercase();
    if let Some(props) = definition["input_schema"]["properties"].as_object() {
        for key in props.keys() {
            hay.push(' ');
            hay.push_str(&key.to_lowercase());
        }
    }
    hay
}

fn tool_search_definition(deferred: &[&ToolDescriptor]) -> Value {
    // Grouping by server drops the repeated `server__` prefix, a few
    // tokens per tool. Descriptors arrive grouped because entries are
    // sorted and published per server.
    let mut catalog = String::new();
    let mut current_server = "";
    for d in deferred {
        let (server, raw) = d
            .qualified_name
            .split_once(SEPARATOR)
            .unwrap_or((UNKNOWN_MCP, &d.qualified_name));
        if server == current_server {
            catalog.push_str(", ");
        } else {
            if !catalog.is_empty() {
                catalog.push('\n');
            }
            catalog.push_str(server);
            catalog.push_str(": ");
            current_server = server;
        }
        catalog.push_str(raw);
    }
    json!({
        "name": TOOL_SEARCH_TOOL_NAME,
        "description": format!(
            "Search and load deferred MCP tools; they are not callable until \
             loaded, from your next message on. Keywords match tool names, \
             descriptions, and parameter names; an exact tool name always wins.\n\
             Deferred tools:\n{catalog}"
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "query": {
                    "type": "string",
                    "description": "Keywords or an exact tool name from the catalog"
                }
            },
            "required": ["query"]
        }
    })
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

/// Dedup cache for qualified MCP tool names. The set is bounded (finite per session)
/// and `Arc<str>` means entries get freed when the cache drops, unlike the old `Box::leak`.
fn intern(name: String) -> Arc<str> {
    static CACHE: OnceLock<Mutex<HashMap<String, Arc<str>>>> = OnceLock::new();
    let mut map = CACHE
        .get_or_init(|| Mutex::new(HashMap::new()))
        .lock_unpoisoned();
    if let Some(existing) = map.get(&name) {
        return Arc::clone(existing);
    }
    let arc: Arc<str> = Arc::from(name.as_str());
    map.insert(name, Arc::clone(&arc));
    arc
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_lock::Mutex as AsyncMutex;
    use config::{RawServerConfig, RawStdioFields, RawTransport};
    use makima_providers::Role;
    use std::sync::atomic::{AtomicUsize, Ordering};
    #[cfg(unix)]
    use std::time::Instant;
    use test_case::test_case;

    const DEFAULT_TIMEOUT_MS: u64 = 30_000;

    #[test]
    fn prompt_binding_rejects_replacement_before_transport_call() {
        let session = test_support::stub_session(&[]);
        let identity = Arc::new(());
        let transport: Arc<dyn McpTransport> = FakeTransport::new();
        let prompt = || PromptRef {
            raw_name: "example".into(),
            transport: Arc::clone(&transport),
            identity: Arc::clone(&identity),
        };
        let mut first = McpPublishedState::default();
        first.index.prompts.insert("stub.example".into(), prompt());
        session.handle.published.store(Arc::new(first));
        let binding = session.prompt_binding("stub.example").unwrap();
        let mut replacement = McpPublishedState::default();
        replacement.index.prompts.insert(
            "stub.example".into(),
            PromptRef {
                raw_name: "example".into(),
                transport,
                identity: Arc::new(()),
            },
        );
        session.handle.published.store(Arc::new(replacement));
        assert!(!session.prompt_is_current(&binding));
        let result = smol::block_on(session.get_bound_prompt(&binding, &HashMap::new()));
        assert!(matches!(result, Err(McpError::UnknownPrompt { .. })));
    }

    #[test]
    fn bound_search_survives_unrelated_publication_change() {
        let session = test_support::stub_session(&[("stub.pinned", "pinned capability")]);
        let published = session.published_binding();
        let pinned = published.state.index.tools.get("stub.pinned").unwrap();
        let mut replacement = McpPublishedState::default();
        replacement.index.tools.insert(
            Arc::from("stub.pinned"),
            ToolRef {
                raw_name: pinned.raw_name.clone(),
                transport: Arc::clone(&pinned.transport),
            },
        );
        replacement.index.tools.insert(
            Arc::from("other.unrelated"),
            ToolRef {
                raw_name: "unrelated".into(),
                transport: Arc::clone(&pinned.transport),
            },
        );
        replacement.index.descriptors = Arc::from([
            ToolDescriptor {
                qualified_name: Arc::from("stub.pinned"),
                always_load: false,
                definition: json!({"name": "stub__pinned", "description": "pinned capability"}),
            },
            ToolDescriptor {
                qualified_name: Arc::from("other.unrelated"),
                always_load: false,
                definition: json!({"name": "other__unrelated", "description": "unrelated"}),
            },
        ]);
        session.handle.published.store(Arc::new(replacement));

        assert!(session.published_is_current(&published));
        let result = session
            .search_bound_tools(&published, "pinned", CallOrigin::Model)
            .unwrap();
        assert!(result.contains("stub__pinned"), "got: {result}");
        assert!(!result.contains("other__unrelated"), "got: {result}");

        let mut replaced = McpPublishedState::default();
        replaced.index.tools.insert(
            Arc::from("stub.pinned"),
            ToolRef {
                raw_name: "pinned".into(),
                transport: FakeTransport::new(),
            },
        );
        replaced.index.descriptors = Arc::from([ToolDescriptor {
            qualified_name: Arc::from("stub.pinned"),
            always_load: false,
            definition: json!({"name": "stub__pinned", "description": "pinned capability"}),
        }]);
        session.handle.published.store(Arc::new(replaced));
        let result = session
            .search_bound_tools(&published, "pinned", CallOrigin::Model)
            .unwrap();
        assert!(result.contains(SEARCH_NO_MATCH), "got: {result}");
    }

    #[test]
    fn tool_binding_survives_unrelated_server_publication() {
        smol::block_on(async {
            let transport = FakeTransport::new();
            let (mut inner, session) = setup(vec![fake_entry("pinned", transport.clone())]);
            let published = session.published_binding();
            let binding = session
                .tool_bindings(&published)
                .into_iter()
                .find(|binding| binding.qualified_name().as_ref() == "pinned.tool")
                .unwrap();

            inner
                .entries
                .push(fake_entry("unrelated", FakeTransport::new()));
            inner.generation += 1;
            publish(&inner, &session.handle.published);

            assert!(session.binding_is_current(&binding));
            assert_eq!(
                session.call_bound_tool(&binding, &json!({})).await.unwrap(),
                "ok"
            );
        });
    }

    #[test_case(false ; "removed")]
    #[test_case(true ; "replaced")]
    fn published_binding_does_not_rebind(replace: bool) {
        let session = test_support::stub_session(&[("stub.pinned", "original")]);
        let published = session.published_binding();
        let binding = session.tool_bindings(&published).pop().unwrap();
        assert!(session.binding_is_current(&binding));
        assert!(session.published_is_current(&published));
        let replacement = if replace {
            test_support::stub_session(&[("stub.pinned", "replacement")])
        } else {
            test_support::stub_session(&[])
        };
        session
            .handle
            .published
            .store(replacement.handle.published.load_full());
        assert!(!session.binding_is_current(&binding));
        assert!(session.published_is_current(&published));
    }

    const MISSING_PROGRAM: &str = "/nonexistent/definitely-not-here";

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

    fn make_config(entries: Vec<(&str, RawServerConfig)>) -> McpConfig {
        let mut mcp = HashMap::new();
        let mut origins = HashMap::new();
        for (name, cfg) in entries {
            origins.insert(name.to_string(), PathBuf::from("/test/config.toml"));
            mcp.insert(name.to_string(), cfg);
        }
        McpConfig {
            mcp,
            origins,
            ..Default::default()
        }
    }

    const TOOL_NAME: &str = "srv.tool";
    const WIRE_TOOL_NAME: &str = "srv__tool";

    /// Counts shutdowns, signals on `call_entered` the moment a `tools/call` begins, and holds
    /// the call inside `call_gate` until tests release it. That way tests can meet an in-flight
    /// RPC at a known point without polling.
    struct FakeTransport {
        name: Arc<str>,
        shutdowns: AtomicUsize,
        call_entered: flume::Sender<()>,
        call_entered_rx: flume::Receiver<()>,
        call_gate: AsyncMutex<()>,
    }

    impl FakeTransport {
        fn new() -> Arc<Self> {
            let (call_entered, call_entered_rx) = flume::bounded(1);
            Arc::new(Self {
                name: Arc::from("fake"),
                shutdowns: AtomicUsize::new(0),
                call_entered,
                call_entered_rx,
                call_gate: AsyncMutex::new(()),
            })
        }

        fn shutdowns(&self) -> usize {
            self.shutdowns.load(Ordering::SeqCst)
        }
    }

    impl McpTransport for FakeTransport {
        fn send_request<'a>(
            &'a self,
            method: &'a str,
            _params: Option<Value>,
        ) -> transport::BoxFuture<'a, Result<Value, McpError>> {
            Box::pin(async move {
                if method == "tools/call" {
                    let _ = self.call_entered.try_send(());
                    let _g = self.call_gate.lock().await;
                    Ok(json!({ "content": [{ "type": "text", "text": "ok" }] }))
                } else {
                    Ok(Value::Null)
                }
            })
        }
        fn send_notification<'a>(
            &'a self,
            _method: &'a str,
            _params: Option<Value>,
        ) -> transport::BoxFuture<'a, Result<(), McpError>> {
            Box::pin(async move { Ok(()) })
        }
        fn shutdown<'a>(&'a self) -> transport::BoxFuture<'a, ()> {
            self.shutdowns.fetch_add(1, Ordering::SeqCst);
            Box::pin(async {})
        }
        fn server_name(&self) -> &Arc<str> {
            &self.name
        }
        fn transport_kind(&self) -> &'static str {
            "fake"
        }
    }

    fn fake_entry(name: &str, transport: Arc<dyn McpTransport>) -> ServerEntry {
        let qualified = intern(format!("{name}{SEPARATOR}tool"));
        ServerEntry {
            name: name.into(),
            config: None,
            transport_kind: "fake",
            origin: PathBuf::new(),
            status: McpServerStatus::Running,
            transport: Some(transport),
            tools: vec![McpToolDef {
                qualified_name: qualified,
                raw_name: "tool".into(),
                description: String::new(),
                input_schema: json!({}),
            }],
            prompts: Vec::new(),
        }
    }

    fn bad_stdio_config(name: &str) -> ServerConfig {
        ServerConfig {
            name: name.into(),
            timeout: Duration::from_secs(1),
            always_load: false,
            transport: Transport::Stdio {
                program: MISSING_PROGRAM.into(),
                args: vec![],
                environment: HashMap::new(),
            },
        }
    }

    /// Build `inner`, publish it into fresh `ArcSwap`s, and return a live `McpSession` pointing
    /// at the same state so tests can hit both the mutation and the read path.
    fn setup(entries: Vec<ServerEntry>) -> (McpManagerInner, McpSession) {
        setup_with_defer(entries, 0)
    }

    fn setup_with_defer(
        entries: Vec<ServerEntry>,
        defer_tools: usize,
    ) -> (McpManagerInner, McpSession) {
        let inner = McpManagerInner {
            entries,
            generation: 0,
            command_context: None,
            command_producer: None,
        };
        let published = Arc::new(ArcSwap::from_pointee(McpPublishedState::default()));
        publish(&inner, &published);
        let handle = McpHandle {
            cmd_tx: flume::unbounded().0,
            published,
            defer_tools,
            ready_rx: flume::bounded(0).1,
        };
        (inner, McpSession::new(handle, &[]))
    }

    #[test]
    fn parse_entries_sorts_servers_by_name() {
        let config = make_config(vec![
            ("zeta", stdio_raw(&["z"])),
            ("alpha", stdio_raw(&["a"])),
            ("mid", stdio_raw(&["m"])),
        ]);
        let inner = parse_entries(config, None, None);
        let names: Vec<&str> = inner.entries.iter().map(|e| e.name.as_str()).collect();
        assert_eq!(names, vec!["alpha", "mid", "zeta"]);
    }

    fn always_load_entry(name: &str, transport: Arc<dyn McpTransport>) -> ServerEntry {
        let mut raw = stdio_raw(&["echo"]);
        raw.always_load = true;
        let mut entry = fake_entry(name, transport);
        entry.config = Some(parse_server(name.into(), raw).unwrap());
        entry
    }

    #[test]
    fn extend_tools_skips_deferral_at_or_below_threshold() {
        let (_inner, handle) = setup_with_defer(vec![fake_entry("srv", FakeTransport::new())], 1);
        let mut tools = json!([]);
        handle.extend_tools(&mut tools);
        assert_eq!(tool_names(&tools), vec![WIRE_TOOL_NAME]);
    }

    #[test]
    fn defer_threshold_ignores_always_load_tools() {
        let (_inner, handle) = setup_with_defer(
            vec![
                always_load_entry("eager", FakeTransport::new()),
                fake_entry("lazy", FakeTransport::new()),
            ],
            1,
        );
        let mut tools = json!([]);
        handle.extend_tools(&mut tools);
        assert_eq!(tool_names(&tools), vec!["eager__tool", "lazy__tool"]);
    }

    #[test]
    fn extend_tools_defers_behind_tool_search_by_default() {
        let (_inner, handle) = setup(vec![fake_entry("srv", FakeTransport::new())]);
        let mut tools = json!([]);
        handle.extend_tools(&mut tools);
        assert_eq!(tool_names(&tools), vec![TOOL_SEARCH_TOOL_NAME]);
        let catalog = tools[0]["description"].as_str().unwrap();
        assert!(catalog.contains("srv: tool"), "catalog groups by server");
        assert!(handle.has_tool(TOOL_NAME), "deferred tools stay callable");
    }

    #[test]
    fn extend_tools_includes_always_load_server_upfront() {
        let (_inner, handle) = setup(vec![
            always_load_entry("eager", FakeTransport::new()),
            fake_entry("lazy", FakeTransport::new()),
        ]);
        let mut tools = json!([]);
        handle.extend_tools(&mut tools);
        let names = tool_names(&tools);
        assert!(names.contains(&"eager__tool"));
        assert!(names.contains(&TOOL_SEARCH_TOOL_NAME));
        assert!(!names.contains(&"lazy__tool"));
    }

    #[test]
    fn search_loads_tools_into_next_extend() {
        let (_inner, handle) = setup(vec![fake_entry("srv", FakeTransport::new())]);
        let result = handle.search_tools("TOOL", CallOrigin::Model).unwrap();
        assert!(result.contains(WIRE_TOOL_NAME), "got: {result}");

        let mut tools = json!([]);
        handle.extend_tools(&mut tools);
        assert_eq!(tool_names(&tools), vec![WIRE_TOOL_NAME]);
    }

    #[test]
    fn search_reports_no_match_without_loading() {
        let (_inner, handle) = setup(vec![fake_entry("srv", FakeTransport::new())]);
        let result = handle
            .search_tools("nonexistent-capability", CallOrigin::Model)
            .unwrap();
        assert!(result.contains(SEARCH_NO_MATCH), "got: {result}");
        let mut tools = json!([]);
        handle.extend_tools(&mut tools);
        assert_eq!(tool_names(&tools), vec![TOOL_SEARCH_TOOL_NAME]);
    }

    #[test]
    fn search_caps_loads_and_reports_overflow() {
        let transport: Arc<dyn McpTransport> = FakeTransport::new();
        let mut entry = fake_entry("srv", Arc::clone(&transport));
        entry.tools = (0..MAX_SEARCH_LOADS + 2)
            .map(|i| McpToolDef {
                qualified_name: intern(format!("srv{SEPARATOR}tool-{i}")),
                raw_name: format!("tool-{i}"),
                description: String::new(),
                input_schema: json!({}),
            })
            .collect();
        let (_inner, handle) = setup(vec![entry]);

        let result = handle.search_tools("tool", CallOrigin::Model).unwrap();
        let expected = format!(
            "{SEARCH_OVERFLOW_PREFIX}`srv__tool-{}`, `srv__tool-{}`",
            MAX_SEARCH_LOADS,
            MAX_SEARCH_LOADS + 1
        );
        assert!(
            result.contains(&expected),
            "overflow must list names: {result}"
        );
    }

    #[test]
    fn search_sorts_exact_name_ahead_of_score_ties() {
        let prefix = "tool-";
        let transport: Arc<dyn McpTransport> = FakeTransport::new();
        let mut entry = fake_entry("srv", Arc::clone(&transport));
        entry.tools = (0..MAX_SEARCH_LOADS + 1)
            .map(|i| McpToolDef {
                qualified_name: intern(format!("srv{SEPARATOR}{prefix}{i}")),
                raw_name: format!("{prefix}{i}"),
                description: "tool".into(),
                input_schema: json!({}),
            })
            .collect();
        let (_inner, handle) = setup(vec![entry]);
        let last = format!("{prefix}{MAX_SEARCH_LOADS}");
        let result = handle.search_tools(&last, CallOrigin::Model).unwrap();
        let overflow = result
            .lines()
            .find(|l| l.starts_with(SEARCH_OVERFLOW_PREFIX))
            .expect("must overflow");
        assert!(
            !overflow.contains(&last),
            "exact match must not land in overflow: {result}"
        );
    }

    #[test]
    fn search_matches_across_name_and_description_tokens() {
        let tools = vec![
            tool_def("srv", "list_issues", "Find tickets", json!({})),
            tool_def("srv", "create_issue", "Open a ticket", json!({})),
        ];
        let (_inner, handle) = setup(vec![entry_with_tools("srv", tools)]);
        let result = handle.search_tools("issue", CallOrigin::Model).unwrap();
        let pos = |name: &str| {
            result
                .find(name)
                .unwrap_or_else(|| panic!("'{name}' not in result: {result}"))
        };
        assert!(
            pos("srv__create_issue") < pos("srv__list_issues"),
            "token in both name and description should outscore name alone: {result}"
        );
    }

    #[test]
    fn search_scores_tokens_in_description_when_name_doesnt_match() {
        let tools = vec![tool_def(
            "srv",
            "create_pr",
            "Open a pull request on the repository",
            json!({}),
        )];
        let (_inner, handle) = setup(vec![entry_with_tools("srv", tools)]);
        let result = handle
            .search_tools("pull request", CallOrigin::Model)
            .unwrap();
        assert!(result.contains("srv__create_pr"), "got: {result}");
    }

    #[test]
    fn search_matches_schema_properties() {
        let schema = json!({"type": "object", "properties": {"labels": {"type": "array"}}});
        let tools = vec![tool_def("srv", "update", "Update a thing", schema)];
        let (_inner, handle) = setup(vec![entry_with_tools("srv", tools)]);
        let result = handle.search_tools("labels", CallOrigin::Model).unwrap();
        assert!(result.contains("srv__update"), "got: {result}");
    }

    fn entry_with_tools(name: &str, tools: Vec<McpToolDef>) -> ServerEntry {
        let mut entry = fake_entry(name, FakeTransport::new());
        entry.tools = tools;
        entry
    }

    fn tool_def(server: &str, raw: &str, description: &str, schema: Value) -> McpToolDef {
        McpToolDef {
            qualified_name: intern(format!("{server}{SEPARATOR}{raw}")),
            raw_name: raw.into(),
            description: description.into(),
            input_schema: schema,
        }
    }

    #[test_case("srv__tool-" ; "wire_name")]
    #[test_case("tool-" ; "bare_name_as_shown_in_catalog")]
    fn search_exact_name_outranks_keyword_matches(prefix: &str) {
        let tools = (0..MAX_SEARCH_LOADS + 1)
            .map(|i| tool_def("srv", &format!("tool-{i}"), "", json!({})))
            .collect();
        let (_inner, handle) = setup(vec![entry_with_tools("srv", tools)]);
        // Alphabetical tie-break alone would leave the last tool in overflow.
        let last = format!("{prefix}{MAX_SEARCH_LOADS}");
        let result = handle.search_tools(&last, CallOrigin::Model).unwrap();
        let overflow = result
            .lines()
            .find(|l| l.starts_with(SEARCH_OVERFLOW_PREFIX))
            .expect("one match past the cap must overflow");
        assert!(
            result.contains(&format!("srv__tool-{MAX_SEARCH_LOADS}"))
                && !overflow.contains(&format!("tool-{MAX_SEARCH_LOADS}")),
            "exact name must be loaded, not overflowed: {result}"
        );
    }

    #[test]
    fn search_ranks_name_hits_above_description_hits() {
        let tools = vec![
            tool_def("srv", "add_comment", "Comment on an issue", json!({})),
            tool_def("srv", "create_issue", "Open a ticket", json!({})),
        ];
        let (_inner, handle) = setup(vec![entry_with_tools("srv", tools)]);
        let result = handle.search_tools("issue", CallOrigin::Model).unwrap();
        let pos = |name: &str| {
            result
                .find(name)
                .unwrap_or_else(|| panic!("{name} must match: {result}"))
        };
        assert!(
            pos("srv__create_issue") < pos("srv__add_comment"),
            "name hit must rank above description hit: {result}"
        );
    }

    #[test]
    fn search_multi_word_query_matches_any_keyword() {
        let tools = vec![tool_def(
            "srv",
            "create_pr",
            "Open a pull request",
            json!({}),
        )];
        let (_inner, handle) = setup(vec![entry_with_tools("srv", tools)]);
        let result = handle
            .search_tools("pull request", CallOrigin::Model)
            .unwrap();
        assert!(result.contains("srv__create_pr"), "got: {result}");
    }

    #[test]
    fn search_matches_schema_parameter_names() {
        let schema = json!({"type": "object", "properties": {"labels": {"type": "array"}}});
        let tools = vec![tool_def("srv", "update", "Update a thing", schema)];
        let (_inner, handle) = setup(vec![entry_with_tools("srv", tools)]);
        let result = handle.search_tools("labels", CallOrigin::Model).unwrap();
        assert!(result.contains("srv__update"), "got: {result}");
    }

    #[test]
    fn extend_tools_never_duplicates_existing_names() {
        let (_inner, handle) = setup(vec![always_load_entry("eager", FakeTransport::new())]);
        let mut tools = json!([]);
        handle.extend_tools(&mut tools);
        handle.extend_tools(&mut tools);
        assert_eq!(tool_names(&tools), vec!["eager__tool"]);
    }

    #[test]
    fn new_seeds_loads_only_from_wire_names_in_history() {
        let (_inner, session) = setup(vec![fake_entry("srv", FakeTransport::new())]);
        let tool_use = |name: &str| ContentBlock::tool_use("t", name, json!({}));
        let history = vec![Message {
            role: Role::Assistant,
            content: vec![
                tool_use(WIRE_TOOL_NAME),
                tool_use("read"),
                tool_use("gone__tool"),
            ],
            display_text: None,
            ..Default::default()
        }];
        let restored = McpSession::new(session.handle.clone(), &history);
        let mut tools = json!([]);
        restored.extend_tools(&mut tools);
        assert_eq!(
            tool_names(&tools),
            vec![WIRE_TOOL_NAME],
            "only wire names still in the index may load"
        );
    }

    #[test]
    fn mid_session_loads_never_flip_remainder_into_context() {
        let defs = vec![
            tool_def("srv", "alpha", "", json!({})),
            tool_def("srv", "beta", "", json!({})),
            tool_def("srv", "gamma", "", json!({})),
        ];
        let (_inner, handle) = setup_with_defer(vec![entry_with_tools("srv", defs)], 2);
        handle.mark_loaded("srv.alpha", CallOrigin::Model);
        handle.mark_loaded("srv.beta", CallOrigin::Model);
        let mut tools = json!([]);
        handle.extend_tools(&mut tools);
        let names = tool_names(&tools);
        assert!(names.contains(&"srv__alpha") && names.contains(&"srv__beta"));
        assert!(
            !names.contains(&"srv__gamma"),
            "threshold must compare the full index, not the remaining deferred count: {names:?}"
        );
        let catalog = tools
            .as_array()
            .unwrap()
            .iter()
            .find(|t| t["name"] == TOOL_SEARCH_TOOL_NAME)
            .expect("tool_search must stay while any tool is deferred");
        let description = catalog["description"].as_str().unwrap();
        assert!(description.contains("srv: gamma"), "got: {description}");
    }

    #[test]
    fn mark_loaded_declares_tool_and_drops_empty_catalog() {
        let (_inner, handle) = setup(vec![fake_entry("srv", FakeTransport::new())]);
        handle.mark_loaded(TOOL_NAME, CallOrigin::Model);
        let mut tools = json!([]);
        handle.extend_tools(&mut tools);
        assert_eq!(
            tool_names(&tools),
            vec![WIRE_TOOL_NAME],
            "loaded tool must be declared; an empty catalog must not be advertised"
        );
    }

    #[test_case(TOOL_NAME, Some(TOOL_NAME) ; "internal_name")]
    #[test_case(WIRE_TOOL_NAME, Some(TOOL_NAME) ; "wire_name")]
    #[test_case("read", None ; "native_name")]
    #[test_case("gone__tool", None ; "unpublished_server")]
    fn resolve_maps_published_names_only(name: &str, expected: Option<&str>) {
        let (_inner, handle) = setup(vec![fake_entry("srv", FakeTransport::new())]);
        assert_eq!(handle.resolve(name).as_deref(), expected);
    }

    /// A nested search loads nothing, so the names it reports are callable
    /// right away and never "from your next message".
    #[test]
    fn nested_search_names_matches_without_promising_a_next_request() {
        let (_inner, handle) = setup(vec![fake_entry("srv", FakeTransport::new())]);
        let result = handle.search_tools("tool", CallOrigin::Nested).unwrap();
        assert!(result.contains(WIRE_TOOL_NAME), "got: {result}");
        assert!(!result.contains(SEARCH_HEADER_MODEL.0), "got: {result}");
    }

    #[test]
    fn existing_wire_name_stays_out_of_catalog() {
        let defs = vec![
            tool_def("srv", "alpha", "", json!({})),
            tool_def("srv", "beta", "", json!({})),
        ];
        let (_inner, handle) = setup(vec![entry_with_tools("srv", defs)]);
        let mut tools = json!([{ "name": "srv__alpha" }]);
        handle.extend_tools(&mut tools);
        assert_eq!(
            tool_names(&tools),
            vec!["srv__alpha", TOOL_SEARCH_TOOL_NAME],
            "colliding name must be skipped, not deferred or re-added"
        );
        let catalog = tools[1]["description"].as_str().unwrap();
        assert!(catalog.contains("srv: beta"), "got: {catalog}");
        assert!(!catalog.contains("alpha"), "got: {catalog}");
    }

    #[test]
    fn history_seeding_handles_tool_names_with_double_underscores() {
        let defs = vec![tool_def("srv", "do__thing", "", json!({}))];
        let (_inner, session) = setup(vec![entry_with_tools("srv", defs)]);
        let history = vec![Message {
            role: Role::Assistant,
            content: vec![ContentBlock::tool_use("t", "srv__do__thing", json!({}))],
            display_text: None,
            ..Default::default()
        }];
        let restored = McpSession::new(session.handle.clone(), &history);
        let mut tools = json!([]);
        restored.extend_tools(&mut tools);
        assert_eq!(
            tool_names(&tools),
            vec!["srv__do__thing"],
            "only the first __ is the server separator"
        );
    }

    #[test]
    fn search_ignores_always_load_tools() {
        let (_inner, handle) = setup(vec![always_load_entry("eager", FakeTransport::new())]);
        let result = handle.search_tools("tool", CallOrigin::Model).unwrap();
        assert!(
            result.contains(SEARCH_NO_MATCH),
            "always_load tools are already declared: {result}"
        );
    }

    #[test]
    fn search_loads_stay_scoped_to_their_session() {
        let (_inner, session_a) = setup(vec![fake_entry("srv", FakeTransport::new())]);
        let session_b = session_a.fresh();
        session_a.search_tools("tool", CallOrigin::Model).unwrap();

        let mut tools_a = json!([]);
        session_a.extend_tools(&mut tools_a);
        assert_eq!(tool_names(&tools_a), vec![WIRE_TOOL_NAME]);

        let mut tools_b = json!([]);
        session_b.extend_tools(&mut tools_b);
        assert_eq!(tool_names(&tools_b), vec![TOOL_SEARCH_TOOL_NAME]);
    }

    /// `ready` carries the correctness of connecting in the background: a prompt
    /// typed during startup must not ship before the servers settle.
    #[test]
    fn ready_settles_every_server_status() {
        smol::block_on(async {
            assert!(start_with_config(McpConfig::default()).is_none());

            let mut disabled = stdio_raw(&["unused-disabled-cmd"]);
            disabled.enabled = false;
            let config = make_config(vec![
                ("disabled-srv", disabled),
                ("unparseable-srv", stdio_raw(&[])),
                ("unspawnable-srv", stdio_raw(&[MISSING_PROGRAM])),
            ]);
            let handle = start_with_config(config).unwrap();
            handle.ready().await;

            let infos = handle.reader().load().infos.clone();
            let status = |name: &str| {
                &infos
                    .iter()
                    .find(|i| i.name == name)
                    .unwrap_or_else(|| panic!("{name} must be published"))
                    .status
            };
            let failed = |name: &str| matches!(status(name), McpServerStatus::Failed(_));
            assert!(failed("unparseable-srv"));
            assert!(failed("unspawnable-srv"));
            assert_eq!(*status("disabled-srv"), McpServerStatus::Disabled);
        });
    }

    /// `sleep` spawns fine and never answers `initialize`, so its connect only
    /// ends on the request timeout, far past the shutdown one. Shutdown has to
    /// preempt it, or quitting during startup hangs.
    #[cfg(unix)]
    #[test]
    fn shutdown_preempts_an_in_flight_connect() {
        const BLOCKED: &str = "shutdown must not wait for an in-flight connect";
        smol::block_on(async {
            let config = make_config(vec![("slow-srv", stdio_raw(&["sleep", "60"]))]);
            let handle = start_with_config(config).unwrap();
            let started = Instant::now();
            handle.shutdown().await;
            assert!(started.elapsed() < MCP_SHUTDOWN_TIMEOUT, "{BLOCKED}");
        });
    }

    /// If a refresh fails, the entry must end up empty. A zombie tool left behind would be
    /// handed to the model on the next turn and then try to call into a dead transport.
    #[test]
    fn failed_refresh_clears_entry() {
        smol::block_on(async {
            let t = FakeTransport::new();
            let (mut inner, handle) = setup(vec![fake_entry("srv", Arc::clone(&t) as _)]);
            inner.entries[0].config = Some(bad_stdio_config("srv"));

            assert!(
                refresh_server(&mut inner, &handle.published, "srv")
                    .await
                    .is_err()
            );

            let entry = &inner.entries[0];
            assert_eq!(t.shutdowns(), 1);
            assert!(entry.tools.is_empty());
            assert!(entry.prompts.is_empty());
            assert!(entry.transport.is_none());
            assert!(matches!(entry.status, McpServerStatus::Failed(_)));
        });
    }

    #[test]
    fn disable_purges_entry_and_published_view() {
        smol::block_on(async {
            let t = FakeTransport::new();
            let (mut inner, handle) = setup(vec![fake_entry("srv", Arc::clone(&t) as _)]);

            assert!(handle.has_tool(TOOL_NAME));
            let mut tools = json!([]);
            handle.extend_tools(&mut tools);
            assert_eq!(tools[0]["name"], TOOL_SEARCH_TOOL_NAME);

            handle_toggle(&mut inner, &handle.published, "srv", false).await;

            let entry = &inner.entries[0];
            assert_eq!(t.shutdowns(), 1);
            assert!(entry.tools.is_empty());
            assert!(entry.transport.is_none());
            assert_eq!(entry.status, McpServerStatus::Disabled);
            assert!(!handle.has_tool(TOOL_NAME));
            let mut tools = json!([]);
            handle.extend_tools(&mut tools);
            assert!(tools.as_array().unwrap().is_empty());
        });
    }

    /// Regression: the lock-free refactor fixed a case where `call_tool` held the inner read
    /// lock across the transport await, so any in-flight call blocked every publish behind it.
    /// The rendezvous here stays deterministic: the call signals on `call_entered`, the test
    /// waits for that signal, then calls `publish` while the call is still parked on `call_gate`.
    #[test]
    fn slow_tool_call_does_not_block_publish() {
        smol::block_on(async {
            let t = FakeTransport::new();
            let (mut inner, handle) = setup(vec![fake_entry("srv", Arc::clone(&t) as _)]);

            let held = t.call_gate.lock().await;
            let entered = t.call_entered_rx.clone();
            let call_handle = {
                let handle = handle.clone();
                smol::spawn(async move { handle.call_tool(TOOL_NAME, &json!({})).await.unwrap() })
            };

            entered.recv_async().await.unwrap();
            inner.generation += 1;
            publish(&inner, &handle.published);
            assert_eq!(handle.reader().load().generation, 1);

            drop(held);
            call_handle.await;
        });
    }

    #[test]
    fn shutdown_command_drains_and_acks() {
        smol::block_on(async {
            let (t1, t2) = (FakeTransport::new(), FakeTransport::new());
            let inner = McpManagerInner {
                entries: vec![
                    fake_entry("a", Arc::clone(&t1) as _),
                    fake_entry("b", Arc::clone(&t2) as _),
                ],
                generation: 0,
                command_context: None,
                command_producer: None,
            };
            let published = Arc::new(ArcSwap::from_pointee(McpPublishedState::default()));
            let (cmd_tx, cmd_rx) = flume::unbounded();
            let loop_task = smol::spawn(run(
                inner,
                Arc::clone(&published),
                cmd_rx,
                flume::bounded(0).0,
            ));

            let (ack_tx, ack_rx) = flume::bounded(1);
            cmd_tx.send(McpCommand::Shutdown { ack: ack_tx }).unwrap();
            ack_rx.recv_async().await.unwrap();
            loop_task.await;

            assert_eq!(t1.shutdowns(), 1);
            assert_eq!(t2.shutdowns(), 1);
            assert!(
                published
                    .load()
                    .snapshot
                    .infos
                    .iter()
                    .all(|i| i.tool_count == 0)
            );
        });
    }

    #[test]
    fn command_producer_is_removed_on_every_loop_exit() {
        smol::block_on(async {
            let registry = CommandRegistry::new();
            for explicit_shutdown in [true, false, true, false] {
                let published = Arc::new(ArcSwap::from_pointee(McpPublishedState::default()));
                let producer = registry.create_producer(ProducerPrecedence::Mcp);
                let retained = producer.clone();
                let inner = McpManagerInner {
                    entries: Vec::new(),
                    generation: 0,
                    command_context: Some(McpCommandContext {
                        published: Arc::clone(&published),
                    }),
                    command_producer: Some(producer),
                };
                let (cmd_tx, cmd_rx) = flume::unbounded();
                let loop_task = smol::spawn(run(inner, published, cmd_rx, flume::bounded(0).0));

                if explicit_shutdown {
                    let (ack_tx, ack_rx) = flume::bounded(1);
                    cmd_tx.send(McpCommand::Shutdown { ack: ack_tx }).unwrap();
                    ack_rx.recv_async().await.unwrap();
                } else {
                    drop(cmd_tx);
                }
                loop_task.await;

                assert!(matches!(
                    retained.replace(Vec::new()),
                    Err(makima_commands::RegistrationError::StaleProducer)
                ));
            }
        });
    }

    #[test]
    fn is_valid_tool_name_enforces_wire_format() {
        use config::is_valid_tool_name;
        // Valid: alphanumeric, underscore, hyphen, 1-64 chars
        assert!(is_valid_tool_name("search"));
        assert!(is_valid_tool_name("web_search"));
        assert!(is_valid_tool_name("my-tool"));
        assert!(is_valid_tool_name(&"a".repeat(64)));
        // Invalid: empty, dots, special chars, too long
        assert!(!is_valid_tool_name(""));
        assert!(!is_valid_tool_name("web.search"));
        assert!(!is_valid_tool_name("admin.delete"));
        assert!(!is_valid_tool_name("tool!"));
        assert!(!is_valid_tool_name("*"));
        assert!(!is_valid_tool_name(&"a".repeat(65)));
    }
}
