//! Shared plumbing for tools. The registry itself lives in `registry.rs` and the
//! call deadline in `deadline.rs`; this file holds the helpers every tool leans on:
//! `ToolFilter` to enable/disable per caller, the walker that skips `.git`, and
//! `sanitize_tool_input` which patches up small JSON mistakes models make (stray
//! quotes, camelCase keys, extra wrappers). Plan mode rejects writes to
//! anything but the plan file before they reach the tool.

mod deadline;
pub mod file_locks;
mod file_tracker;
pub mod grep;
pub mod hook;
pub(crate) mod hook_output;
pub use hook_output::fields_are_whole;
pub mod interpreter_bridge;
mod names;
pub mod offload;
pub mod registry;
pub mod schema;
pub mod truncation;

pub(crate) use deadline::DEADLINE_EXCEEDED;
pub use deadline::Deadline;
pub use file_locks::FileWriteLocks;
pub use file_tracker::{FileReadTracker, STALE_READ_MSG};
pub use hook::{Authority, HookCall, HookStage, ToolAbort, ToolHook, Verdict};
pub use names::{
    BASH_TOOL_NAME, BATCH_TOOL_NAME, BUILTIN_TOOLS, CODE_EXECUTION_TOOL_NAME, EDIT_TOOL_NAME,
    GLOB_TOOL_NAME, GREP_TOOL_NAME, MEMORY_TOOL_NAME, MULTIEDIT_TOOL_NAME, QUESTION_TOOL_NAME,
    READ_TOOL_NAME, TASK_SPAWN_TOOL_NAME, TODOWRITE_TOOL_NAME, VIEW_IMAGE_TOOL_NAME,
    WRITE_TOOL_NAME, canonical_tool_name, capability_exclusions, is_builtin_tool,
    is_file_write_tool,
};
pub use registry::{
    BoxFuture, ExecFuture, HeaderFuture, HeaderResult, ParseError, PermissionScopes,
    RegisteredTool, RegistryError, Tool, ToolAudience, ToolExecResult, ToolInvocation,
    ToolRegistry, ToolSource,
};
pub use truncation::{
    FILE_TRUNCATED_MARKER, LEGACY_LINE_TRUNCATED_MARKER, LINE_TRUNCATED_PREFIX, TruncationMarker,
    format_file_truncated_marker, format_line_truncated_marker, trailing_truncation_marker,
    truncate_file, truncate_line, truncate_output, truncate_scope,
};

use makima_domain::LockExt;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

use humantime::format_duration;
use serde_json::Value;

use crate::agent::LoadedInstructions;
use crate::agent::prefix::{
    AWAY_TOOL_REFUSAL, OUTSIDE_MODE_REFUSAL, RETIRED_TOOL_REFUSAL, Withheld, WithheldTools,
};
pub use crate::calls::CallOrigin;
use crate::calls::{CallRef, CallScope};
use crate::cancel::{CancelMap, CancelToken};
use crate::context::RootContext;
use crate::mcp::{
    McpPublishedBinding, McpSession, McpToolBinding, TOOL_SEARCH_TOOL_NAME, blocked_mcp_key,
    is_blocked, wire_tool_name,
};
use crate::paths;
use crate::permissions::PermissionManager;
use crate::prompt::{ResolvedSlots, TextId};
use crate::session::AnswerRouter;
use crate::{AgentConfig, AgentId, AgentMode, CurrentManagedTurn, EventSender, RunLedger, TurnId};
use makima_config::ToolOutputLines;
use makima_domain::ModelPolicy;
use makima_domain::id::{MakimaId, SessionRef};
use makima_providers::ModelSettings;
use makima_providers::provider::Provider;
use makima_providers::{
    Invocation, Model, ModelId, ModelInfo, ModelTiers, ProviderRegistry, RequestDelivery,
};

pub struct DescriptionContext<'a> {
    pub filter: &'a ToolFilter,
    pub audience: ToolAudience,
    pub workflow: bool,
    pub mcp: bool,
}

/// Which tools a run may offer and call. Registry and host tools go by
/// [`matches`](Self::matches); MCP tools and `tool_search` by
/// [`matches_mcp`](Self::matches_mcp), which only an exclusion can turn down:
/// `Only` names registry tools, and MCP tools pass it on purpose.
#[derive(Debug, Clone, Default)]
pub enum ToolFilter {
    #[default]
    All,
    /// `blocked` keeps what was excluded after the fact, so the MCP keys
    /// among it still hold.
    Only {
        allowed: Vec<String>,
        blocked: Vec<String>,
    },
    AllExcept(Vec<String>),
}

impl ToolFilter {
    pub fn only(allowed: Vec<String>) -> Self {
        Self::Only {
            allowed,
            blocked: Vec::new(),
        }
    }

    pub fn matches(&self, name: &str) -> bool {
        match self {
            Self::All => true,
            Self::Only { allowed, .. } => allowed.iter().any(|n| n == name),
            Self::AllExcept(blocked) => !blocked.iter().any(|n| n == name),
        }
    }

    /// For an MCP tool by its qualified name (`server.tool`), or `tool_search`.
    pub fn matches_mcp(&self, qualified: &str) -> bool {
        match self {
            Self::All => true,
            Self::Only { blocked, .. } | Self::AllExcept(blocked) => {
                !is_blocked(blocked, qualified)
            }
        }
    }

    /// Whether an exclusion can concern MCP: a tool, a server or `tool_search`.
    pub fn excludes_mcp(&self) -> bool {
        match self {
            Self::All => false,
            Self::Only { blocked, .. } | Self::AllExcept(blocked) => blocked
                .iter()
                .any(|name| name == TOOL_SEARCH_TOOL_NAME || blocked_mcp_key(name).is_some()),
        }
    }

    pub fn excluding(self, names: &[&str]) -> Self {
        if names.is_empty() {
            return self;
        }
        match self {
            Self::All => Self::AllExcept(names.iter().map(|s| (*s).to_owned()).collect()),
            Self::Only {
                allowed,
                mut blocked,
            } => {
                push_unique(&mut blocked, names);
                Self::Only {
                    allowed: allowed
                        .into_iter()
                        .filter(|n| !names.iter().any(|x| *x == n))
                        .collect(),
                    blocked,
                }
            }
            Self::AllExcept(mut blocked) => {
                push_unique(&mut blocked, names);
                Self::AllExcept(blocked)
            }
        }
    }

    /// What {config} leaves, whatever the model can do with it.
    pub fn configured(config: &AgentConfig) -> Self {
        let base = if config.allowed_tools.is_empty() {
            Self::All
        } else {
            Self::only(
                config
                    .allowed_tools
                    .iter()
                    .filter(|s| is_builtin_tool(s))
                    .cloned()
                    .collect(),
            )
        };
        let disabled: Vec<&str> = config.disabled_tools.iter().map(String::as_str).collect();
        base.excluding(&disabled)
    }

    pub fn from_config(config: &AgentConfig, model: &Model, extra_exclude: &[&str]) -> Self {
        let mut exclude: Vec<&str> = extra_exclude.to_vec();
        exclude.extend(capability_exclusions(model));
        Self::configured(config).excluding(&exclude)
    }
}

fn push_unique(list: &mut Vec<String>, names: &[&str]) {
    for &name in names {
        if !list.iter().any(|existing| existing == name) {
            list.push(name.to_owned());
        }
    }
}

/// A tool is enabled unless named in `disabled_tools` (config, or the raw
/// list a Lua caller holds, e.g. `makima.api.get_tools`).
pub fn is_tool_enabled(disabled_tools: &[String], name: &str) -> bool {
    !disabled_tools.iter().any(|s| s == name)
}

pub(crate) const TOOL_NAME_FIELD: &str = "name";

/// The tool array one run sends to the model, paired with the filter that
/// produced it. A run context carries the pair, never a loose array, so the
/// names dispatch offers in-process (`tool_dispatch::callable`, and through it
/// the `code_execution` sandbox) cannot drift from what the model was shown.
#[derive(Debug, Clone)]
pub struct RequestTools {
    definitions: Arc<Value>,
    attachable: Arc<[(RegisteredTool, Value)]>,
    filter: Arc<ToolFilter>,
}

impl Default for RequestTools {
    fn default() -> Self {
        Self {
            definitions: Arc::new(Value::Array(Vec::new())),
            attachable: Arc::from([]),
            filter: Arc::default(),
        }
    }
}

impl RequestTools {
    /// The one place a run's tool array is built. Host exclusions (a client
    /// that cannot service `question`) go through here and nowhere else, so
    /// the array and the filter always agree on them.
    pub fn build(
        registry: &ToolRegistry,
        vars: &crate::template::Vars,
        model: &Model,
        config: &AgentConfig,
        excluded: &[&str],
        workflow: bool,
        mcp: bool,
    ) -> Self {
        Self::build_inner(
            registry, vars, model, config, excluded, workflow, mcp, false,
        )
    }

    /// Preserve opt-in definitions and their exact registry bindings alongside
    /// the default array. The unfiltered opt-in definitions never leave the host.
    pub fn build_for_tui(
        registry: &ToolRegistry,
        vars: &crate::template::Vars,
        model: &Model,
        config: &AgentConfig,
        excluded: &[&str],
        workflow: bool,
        mcp: bool,
    ) -> Self {
        Self::build_inner(registry, vars, model, config, excluded, workflow, mcp, true)
    }

    #[allow(clippy::too_many_arguments)]
    fn build_inner(
        registry: &ToolRegistry,
        vars: &crate::template::Vars,
        model: &Model,
        config: &AgentConfig,
        excluded: &[&str],
        workflow: bool,
        mcp: bool,
        include_attachable: bool,
    ) -> Self {
        let filter = ToolFilter::from_config(config, model, excluded);
        let ctx = DescriptionContext {
            filter: &filter,
            audience: ToolAudience::MAIN,
            workflow,
            mcp,
        };
        let mut attachable = Vec::new();
        let mut definitions = Vec::new();
        registry.visit_definitions(
            vars,
            &ctx,
            model.supports_tool_examples(),
            include_attachable,
            |entry, definition| {
                if entry.tool.enabled_by_default() {
                    definitions.push(definition);
                } else {
                    attachable.push((entry.clone(), definition));
                }
            },
        );
        Self {
            definitions: Arc::new(Value::Array(definitions)),
            attachable: attachable.into(),
            filter: Arc::new(filter),
        }
    }

    /// For an array the host built itself, like a Lua subagent publishing what
    /// its caller picked. The filter is read back off that array, so the names
    /// the model was shown and the names a script may reach are one set, and
    /// the caller's `only`/`except` never has to be passed twice. MCP names
    /// pass the published names and stay reachable, unless the config's
    /// `disabled_tools` blocks them.
    ///
    /// An array nobody can read a name out of says nothing about intent, so it
    /// falls back to the config's filter instead of an `Only` of nothing that
    /// would leave the session unable to do anything. An array that is
    /// genuinely empty is an answer, and is kept as one.
    pub fn assembled(definitions: Value, config: &AgentConfig, model: &Model) -> Self {
        let published: Option<Vec<String>> = definitions.as_array().and_then(|defs| {
            let names: Vec<String> = defs
                .iter()
                .filter_map(|def| def[TOOL_NAME_FIELD].as_str().map(str::to_owned))
                .collect();
            (defs.is_empty() || !names.is_empty()).then_some(names)
        });
        let filter = published.map_or_else(
            || ToolFilter::from_config(config, model, &[]),
            |names| {
                let disabled: Vec<&str> =
                    config.disabled_tools.iter().map(String::as_str).collect();
                ToolFilter::only(names).excluding(&disabled)
            },
        );
        Self {
            definitions: Arc::new(definitions),
            attachable: Arc::from([]),
            filter: Arc::new(filter),
        }
    }

    pub fn definitions(&self) -> &Value {
        &self.definitions
    }

    pub(crate) fn attachable(&self) -> &[(RegisteredTool, Value)] {
        &self.attachable
    }

    pub fn filter(&self) -> &Arc<ToolFilter> {
        &self.filter
    }
}

/// An activation is bound to one registration and the lifetime of its owner.
/// Reattaching a removed tool creates a new identity without changing its schema.
#[derive(Clone)]
pub(crate) struct ToolActivation {
    pub(crate) id: MakimaId,
    pub(crate) entry: RegisteredTool,
    pub(crate) owner: CancelToken,
}

impl ToolActivation {
    pub(crate) fn matches(&self, entry: &RegisteredTool) -> bool {
        !self.owner.is_cancelled() && Arc::ptr_eq(&self.entry.tool, &entry.tool)
    }
}

/// Historical attribution, not authorization to change plugin state. A consumer
/// committing state must still fence the activation at its own commit boundary.
#[derive(Clone)]
pub struct ToolClaim {
    pub(crate) turn: CurrentManagedTurn,
    pub(crate) tool: Arc<str>,
    pub(crate) activation: MakimaId,
}

impl ToolClaim {
    pub fn turn_id(&self) -> TurnId {
        self.turn.turn_id()
    }

    pub fn activation(&self) -> MakimaId {
        self.activation
    }

    pub fn is_current(&self, registry: &ToolRegistry) -> bool {
        self.turn
            .manager()
            .has_tool_activation(&self.turn, &self.tool, self.activation, registry)
    }
}

pub const PLAN_WRITE_RESTRICTED: &str = "write restricted to plan file in plan mode";
/// How long a timed-out tool's output hook and offload write may still run.
/// Both cross threads, so a loaded machine needs seconds here; a shorter window
/// holds back output whose hook was about to finish.
pub const TIMEOUT_CLEANUP_FINALIZATION_TIMEOUT: Duration = Duration::from_secs(5);
/// Provider and model id of the placeholder model a context without a model
/// carries.
const NO_MODEL: &str = "none";

pub fn timeout_annotation(secs: u64) -> String {
    let d = Duration::from_secs(secs);
    let formatted: String = format_duration(d)
        .to_string()
        .chars()
        .filter(|c| !c.is_whitespace())
        .collect();
    format!("{formatted} timeout")
}

/// Result presentation, independent of tool visibility and history ownership.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ToolOutputMode {
    #[default]
    Full,
    Compact,
}

impl ToolOutputMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Full => "full",
            Self::Compact => "compact",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "full" => Some(Self::Full),
            "compact" => Some(Self::Compact),
            _ => None,
        }
    }
}

pub type LocalToolResult = BoxFuture<'static, Result<String, String>>;
pub type LocalToolFn = Arc<dyn Fn(Value, ToolContext) -> LocalToolResult + Send + Sync>;

/// A tool the session's host supplies: an ACP client tool, a subagent's
/// `structured_output`. Dispatch puts it ahead of the registry, so it carries
/// its own audience: a host tool must not reach a sandbox by wearing the name
/// of a registry tool that may.
#[derive(Clone)]
pub struct LocalTool {
    pub handler: LocalToolFn,
    pub audience: ToolAudience,
}

pub type LocalTools = Arc<HashMap<String, LocalTool>>;

#[derive(Clone)]
pub enum TurnToolRoute {
    Local(LocalTool),
    Native(RegisteredTool),
    Mcp(McpToolBinding),
    ToolSearch,
}

#[derive(Clone, Default)]
pub struct TurnToolBindings {
    routes: HashMap<String, TurnToolRoute>,
    mcp_published: Option<McpPublishedBinding>,
}

impl TurnToolBindings {
    pub fn capture(
        registry: &ToolRegistry,
        local_tools: &LocalTools,
        mcp: Option<&McpSession>,
    ) -> Self {
        let mut bindings = Self::default();
        if let Some(mcp) = mcp {
            bindings.refresh_mcp(mcp);
        }
        for entry in registry.iter().iter() {
            bindings.routes.insert(
                entry.name().to_owned(),
                TurnToolRoute::Native(entry.clone()),
            );
        }
        for (name, tool) in local_tools.iter() {
            bindings
                .routes
                .insert(name.clone(), TurnToolRoute::Local(tool.clone()));
        }
        bindings
    }

    pub(crate) fn refresh_mcp(&mut self, mcp: &McpSession) {
        self.routes
            .retain(|_, route| !matches!(route, TurnToolRoute::Mcp(_) | TurnToolRoute::ToolSearch));
        let published = mcp.published_binding();
        self.routes
            .entry(TOOL_SEARCH_TOOL_NAME.into())
            .or_insert(TurnToolRoute::ToolSearch);
        for binding in mcp.tool_bindings(&published) {
            let name = wire_tool_name(binding.qualified_name()).into_owned();
            self.routes
                .entry(name)
                .or_insert(TurnToolRoute::Mcp(binding));
        }
        self.mcp_published = Some(published);
    }

    /// How many MCP servers were still connecting when their tools were taken.
    /// A request with these bindings goes out without the tools of those.
    pub(crate) fn connecting_mcp_servers(&self) -> Option<usize> {
        self.mcp_published
            .as_ref()
            .map(McpPublishedBinding::connecting_count)
            .filter(|count| *count > 0)
    }

    pub fn extend_mcp_tools(&self, mcp: &McpSession, filter: &ToolFilter, tools: &mut Value) {
        if let Some(binding) = &self.mcp_published {
            mcp.extend_bound_tools(binding, filter, tools);
        }
    }

    pub fn search_mcp_tools(
        &self,
        mcp: &McpSession,
        filter: &ToolFilter,
        query: &str,
        origin: CallOrigin,
    ) -> Result<String, String> {
        let binding = self
            .mcp_published
            .as_ref()
            .ok_or("MCP unavailable this turn")?;
        mcp.search_bound_tools(binding, filter, query, origin)
    }

    pub fn get(&self, name: &str) -> Option<&TurnToolRoute> {
        self.routes.get(canonical_tool_name(name))
    }

    pub fn is_current(
        &self,
        name: &str,
        registry: &ToolRegistry,
        local_tools: &LocalTools,
        mcp: Option<&McpSession>,
    ) -> bool {
        let name = canonical_tool_name(name);
        match self.routes.get(name) {
            Some(TurnToolRoute::Native(entry)) => registry.is_current(entry),
            Some(TurnToolRoute::Local(tool)) => local_tools
                .get(name)
                .is_some_and(|current| Arc::ptr_eq(&current.handler, &tool.handler)),
            Some(TurnToolRoute::Mcp(binding)) => {
                mcp.is_some_and(|mcp| mcp.binding_is_current(binding))
            }
            Some(TurnToolRoute::ToolSearch) => mcp.is_some(),
            None => false,
        }
    }
}

/// Coerces a closure into a [`LocalTool`]; the bound gives the boxed
/// future a coercion target that `Arc::new` alone does not.
pub fn local_tool<F>(audience: ToolAudience, f: F) -> LocalTool
where
    F: Fn(Value, ToolContext) -> LocalToolResult + Send + Sync + 'static,
{
    LocalTool {
        handler: Arc::new(f),
        audience,
    }
}

/// How the `question` tool gathers user input. The TUI and an ACP host draw a
/// form for `AgentEvent::Question`; anything else must fail gracefully instead
/// of blocking on a UI that is not there.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum QuestionMode {
    Elicitation,
    #[default]
    Headless,
}

pub struct OutputFinalization {
    pub limits: Option<offload::OutputLimitOptions>,
    pub deadline: Option<Instant>,
    pub terminal_cleanup: bool,
}

#[derive(Clone)]
pub struct ToolContext {
    pub execution_agent_id: Option<AgentId>,
    pub provider: Arc<dyn Provider>,
    pub model: Arc<Model>,
    pub event_tx: EventSender,
    pub mode: AgentMode,
    pub mode_def: Option<Arc<crate::ModeDef>>,
    pub question_mode: QuestionMode,
    pub interactive_reauth: bool,
    /// The session this run belongs to. A subagent inherits its parent's,
    /// so a tool can always tell which conversation it is serving. `None`
    /// when there is no session at all, like the `makima index` one-shot.
    pub session_id: Option<SessionRef>,
    pub cwd: PathBuf,
    /// The call this context serves. `None` outside of one, as in what an
    /// agent keeps to spawn others from.
    pub call: Option<Arc<CallScope>>,
    pub answers: Option<AnswerRouter>,
    pub loaded_instructions: LoadedInstructions,
    pub cancel: CancelToken,
    pub mcp: Option<McpSession>,
    pub deadline: Deadline,
    pub config: AgentConfig,
    pub tool_filter: Arc<ToolFilter>,
    /// Admitted tool definitions and filter, retained for exact child inheritance.
    pub request_tools: Option<RequestTools>,
    pub tool_output_lines: ToolOutputLines,
    /// Full returns complete tool text, for nested callers that process it.
    /// Compact applies model presentation limits and offload.
    pub output_mode: ToolOutputMode,
    pub permissions: Arc<PermissionManager>,
    pub timeouts: makima_domain::Timeouts,
    pub file_tracker: Arc<FileReadTracker>,
    pub prompt_slots: Arc<ResolvedSlots>,
    pub root_context: Option<Arc<RootContext>>,
    pub modes: Arc<crate::ModeRegistry>,
    pub opts: ModelSettings,
    pub subagent_cancels: Arc<CancelMap<String>>,
    pub ledger: Arc<RunLedger>,
    pub registry: Arc<ToolRegistry>,
    pub workflow: bool,
    pub audience: ToolAudience,
    pub local_tools: LocalTools,
    pub local_tool_capture: Option<Arc<Mutex<Option<Value>>>>,
    pub turn_bindings: Arc<TurnToolBindings>,
    pub model_policy: Arc<ModelPolicy>,
    pub providers: Arc<ProviderRegistry>,
    /// Shared same-process per-path mutation locks for every context cloned
    /// from this one (batch siblings, subagents, recursive `call_tool`). See
    /// [`FileWriteLocks`].
    pub file_write_locks: Arc<FileWriteLocks>,
    /// Where output past the limits is saved, shared by every agent in the
    /// session. `None` without a session, and tools then cut output instead.
    pub offload: Option<Arc<offload::OffloadStore>>,
    pub pending_output_limits: Option<Arc<Mutex<Option<OutputFinalization>>>>,
    /// Logical owner chain of the dispatch that produced this context: the
    /// tokens of every ancestor dispatch, root first. Empty for root agent
    /// contexts; [`crate::agent::tool_dispatch::run`] appends its own token
    /// before execution so recursive same-path calls are detected as reentry
    /// while sibling dispatches stay independent. Serves as the reentry
    /// check input only and is never used for filesystem access.
    pub(crate) write_lock_chain: Arc<Vec<u64>>,
    pub managed_turn: Option<CurrentManagedTurn>,
    pub(crate) advertised_attachments: Option<Arc<HashMap<String, ToolActivation>>>,
    pub(crate) tool_claim: Option<ToolClaim>,
    pub pre_tool_call: Option<hook::InstalledPreToolCallHook>,
    pub tool_abort: ToolAbort,
    /// Tools the agent's recorded tool list still names that do not run,
    /// each with why. A call to one is refused before it runs.
    pub withheld_tools: Arc<WithheldTools>,
}

impl ToolContext {
    /// How to look into an output that was saved because it was too long, as
    /// a plugin words it.
    pub fn saved_output_advice(&self) -> Option<&str> {
        self.prompt_slots.text(TextId::SavedOutput)
    }

    /// Why a call to {name} does not run, when the recorded tool list names
    /// it and it does not: the fact, then what a plugin advises.
    pub(crate) fn withheld_refusal(&self, name: &str) -> Option<String> {
        let (fact, advice) = match self.withheld_tools.get(name)? {
            Withheld::Retired => (RETIRED_TOOL_REFUSAL, TextId::RetiredTool),
            Withheld::OutsideMode => (OUTSIDE_MODE_REFUSAL, TextId::OutsideModeTool),
            Withheld::Away => (AWAY_TOOL_REFUSAL, TextId::AwayTool),
        };
        Some(match self.prompt_slots.text(advice) {
            Some(advice) => format!("{fact} {advice}"),
            None => fact.to_owned(),
        })
    }

    /// What {call}, made from this context, runs in.
    pub fn for_child(&self, call: Arc<CallScope>) -> Self {
        Self {
            cancel: call.cancel().clone(),
            call: Some(call),
            ..self.clone()
        }
    }

    /// What outlives the call this context serves, such as the context a new
    /// agent spawns its own agents from.
    pub fn for_template(&self) -> Self {
        Self {
            call: None,
            ..self.clone()
        }
    }

    pub fn call_id(&self) -> Option<&str> {
        self.call.as_deref().map(CallScope::id)
    }

    /// Names the call in an event about it.
    pub fn call_ref(&self) -> CallRef {
        self.call
            .as_deref()
            .map(|call| call.feed().call().clone())
            .unwrap_or_default()
    }

    pub fn origin(&self) -> CallOrigin {
        self.call
            .as_deref()
            .map_or(CallOrigin::Plugin, CallScope::origin)
    }

    /// The models this agent may switch to now.
    pub fn listed_models(&self) -> Vec<ModelId> {
        self.providers.listed_models(&self.model_policy)
    }

    /// Removes handler-only provenance while preserving the answering request's
    /// dispatch allowlist for nested calls within that request.
    pub fn clear_tool_claim(&mut self) {
        self.tool_claim = None;
    }

    /// Clears all conditional tool state when preparing a different agent's template.
    pub fn clear_request_attachments(&mut self) {
        self.advertised_attachments = None;
        self.clear_tool_claim();
    }

    pub fn tool_claim(&self) -> Option<&ToolClaim> {
        self.tool_claim.as_ref()
    }

    pub(crate) fn advertised_attachment(&self, entry: &RegisteredTool) -> Option<&ToolActivation> {
        self.advertised_attachments
            .as_ref()?
            .get(entry.name())
            .filter(|activation| activation.matches(entry))
    }

    pub fn answer_scope(&self) -> Option<(&AnswerRouter, AgentId)> {
        Some((self.answers.as_ref()?, self.execution_agent_id?))
    }

    /// Overlays an agent's committed configuration onto this template.
    pub fn apply_effective_config(&mut self, config: &crate::EffectiveAgentConfig) {
        self.cwd = config.context.cwd().to_path_buf();
        self.model = Arc::new(config.settings.model.clone());
        self.provider = Arc::clone(&config.settings.provider);
        self.opts = ModelSettings {
            thinking: config.settings.thinking,
            fast: config.settings.fast,
        };
        self.workflow = config.settings.workflow;
        self.mode = config.mode.clone();
        self.mode_def = config.mode_def.clone().map(Arc::new);
    }

    pub fn defer_output_limits(&self, mut opts: offload::OutputLimitOptions) -> bool {
        let Some(pending) = &self.pending_output_limits else {
            return false;
        };
        opts.deadline = match (opts.deadline, self.deadline.instant()) {
            (Some(current), Some(deadline)) => Some(current.min(deadline)),
            (None, Some(deadline)) => Some(deadline),
            (current, None) => current,
        };
        let mut pending = pending.lock_unpoisoned();
        let metadata = pending.get_or_insert_with(|| OutputFinalization {
            limits: None,
            deadline: opts.deadline,
            terminal_cleanup: false,
        });
        metadata.limits = Some(opts);
        true
    }

    pub fn resolve_turn_route(&self, name: &str) -> Option<&TurnToolRoute> {
        self.turn_bindings.get(name).filter(|_| {
            self.turn_bindings.is_current(
                name,
                &self.registry,
                &self.local_tools,
                self.mcp.as_ref(),
            )
        })
    }

    /// Write-restriction pinned for this turn; the dynamic plan path wins.
    pub fn restrict_write_to(&self) -> Option<PathBuf> {
        match &self.mode {
            AgentMode::Plan(path) => Some(path.clone()),
            AgentMode::Build | AgentMode::Custom(_) => self
                .mode_def
                .as_ref()
                .and_then(|def| def.restrict_write_to.clone()),
        }
    }

    pub fn resolve_path(&self, path: &str) -> Result<String, String> {
        paths::resolve_path(path, &self.cwd)
    }

    pub fn resolve_search_path(&self, path: Option<&str>) -> Result<String, String> {
        paths::resolve_search_path(path, &self.cwd)
    }
}

use makima_providers::{Message, ProviderEvent, StreamResponse};

pub(crate) struct NullProvider;

impl Provider for NullProvider {
    fn stream_message<'a>(
        &'a self,
        _: &'a Model,
        _: &'a [Message],
        _: &'a str,
        _: &'a Value,
        _: &'a flume::Sender<ProviderEvent>,
        _: ModelSettings,
        _: Option<&'a SessionRef>,
        _invocation: &'a Invocation,
        _delivery: RequestDelivery,
    ) -> BoxFuture<'a, Result<StreamResponse, crate::AgentError>> {
        Box::pin(async { unimplemented!() })
    }
}

/// A context for running tools outside any agent turn: no model, no session.
fn modelless_ctx(
    mode: &AgentMode,
    event_tx: &EventSender,
    permissions: Arc<PermissionManager>,
    registry: Arc<ToolRegistry>,
    cwd: PathBuf,
) -> ToolContext {
    static PROVIDER: LazyLock<Arc<dyn Provider>> = LazyLock::new(|| Arc::new(NullProvider));
    static MODEL: LazyLock<Arc<Model>> = LazyLock::new(|| {
        Arc::new(Model::from_info(
            NO_MODEL,
            &ModelInfo::id_only(NO_MODEL.into()),
            &ModelTiers::default(),
        ))
    });
    let modes = Arc::new(crate::ModeRegistry::builtin());
    ToolContext {
        execution_agent_id: None,
        provider: Arc::clone(&PROVIDER),
        model: Arc::clone(&MODEL),
        event_tx: event_tx.clone(),
        mode: mode.clone(),
        mode_def: match mode {
            AgentMode::Custom(id) => modes.get(id).map(Arc::new),
            _ => Some(Arc::new(modes.current(mode))),
        },
        question_mode: QuestionMode::Headless,
        interactive_reauth: false,
        session_id: None,
        cwd,
        call: None,
        answers: None,
        loaded_instructions: LoadedInstructions::new(),
        cancel: CancelToken::none(),
        mcp: None,
        deadline: Deadline::default(),
        config: AgentConfig::default(),
        tool_filter: Arc::default(),
        request_tools: None,
        tool_output_lines: ToolOutputLines::default(),
        output_mode: ToolOutputMode::Full,
        permissions,
        timeouts: makima_domain::Timeouts::default(),
        file_tracker: Arc::new(FileReadTracker::new()),
        prompt_slots: Arc::new(ResolvedSlots::default()),
        root_context: None,
        modes,
        opts: ModelSettings::default(),
        subagent_cancels: Arc::new(CancelMap::new()),
        ledger: Arc::new(RunLedger::default()),
        turn_bindings: Arc::new(TurnToolBindings::capture(
            &registry,
            &LocalTools::default(),
            None,
        )),
        registry,
        workflow: false,
        audience: ToolAudience::MAIN,
        local_tools: LocalTools::default(),
        local_tool_capture: None,
        model_policy: Arc::new(ModelPolicy::default()),
        providers: Arc::default(),
        file_write_locks: Arc::new(FileWriteLocks::new()),
        offload: None,
        pending_output_limits: None,
        write_lock_chain: Arc::new(Vec::new()),
        managed_turn: None,
        advertised_attachments: None,
        tool_claim: None,
        pre_tool_call: None,
        tool_abort: ToolAbort::default(),
        withheld_tools: Arc::default(),
    }
}

/// For CLI one-shot tool execution (e.g. `makima index`).
pub fn cli_tool_ctx(cwd: PathBuf) -> ToolContext {
    let (tx, _rx) = flume::unbounded::<crate::Envelope>();
    let event_tx = crate::EventSender::new(tx);
    let project_config = makima_config::ProjectConfig::discover(&cwd);
    modelless_ctx(
        &AgentMode::Build,
        &event_tx,
        Arc::new(PermissionManager::new(
            makima_config::PermissionsConfig {
                default: makima_config::DefaultEffect::Allow,
                rules: vec![],
                ..Default::default()
            },
            cwd.clone(),
            project_config,
            Arc::default(),
        )),
        Arc::clone(ToolRegistry::global()),
        cwd,
    )
}

pub mod test_support {
    use std::borrow::Cow;
    use std::env;
    use std::path::Path;

    use crate::{EventSender, ToolOutput};

    use super::*;

    pub const GUARDED_TOOL_NAME: &str = "guarded_mock";
    const TEST_CWD_ERR: &str = "test process has a current directory";

    /// Registry and routing tests care about the name and audience only, never
    /// about what the tool returns.
    pub fn mock_tool(name: &str, audience: ToolAudience) -> Arc<dyn registry::Tool> {
        Arc::new(MockTool {
            name: name.to_owned(),
            audience,
            enabled_by_default: true,
        })
    }

    pub fn mock_off_tool(name: &str, audience: ToolAudience) -> Arc<dyn registry::Tool> {
        Arc::new(MockTool {
            name: name.to_owned(),
            audience,
            enabled_by_default: false,
        })
    }

    struct MockTool {
        name: String,
        audience: ToolAudience,
        enabled_by_default: bool,
    }

    struct MockInvocation;

    impl registry::ToolInvocation for MockInvocation {
        fn start_header(&self) -> registry::HeaderFuture {
            registry::HeaderFuture::Ready(registry::HeaderResult::plain("mock".into()))
        }
        fn execute<'a>(self: Box<Self>, _ctx: &'a ToolContext) -> registry::ExecFuture<'a> {
            Box::pin(async { Ok(ToolOutput::Plain(String::new().into())).into() })
        }
    }

    impl registry::Tool for MockTool {
        fn name(&self) -> &str {
            &self.name
        }
        fn description(&self, _ctx: &DescriptionContext) -> Cow<'_, str> {
            "mock tool".into()
        }
        fn schema(&self) -> Value {
            serde_json::json!({"type": "object", "properties": {}, "additionalProperties": false})
        }
        fn enabled_by_default(&self) -> bool {
            self.enabled_by_default
        }
        fn audience(&self) -> ToolAudience {
            self.audience
        }
        fn parse(
            &self,
            _input: &Value,
        ) -> Result<Box<dyn registry::ToolInvocation>, registry::ParseError> {
            Ok(Box::new(MockInvocation))
        }
    }

    pub struct GuardedMock;

    struct GuardedInvocation;

    impl registry::ToolInvocation for GuardedInvocation {
        fn start_header(&self) -> registry::HeaderFuture {
            registry::HeaderFuture::Ready(registry::HeaderResult::plain("mock".into()))
        }
        fn permission_scopes(
            &self,
            _session_id: Option<&SessionRef>,
        ) -> registry::BoxFuture<'_, Option<registry::PermissionScopes>> {
            Box::pin(std::future::ready(Some(
                registry::PermissionScopes::single("guarded".into()),
            )))
        }
        fn execute<'a>(self: Box<Self>, _ctx: &'a ToolContext) -> registry::ExecFuture<'a> {
            Box::pin(async {
                registry::ToolExecResult::from(Ok::<_, String>(ToolOutput::Plain("ok".into())))
            })
        }
    }

    impl registry::Tool for GuardedMock {
        fn name(&self) -> &str {
            GUARDED_TOOL_NAME
        }
        fn description(&self, _ctx: &DescriptionContext) -> Cow<'_, str> {
            "guarded mock".into()
        }
        fn schema(&self) -> Value {
            serde_json::json!({"type": "object", "properties": {}, "additionalProperties": false})
        }
        fn parse(
            &self,
            _input: &Value,
        ) -> Result<Box<dyn registry::ToolInvocation>, registry::ParseError> {
            Ok(Box::new(GuardedInvocation))
        }
    }

    static TEST_PERMISSIONS: LazyLock<Arc<PermissionManager>> = LazyLock::new(|| {
        Arc::new(PermissionManager::new(
            makima_config::PermissionsConfig {
                default: makima_config::DefaultEffect::Allow,
                rules: vec![],
                ..Default::default()
            },
            std::path::PathBuf::from("/tmp"),
            makima_config::ProjectConfig::discover(Path::new("/tmp")),
            Arc::default(),
        ))
    });

    pub fn stub_ctx_with(
        mode: &AgentMode,
        event_tx: Option<&EventSender>,
        tool_use_id: Option<&str>,
    ) -> ToolContext {
        let fallback_tx;
        let event_tx = match event_tx {
            Some(tx) => tx,
            None => {
                fallback_tx = EventSender::unheard();
                &fallback_tx
            }
        };
        let mut ctx = modelless_ctx(
            mode,
            event_tx,
            Arc::clone(&TEST_PERMISSIONS),
            Arc::new(ToolRegistry::new()),
            env::current_dir().expect(TEST_CWD_ERR),
        );
        ctx.call = tool_use_id.map(|id| stub_call(id, event_tx));
        ctx.output_mode = ToolOutputMode::Compact;
        ctx
    }

    /// A call the model made, with nobody to give its result to.
    pub fn stub_call(id: &str, events: &EventSender) -> Arc<CallScope> {
        let run = crate::CancelToken::none();
        CallScope::stub(id, id, CallOrigin::Model, events, &run)
    }

    /// Dispatches a call under {id}, as the model makes it or as a tool does.
    pub async fn run_as(
        id: String,
        name: &str,
        input: &Value,
        ctx: &ToolContext,
        origin: CallOrigin,
    ) -> crate::ToolDoneEvent {
        let call = CallScope::stub(&id, name, origin, &ctx.event_tx, &ctx.cancel);
        crate::agent::tool_dispatch::run(name, input, &ctx.for_child(call)).await
    }

    pub fn stub_ctx_with_session(
        mode: &AgentMode,
        event_tx: Option<&EventSender>,
        tool_use_id: Option<&str>,
        session_id: makima_domain::id::MakimaId,
    ) -> ToolContext {
        let mut ctx = stub_ctx_with(mode, event_tx, tool_use_id);
        set_session(&mut ctx, session_id);
        ctx
    }

    pub fn set_session(ctx: &mut ToolContext, session_id: makima_domain::id::MakimaId) {
        ctx.session_id = Some(SessionRef::from(session_id));
    }

    pub fn stub_ctx(mode: &AgentMode) -> ToolContext {
        stub_ctx_with(mode, None, None)
    }

    #[cfg(test)]
    pub(crate) fn stub_ctx_with_permissions(
        mode: &AgentMode,
        permissions: Arc<PermissionManager>,
    ) -> ToolContext {
        let (tx, _rx) = flume::unbounded::<crate::Envelope>();
        let event_tx = EventSender::new(tx);
        let mut ctx = modelless_ctx(
            mode,
            &event_tx,
            permissions,
            Arc::new(ToolRegistry::new()),
            env::current_dir().expect(TEST_CWD_ERR),
        );
        ctx.output_mode = ToolOutputMode::Compact;
        ctx
    }

    /// An output hook that hands each output to the test, which answers for it.
    #[cfg(test)]
    pub struct AskingHook(pub flume::Sender<AskedHook>);

    #[cfg(test)]
    pub struct AskedHook {
        pub text: String,
        /// Fires once nobody waits for the answer.
        pub cancel: crate::CancelToken,
        reply: flume::Sender<String>,
    }

    #[cfg(test)]
    impl AskedHook {
        pub fn leaves(&self, text: &str) {
            self.reply.send(text.to_owned()).unwrap();
        }
    }

    #[cfg(test)]
    impl AskingHook {
        pub const PLUGIN: &str = "asking_hook";

        pub fn install(registry: &ToolRegistry) -> flume::Receiver<AskedHook> {
            let (asks, asked) = flume::unbounded();
            registry.set_hook(Self(asks));
            asked
        }
    }

    #[cfg(test)]
    impl hook::ToolHook for AskingHook {
        fn layers(&self, _tool: &str, stage: HookStage) -> hook::Layers {
            let wrapped = (stage == HookStage::Output).then(|| Arc::from(Self::PLUGIN));
            wrapped.into_iter().collect()
        }

        fn run<'a>(
            &'a self,
            _stage: HookStage,
            mut value: Value,
            call: &'a hook::HookCall<'a>,
        ) -> BoxFuture<'a, hook::Verdict> {
            Box::pin(async move {
                let (reply, answer) = flume::bounded(1);
                let asked = AskedHook {
                    text: value[hook::OUTPUT_TEXT].as_str().unwrap().to_owned(),
                    cancel: call.cancel.clone(),
                    reply,
                };
                self.0.send(asked).unwrap();
                match answer.recv_async().await {
                    Ok(text) => value[hook::OUTPUT_TEXT] = text.into(),
                    Err(_) => std::future::pending().await,
                }
                hook::Verdict::Replaced(value)
            })
        }
    }

    /// Stands in for a plugin's per-agent hook: records each call it judges
    /// as `(tool, input)` and answers with what the test scripted.
    #[cfg(test)]
    #[derive(Clone)]
    pub struct ScriptedPreToolHook {
        pub seen: Arc<Mutex<Vec<(String, Value)>>>,
        answer: fn(&Value) -> hook::PreToolVerdict,
    }

    #[cfg(test)]
    impl ScriptedPreToolHook {
        /// Installs the hook on {ctx} for a fresh executing agent.
        pub fn install(ctx: &mut ToolContext, answer: fn(&Value) -> hook::PreToolVerdict) -> Self {
            let hook = Self::new(answer);
            ctx.execution_agent_id = Some(AgentId::generate());
            ctx.pre_tool_call = Some(Arc::new(Box::new(hook.clone())));
            hook
        }

        pub fn new(answer: fn(&Value) -> hook::PreToolVerdict) -> Self {
            Self {
                seen: Arc::default(),
                answer,
            }
        }

        pub fn seen(&self) -> Vec<(String, Value)> {
            self.seen.lock_unpoisoned().clone()
        }
    }

    #[cfg(test)]
    impl hook::PreToolCallHook for ScriptedPreToolHook {
        fn hooks(&self, _agent: AgentId) -> bool {
            true
        }

        fn run<'a>(&'a self, call: hook::PreToolCall<'a>) -> BoxFuture<'a, hook::PreToolVerdict> {
            self.seen
                .lock_unpoisoned()
                .push((call.tool.to_owned(), call.input.clone()));
            Box::pin(std::future::ready((self.answer)(call.input)))
        }
    }
}

#[cfg(test)]
mod tests {
    use makima_domain::ModelId;
    use std::env;
    use std::fs::{self, File};
    use std::time::SystemTime;

    use tempfile::TempDir;
    use test_case::test_case;

    use super::*;

    const PINNED_TOOL: &str = "pinned";

    #[test]
    fn cloned_tool_context_shares_published_definitions() {
        let mut context = cli_tool_ctx(env::current_dir().unwrap());
        context.request_tools = Some(RequestTools::assembled(
            serde_json::json!([{ "name": PINNED_TOOL }]),
            &context.config,
            &context.model,
        ));
        let cloned = context.clone();
        let original = context.request_tools.as_ref().unwrap();
        let copied = cloned.request_tools.as_ref().unwrap();
        assert!(Arc::ptr_eq(&original.definitions, &copied.definitions));
        assert!(copied.filter().matches(PINNED_TOOL));
        assert!(!copied.filter().matches(READ_TOOL_NAME));
    }

    #[test_case(false ; "removed")]
    #[test_case(true ; "replaced")]
    fn local_binding_does_not_rebind(replace: bool) {
        let registry = ToolRegistry::new();
        let original = local_tool(ToolAudience::MAIN, |_, _| {
            Box::pin(async { Ok(String::new()) })
        });
        let mut entries = HashMap::from([(PINNED_TOOL.to_owned(), original)]);
        let locals = Arc::new(entries.clone());
        let bindings = TurnToolBindings::capture(&registry, &locals, None);
        assert!(bindings.is_current(PINNED_TOOL, &registry, &locals, None));
        entries.remove(PINNED_TOOL);
        if replace {
            entries.insert(
                PINNED_TOOL.to_owned(),
                local_tool(ToolAudience::MAIN, |_, _| {
                    Box::pin(async { Ok(String::new()) })
                }),
            );
        }
        assert!(!bindings.is_current(PINNED_TOOL, &registry, &Arc::new(entries), None));
    }

    #[test_case("pinned" ; "bare")]
    #[test_case("functions.pinned" ; "provider_prefix")]
    fn local_binding_canonical_name(name: &str) {
        let registry = ToolRegistry::new();
        let locals = Arc::new(HashMap::from([(
            PINNED_TOOL.to_owned(),
            local_tool(ToolAudience::MAIN, |_, _| {
                Box::pin(async { Ok(String::new()) })
            }),
        )]));
        let bindings = TurnToolBindings::capture(&registry, &locals, None);
        assert!(matches!(bindings.get(name), Some(TurnToolRoute::Local(_))));
        assert!(bindings.is_current(name, &registry, &locals, None));
    }

    #[test_case(true  ; "vision_model_keeps_view_image")]
    #[test_case(false ; "text_only_model_loses_view_image")]
    fn from_config_gates_view_image_on_vision(vision: bool) {
        let mut model = Model::from_id(ModelId::new("anthropic", "claude-opus-4-8"));
        model.vision = Some(vision);
        let filter = ToolFilter::from_config(&AgentConfig::default(), &model, &[]);
        assert_eq!(filter.matches(VIEW_IMAGE_TOOL_NAME), vision);
        assert!(
            filter.matches(READ_TOOL_NAME),
            "unrelated tools stay enabled"
        );
    }

    #[test_case(30,  "30s timeout"   ; "seconds_only")]
    #[test_case(120, "2m timeout"    ; "minutes_only")]
    #[test_case(90,  "1m30s timeout" ; "mixed")]
    fn timeout_annotation_cases(secs: u64, expected: &str) {
        assert_eq!(timeout_annotation(secs), expected);
    }

    #[test]
    fn grep_search_finds_filters_and_skips_binary() {
        let dir = TempDir::new().unwrap();
        fs::write(dir.path().join("a.txt"), "hello world\ngoodbye world").unwrap();
        fs::write(dir.path().join("b.rs"), "hello rust").unwrap();
        fs::write(dir.path().join("bin.dat"), b"hello \x00 binary").unwrap();
        let dir_str = dir.path().to_string_lossy().to_string();

        let mut params = grep::GrepParams::new("hello".into());
        params.path = Some(dir_str.clone());
        let (_, entries) = grep::grep_search(params, dir.path()).unwrap();
        let paths: Vec<&str> = entries.iter().map(|e| e.path.as_str()).collect();
        assert!(paths.contains(&"a.txt"));
        assert!(paths.contains(&"b.rs"));
        assert!(!paths.contains(&"bin.dat"));

        let mut params = grep::GrepParams::new("hello".into());
        params.path = Some(dir_str.clone());
        params.include = Some("*.rs".into());
        let (_, entries) = grep::grep_search(params, dir.path()).unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].path, "b.rs");

        let mut params = grep::GrepParams::new("zzzznotfound".into());
        params.path = Some(dir_str);
        let (_, entries) = grep::grep_search(params, dir.path()).unwrap();
        assert!(entries.is_empty());
    }

    #[test]
    fn grep_search_single_file_preserves_filename() {
        let dir = TempDir::new().unwrap();
        let file = dir.path().join("demo.rs");
        fs::write(&file, "fn main() {}\n").unwrap();

        let mut params = grep::GrepParams::new("fn main".into());
        params.path = Some(file.to_string_lossy().into());
        let (_, entries) = grep::grep_search(params, dir.path()).unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].path, "demo.rs");
    }

    #[test]
    fn grep_search_invalid_regex_returns_error() {
        let dir = TempDir::new().unwrap();
        let mut params = grep::GrepParams::new("[invalid".into());
        params.path = Some(dir.path().to_string_lossy().into());
        let err = grep::grep_search(params, dir.path()).unwrap_err();
        assert!(err.contains(grep::INVALID_REGEX), "got: {err}");
    }

    #[test]
    fn grep_search_multiline_groups_spanning_lines() {
        let dir = TempDir::new().unwrap();
        fs::write(dir.path().join("span.rs"), "fn foo() {\n    bar\n}\n").unwrap();

        let mut params = grep::GrepParams::new("(?s)foo.*\\n}".into());
        params.path = Some(dir.path().to_string_lossy().into());
        let (_, entries) = grep::grep_search(params, dir.path()).unwrap();
        assert_eq!(entries.len(), 1);
        let lines = &entries[0].groups[0].lines;
        assert!(lines.iter().any(|l| l.text.contains("foo") && l.is_match));
    }

    #[test]
    fn grep_search_context_lines_surround_matches() {
        let dir = TempDir::new().unwrap();
        fs::write(
            dir.path().join("ctx.rs"),
            "l1\nl2\nA\nl4\nl5\nl6\nl7\nl8\nB\nl10\n",
        )
        .unwrap();

        let mut params = grep::GrepParams::new("A|B".into());
        params.path = Some(dir.path().to_string_lossy().into());
        params.context_before = 1;
        params.context_after = 1;
        let (_, entries) = grep::grep_search(params, dir.path()).unwrap();
        assert_eq!(entries[0].groups.len(), 2);

        let g0 = &entries[0].groups[0].lines;
        assert!(g0.iter().any(|l| l.text == "l2" && !l.is_match));
        assert!(g0.iter().any(|l| l.text == "A" && l.is_match));

        let g1 = &entries[0].groups[1].lines;
        assert!(g1.iter().any(|l| l.text == "B" && l.is_match));
        assert!(g1.iter().any(|l| l.text == "l10" && !l.is_match));
    }

    #[test]
    fn grep_search_parallel_stable_under_repeated_calls() {
        let dir = TempDir::new().unwrap();
        let root = dir.path();
        let tied_mtime = SystemTime::UNIX_EPOCH + Duration::from_secs(1_600_000_000);
        for i in 0..20u32 {
            let path = root.join(format!("f{i:03}.rs"));
            fs::write(&path, format!("needle {i}\n")).unwrap();
            let f = File::options().write(true).open(&path).unwrap();
            f.set_modified(tied_mtime).unwrap();
        }
        let path_str = root.to_string_lossy().to_string();

        let mut reference: Option<Vec<(String, usize, bool)>> = None;
        for _ in 0..20 {
            let mut params = grep::GrepParams::new("needle".into());
            params.path = Some(path_str.clone());
            params.limit = 1000;
            let (_, entries) = grep::grep_search(params, dir.path()).unwrap();

            let flat: Vec<(String, usize, bool)> = entries
                .iter()
                .flat_map(|e| {
                    e.groups.iter().flat_map(|g| {
                        g.lines
                            .iter()
                            .map(|l| (e.path.clone(), l.line_nr, l.is_match))
                    })
                })
                .collect();
            match &reference {
                None => reference = Some(flat),
                Some(prev) => assert_eq!(flat, *prev),
            }
        }
    }

    #[test]
    fn grep_search_limit_truncates_groups_after_sort() {
        let dir = TempDir::new().unwrap();
        let root = dir.path();
        for i in 0..10u32 {
            fs::write(root.join(format!("m_{i}.rs")), "hit\n").unwrap();
        }

        let mut params = grep::GrepParams::new("hit".into());
        params.path = Some(root.to_string_lossy().into());
        params.limit = 3;
        let (_, entries) = grep::grep_search(params, dir.path()).unwrap();

        let total_groups: usize = entries.iter().map(|e| e.groups.len()).sum();
        assert_eq!(total_groups, 3);
    }
}
