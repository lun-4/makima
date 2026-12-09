use makima_domain::LockExt;
use std::borrow::Cow;
use std::collections::hash_map::DefaultHasher;
use std::collections::{HashMap, HashSet, VecDeque};
use std::future::Future;
use std::hash::{Hash, Hasher};
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures_lite::FutureExt;
use serde_json::{Value, json};
use tracing::{debug, error, warn};

use crate::actor::ActorHistory;
use crate::calls::{CallGuard, CallScope, MovedBy};
use crate::mcp::{McpSession, TOOL_SEARCH_TOOL_NAME, UNKNOWN_MCP};
use crate::tools::hook::{
    Authority, HOOK_FAILED_REJECTION, HookCall, HookStage, OUTPUT_IS_ERROR, OUTPUT_TEXT,
    OUTPUT_TRAILER, PreToolCall, PreToolVerdict, Verdict,
};
use crate::tools::offload::{OutputLimitOptions, OutputLimits, PreviewShape};
use crate::tools::registry::{InstalledHook, RegisteredTool, ToolExecResult, ToolInvocation};
use crate::tools::{
    CallOrigin, DEADLINE_EXCEEDED, Deadline, LocalTool, LocalToolFn, ToolAudience, ToolContext,
    ToolOutputMode, TurnToolRoute, canonical_tool_name, is_file_write_tool, truncate_scope,
};
use crate::{
    AgentError, AgentEvent, EventSender, ReasonedCancelToken, SessionMailbox, ToolDoneEvent,
    ToolOutput, ToolStartEvent,
};
use makima_config::ToolKey;
use makima_providers::StreamResponse;
use makima_storage::id::SessionRef;

const MOVED_PERMISSION_ERR: &str = "tool moved to the background before permission was answered";
const BACKGROUND_RECEIPT: &str =
    "Running in the background. Its result will arrive as a message when it finishes.";
const USER_BACKGROUND_RECEIPT: &str = "The user moved this call to the background. Its result will arrive as a message when it finishes.";
const DOOM_LOOP_THRESHOLD: usize = 3;
const UNKNOWN_TOOL_PREFIX: &str = "unknown tool";
const UNAVAILABLE_TOOL_PREFIX: &str = "tool not available for this agent";
const MCP_PERM_SCOPE_MAX_BYTES: usize = 200;

const SOURCE_NATIVE: &str = "native";
const SOURCE_LOCAL: &str = "local";
const SOURCE_MCP: &str = "mcp";
#[cfg(test)]
const SOURCE_UNKNOWN: &str = "unknown";

const ERROR_CANCELLED: &str = "cancelled";
const UNFILTERABLE_LIMITED_OUTPUT: &str = "output limits with an output hook require filterable text without instructions, structured state, image, or diff";

/// The window a chain gets when the call carries no deadline of its own.
/// Generous, because a layer may shell out before it decides, but a layer that
/// parks and never comes back has to end somewhere short of "when the user
/// gives up".
const HOOK_CHAIN_MAX: Duration = Duration::from_secs(60);

fn doom_loop_message() -> String {
    format!(
        "You have called this tool with identical input {DOOM_LOOP_THRESHOLD} times in a row. You are stuck in a loop. Break out and try a different approach."
    )
}

pub(super) struct RecentCalls(VecDeque<(String, u64)>);

impl RecentCalls {
    pub(super) fn new() -> Self {
        Self(VecDeque::new())
    }

    fn hash_input(input: &Value) -> u64 {
        let mut h = DefaultHasher::new();
        input.to_string().hash(&mut h);
        h.finish()
    }

    fn is_doom_loop(&self, name: &str, input: &Value) -> bool {
        let hash = Self::hash_input(input);
        self.0.len() >= DOOM_LOOP_THRESHOLD - 1
            && self
                .0
                .iter()
                .rev()
                .take(DOOM_LOOP_THRESHOLD - 1)
                .all(|(n, h)| n == name && *h == hash)
    }

    fn record(&mut self, name: String, input: &Value) {
        self.0.push_back((name, Self::hash_input(input)));
        if self.0.len() > DOOM_LOOP_THRESHOLD {
            self.0.pop_front();
        }
    }
}

/// Every tool call in makima lands here (native, Lua, MCP, subagents, batch
/// children), which makes it the one place telemetry has to wrap and the one
/// place [hooks] fire.
///
/// [hooks]: crate::tools::hook
pub async fn run(
    id: String,
    name: &str,
    input: &Value,
    ctx: &ToolContext,
    origin: CallOrigin,
) -> ToolDoneEvent {
    run_call(id, name, input, ctx, origin, false).await
}

/// The agent's pre-tool-call hook on {input}: the input to go on with, or
/// why the call is rejected. An abort also stops the calls that follow.
async fn judge<'a>(
    ctx: &ToolContext,
    id: &str,
    name: &str,
    input: &'a Value,
    origin: CallOrigin,
) -> Result<Cow<'a, Value>, String> {
    match pre_tool_call(ctx, id, name, input, origin).await {
        PreToolVerdict::Run => Ok(Cow::Borrowed(input)),
        PreToolVerdict::Replace(value) => Ok(Cow::Owned(value)),
        PreToolVerdict::Reject(reason) => {
            debug!(tool = %name, %reason, "pre-tool-call hook rejected the call");
            Err(reason)
        }
        PreToolVerdict::Abort(reason) => {
            warn!(tool = %name, %reason, "pre-tool-call hook aborted the turn");
            Err(ctx.tool_abort.get_or_init(|| reason).clone())
        }
    }
}

/// A doom-loop repeat still reaches the agent's own hook, which has to see
/// every call the agent makes; only a call it lets through is then stopped.
async fn run_call(
    id: String,
    name: &str,
    input: &Value,
    ctx: &ToolContext,
    origin: CallOrigin,
    repeated: bool,
) -> ToolDoneEvent {
    let resolved = resolve(ctx, name);
    let name = resolved.name;
    if let Some(reason) = ctx.tool_abort.get() {
        return rejected(id, name, reason.clone());
    }
    let unavailable = matches!(resolved.route, Route::Unknown);
    let denied = if unavailable {
        None
    } else {
        authorize_mode(&resolved, ctx).err()
    };
    let input = match judge(ctx, &id, name, input, origin).await {
        Ok(input) => input,
        Err(reason) => return rejected(id, name, reason),
    };
    // The agent's hook judges every call it makes, so a budget it keeps
    // holds for calls that cannot run too; the gate still stops them.
    if unavailable {
        return run_inner(resolved, id, &input, ctx, origin).await;
    }
    if let Some(reason) = denied {
        warn!(tool = %name, reason = %reason, "tool blocked by mode");
        return rejected(id, name, reason);
    }
    if repeated {
        warn!(tool = %name, "doom loop detected, skipping execution");
        return rejected(id, name, doom_loop_message());
    }
    let hook = Hook::of(ctx, &resolved, origin);

    let verdict = match &hook {
        Some(hook) => hook.filter_input(&id, &input).await,
        None => Verdict::Unchanged,
    };
    let input = match verdict {
        Verdict::Unchanged => input,
        Verdict::Replaced(value) => {
            debug!(tool = %name, "input hook rewrote the call");
            Cow::Owned(value)
        }
        Verdict::Denied(reason) => {
            warn!(tool = %name, reason = %reason, "input hook stopped the call");
            return ToolDoneEvent {
                id,
                tool: Arc::from(name),
                output: ToolOutput::Plain(reason.into()),
                is_error: true,
                annotation: None,
                written_path: None,
            };
        }
    };

    if let Err(reason) = authorize_mode(&resolved, ctx) {
        return rejected(id, name, reason);
    }
    if let Some(reason) = ctx.tool_abort.get() {
        return rejected(id, name, reason.clone());
    }
    let is_mcp = matches!(resolved.route, Route::Mcp(..));
    let mut execution_ctx = ctx.clone();
    execution_ctx.tool_claim = None;
    execution_ctx.pending_output_limits = hook
        .as_ref()
        .filter(|hook| hook.installed.wraps(name, HookStage::Output))
        .map(|_| Arc::new(Mutex::new(None)));
    let mut done = run_inner(resolved, id, &input, &execution_ctx, origin).await;
    let mcp_succeeded = is_mcp && !done.is_error;
    let finalization = execution_ctx
        .pending_output_limits
        .as_ref()
        .and_then(|slot| slot.lock_unpoisoned().take());
    let output_deadline = finalization
        .as_ref()
        .map_or(ctx.deadline.clone(), |metadata| {
            let deadline = Deadline::from(metadata.deadline);
            if metadata.terminal_cleanup {
                deadline
            } else {
                deadline.min(&ctx.deadline)
            }
        });
    let mut output_ctx = ctx.clone();
    output_ctx.deadline = output_deadline;
    let output_hook = hook.as_ref().map(|hook| Hook {
        installed: hook.installed.clone(),
        ctx: &output_ctx,
        tool: hook.tool,
        origin: hook.origin,
        authority: hook.authority,
    });
    let mut pending = finalization.and_then(|metadata| metadata.limits);
    if pending.is_some()
        && (done.output.instructions().is_some() || done.output.filterable_text_mut().is_none())
    {
        pending = None;
        done.output = ToolOutput::Plain(UNFILTERABLE_LIMITED_OUTPUT.into());
        done.is_error = true;
    }
    if let Some(opts) = pending.as_mut()
        && let Some(text) = done.output.filterable_text_mut()
    {
        opts.prepare_for_output_hook(text);
    }
    let deadline = output_ctx
        .deadline
        .instant()
        .or_else(|| pending.as_ref().and_then(|opts| opts.deadline));
    let denied = if let Some(hook) = &output_hook {
        hook.filter_output(&mut done, deadline, pending.as_mut())
            .await
    } else {
        false
    };
    if !denied
        && let Some(mut opts) = pending
        && let Some(text) = done.output.filterable_text_mut()
    {
        opts.recover_filtered_trailer(text);
        if ctx.output_mode == ToolOutputMode::Full {
            *text = opts.apply_trailer(std::mem::take(text));
        } else {
            let deadline = match (deadline, opts.deadline) {
                (Some(left), Some(right)) => Some(left.min(right)),
                (left, right) => left.or(right),
            };
            let apply = opts.apply(std::mem::take(text), ctx.offload.clone());
            match finalize_output(apply, deadline, ctx).await {
                Ok(limited) => *text = limited,
                Err(reason) => {
                    *text = reason.to_owned();
                    done.is_error = true;
                }
            }
        }
    }
    if mcp_succeeded
        && !done.is_error
        && ctx.output_mode == ToolOutputMode::Compact
        && let Some(store) = ctx.offload.clone()
    {
        let text = done.output.as_text();
        let opts = OutputLimitOptions {
            deadline: None,
            trailer: None,
            shape: PreviewShape::Head,
            lines_clipped: false,
            limits: OutputLimits::from_config(&ctx.config),
        };
        let apply = opts.apply(text, Some(store));
        let deadline = ctx.deadline.instant();
        match finalize_output(apply, deadline, ctx).await {
            Ok(limited) => done.output = ToolOutput::Plain(limited.into()),
            Err(reason) => {
                done.output = ToolOutput::Plain(reason.into());
                done.is_error = true;
            }
        }
    }
    if let Some(path) = ctx.mode.plan_path().filter(|path| done.wrote_to(path))
        && let Some(turn) = &ctx.managed_turn
    {
        let access = turn.state_access();
        let result = crate::CancelToken::with_effect(&[&ctx.cancel], || {
            crate::plan_state::set_written_with_access(&access, path, true)
        });
        if let Some(Err(error)) = result {
            warn!(agent_id = %turn.agent_id(), %error, "could not record successful plan write");
            done.output = ToolOutput::Plain(
                format!("Plan file was written but its readiness could not be recorded: {error}")
                    .into(),
            );
            done.is_error = true;
        }
    }
    done
}

/// The executing agent's own hook. Fails closed: no answer in time rejects.
async fn pre_tool_call(
    ctx: &ToolContext,
    tool_id: &str,
    tool: &str,
    input: &Value,
    origin: CallOrigin,
) -> PreToolVerdict {
    let (Some(hook), Some(agent_id)) = (ctx.pre_tool_call.as_ref(), ctx.execution_agent_id) else {
        return PreToolVerdict::Run;
    };
    if !hook.hooks(agent_id) {
        return PreToolVerdict::Run;
    }
    let cap = Instant::now() + HOOK_CHAIN_MAX;
    let deadline = ctx.deadline.instant().map_or(cap, |at| at.min(cap));
    let run = hook.run(PreToolCall {
        agent_id,
        tool,
        tool_id,
        input,
        origin,
        ctx,
        deadline,
    });
    let verdict = ctx
        .cancel
        .race(futures_lite::future::race(run, async {
            smol::Timer::at(deadline).await;
            warn!(tool, %agent_id, "pre-tool-call hook timed out");
            PreToolVerdict::Reject(HOOK_FAILED_REJECTION.to_owned())
        }))
        .await;
    match verdict {
        Ok(verdict) if !ctx.cancel.is_cancelled() => verdict,
        _ => PreToolVerdict::Reject(ERROR_CANCELLED.to_owned()),
    }
}

async fn finalize_output(
    apply: impl Future<Output = String>,
    deadline: Option<Instant>,
    ctx: &ToolContext,
) -> Result<String, &'static str> {
    let result = ctx
        .cancel
        .race(async {
            match deadline {
                Some(deadline) if deadline <= Instant::now() => Err(DEADLINE_EXCEEDED),
                Some(deadline) => {
                    futures_lite::future::race(async { Ok(apply.await) }, async {
                        smol::Timer::at(deadline).await;
                        Err(DEADLINE_EXCEEDED)
                    })
                    .await
                }
                None => Ok(apply.await),
            }
        })
        .await;
    if ctx.cancel.is_cancelled() {
        return Err(ERROR_CANCELLED);
    }
    result.map_err(|_| ERROR_CANCELLED)?
}

/// The hook installed on this registry, bound to one call. `None` when nobody
/// installed one, or when the name routes nowhere to run.
///
/// The call id is handed to each stage instead of held, because `run_inner`
/// owns it in between.
struct Hook<'a> {
    installed: InstalledHook,
    ctx: &'a ToolContext,
    tool: &'a str,
    origin: CallOrigin,
    authority: Authority,
}

impl<'a> Hook<'a> {
    fn of(ctx: &'a ToolContext, resolved: &Resolved<'a>, origin: CallOrigin) -> Option<Self> {
        Some(Self {
            installed: ctx.registry.hook()?,
            ctx,
            tool: resolved.name,
            origin,
            authority: resolved.route.authority()?,
        })
    }

    async fn filter_input(&self, tool_id: &str, input: &Value) -> Verdict {
        if !self.installed.wraps(self.tool, HookStage::Input) {
            return Verdict::Unchanged;
        }
        let cancelled = Verdict::Denied(ERROR_CANCELLED.to_owned());
        self.fire(HookStage::Input, tool_id, input.clone(), cancelled, None)
            .await
    }

    /// Rewrites the finished event in place. Text and error flag move together,
    /// so a hook that cannot reach the text cannot flip the flag either.
    async fn filter_output(
        &self,
        done: &mut ToolDoneEvent,
        deadline: Option<Instant>,
        mut limits: Option<&mut OutputLimitOptions>,
    ) -> bool {
        if !self.installed.wraps(self.tool, HookStage::Output) {
            return false;
        }
        let was_error = done.is_error;
        let Some(text) = done.output.filterable_text_mut() else {
            debug!(
                tool = %self.tool,
                "output hook skipped: this output renders from fields, not prose"
            );
            return false;
        };
        let mut value = json!({ OUTPUT_TEXT: &*text, OUTPUT_IS_ERROR: was_error });
        if let Some(trailer) = limits.as_ref().and_then(|opts| opts.trailer.as_deref()) {
            value[OUTPUT_TRAILER] = Value::String(trailer.to_owned());
        }
        let (rewritten, is_error, denied) = match self
            .fire(
                HookStage::Output,
                &done.id,
                value,
                Verdict::Denied(ERROR_CANCELLED.to_owned()),
                deadline,
            )
            .await
        {
            Verdict::Unchanged => return false,
            // Nothing left to stop, so the reason becomes what the model reads.
            Verdict::Denied(reason) => (reason, true, true),
            Verdict::Replaced(value) => match value.get(OUTPUT_TEXT).and_then(Value::as_str) {
                Some(replaced) => {
                    if let Some(opts) = limits.as_mut() {
                        opts.trailer = value
                            .get(OUTPUT_TRAILER)
                            .and_then(Value::as_str)
                            .map(str::to_owned);
                    }
                    (
                        replaced.to_owned(),
                        value
                            .get(OUTPUT_IS_ERROR)
                            .and_then(Value::as_bool)
                            .unwrap_or(was_error),
                        false,
                    )
                }
                None => {
                    warn!(
                        tool = %self.tool,
                        field = OUTPUT_TEXT,
                        "output hook replaced the output without a text field, leaving it alone"
                    );
                    return false;
                }
            },
        };
        *text = rewritten;
        done.is_error = is_error;
        debug!(tool = %self.tool, "output hook rewrote the output");
        denied
    }

    /// Cancellation outranks a hook: nobody is left to read the verdict, so
    /// the wait ends with `on_cancel`.
    async fn fire(
        &self,
        stage: HookStage,
        tool_id: &str,
        value: Value,
        on_cancel: Verdict,
        deadline: Option<Instant>,
    ) -> Verdict {
        if self.ctx.cancel.is_cancelled() {
            return on_cancel;
        }
        let call = HookCall {
            tool: self.tool,
            tool_id,
            session_id: self.ctx.session_id.as_ref().map(SessionRef::as_str),
            origin: self.origin,
            output_mode: self.ctx.output_mode,
            authority: self.authority,
            cancel: &self.ctx.cancel,
            deadline: deadline.map_or_else(|| self.window(), |at| at.min(self.window())),
        };
        let run = self.installed.run(stage, value, &call);
        let verdict = self
            .ctx
            .cancel
            .race(async {
                if call.deadline <= Instant::now() {
                    return Verdict::Denied(DEADLINE_EXCEEDED.to_owned());
                }
                futures_lite::future::race(run, async {
                    smol::Timer::at(call.deadline).await;
                    Verdict::Denied(DEADLINE_EXCEEDED.to_owned())
                })
                .await
            })
            .await;
        match verdict {
            _ if self.ctx.cancel.is_cancelled() => on_cancel,
            Err(_) => on_cancel,
            Ok(_) if call.deadline <= Instant::now() => {
                Verdict::Denied(DEADLINE_EXCEEDED.to_owned())
            }
            Ok(verdict) => verdict,
        }
    }

    /// Read when a stage fires, not once per call: the input chain and the tool
    /// spend from the same budget, so an output chain handed the entry-time
    /// answer would inherit a window the call already used up.
    fn window(&self) -> Instant {
        let cap = Instant::now() + HOOK_CHAIN_MAX;
        self.ctx.deadline.instant().map_or(cap, |at| at.min(cap))
    }
}

/// Where a name goes for one context. Dispatch and telemetry read this one
/// answer, so a name can never be reported as one thing and run as another.
enum Route<'a> {
    Local(&'a LocalTool),
    Native(RegisteredTool),
    ToolSearch(&'a McpSession),
    Mcp(&'a McpSession, Arc<str>),
    Unknown,
}

impl Route<'_> {
    /// Registry tools report the plugin behind them, because "native" alone
    /// tells whoever reads the metric nothing.
    #[cfg(test)]
    fn source(&self) -> Cow<'static, str> {
        match self {
            Self::Native(entry) => entry.source.as_log_field(),
            Self::Local(_) => Cow::Borrowed(SOURCE_LOCAL),
            Self::Mcp(..) => Cow::Borrowed(SOURCE_MCP),
            Self::ToolSearch(_) => Cow::Borrowed(TOOL_SEARCH_TOOL_NAME),
            Self::Unknown => Cow::Borrowed(SOURCE_UNKNOWN),
        }
    }

    /// What hooking this call would lend. Every route answers here, so a new
    /// one cannot reach a hook without naming its price. Only a declared
    /// capability narrows it: reading undeclared as free is what would let an
    /// unprivileged plugin steer `batch` or `code_execution` into any tool it
    /// likes.
    fn authority(&self) -> Option<Authority> {
        match self {
            Self::Native(entry) => Some(
                entry
                    .tool
                    .required_permission()
                    .map_or(Authority::Unbounded, Authority::Capability),
            ),
            Self::ToolSearch(_) | Self::Local(_) | Self::Mcp(..) => Some(Authority::Unbounded),
            // A rewrite cannot make the name exist, so firing here would hand
            // out a tool's authority without the tool.
            Self::Unknown => None,
        }
    }
}

/// A canonical name paired with where it goes. Only [`resolve`] builds one, so
/// no caller can act on a name it forgot to canonicalize.
struct Resolved<'a> {
    name: &'a str,
    route: Route<'a>,
}

/// Precedence, highest first: client (ACP) tools, the registry, then MCP.
/// The context is the only input, because resolving against one session and
/// executing against another is how a tool escapes its audience.
fn resolve<'a>(ctx: &'a ToolContext, name: &'a str) -> Resolved<'a> {
    // Names coming back from model JSON (batch children, `call_tool`, the
    // interpreter bridge) never passed through streaming.rs.
    let name = canonical_tool_name(name);
    let route = if let Some(local) = ctx.local_tools.get(name) {
        Route::Local(local)
    } else if let Some(entry) = ctx.registry.get(name) {
        Route::Native(entry)
    } else if let Some(mcp) = ctx.mcp.as_ref() {
        match mcp.resolve(name) {
            Some(qualified) => Route::Mcp(mcp, qualified),
            None if name == TOOL_SEARCH_TOOL_NAME => Route::ToolSearch(mcp),
            None => Route::Unknown,
        }
    } else {
        Route::Unknown
    };
    Resolved { name, route }
}

#[cfg(test)]
const STRUCTURED_OUTPUT_TOOL_NAME: &str = "structured_output";

fn rejected(id: String, name: &str, reason: String) -> ToolDoneEvent {
    ToolDoneEvent {
        id,
        tool: Arc::from(name),
        output: ToolOutput::Plain(reason.into()),
        is_error: true,
        annotation: None,
        written_path: None,
    }
}

fn binding_matches(resolved: &Resolved<'_>, ctx: &ToolContext) -> bool {
    let Some(pinned) = ctx.turn_bindings.get(resolved.name) else {
        return false;
    };
    let same_route = match (pinned, &resolved.route) {
        (TurnToolRoute::Local(expected), Route::Local(current)) => {
            Arc::ptr_eq(&expected.handler, &current.handler)
                && expected.audience == current.audience
        }
        (TurnToolRoute::Native(expected), Route::Native(current)) => {
            Arc::ptr_eq(&expected.tool, &current.tool)
        }
        (TurnToolRoute::Mcp(expected), Route::Mcp(_, qualified)) => {
            expected.qualified_name().as_ref() == qualified.as_ref()
        }
        (TurnToolRoute::ToolSearch, Route::ToolSearch(_)) => true,
        _ => false,
    };
    same_route
        && ctx.turn_bindings.is_current(
            resolved.name,
            &ctx.registry,
            &ctx.local_tools,
            ctx.mcp.as_ref(),
        )
}

pub(crate) fn authorize_advertised(ctx: &ToolContext, name: &str) -> bool {
    let resolved = resolve(ctx, name);
    let Some(mode) = ctx.mode_def.as_ref() else {
        return false;
    };
    if mode
        .tools
        .as_ref()
        .is_some_and(|names| !names.iter().any(|allowed| allowed == resolved.name))
    {
        return false;
    }
    let available = match &resolved.route {
        Route::Native(entry) => {
            entry.tool.audience().contains(ctx.audience)
                && ctx.tool_filter.matches(resolved.name)
                && (entry.tool.enabled_by_default() || ctx.advertised_attachment(entry).is_some())
        }
        Route::Local(local) => local.audience.contains(ctx.audience),
        Route::Mcp(..) | Route::ToolSearch(_) => true,
        Route::Unknown => false,
    };
    available && binding_matches(&resolved, ctx)
}

fn authorize_mode(resolved: &Resolved<'_>, ctx: &ToolContext) -> Result<(), String> {
    if authorize_advertised(ctx, resolved.name) {
        Ok(())
    } else {
        Err(format!("{UNAVAILABLE_TOOL_PREFIX}: {}", resolved.name))
    }
}

/// One callable name, as [`resolve`] would route it.
pub struct Callable {
    /// The name to dispatch. Always what `resolve` was asked, never an alias.
    pub name: String,
    /// A name a host that binds tools as identifiers can use, set only when
    /// `name` is not one already (MCP servers publish `srv__get-docs`). Call
    /// `name`, bind `alias`.
    pub alias: Option<String>,
    pub source: &'static str,
    /// The audience of whatever will run, not of whatever shares its name.
    pub audience: ToolAudience,
    /// Registry tools only. MCP and host tools publish their schema to the
    /// model in the request's tool array, so repeating it here would buy an
    /// allocation per call and nothing else.
    pub schema: Option<Value>,
}

/// Every name this context can dispatch, deduplicated in [`resolve`]'s
/// precedence, so an entry always describes the tool that a call to that name
/// would actually reach. It lives beside `resolve` so the two cannot drift into
/// answering differently.
///
/// Filtered by the same filter that built the request's tool array, so a name
/// the model never saw is not one a script can reach either. What is left is
/// the caller's own policy, read off `audience` (a sandbox wants
/// `INTERPRETER`).
///
/// Recompute per call: MCP republishes its index whenever a server comes or goes.
pub fn callable(ctx: &ToolContext) -> Vec<Callable> {
    let mut out: Vec<Callable> = Vec::new();
    let mut claimed: HashSet<String> = HashSet::new();
    // A name belongs to the first source dispatch would reach, claimed before
    // any filter runs: a registry tool this audience may not call still owns its
    // name, or MCP would publish a way around it.
    let mut claim = |name: &str, audience: ToolAudience| {
        let first = claimed.insert(name.to_owned());
        first && audience.contains(ctx.audience)
    };
    let entry_of = |name: &str, source, audience, schema| Callable {
        name: name.to_owned(),
        alias: None,
        source,
        audience,
        schema,
    };

    let mut local: Vec<(&String, &LocalTool)> = ctx.local_tools.iter().collect();
    local.sort_by(|a, b| a.0.cmp(b.0));
    for (name, tool) in local {
        if claim(name, tool.audience) && authorize_advertised(ctx, name) {
            out.push(entry_of(name, SOURCE_LOCAL, tool.audience, None));
        }
    }
    for entry in ctx.registry.iter().iter() {
        let audience = entry.tool.audience();
        if !claim(entry.name(), audience) || !authorize_advertised(ctx, entry.name()) {
            continue;
        }
        out.push(entry_of(
            entry.name(),
            SOURCE_NATIVE,
            audience,
            Some(entry.tool.schema()),
        ));
    }
    if let Some(mcp) = ctx.mcp.as_ref() {
        let mut names = mcp.wire_names();
        names.push(TOOL_SEARCH_TOOL_NAME.to_owned());
        names.sort();
        for name in names {
            // MCP has no audience system: a server is reachable or it is not,
            // and a session holding one already offers its tools to the model.
            if claim(&name, ToolAudience::all()) && authorize_advertised(ctx, &name) {
                out.push(entry_of(&name, SOURCE_MCP, ToolAudience::all(), None));
            }
        }
    }
    assign_aliases(&mut out);
    out
}

/// Fills in `alias` for names an identifier cannot hold. A collision (a server
/// publishing both `get-docs` and `get_docs`) leaves both aliases unset rather
/// than pointing one name at the other's tool.
fn assign_aliases(tools: &mut [Callable]) {
    let aliases: Vec<Option<String>> = tools.iter().map(|t| identifier_alias(&t.name)).collect();
    let mut claims: HashMap<String, usize> = HashMap::new();
    for claimant in tools
        .iter()
        .map(|t| t.name.clone())
        .chain(aliases.iter().flatten().cloned())
    {
        *claims.entry(claimant).or_default() += 1;
    }
    // An alias always claims itself once, and never its own name, or
    // `identifier_alias` would have declined it. A second claim is therefore
    // another tool's name or alias, and then neither of them may have it.
    for (tool, alias) in tools.iter_mut().zip(aliases) {
        if alias.as_deref().is_some_and(|a| claims[a] == 1) {
            tool.alias = alias;
        }
    }
}

fn identifier_alias(name: &str) -> Option<String> {
    let is_body = |c: char| c.is_ascii_alphanumeric() || c == '_';
    // A leading digit is not something substitution can fix without inventing a
    // character the model never saw.
    if name.is_empty() || name.starts_with(|c: char| c.is_ascii_digit()) {
        return None;
    }
    name.chars().any(|c| !is_body(c)).then(|| {
        name.chars()
            .map(|c| if is_body(c) { c } else { '_' })
            .collect()
    })
}

/// Pure router: every arm owns its own start event, permission gate and
/// telemetry, so adding a source never means editing another one's path.
async fn run_inner(
    resolved: Resolved<'_>,
    id: String,
    input: &Value,
    ctx: &ToolContext,
    origin: CallOrigin,
) -> ToolDoneEvent {
    let name = resolved.name;
    match resolved.route {
        Route::Local(local) => run_local_tool(&local.handler, id, name, input, ctx, origin).await,
        Route::Native(entry) => run_native_tool(entry, id, name, input, ctx, origin).await,
        Route::ToolSearch(mcp) => run_tool_search(mcp, id, input, ctx, origin),
        Route::Mcp(mcp, qualified) => {
            execute_mcp_tool(ctx, mcp, &id, qualified, input, origin).await
        }
        Route::Unknown => {
            warn!(tool = %name, "unknown tool");
            ToolDoneEvent {
                id,
                tool: Arc::from(UNKNOWN_MCP),
                output: ToolOutput::Plain(format!("{UNKNOWN_TOOL_PREFIX}: {name}").into()),
                is_error: true,
                annotation: None,
                written_path: None,
            }
        }
    }
}

fn restricted_mutation_target(
    target: &std::path::Path,
    allowed: &std::path::Path,
    ctx: &ToolContext,
) -> bool {
    match (
        crate::tools::file_locks::FileWriteLocks::lock_key(&target.to_string_lossy(), &ctx.cwd),
        ctx.resolve_path(&allowed.to_string_lossy())
            .and_then(|allowed| {
                crate::tools::file_locks::FileWriteLocks::lock_key(&allowed, &ctx.cwd)
            }),
    ) {
        (Ok(target), Ok(allowed)) => target == allowed,
        _ => false,
    }
}

async fn run_native_tool(
    entry: RegisteredTool,
    id: String,
    name: &str,
    input: &Value,
    ctx: &ToolContext,
    origin: CallOrigin,
) -> ToolDoneEvent {
    let tool_id: Arc<str> = Arc::from(entry.tool.name());
    let started = Instant::now();

    let done_error = |msg: String| ToolDoneEvent {
        id: id.clone(),
        tool: Arc::clone(&tool_id),
        output: ToolOutput::Plain(msg.into()),
        is_error: true,
        annotation: None,
        written_path: None,
    };

    if !entry.tool.audience().contains(ctx.audience) {
        warn!(tool = %name, audience = ?ctx.audience, "tool blocked by audience");
        return done_error(format!("{UNAVAILABLE_TOOL_PREFIX}: {name}"));
    }

    let invocation = match entry.tool.parse(input) {
        Ok(inv) => inv,
        Err(e) => {
            warn!(
                tool = %name,
                source = %entry.source.as_log_field(),
                input_preview = %crate::tools::schema::preview(&input.to_string()),
                error = %e,
                "tool input parse failed"
            );
            return done_error(e.to_string());
        }
    };

    let mutable_path = match invocation.mutable_path(ctx).await {
        Ok(path) => path,
        Err(message) => return done_error(message),
    };
    if let Some(target) = mutable_path.as_ref() {
        if let Some(allowed) = ctx.restrict_write_to() {
            let authorized = restricted_mutation_target(target, &allowed, ctx);
            if !authorized {
                warn!(tool = %name, target = %target.display(), "blocked write in restricted mode");
                return done_error(crate::tools::PLAN_WRITE_RESTRICTED.into());
            }
        }
        if let Some(reason) = ctx.permissions.boundary_block_reason(target) {
            return done_error(reason);
        }
    }

    let header_result = invocation.start_header().await;
    let start = ToolStartEvent {
        id: id.clone(),
        tool: Arc::clone(&tool_id),
        summary: header_result.text(),
        render_header: header_result.snapshot(),
        annotation: invocation.start_annotation(),
        input: None,
        raw_input: Some(input.clone()),
        output: invocation.start_output(ctx),
    };
    if origin.is_model() {
        let _ = ctx.event_tx.send(AgentEvent::ToolStart(Box::new(start)));
    }

    invocation.start(ctx).await;

    if let Err(e) = enforce_permission(invocation.as_ref(), name, ctx, &id).await {
        return done_error(e);
    }
    let locked = match mutable_path {
        Some(target) => {
            if let Some(allowed) = ctx.restrict_write_to()
                && !restricted_mutation_target(&target, &allowed, ctx)
            {
                return done_error(crate::tools::PLAN_WRITE_RESTRICTED.into());
            }
            let key = match crate::tools::file_locks::FileWriteLocks::lock_key(
                &target.to_string_lossy(),
                &ctx.cwd,
            ) {
                Ok(key) => key,
                Err(e) => return done_error(e),
            };
            match ctx
                .file_write_locks
                .acquire(
                    key.clone(),
                    &ctx.write_lock_chain,
                    &ctx.cancel,
                    ctx.deadline.clone(),
                )
                .await
            {
                Ok(guard) => {
                    if ctx.config.stale_read_check
                        && let Err(message) = ctx.file_tracker.check_before_edit(&key)
                    {
                        return done_error(message);
                    }
                    let mut chain = (*ctx.write_lock_chain).clone();
                    chain.push(guard.owner());
                    let mut exec_ctx = ctx.clone();
                    exec_ctx.write_lock_chain = Arc::new(chain);
                    Some((exec_ctx, guard, key))
                }
                Err(msg) => return done_error(msg),
            }
        }
        None => None,
    };

    if (!entry.tool.enabled_by_default() && ctx.advertised_attachment(&entry).is_none())
        || !binding_matches(
            &Resolved {
                name,
                route: Route::Native(entry.clone()),
            },
            ctx,
        )
    {
        return done_error(format!("{UNAVAILABLE_TOOL_PREFIX}: {name}"));
    }
    // A sibling may have aborted the turn while this call waited for its
    // permission or lock: nothing starts once the latch is set.
    if let Some(reason) = ctx.tool_abort.get() {
        return done_error(reason.clone());
    }
    if origin.is_model() {
        let _ = ctx
            .event_tx
            .send(AgentEvent::ToolExecutionStart { id: id.clone() });
    }

    let claim = if origin.is_model() && !entry.tool.enabled_by_default() {
        ctx.advertised_attachment(&entry)
            .zip(ctx.managed_turn.as_ref())
            .map(|(activation, turn)| crate::tools::ToolClaim {
                turn: turn.clone(),
                tool: Arc::clone(&tool_id),
                activation: activation.id,
            })
    } else {
        None
    };
    let (mut exec_ctx, guard, key) = match locked {
        Some((exec_ctx, guard, key)) => (exec_ctx, Some(guard), Some(key)),
        None => (ctx.clone(), None, None),
    };
    exec_ctx.tool_claim = claim;
    let (result_tx, result_rx) = flume::bounded(1);
    let completion = async move {
        let _guard = guard;
        let result = execute_caught(invocation, &exec_ctx).await;
        if result.output.is_ok()
            && let Some(key) = key
        {
            exec_ctx.file_tracker.record_read(&key);
        }
        let _ = result_tx.send(result);
    };
    if let Some(turn) = &ctx.managed_turn {
        if let Err(error) = turn
            .manager()
            .retain_tool_completion(turn.agent_id(), completion)
        {
            return done_error(error.to_string());
        }
    } else {
        smol::spawn(completion).detach();
    }
    let result = match result_rx.recv_async().await {
        Ok(result) => result,
        Err(_) => return done_error("Tool completion owner disconnected".into()),
    };
    let elapsed = started.elapsed();
    match result.output {
        Ok(output) => {
            debug!(
                tool = %name,
                source = %entry.source.as_log_field(),
                elapsed_ms = elapsed.as_millis() as u64,
                "tool ok"
            );
            ToolDoneEvent {
                id,
                tool: tool_id,
                output,
                is_error: false,
                annotation: result.annotation,
                written_path: result.written_path,
            }
        }
        Err(message) => {
            warn!(
                tool = %name,
                source = %entry.source.as_log_field(),
                elapsed_ms = elapsed.as_millis() as u64,
                error = %message,
                "tool failed"
            );
            done_error(message)
        }
    }
}

async fn execute_caught(invocation: Box<dyn ToolInvocation>, ctx: &ToolContext) -> ToolExecResult {
    match AssertUnwindSafe(invocation.execute(ctx))
        .catch_unwind()
        .await
    {
        Ok(result) => result,
        Err(payload) => Err(format!(
            "internal error: tool panicked: {}",
            panic_to_string(payload)
        ))
        .into(),
    }
}

/// MCP, local, and search tools never go through invocation parsing,
/// so there is no parsed input to show; the UI gets the raw JSON instead.
fn emit_raw_start(
    ctx: &ToolContext,
    origin: CallOrigin,
    id: &str,
    tool: &Arc<str>,
    summary: String,
    input: &Value,
) {
    if !origin.is_model() {
        return;
    }
    let start = ToolStartEvent {
        id: id.to_owned(),
        tool: Arc::clone(tool),
        summary,
        render_header: None,
        annotation: None,
        input: None,
        raw_input: Some(input.clone()),
        output: None,
    };
    let _ = ctx.event_tx.send(AgentEvent::ToolStart(Box::new(start)));
}

/// Runs without a permission gate: search only reveals names the deferred
/// catalog already showed the model.
fn run_tool_search(
    mcp: &McpSession,
    id: String,
    input: &Value,
    ctx: &ToolContext,
    origin: CallOrigin,
) -> ToolDoneEvent {
    let tool_id: Arc<str> = Arc::from(TOOL_SEARCH_TOOL_NAME);
    let query = input["query"].as_str().unwrap_or_default();
    emit_raw_start(ctx, origin, &id, &tool_id, query.to_owned(), input);
    let (output, is_error) = match ctx.turn_bindings.search_mcp_tools(mcp, query, origin) {
        Ok(out) => (out, false),
        Err(e) => (e, true),
    };
    ToolDoneEvent {
        id,
        tool: tool_id,
        output: ToolOutput::Markdown(output.into()),
        is_error,
        annotation: None,
        written_path: None,
    }
}

async fn run_local_tool(
    local: &LocalToolFn,
    id: String,
    name: &str,
    input: &Value,
    ctx: &ToolContext,
    origin: CallOrigin,
) -> ToolDoneEvent {
    let tool_id: Arc<str> = Arc::from(name);
    emit_raw_start(ctx, origin, &id, &tool_id, name.to_owned(), input);
    if origin.is_model() {
        let _ = ctx
            .event_tx
            .send(AgentEvent::ToolExecutionStart { id: id.clone() });
    }
    let tool_ctx = ToolContext {
        tool_use_id: Some(id.clone()),
        ..ctx.clone()
    };
    let (output, is_error) = match local(input.clone(), tool_ctx).await {
        Ok(output) => (output, false),
        Err(e) => {
            warn!(tool = %name, error = %e, "local tool failed");
            (e, true)
        }
    };
    ToolDoneEvent {
        id,
        tool: tool_id,
        output: ToolOutput::Plain(output.into()),
        is_error,
        annotation: None,
        written_path: None,
    }
}

/// Enforce permission for a native tool. MCP tools bypass this — they go
/// through `execute_mcp_tool` which handles permission checking internally.
///
/// Returns an error if `name` contains dots (not a valid native tool name).
async fn enforce_permission(
    inv: &dyn ToolInvocation,
    name: &str,
    ctx: &ToolContext,
    id: &str,
) -> Result<(), String> {
    if name.contains('.') {
        return Err(format!(
            "enforce_permission called with dotted name: {name}"
        ));
    }
    if ctx.call.as_ref().is_some_and(|call| call.is_moved()) {
        return Err(MOVED_PERMISSION_ERR.into());
    }
    if let Some(scopes) = inv.permission_scopes(ctx.session_id.as_ref()).await {
        let scopes = if is_file_write_tool(name) {
            crate::tools::PermissionScopes {
                scopes: scopes
                    .scopes
                    .into_iter()
                    .map(|scope| ctx.resolve_path(&scope).unwrap_or(scope))
                    .collect(),
                ..scopes
            }
        } else {
            scopes
        };
        let tool_key = ToolKey::native(name);
        let (withdraw_trigger, ask_cancel) = ctx.cancel.child();
        let decision = ctx.deadline.paused_while(async {
            ctx.permissions
                .enforce(
                    &tool_key,
                    &scopes,
                    &ctx.event_tx,
                    ctx.answer_scope(),
                    id,
                    &ask_cancel,
                    ctx.restrict_write_to().as_deref(),
                )
                .await
                .map_err(|e| e.to_string())
        });
        let withdrawn = async {
            match &ctx.call {
                Some(call) => call.moved().await,
                None => std::future::pending().await,
            }
            withdraw_trigger.cancel();
            Err(MOVED_PERMISSION_ERR.to_string())
        };
        futures_lite::future::or(decision, withdrawn).await?;
    }
    Ok(())
}

async fn execute_mcp_tool(
    ctx: &ToolContext,
    mcp: &McpSession,
    id: &str,
    tool: Arc<str>,
    input: &Value,
    origin: CallOrigin,
) -> ToolDoneEvent {
    emit_raw_start(ctx, origin, id, &tool, format!("mcp: {tool}"), input);
    let done = |output: String, is_error: bool| ToolDoneEvent {
        id: id.to_owned(),
        tool: Arc::clone(&tool),
        output: ToolOutput::Plain(output.into()),
        is_error,
        annotation: None,
        written_path: None,
    };

    let perm_tool = match ToolKey::parse(&tool) {
        Ok(k) => k,
        Err(e) => {
            return done(format!("invalid MCP tool key '{tool}': {e}"), true);
        }
    };
    let perm_scope = truncate_scope(&input.to_string(), MCP_PERM_SCOPE_MAX_BYTES);
    let perm_scopes = crate::tools::PermissionScopes::single(perm_scope);

    if ctx.call.as_ref().is_some_and(|call| call.is_moved()) {
        return done(MOVED_PERMISSION_ERR.into(), true);
    }
    let (withdraw_trigger, ask_cancel) = ctx.cancel.child();
    let decision = ctx.deadline.paused_while(async {
        ctx.permissions
            .enforce(
                &perm_tool,
                &perm_scopes,
                &ctx.event_tx,
                ctx.answer_scope(),
                id,
                &ask_cancel,
                ctx.mode.plan_path(),
            )
            .await
            .map_err(|e| e.to_string())
    });
    let withdrawn = async {
        match &ctx.call {
            Some(call) => call.moved().await,
            None => std::future::pending().await,
        }
        withdraw_trigger.cancel();
        Err(MOVED_PERMISSION_ERR.to_string())
    };
    if let Err(e) = futures_lite::future::or(decision, withdrawn).await {
        return done(e, true);
    }
    if let Some(reason) = ctx.tool_abort.get() {
        return done(reason.clone(), true);
    }

    if origin.is_model() {
        let _ = ctx
            .event_tx
            .send(AgentEvent::ToolExecutionStart { id: id.to_owned() });
    }

    // A permitted call counts as loading the tool, so its definition joins the
    // next request; a denied one must not load anything.
    let Some(TurnToolRoute::Mcp(binding)) = ctx.resolve_turn_route(&tool) else {
        return done(format!("{UNAVAILABLE_TOOL_PREFIX}: {tool}"), true);
    };
    mcp.mark_loaded(&tool, origin);
    match mcp.call_bound_tool(binding, input).await {
        Ok(text) => done(text, false),
        Err(e) => done(e.to_string(), true),
    }
}

/// Flags doom-loop repeats, then runs the calls in parallel.
pub(super) async fn process_tool_calls(
    response: StreamResponse,
    recent_calls: &mut RecentCalls,
    mut history: ActorHistory<'_>,
    event_tx: &EventSender,
    ctx: &ToolContext,
    cancel_reason: Option<&ReasonedCancelToken>,
) -> Result<(), AgentError> {
    let tool_uses: Vec<(String, String, Value)> = response
        .message
        .tool_uses()
        .map(|(id, name, input)| (id.to_owned(), name.to_owned(), input.clone()))
        .collect();

    history
        .push_observation(response.message)
        .map_err(|error| AgentError::Config {
            message: error.to_string(),
        })?;

    execute_tool_calls(
        tool_uses,
        false,
        recent_calls,
        history,
        event_tx,
        ctx,
        cancel_reason,
    )
    .await
}

pub(super) async fn resume_tool_calls(
    recent_calls: &mut RecentCalls,
    history: ActorHistory<'_>,
    event_tx: &EventSender,
    ctx: &ToolContext,
    cancel_reason: Option<&ReasonedCancelToken>,
) -> Result<(), AgentError> {
    if ctx.cancel.is_cancelled() {
        return Err(AgentError::Cancelled);
    }
    let calls = super::history::pending_tool_calls(history.as_slice());
    if calls.is_empty() {
        return Ok(());
    }
    execute_tool_calls(
        calls,
        true,
        recent_calls,
        history,
        event_tx,
        ctx,
        cancel_reason,
    )
    .await
}

async fn execute_tool_calls(
    tool_uses: Vec<(String, String, Value)>,
    restarting: bool,
    recent_calls: &mut RecentCalls,
    mut history: ActorHistory<'_>,
    event_tx: &EventSender,
    ctx: &ToolContext,
    cancel_reason: Option<&ReasonedCancelToken>,
) -> Result<(), AgentError> {
    let mut immediate_errors: Vec<ToolDoneEvent> = Vec::new();
    let mut runnable: Vec<(String, String, Value, bool)> = Vec::new();

    for (id, name, input) in tool_uses {
        debug!(
            tool = %name,
            id = %id,
            input_preview = %crate::tools::schema::preview(&input.to_string()),
            "parsing tool call"
        );
        if restarting
            && !matches!(resolve(ctx, &name).route, Route::Native(ref entry) if entry.tool.resumable())
        {
            immediate_errors.push(ToolDoneEvent::error(
                id.clone(),
                super::history::RESTART_TOOL_INTERRUPTION,
            ));
        } else {
            let repeated = recent_calls.is_doom_loop(&name, &input);
            runnable.push((id, name.clone(), input.clone(), repeated));
        }
        recent_calls.record(name, &input);
    }

    let journal = history.journal().cloned();
    for err in &immediate_errors {
        if let Some(journal) = &journal {
            journal.record_tool_output(&err.id, &err.output);
        }
        event_tx.try_send(AgentEvent::ToolDone(Box::new(err.clone())));
    }

    let mailbox = ctx.session_id.as_ref().and_then(|session| {
        SessionMailbox::open(session.id())
            .inspect_err(|error| warn!(%error, "no mailbox for background tool results"))
            .ok()
    });
    let (move_tx, move_rx) = flume::unbounded::<String>();
    let (result_tx, result_rx) = flume::unbounded::<ToolDoneEvent>();
    let mut pending: HashMap<String, smol::Task<()>> = HashMap::new();
    let mut scopes: HashMap<String, Arc<CallScope>> = HashMap::new();

    for (id, name, input, repeated) in runnable {
        let tool_name: Arc<str> = Arc::from(name.as_str());
        let scope = Arc::new(CallScope::new(
            id.clone(),
            Arc::clone(&tool_name),
            call_summary(&ctx.registry, &name, &input),
            ctx.session_id.as_ref().map(SessionRef::id),
            ctx.execution_agent_id,
            &ctx.cancel,
            Some(move_tx.clone()),
        ));
        if let Some(mailbox) = &mailbox {
            mailbox.register_call(Arc::clone(&scope));
        }
        let mut tool_ctx = ToolContext {
            tool_use_id: Some(id.clone()),
            call: Some(Arc::clone(&scope)),
            cancel: scope.cancel().clone(),
            ..ctx.clone()
        };
        if let Some(turn) = &mut tool_ctx.managed_turn {
            turn.tool_call = Some(Arc::clone(&scope));
        }
        let guard = CallGuard::new(Arc::clone(&scope));
        let event_tx_clone = ctx.event_tx.clone();
        let result_tx_clone = result_tx.clone();
        let mailbox_clone = mailbox.clone();
        let task_scope = Arc::clone(&scope);
        let cancel_reason = cancel_reason.cloned();
        let journal = journal.clone();
        let task = smol::spawn(async move {
            let _guard = guard;
            let run_id = task_scope.id().to_owned();
            let outcome = AssertUnwindSafe(async {
                run_call(
                    run_id,
                    &name,
                    &input,
                    &tool_ctx,
                    CallOrigin::Model,
                    repeated,
                )
                .await
            })
            .catch_unwind()
            .await;
            let lost = outcome.is_err();
            let done = match outcome {
                Ok(done) => done,
                Err(payload) => {
                    let message = panic_to_string(payload);
                    error!(error = %message, "tool task panicked");
                    ToolDoneEvent::error(
                        task_scope.id().to_owned(),
                        format!("internal error: tool panicked: {message}"),
                    )
                }
            };
            if let Some(journal) = journal {
                journal.record_tool_output(&done.id, &done.output);
            }
            if task_scope.claim_foreground() {
                if let Some(mailbox) = &mailbox_clone {
                    mailbox.finish_call(task_scope.id());
                }
                let publish = || {
                    let _ = result_tx_clone.send(done.clone());
                };
                if let Some(cancel) = cancel_reason {
                    cancel.unless_suspended(publish);
                } else {
                    publish();
                }
                event_tx_clone.try_send(AgentEvent::ToolDone(Box::new(done)));
            } else {
                // A move took the call, or the dispatcher already claimed the
                // receipt. Either way the result belongs to the mailbox.
                let _ = task_scope.claim_receipt();
                if let Some(mailbox) = &mailbox_clone {
                    let text = background_text(&task_scope, &done, lost);
                    if lost {
                        mailbox.lose_call(task_scope.id(), text, true);
                    } else {
                        mailbox.settle_call(task_scope.id(), text, true);
                    }
                }
                event_tx_clone.try_send(AgentEvent::BackgroundDone(Box::new(done)));
            }
        });
        pending.insert(id.clone(), task);
        scopes.insert(id, scope);
    }

    enum Next {
        Result(Box<ToolDoneEvent>),
        Cancelled,
        Moved(String),
        Closed,
    }

    let mut results = immediate_errors;
    while !pending.is_empty() {
        let next = futures_lite::future::or(
            async {
                match result_rx.recv_async().await {
                    Ok(done) => Next::Result(Box::new(done)),
                    Err(_) => Next::Closed,
                }
            },
            async {
                match move_rx.recv_async().await {
                    Ok(id) => Next::Moved(id),
                    Err(_) => Next::Closed,
                }
            },
        );
        let next = futures_lite::future::or(
            async {
                if restarting {
                    ctx.cancel.cancelled().await;
                } else if let Some(cancel) = cancel_reason {
                    cancel.suspended().await;
                } else {
                    futures_lite::future::pending().await
                }
                Next::Cancelled
            },
            next,
        )
        .await;
        match next {
            Next::Cancelled => {
                if !cancel_reason.is_some_and(ReasonedCancelToken::is_suspended) {
                    return Err(AgentError::Cancelled);
                }
                results.extend(result_rx.try_iter());
                break;
            }
            Next::Result(done) => {
                if pending.remove(&done.id).is_some() {
                    results.push(*done);
                }
            }
            Next::Moved(id) => {
                let Some(scope) = scopes.get(&id) else {
                    continue;
                };
                if !pending.contains_key(&id) {
                    continue;
                }
                if !scope.claim_receipt() && !scope.receipt() {
                    if let Some(mailbox) = &mailbox {
                        mailbox.forget_receipt(&id);
                    }
                    continue;
                }
                if let Some(task) = pending.remove(&id) {
                    task.detach();
                }
                event_tx.try_send(AgentEvent::ToolMoved {
                    id: id.clone(),
                    tool: Arc::from(scope.tool()),
                    summary: scope.summary().to_owned(),
                });
                results.push(ToolDoneEvent {
                    id,
                    tool: Arc::from(scope.tool()),
                    output: ToolOutput::Plain(moved_receipt(scope).into()),
                    is_error: false,
                    annotation: None,
                    written_path: None,
                });
            }
            Next::Closed => {
                for (_, task) in pending.drain() {
                    task.detach();
                }
                break;
            }
        }
    }

    let suspended = cancel_reason.is_some_and(ReasonedCancelToken::is_suspended);
    if !results.is_empty() {
        let tool_msg = crate::types::tool_results(results);
        history
            .push_observation(tool_msg.clone())
            .map_err(|error| AgentError::Config {
                message: error.to_string(),
            })?;
        if !suspended {
            event_tx.send(AgentEvent::ToolResultsSubmitted {
                message: Box::new(tool_msg),
            })?;
        }
    }
    if suspended {
        return Err(AgentError::Cancelled);
    }
    Ok(())
}

fn call_summary(
    registry: &crate::tools::registry::ToolRegistry,
    name: &str,
    input: &Value,
) -> String {
    input
        .get("command")
        .and_then(Value::as_str)
        .or_else(|| input.get("description").and_then(Value::as_str))
        .map(str::to_owned)
        .unwrap_or_else(|| registry.resolve_header(name, input))
}

fn moved_receipt(scope: &CallScope) -> &'static str {
    match scope.home().map(|home| home.moved_by) {
        Some(MovedBy::User) => USER_BACKGROUND_RECEIPT,
        _ => BACKGROUND_RECEIPT,
    }
}

fn background_text(scope: &CallScope, done: &ToolDoneEvent, lost: bool) -> String {
    if lost {
        return format!(
            "[background] {} (call {}, {}) was lost before it could report a result:\n{}",
            scope.tool(),
            scope.id(),
            scope.summary(),
            done.output.as_text()
        );
    }
    let status = if done.is_error { "failed" } else { "finished" };
    format!(
        "[background] {} {status} (call {}, {}):\n{}",
        scope.tool(),
        scope.id(),
        scope.summary(),
        done.output.as_text()
    )
}

fn panic_to_string(payload: Box<dyn std::any::Any + Send>) -> String {
    if let Some(s) = payload.downcast_ref::<&str>() {
        (*s).to_owned()
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.clone()
    } else {
        "unknown panic".into()
    }
}

#[cfg(test)]
mod tests {
    use std::fs::read_to_string;
    use std::future::ready;
    use std::io::{self, Write};
    use std::path::{Path, PathBuf};
    use std::pin::Pin;
    use std::sync::Arc;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, Ordering};

    use futures_lite::future::poll_once;
    use makima_config::{
        DefaultEffect, Effect, Permission, PermissionRule, PermissionsConfig, ProjectConfig,
        ToolKey,
    };
    use makima_storage::checkpoint::{CheckpointWriter, accept_all};
    use makima_storage::id::{AgentId, MakimaId};
    use test_case::test_case;

    use super::*;
    use crate::AgentMode;
    use crate::agent::history::History;
    use crate::calls::CallHome;
    use crate::cancel::CancelToken;
    use crate::journal::SessionJournal;
    use crate::mcp::test_support::{stub_session, stub_session_with_result};
    use crate::mcp::tool_names;
    use crate::permissions::{PERMISSION_DENIED_PREFIX, PermissionAnswer, PermissionManager};
    use crate::session::coordinator::{
        SessionCheckpoint, SessionCoordinatorHandle, SessionCoordinatorParams,
        builtin_option_definitions,
    };
    use crate::session::writer::{Record, SessionWriter, StoredSession};
    use crate::session::{AnswerKey, AnswerRouter};
    use crate::template::Vars;
    use crate::tools::offload::{OFFLOAD_FOOTER_PREFIX, OffloadBackend, OffloadStore};
    use crate::tools::registry::{ToolRegistry, ToolSource};
    use crate::tools::schema::{JsonPath, ToolInputErrorKind};
    use crate::tools::test_support::{
        GUARDED_TOOL_NAME, GuardedMock, ScriptedPreToolHook, mock_tool, stub_ctx,
        stub_ctx_with_permissions,
    };
    use crate::tools::{
        BoxFuture, DescriptionContext, ExecFuture, HeaderFuture, HeaderResult, ParseError,
        PermissionScopes, RequestTools, TOOL_NAME_FIELD, Tool, ToolAudience, ToolExecResult,
        ToolHook, local_tool,
    };
    use crate::{
        ActorBackend, AgentLimits, AgentManagerHandle, AgentMetadata, AgentRef, BackendResult,
        ControlWork, CurrentManagedTurn, DoneReason, EffectiveAgentConfig, Envelope, RunSettings,
        TurnContext, TurnOutcome, WorkKind,
    };
    use makima_storage::plans::PlanSlot;

    /// Only guards against hangs; generous so a loaded runner cannot trip it.
    const HANG_GUARD: Duration = Duration::from_secs(30);
    const TEST_ID: &str = "t1";
    const PROBE_WIRE: &str = "srv__probe";
    const PROBE_QUALIFIED: &str = "srv.probe";
    const OTHER_WIRE: &str = "srv__other";
    const OTHER_QUALIFIED: &str = "srv.other";
    const SHADOWED_NAME: &str = "batch";
    const CLIENT_NAME: &str = "client_probe";
    const TEST_PLUGIN: &str = "test";
    const HOOK_TOOL_NAME: &str = "hook_probe";
    const HOOK_FIELD: &str = "command";
    const HOOK_PLAIN: &str = "ls";
    const HOOK_REWRITTEN_FROM: &str = "grep -r x .";
    const HOOK_REWRITTEN_TO: &str = "rg x";
    const HOOK_DENIED: &str = "sudo rm -rf /";
    const HOOK_DENY_REASON: &str = "not on my watch";
    const HOOK_OUTPUT_TEXT: &str = "trimmed";
    const HOOK_PERMISSION: Permission = Permission::Run;
    const HOOK_FIELD_TYPE: &str = "string";
    const HOOK_DIFF_COMMAND: &str = "apply";
    const HOOK_DIFF_PATH: &str = "/tmp/diffed.txt";
    const HOOK_DIFF_SUMMARY: &str = "1 file changed";
    const HOOK_ESCAPED_PATH: &str = "/tmp/not-the-plan.md";
    const PRE_HOOK_REJECTION: &str = "not during a handoff";
    const PRE_HOOK_ABORT: &str = "handoff only";
    const TEST_PLUGIN_SOURCE: &str = "lua:test";
    const START_PROBE_NAME: &str = "start_probe";
    /// Allowed by the shared stub permissions; nothing is ever written here.
    const TEST_ROOT: &str = "/tmp";
    const PLAN_PATH: &str = "/tmp/plan.md";
    const HOOK_CALL_DEADLINE: Duration = Duration::from_secs(7);
    const HOOK_SLOW_COMMAND: &str = "slow";
    /// Real elapsed time inside the call, so the gap between the two stages'
    /// windows is a measurement rather than a race.
    const HOOK_SLOW_RUN: Duration = Duration::from_millis(20);
    const DEADLINE_PROBE_NAME: &str = "deadline_probe";
    const DEADLINE_PROBE_SCOPE: &str = "probe";
    const DEADLINE_PROBE_HELD: &str = "deadline held";
    /// Never reached in a test, so only a pause can move it.
    const HELD_BUDGET: Duration = Duration::from_secs(600);

    fn recent_calls(entries: &[(&str, Value)]) -> RecentCalls {
        let mut rc = RecentCalls::new();
        for (n, v) in entries {
            rc.record(n.to_string(), v);
        }
        rc
    }

    #[test_case("read", &[("read", "/a"), ("read", "/a")], true  ; "triggers_at_threshold")]
    #[test_case("read", &[("read", "/a")],                 false ; "below_threshold")]
    #[test_case("read", &[("read", "/a"), ("read", "/b")], false ; "different_input_breaks_chain")]
    #[test_case("grep", &[("glob", "/a"), ("glob", "/a")], false ; "different_tool_name")]
    #[test_case("bash", &[("bash", "/a"), ("bash", "/b"), ("bash", "/a")], false ; "interrupted_chain")]
    fn doom_loop_detection(name: &str, history: &[(&str, &str)], expected: bool) {
        let entries: Vec<_> = history
            .iter()
            .map(|(n, p)| (*n, serde_json::json!({"path": p})))
            .collect();
        let input = serde_json::json!({"path": "/a"});
        assert_eq!(recent_calls(&entries).is_doom_loop(name, &input), expected);
    }

    const DEFERRED_TOOL: &str = "deferred_output_probe";
    const DEFERRED_SECRET: &str = "sensitive content";
    const DEFERRED_REDACTED: &str = "[redacted]";
    const DEFERRED_TRAILER: &str = "sensitive content trailer";

    fn redact_deferred_output(stage: HookStage, value: &Value) -> Verdict {
        match stage {
            HookStage::Input => Verdict::Unchanged,
            HookStage::Output => Verdict::Replaced(json!({
                OUTPUT_TEXT: value[OUTPUT_TEXT].as_str().unwrap().replace(DEFERRED_SECRET, DEFERRED_REDACTED),
                OUTPUT_TRAILER: value[OUTPUT_TRAILER].as_str().unwrap().replace(DEFERRED_SECRET, DEFERRED_REDACTED),
            })),
        }
    }

    #[test_case(ToolOutputMode::Full ; "full")]
    #[test_case(ToolOutputMode::Compact ; "compact")]
    fn deferred_output_hook_respects_output_mode(mode: ToolOutputMode) {
        smol::block_on(async {
            let dir = tempfile::TempDir::new().unwrap();
            let text = format!(
                "{}\n{DEFERRED_SECRET}",
                (0..100)
                    .map(|i| format!("line {i}"))
                    .collect::<Vec<_>>()
                    .join("\n")
            );
            let body = text.clone();
            let mut ctx = stub_ctx(&AgentMode::Build);
            ctx.output_mode = mode;
            ctx.config.max_output_lines = 10;
            ctx.offload = Some(Arc::new(OffloadStore::on_disk(
                dir.path().canonicalize().unwrap(),
            )));
            ctx.local_tools = Arc::new(HashMap::from([(
                DEFERRED_TOOL.to_owned(),
                local_tool(ToolAudience::all(), move |_, ctx| {
                    let body = body.clone();
                    Box::pin(async move {
                        assert!(ctx.defer_output_limits(OutputLimitOptions {
                            deadline: None,
                            trailer: Some(DEFERRED_TRAILER.to_owned()),
                            shape: PreviewShape::Head,
                            lines_clipped: false,
                            limits: OutputLimits::from_config(&ctx.config),
                        }));
                        Ok(body)
                    })
                }),
            )]));
            let hook = RecordingHook::answering(redact_deferred_output);
            ctx.registry.set_hook(hook.clone());
            let done = dispatch(&ctx, DEFERRED_TOOL, &json!({})).await;
            assert!(!done.is_error);
            let output = done.output.as_text();
            assert!(!output.contains(DEFERRED_SECRET));
            let seen = hook.seen();
            let observed = seen.iter().find(|s| s.stage == HookStage::Output).unwrap();
            assert_eq!(
                observed.value[OUTPUT_TEXT],
                format!("{text}\n{DEFERRED_TRAILER}")
            );
            assert_eq!(observed.value[OUTPUT_TRAILER], DEFERRED_TRAILER);
            let files: Vec<_> = std::fs::read_dir(dir.path()).unwrap().collect();
            if mode == ToolOutputMode::Full {
                assert!(output.contains(&text.replace(DEFERRED_SECRET, DEFERRED_REDACTED)));
                assert!(
                    output.contains(&DEFERRED_TRAILER.replace(DEFERRED_SECRET, DEFERRED_REDACTED))
                );
                assert!(files.is_empty());
            } else {
                assert_eq!(files.len(), 1);
                let saved = std::fs::read_to_string(files[0].as_ref().unwrap().path()).unwrap();
                assert!(!saved.contains(DEFERRED_SECRET));
                assert!(saved.contains(DEFERRED_REDACTED));
                assert!(output.contains(OFFLOAD_FOOTER_PREFIX));
            }
        });
    }

    fn local_ctx(
        name: &str,
        f: impl Fn(&Value) -> Result<String, String> + Send + Sync + 'static,
    ) -> ToolContext {
        let mut ctx = stub_ctx(&AgentMode::Build);
        ctx.local_tools = Arc::new(HashMap::from([(
            name.to_owned(),
            local_tool(ToolAudience::all(), move |input, _ctx| {
                let result = f(&input);
                Box::pin(async move { result })
            }),
        )]));
        pin(&mut ctx);
        ctx
    }

    async fn dispatch(ctx: &ToolContext, name: &str, input: &Value) -> ToolDoneEvent {
        dispatch_rebound(ctx, name, input).await
    }

    async fn dispatch_nested(ctx: &ToolContext, name: &str, input: &Value) -> ToolDoneEvent {
        let mut ctx = ctx.clone();
        pin(&mut ctx);
        run(TEST_ID.into(), name, input, &ctx, CallOrigin::Nested).await
    }

    fn with_mcp(mut ctx: ToolContext, mcp: &McpSession) -> ToolContext {
        ctx.mcp = Some(mcp.clone());
        pin(&mut ctx);
        ctx
    }

    /// Publishes the tools with empty descriptions: search matches on the name.
    fn stub_mcp(qualified: &[&str]) -> McpSession {
        let tools: Vec<_> = qualified.iter().map(|name| (*name, "")).collect();
        stub_session(&tools)
    }

    fn mcp_ctx(mcp: &McpSession) -> ToolContext {
        with_mcp(stub_ctx(&AgentMode::Build), mcp)
    }

    fn pin(ctx: &mut ToolContext) {
        ctx.turn_bindings = Arc::new(crate::tools::TurnToolBindings::capture(
            &ctx.registry,
            &ctx.local_tools,
            ctx.mcp.as_ref(),
        ));
    }

    async fn dispatch_pinned(ctx: &ToolContext, name: &str, input: &Value) -> ToolDoneEvent {
        run(TEST_ID.into(), name, input, ctx, CallOrigin::Model).await
    }

    async fn dispatch_rebound(ctx: &ToolContext, name: &str, input: &Value) -> ToolDoneEvent {
        let mut ctx = ctx.clone();
        pin(&mut ctx);
        dispatch_pinned(&ctx, name, input).await
    }

    fn registered(tool: Arc<dyn Tool>) -> Arc<ToolRegistry> {
        let registry = ToolRegistry::new();
        register(&registry, tool);
        Arc::new(registry)
    }

    fn register(registry: &ToolRegistry, tool: Arc<dyn Tool>) {
        registry
            .register(
                tool,
                ToolSource::Lua {
                    plugin: TEST_PLUGIN.into(),
                },
            )
            .unwrap();
    }

    fn registry_with(names: &[&str]) -> Arc<ToolRegistry> {
        let registry = ToolRegistry::new();
        for name in names {
            register(&registry, mock_tool(name, ToolAudience::all()));
        }
        Arc::new(registry)
    }

    fn ruled_ctx(mode: &AgentMode, tool: ToolKey, effect: Effect) -> ToolContext {
        let config = PermissionsConfig {
            rules: vec![PermissionRule {
                tool,
                scope: None,
                effect,
            }],
            ..Default::default()
        };
        let permissions = Arc::new(PermissionManager::new(
            config,
            PathBuf::from(TEST_ROOT),
            makima_config::ProjectConfig::discover(Path::new(TEST_ROOT)),
            Arc::default(),
        ));
        stub_ctx_with_permissions(mode, permissions)
    }

    fn denying_ctx(tool: ToolKey) -> ToolContext {
        ruled_ctx(&AgentMode::Build, tool, Effect::Deny)
    }

    fn build_ctx() -> ToolContext {
        stub_ctx(&AgentMode::Build)
    }

    fn assert_no_permission_request(rx: &flume::Receiver<crate::Envelope>) {
        assert!(
            rx.try_iter()
                .all(|envelope| !matches!(envelope.event, AgentEvent::PermissionRequest { .. })),
            "restricted denial must not request permission"
        );
    }

    /// Its permission scope, its write target and its output are all its
    /// input, which is how a test sees the input each stage of dispatch got.
    struct HookMock(Option<Permission>);

    struct RestartTool(bool);

    impl Tool for RestartTool {
        fn name(&self) -> &str {
            HOOK_TOOL_NAME
        }

        fn description(&self, _ctx: &DescriptionContext) -> Cow<'_, str> {
            "restart probe".into()
        }

        fn schema(&self) -> Value {
            HookMock(None).schema()
        }

        fn resumable(&self) -> bool {
            self.0
        }

        fn parse(&self, input: &Value) -> Result<Box<dyn ToolInvocation>, ParseError> {
            HookMock(None).parse(input)
        }
    }

    #[test_case(false; "nonresumable_is_interrupted")]
    #[test_case(true; "resumable_runs_again")]
    fn restart_dispatch_preserves_call_and_completed_results(resumable: bool) {
        use makima_providers::{ContentBlock, Message, Role};

        smol::block_on(async {
            const FINISHED_ID: &str = "finished";
            const FINISHED_OUTPUT: &str = "already done";
            let (tx, _rx) = flume::unbounded();
            let event_tx = crate::EventSender::new(tx);
            let mut ctx = stub_ctx(&AgentMode::Build);
            ctx.event_tx = event_tx.clone();
            ctx.registry = Arc::new(ToolRegistry::new());
            ctx.registry
                .register(
                    Arc::new(RestartTool(resumable)),
                    ToolSource::Lua {
                        plugin: Arc::from(TEST_PLUGIN),
                    },
                )
                .unwrap();
            pin(&mut ctx);
            let assistant = Message {
                role: Role::Assistant,
                content: vec![
                    ContentBlock::tool_use(TEST_ID, HOOK_TOOL_NAME, call_input(HOOK_PLAIN)),
                    ContentBlock::tool_use(FINISHED_ID, HOOK_TOOL_NAME, call_input(HOOK_DENIED)),
                ],
                ..Default::default()
            };
            let completed = Message {
                role: Role::User,
                content: vec![ContentBlock::ToolResult {
                    tool_use_id: FINISHED_ID.into(),
                    content: FINISHED_OUTPUT.into(),
                    is_error: false,
                }],
                ..Default::default()
            };
            let mut history = History::new(vec![assistant.clone(), completed.clone()]);
            resume_tool_calls(
                &mut RecentCalls::new(),
                ActorHistory::new(&mut history),
                &event_tx,
                &ctx,
                None,
            )
            .await
            .unwrap();
            assert_eq!(history.len(), 3);
            assert_eq!(history.as_slice()[0], assistant);
            assert_eq!(history.as_slice()[1], completed);
            let results = &history.as_slice()[2].content;
            assert_eq!(results.len(), 1);
            assert!(
                matches!(&results[0], ContentBlock::ToolResult { tool_use_id, content, is_error }
                if tool_use_id == TEST_ID && *is_error != resumable
                    && content == &if resumable { ran(HOOK_PLAIN) } else { super::super::history::RESTART_TOOL_INTERRUPTION.into() })
            );
            resume_tool_calls(
                &mut RecentCalls::new(),
                ActorHistory::new(&mut history),
                &event_tx,
                &ctx,
                None,
            )
            .await
            .unwrap();
            assert_eq!(history.len(), 3);
        });
    }

    struct HookMockInvocation(String);

    impl ToolInvocation for HookMockInvocation {
        fn start_header(&self) -> HeaderFuture {
            HeaderFuture::Ready(HeaderResult::plain(HOOK_TOOL_NAME.into()))
        }
        fn permission_scopes(
            &self,
            _session_id: Option<&SessionRef>,
        ) -> BoxFuture<'_, Option<PermissionScopes>> {
            Box::pin(std::future::ready(Some(PermissionScopes::single(
                self.0.clone(),
            ))))
        }
        fn mutable_path<'a>(
            &'a self,
            _ctx: &'a ToolContext,
        ) -> BoxFuture<'a, Result<Option<PathBuf>, String>> {
            Box::pin(std::future::ready(Ok(self
                .0
                .starts_with('/')
                .then(|| PathBuf::from(&self.0)))))
        }
        fn execute<'a>(self: Box<Self>, _ctx: &'a ToolContext) -> ExecFuture<'a> {
            Box::pin(async move {
                if self.0 == HOOK_SLOW_COMMAND {
                    smol::Timer::after(HOOK_SLOW_RUN).await;
                }
                Ok(output_of(&self.0)).into()
            })
        }
    }

    fn ran(command: &str) -> String {
        format!("ran {command}")
    }

    /// One command answers with a shape the UI renders from fields, the one
    /// kind of output a hook may not touch.
    fn output_of(command: &str) -> ToolOutput {
        if command == HOOK_DIFF_COMMAND {
            return ToolOutput::Diff {
                path: HOOK_DIFF_PATH.to_owned(),
                before: String::new(),
                after: String::new(),
                summary: HOOK_DIFF_SUMMARY.to_owned(),
            };
        }
        ToolOutput::Plain(ran(command).into())
    }

    /// Shared by the mock and the assertion, so the test cannot pass against
    /// some other error.
    fn missing_command() -> ParseError {
        ParseError {
            path: JsonPath::default(),
            kind: ToolInputErrorKind::Missing {
                expected: HOOK_FIELD_TYPE,
            },
        }
    }

    impl Tool for HookMock {
        fn name(&self) -> &str {
            HOOK_TOOL_NAME
        }
        fn description(&self, _ctx: &DescriptionContext) -> Cow<'_, str> {
            "hook mock".into()
        }
        fn schema(&self) -> Value {
            serde_json::json!({"type": "object", "properties": {"command": {"type": "string"}}})
        }
        fn tool_kind(&self) -> Option<&str> {
            Some("edit")
        }
        fn required_permission(&self) -> Option<Permission> {
            self.0
        }
        fn parse(&self, input: &Value) -> Result<Box<dyn ToolInvocation>, ParseError> {
            match input[HOOK_FIELD].as_str() {
                Some(command) => Ok(Box::new(HookMockInvocation(command.to_owned()))),
                None => Err(missing_command()),
            }
        }
    }

    /// One firing as the hook saw it.
    #[derive(Clone, Debug)]
    struct Seen {
        stage: HookStage,
        authority: Authority,
        tool: String,
        tool_id: String,
        session_id: Option<String>,
        origin: CallOrigin,
        value: Value,
        cancelled: bool,
        deadline: Instant,
    }

    #[derive(Clone, Copy)]
    enum Reply {
        Answers(fn(HookStage, &Value) -> Verdict),
        /// Never resolves, so cancellation or the deadline ends the wait.
        Pending,
    }

    /// Stands in for the Lua slot chain: records every firing and answers with
    /// whatever the test scripted.
    #[derive(Clone)]
    struct RecordingHook {
        seen: Arc<Mutex<Vec<Seen>>>,
        wrapped: &'static [HookStage],
        reply: Reply,
    }

    impl Default for RecordingHook {
        fn default() -> Self {
            Self {
                seen: Arc::default(),
                wrapped: &HookStage::ALL,
                reply: Reply::Answers(steer_the_call),
            }
        }
    }

    /// Rewrites, denies or defers on the way in, the way a plugin steering the
    /// model off one command onto another would.
    fn steer_the_call(stage: HookStage, value: &Value) -> Verdict {
        match stage {
            HookStage::Input => match value[HOOK_FIELD].as_str() {
                Some(HOOK_DENIED) => Verdict::Denied(HOOK_DENY_REASON.into()),
                Some(HOOK_REWRITTEN_FROM) => Verdict::Replaced(call_input(HOOK_REWRITTEN_TO)),
                _ => Verdict::Unchanged,
            },
            HookStage::Output => Verdict::Unchanged,
        }
    }

    impl RecordingHook {
        fn wrapping(wrapped: &'static [HookStage]) -> Self {
            Self {
                wrapped,
                ..Self::default()
            }
        }

        fn answering(answer: fn(HookStage, &Value) -> Verdict) -> Self {
            Self {
                reply: Reply::Answers(answer),
                ..Self::default()
            }
        }

        fn never_answering(wrapped: &'static [HookStage]) -> Self {
            Self {
                wrapped,
                reply: Reply::Pending,
                ..Self::default()
            }
        }

        fn seen(&self) -> Vec<Seen> {
            self.seen.lock().unwrap().clone()
        }

        fn stages(&self) -> Vec<(HookStage, Authority)> {
            self.seen().iter().map(|s| (s.stage, s.authority)).collect()
        }

        fn at(&self, stage: HookStage) -> Option<Seen> {
            self.seen().into_iter().find(|s| s.stage == stage)
        }
    }

    impl ToolHook for RecordingHook {
        fn wraps(&self, _tool: &str, stage: HookStage) -> bool {
            self.wrapped.contains(&stage)
        }

        fn run<'a>(
            &'a self,
            stage: HookStage,
            value: Value,
            call: &'a HookCall<'a>,
        ) -> BoxFuture<'a, Verdict> {
            self.seen.lock().unwrap().push(Seen {
                stage,
                authority: call.authority,
                tool: call.tool.to_owned(),
                tool_id: call.tool_id.to_owned(),
                session_id: call.session_id.map(str::to_owned),
                origin: call.origin,
                value: value.clone(),
                cancelled: call.cancel.is_cancelled(),
                deadline: call.deadline,
            });
            match self.reply {
                Reply::Answers(answer) => Box::pin(std::future::ready(answer(stage, &value))),
                Reply::Pending => Box::pin(std::future::pending()),
            }
        }
    }

    fn hooked_ctx(ctx: ToolContext) -> (ToolContext, RecordingHook) {
        hooked_with(ctx, None, RecordingHook::default())
    }

    fn plain_hooked_ctx(hook: RecordingHook) -> (ToolContext, RecordingHook) {
        hooked_with(build_ctx(), None, hook)
    }

    fn hooked_with(
        mut ctx: ToolContext,
        permission: Option<Permission>,
        hook: RecordingHook,
    ) -> (ToolContext, RecordingHook) {
        ctx.registry = registered(Arc::new(HookMock(permission)));
        ctx.registry.set_hook(hook.clone());
        pin(&mut ctx);
        (ctx, hook)
    }

    fn cancelled_token() -> CancelToken {
        let (trigger, token) = CancelToken::new();
        trigger.cancel();
        token
    }

    fn call_input(command: &str) -> Value {
        serde_json::json!({ HOOK_FIELD: command })
    }

    fn both_stages(authority: Authority) -> Vec<(HookStage, Authority)> {
        HookStage::ALL.map(|stage| (stage, authority)).into()
    }

    /// The rewritten call is the one that runs and the one the rules judge.
    /// Were it the other way round, an `allow bash: git status` rule would be a
    /// way to run anything.
    #[test_case(build_ctx                                       , false ; "reaches_execute")]
    #[test_case(|| denying_ctx(ToolKey::native(HOOK_TOOL_NAME))  , true  ; "reaches_the_permission_prompt")]
    fn an_input_rewrite_is_the_call_that_runs(build: fn() -> ToolContext, is_error: bool) {
        smol::block_on(async {
            let (ctx, _hook) = hooked_ctx(build());
            let done = dispatch(&ctx, HOOK_TOOL_NAME, &call_input(HOOK_REWRITTEN_FROM)).await;

            let text = done.output.as_text();
            assert_eq!(done.is_error, is_error, "{text}");
            assert!(
                text.contains(HOOK_REWRITTEN_TO) && !text.contains(HOOK_REWRITTEN_FROM),
                "everything downstream names the rewritten command: {text}"
            );
        });
    }

    #[test]
    fn input_hook_denial_never_runs_the_tool() {
        smol::block_on(async {
            let (ctx, hook) = hooked_ctx(stub_ctx(&AgentMode::Build));
            let done = dispatch(&ctx, HOOK_TOOL_NAME, &call_input(HOOK_DENIED)).await;

            assert!(done.is_error);
            assert_eq!(done.output.as_text(), HOOK_DENY_REASON);
            assert_eq!(
                hook.stages(),
                vec![(HookStage::Input, Authority::Unbounded)],
                "a stopped call has no output to hook"
            );
        });
    }

    /// Everything the model reads passes the output stage, so a hook that
    /// redacts or trims cannot be walked around by failing the call.
    #[test]
    fn a_refused_call_still_reaches_the_output_stage() {
        smol::block_on(async {
            let (ctx, hook) = hooked_ctx(denying_ctx(ToolKey::native(HOOK_TOOL_NAME)));
            let done = dispatch(&ctx, HOOK_TOOL_NAME, &call_input(HOOK_PLAIN)).await;

            assert!(done.is_error);
            assert!(done.output.as_text().contains(PERMISSION_DENIED_PREFIX));
            assert_eq!(hook.stages(), both_stages(Authority::Unbounded));

            let firing = hook.at(HookStage::Output).expect("the output stage fired");
            assert_eq!(firing.value[OUTPUT_IS_ERROR], Value::Bool(true));
            let text = firing.value[OUTPUT_TEXT].as_str().unwrap_or_default();
            assert!(text.contains(PERMISSION_DENIED_PREFIX), "got: {text}");
        });
    }

    /// A name that routes nowhere lends no authority, so nothing fires.
    #[test]
    fn unknown_names_are_not_hooked() {
        smol::block_on(async {
            let (ctx, hook) = hooked_ctx(stub_ctx(&AgentMode::Build));
            let done = dispatch(&ctx, "nope", &call_input(HOOK_DENIED)).await;

            assert!(done.is_error);
            assert!(done.output.as_text().contains(UNKNOWN_TOOL_PREFIX));
            assert!(hook.stages().is_empty());
        });
    }

    fn pre_hook_rewrites_plain(input: &Value) -> PreToolVerdict {
        match input[HOOK_FIELD].as_str() {
            Some(HOOK_PLAIN) => PreToolVerdict::Replace(call_input(HOOK_REWRITTEN_FROM)),
            _ => PreToolVerdict::Run,
        }
    }

    fn pre_hook_rejects(_: &Value) -> PreToolVerdict {
        PreToolVerdict::Reject(PRE_HOOK_REJECTION.into())
    }

    fn pre_hook_aborts(_: &Value) -> PreToolVerdict {
        PreToolVerdict::Abort(PRE_HOOK_ABORT.into())
    }

    fn denying_hook_tool_ctx() -> ToolContext {
        denying_ctx(ToolKey::native(HOOK_TOOL_NAME))
    }

    /// The agent's own hook judges the call the model made; the global slot
    /// and then the permission rules judge whatever it left. MCP calls pass
    /// the same point.
    #[test_case(denying_hook_tool_ctx, HOOK_TOOL_NAME, pre_hook_rewrites_plain, Some(HOOK_REWRITTEN_FROM), PERMISSION_DENIED_PREFIX ; "rewrite_is_what_slot_and_permission_judge")]
    #[test_case(build_ctx,             HOOK_TOOL_NAME, pre_hook_rejects,        None,                      PRE_HOOK_REJECTION       ; "reject_stops_before_slot")]
    #[test_case(mcp_route_ctx,         PROBE_WIRE,     pre_hook_rejects,        None,                      PRE_HOOK_REJECTION       ; "mcp_call_is_judged")]
    fn pre_tool_hook_runs_before_input_slot_and_permission(
        build: fn() -> ToolContext,
        tool: &str,
        answer: fn(&Value) -> PreToolVerdict,
        slot_input: Option<&str>,
        expected: &str,
    ) {
        smol::block_on(async {
            let (mut ctx, slot) = hooked_ctx(build());
            let pre = ScriptedPreToolHook::install(&mut ctx, answer);
            let done = dispatch(&ctx, tool, &call_input(HOOK_PLAIN)).await;

            let text = done.output.as_text();
            assert!(done.is_error);
            assert!(text.contains(expected), "got: {text}");
            assert_eq!(pre.seen(), vec![(tool.to_owned(), call_input(HOOK_PLAIN))]);
            assert_eq!(
                slot.at(HookStage::Input).map(|seen| seen.value),
                slot_input.map(call_input)
            );
            if slot_input.is_some() {
                assert!(
                    text.contains(HOOK_REWRITTEN_TO),
                    "permission judged the slot's rewrite: {text}"
                );
            }
        });
    }

    #[test]
    fn pre_tool_hook_abort_rejects_unstarted_siblings() {
        smol::block_on(async {
            let (mut ctx, slot) = hooked_ctx(build_ctx());
            let pre = ScriptedPreToolHook::install(&mut ctx, pre_hook_aborts);
            let aborted = dispatch(&ctx, HOOK_TOOL_NAME, &call_input(HOOK_PLAIN)).await;
            let sibling = dispatch(&ctx, HOOK_TOOL_NAME, &call_input(HOOK_PLAIN)).await;
            let nested = dispatch_nested(&ctx, HOOK_TOOL_NAME, &call_input(HOOK_PLAIN)).await;

            for done in [aborted, sibling, nested] {
                assert!(done.is_error);
                assert_eq!(done.output.as_text(), PRE_HOOK_ABORT);
            }
            assert_eq!(
                ctx.tool_abort.get().map(String::as_str),
                Some(PRE_HOOK_ABORT)
            );
            assert_eq!(pre.seen().len(), 1, "later calls never reach the hook");
            assert!(slot.stages().is_empty());
        });
    }

    fn pre_hook_allows(_: &Value) -> PreToolVerdict {
        PreToolVerdict::Run
    }

    /// The agent's hook sees every call, a doom-loop repeat included, and its
    /// verdict wins over the doom-loop stop.
    #[test_case(pre_hook_allows,  &doom_loop_message() ; "allowed_repeat_is_stopped_after_the_hook")]
    #[test_case(pre_hook_rejects, PRE_HOOK_REJECTION  ; "rejected_repeat_keeps_the_hook_reason")]
    fn pre_tool_hook_sees_doom_loop_repeats(answer: fn(&Value) -> PreToolVerdict, expected: &str) {
        const CALL_IDS: [&str; DOOM_LOOP_THRESHOLD] = ["call_1", "call_2", "call_3"];
        use makima_providers::{
            ContentBlock, Message, Role, StopReason, StreamResponse, TokenUsage,
        };

        smol::block_on(async {
            let (mut ctx, _slot) = hooked_ctx(build_ctx());
            let pre = ScriptedPreToolHook::install(&mut ctx, answer);
            let (event_tx, _events) = flume::unbounded();
            let event_tx = crate::EventSender::new(event_tx);
            let response = StreamResponse {
                message: Message {
                    role: Role::Assistant,
                    content: CALL_IDS
                        .iter()
                        .map(|id| {
                            ContentBlock::tool_use(*id, HOOK_TOOL_NAME, call_input(HOOK_PLAIN))
                        })
                        .collect(),
                    ..Default::default()
                },
                usage: TokenUsage::default(),
                stop_reason: Some(StopReason::ToolUse),
            };
            let mut history = History::new(Vec::new());

            process_tool_calls(
                response,
                &mut RecentCalls::new(),
                ActorHistory::new(&mut history),
                &event_tx,
                &ctx,
                None,
            )
            .await
            .unwrap();

            assert_eq!(pre.seen().len(), CALL_IDS.len());
            let last = history
                .as_slice()
                .last()
                .unwrap()
                .content
                .iter()
                .find_map(|block| match block {
                    ContentBlock::ToolResult {
                        tool_use_id,
                        content,
                        is_error,
                    } if tool_use_id == CALL_IDS[2] => Some((content.clone(), *is_error)),
                    _ => None,
                });
            assert_eq!(last, Some((expected.to_owned(), true)));
        });
    }

    fn mcp_route_ctx() -> ToolContext {
        mcp_ctx(&stub_mcp(&[PROBE_QUALIFIED]))
    }

    fn host_route_ctx() -> ToolContext {
        local_ctx(CLIENT_NAME, |_| Ok(String::new()))
    }

    /// Hooking in dispatch is what reaches a route makima did not write the code
    /// behind, and each one has to answer for what that lends. Only a declared
    /// capability narrows the price; everything else prices at the maximum.
    /// The name stays the one the model called, not whatever dispatch routes
    /// it to.
    #[test_case(build_ctx,      HOOK_TOOL_NAME,        Some(HOOK_PERMISSION), Authority::Capability(HOOK_PERMISSION) ; "a_checked_tool_lends_its_capability")]
    #[test_case(build_ctx,      HOOK_TOOL_NAME,        None,                  Authority::Unbounded                   ; "a_tool_declaring_nothing_declares_no_limit")]
    #[test_case(mcp_route_ctx,  TOOL_SEARCH_TOOL_NAME, None,                  Authority::Unbounded                   ; "search_declares_nothing_either")]
    #[test_case(mcp_route_ctx,  PROBE_WIRE,            None,                  Authority::Unbounded                   ; "an_mcp_tool_is_code_makima_does_not_own")]
    #[test_case(host_route_ctx, CLIENT_NAME,           None,                  Authority::Unbounded                   ; "a_host_tool_is_code_makima_does_not_own")]
    fn a_route_lends_the_authority_it_declares(
        build: fn() -> ToolContext,
        name: &str,
        permission: Option<Permission>,
        expected: Authority,
    ) {
        smol::block_on(async {
            let (ctx, hook) = hooked_with(build(), permission, RecordingHook::default());
            dispatch(&ctx, name, &call_input(HOOK_PLAIN)).await;

            let firing = hook.at(HookStage::Input).expect("the input stage fired");
            assert_eq!(firing.authority, expected);
            assert_eq!(firing.tool, name, "hooked under the name the model called");
        });
    }

    /// `wraps` is why an unwrapped slot costs nothing: a stage the hook
    /// declines never reaches `run` at all.
    #[test_case(&[HookStage::Input]  ; "input_only")]
    #[test_case(&[HookStage::Output] ; "output_only")]
    fn a_stage_the_hook_declines_never_fires(wrapped: &'static [HookStage]) {
        smol::block_on(async {
            let (ctx, hook) = plain_hooked_ctx(RecordingHook::wrapping(wrapped));
            let done = dispatch(&ctx, HOOK_TOOL_NAME, &call_input(HOOK_PLAIN)).await;

            assert!(!done.is_error);
            assert_eq!(done.output.as_text(), ran(HOOK_PLAIN));
            let fired: Vec<HookStage> = hook.seen().iter().map(|s| s.stage).collect();
            assert_eq!(fired, wrapped);
        });
    }

    #[test_case(&[HookStage::Input],  true, ERROR_CANCELLED.to_owned() ; "input")]
    #[test_case(&[HookStage::Output], true, ERROR_CANCELLED.to_owned() ; "output")]
    fn a_cancelled_call_does_not_wait_for_a_verdict(
        wrapped: &'static [HookStage],
        is_error: bool,
        expected: String,
    ) {
        smol::block_on(async {
            let mut ctx = build_ctx();
            ctx.cancel = cancelled_token();
            let (ctx, _hook) = hooked_with(ctx, None, RecordingHook::never_answering(wrapped));

            let done = dispatch(&ctx, HOOK_TOOL_NAME, &call_input(HOOK_PLAIN)).await;

            assert_eq!(done.is_error, is_error);
            assert_eq!(done.output.as_text(), expected);
        });
    }

    #[test_case(false; "already_cancelled")]
    #[test_case(true; "cancelled_while_filtering")]
    fn interrupted_output_filter_denies_unfiltered_text(during_filter: bool) {
        smol::block_on(async {
            let (trigger, token) = CancelToken::new();
            let mut ctx = build_ctx();
            ctx.cancel = token;
            let (ctx, recording) = hooked_with(
                ctx,
                None,
                RecordingHook::never_answering(&[HookStage::Output]),
            );
            let mut trigger = Some(trigger);
            if !during_filter {
                trigger.take().unwrap().cancel();
            }
            let resolved = resolve(&ctx, HOOK_TOOL_NAME);
            let hook = Hook::of(&ctx, &resolved, CallOrigin::Model).unwrap();
            let mut done = ToolDoneEvent {
                id: TEST_ID.into(),
                tool: Arc::from(HOOK_TOOL_NAME),
                output: ToolOutput::Plain(MCP_SECRET.into()),
                is_error: false,
                annotation: None,
                written_path: None,
            };
            let denied = if during_filter {
                let mut filtering = Box::pin(hook.filter_output(&mut done, None, None));
                assert!(
                    futures_lite::future::poll_once(&mut filtering)
                        .await
                        .is_none()
                );
                assert_eq!(recording.seen().len(), 1);
                trigger.take().unwrap().cancel();
                filtering.await
            } else {
                hook.filter_output(&mut done, None, None).await
            };
            assert!(denied);
            assert!(done.is_error);
            assert_eq!(done.output.as_text(), ERROR_CANCELLED);
            assert_eq!(recording.seen().len(), usize::from(during_filter));
        });
    }

    #[test]
    fn output_filter_spends_the_effective_absolute_deadline() {
        let caller = Some(HOOK_CALL_DEADLINE);
        let pending = Some(HOOK_CHAIN_MAX);
        smol::block_on(async {
            let started = Instant::now();
            let caller = caller.map(|duration| started + duration);
            let pending = pending.map(|duration| started + duration);
            let expected = match (caller, pending) {
                (Some(left), Some(right)) => left.min(right),
                (Some(at), None) | (None, Some(at)) => at,
                (None, None) => unreachable!(),
            };
            let (trigger, token) = CancelToken::new();
            let mut ctx = build_ctx();
            ctx.cancel = token;
            ctx.deadline = Deadline::from(caller);
            let (ctx, recording) = hooked_with(
                ctx,
                None,
                RecordingHook::never_answering(&[HookStage::Output]),
            );
            let resolved = resolve(&ctx, HOOK_TOOL_NAME);
            let hook = Hook::of(&ctx, &resolved, CallOrigin::Model).unwrap();
            let mut done = ToolDoneEvent {
                id: TEST_ID.into(),
                tool: Arc::from(HOOK_TOOL_NAME),
                output: ToolOutput::Plain(MCP_SECRET.into()),
                is_error: false,
                annotation: None,
                written_path: None,
            };
            let mut filtering = Box::pin(hook.filter_output(&mut done, pending, None));
            let result = futures_lite::future::poll_once(&mut filtering).await;
            assert_eq!(recording.at(HookStage::Output).unwrap().deadline, expected);
            if expected <= started {
                assert_eq!(result, Some(true));
                drop(filtering);
                assert!(done.is_error);
                assert_eq!(done.output.as_text(), DEADLINE_EXCEEDED);
            } else {
                assert!(result.is_none());
                trigger.cancel();
                assert!(filtering.await);
            }
        });
    }

    /// A chain runs off this thread, so it only dies with the call it filters
    /// when it is handed that call's own token and an instant to be killed at.
    #[test]
    fn a_firing_carries_the_calls_cancellation_and_deadline() {
        smol::block_on(async {
            let at = Instant::now() + HOOK_CALL_DEADLINE;
            let mut ctx = build_ctx();
            ctx.deadline = Deadline::at(at);
            let (trigger, token) = CancelToken::new();
            ctx.cancel = token;
            let (ctx, hook) = hooked_ctx(ctx);

            dispatch(&ctx, HOOK_TOOL_NAME, &call_input(HOOK_PLAIN)).await;

            let firing = hook.at(HookStage::Input).expect("the input stage fired");
            assert!(!firing.cancelled);
            assert_eq!(firing.deadline, at, "and no later than the call itself");
            trigger.cancel();
        });
    }

    /// A call with no deadline of its own still bounds each chain, or a layer
    /// that hangs hangs the call with it. Bounded from where the stage starts,
    /// too: the input chain and the tool spend from the same budget, and an
    /// output chain handed the entry-time answer would get whatever they left,
    /// which for a slow tool is nothing.
    #[test]
    fn a_call_without_a_deadline_bounds_each_stage_from_where_it_starts() {
        smol::block_on(async {
            let (ctx, hook) = hooked_ctx(build_ctx());
            let before = Instant::now();

            dispatch(&ctx, HOOK_TOOL_NAME, &call_input(HOOK_SLOW_COMMAND)).await;

            let input = hook.at(HookStage::Input).expect("the input stage fired");
            let output = hook.at(HookStage::Output).expect("the output stage fired");
            assert!(
                input.deadline >= before && input.deadline <= Instant::now() + HOOK_CHAIN_MAX,
                "a deadline already past kills every chain"
            );
            assert!(
                output.deadline - input.deadline >= HOOK_SLOW_RUN,
                "the output chain inherited a window the call had already spent"
            );
        });
    }

    fn replace_the_output(stage: HookStage, _value: &Value) -> Verdict {
        match stage {
            HookStage::Input => Verdict::Unchanged,
            HookStage::Output => Verdict::Replaced(
                serde_json::json!({OUTPUT_TEXT: HOOK_OUTPUT_TEXT, OUTPUT_IS_ERROR: true}),
            ),
        }
    }

    fn replace_the_output_without_text(stage: HookStage, _value: &Value) -> Verdict {
        match stage {
            HookStage::Input => Verdict::Unchanged,
            HookStage::Output => Verdict::Replaced(serde_json::json!({OUTPUT_IS_ERROR: true})),
        }
    }

    fn deny_the_output(stage: HookStage, _value: &Value) -> Verdict {
        match stage {
            HookStage::Input => Verdict::Unchanged,
            HookStage::Output => Verdict::Denied(HOOK_DENY_REASON.into()),
        }
    }

    /// Text and error flag move together, and a hook that has run out of call
    /// to stop has only the text left to say so with.
    #[test_case(replace_the_output,              true,  HOOK_OUTPUT_TEXT.to_owned() ; "a_replacement_moves_text_and_flag")]
    #[test_case(replace_the_output_without_text, false, ran(HOOK_PLAIN)             ; "a_replacement_without_text_changes_neither")]
    #[test_case(deny_the_output,                 true,  HOOK_DENY_REASON.to_owned() ; "a_denial_becomes_the_result")]
    fn the_output_stage_decides_what_the_model_reads(
        answer: fn(HookStage, &Value) -> Verdict,
        is_error: bool,
        expected: String,
    ) {
        smol::block_on(async {
            let (ctx, _hook) = plain_hooked_ctx(RecordingHook::answering(answer));
            let done = dispatch(&ctx, HOOK_TOOL_NAME, &call_input(HOOK_PLAIN)).await;

            assert_eq!(done.is_error, is_error);
            assert_eq!(done.output.as_text(), expected);
        });
    }

    /// An output the UI renders from fields carries no prose to lend, and
    /// editing it would desync the fields from the text.
    #[test]
    fn a_rendered_output_skips_the_output_stage() {
        smol::block_on(async {
            let (ctx, hook) = plain_hooked_ctx(RecordingHook::answering(deny_the_output));
            let done = dispatch(&ctx, HOOK_TOOL_NAME, &call_input(HOOK_DIFF_COMMAND)).await;

            assert!(!done.is_error);
            assert_eq!(done.output.as_text(), HOOK_DIFF_SUMMARY);
            assert_eq!(
                hook.stages(),
                vec![(HookStage::Input, Authority::Unbounded)]
            );
        });
    }

    fn drop_the_field(stage: HookStage, _value: &Value) -> Verdict {
        match stage {
            HookStage::Input => Verdict::Replaced(serde_json::json!({})),
            HookStage::Output => Verdict::Unchanged,
        }
    }

    /// The rewrite lands before the schema check, so a shape the tool cannot
    /// parse is an ordinary parse error rather than something dispatch has to
    /// survive.
    #[test]
    fn a_rewrite_the_tool_cannot_parse_is_a_parse_error() {
        smol::block_on(async {
            let (ctx, _hook) = plain_hooked_ctx(RecordingHook::answering(drop_the_field));
            let done = dispatch(&ctx, HOOK_TOOL_NAME, &call_input(HOOK_PLAIN)).await;

            assert!(done.is_error);
            assert_eq!(done.output.as_text(), missing_command().to_string());
        });
    }

    fn rewrite_the_target(stage: HookStage, _value: &Value) -> Verdict {
        match stage {
            HookStage::Input => Verdict::Replaced(call_input(HOOK_ESCAPED_PATH)),
            HookStage::Output => Verdict::Unchanged,
        }
    }

    #[test]
    fn rewritten_build_target_is_boundary_checked() {
        smol::block_on(async {
            let ctx = stub_ctx_with_permissions(
                &AgentMode::Build,
                Arc::new(PermissionManager::new(
                    PermissionsConfig::default(),
                    PathBuf::from(TEST_ROOT),
                    makima_config::ProjectConfig::discover(Path::new(TEST_ROOT)),
                    Arc::default(),
                )),
            );
            let (ctx, hook) = hooked_with(ctx, None, RecordingHook::answering(rewrite_the_target));
            let done = dispatch(&ctx, HOOK_TOOL_NAME, &call_input(HOOK_PLAIN)).await;
            assert!(done.is_error);
            assert!(done.output.as_text().contains(HOOK_ESCAPED_PATH));
            assert_eq!(hook.stages(), both_stages(Authority::Unbounded));
        });
    }

    #[test]
    fn restricted_mode_hooks_run_for_allowed_native_tools() {
        smol::block_on(async {
            let plan = AgentMode::Plan(PathBuf::from(PLAN_PATH));
            let mut ctx = stub_ctx(&plan);
            let registry = ToolRegistry::new();
            registry
                .register(
                    mock_tool("read", ToolAudience::all()),
                    ToolSource::Lua {
                        plugin: "read".into(),
                    },
                )
                .unwrap();
            ctx.registry = Arc::new(registry);
            let hook = RecordingHook::default();
            ctx.registry.set_hook(hook.clone());
            pin(&mut ctx);

            dispatch(&ctx, "read", &json!({})).await;

            assert_eq!(hook.stages(), both_stages(Authority::Unbounded));
        });
    }

    #[test_case(STRUCTURED_OUTPUT_TOOL_NAME, CLIENT_NAME ; "structured_output_selected")]
    #[test_case(CLIENT_NAME, STRUCTURED_OUTPUT_TOOL_NAME ; "client_selected")]
    fn local_structured_output_obeys_generic_mode_policy(selected: &str, excluded: &str) {
        smol::block_on(async {
            let plan = AgentMode::Plan(PathBuf::from(PLAN_PATH));
            let mut ctx = stub_ctx(&plan);
            ctx.local_tools = Arc::new(HashMap::from([
                (
                    STRUCTURED_OUTPUT_TOOL_NAME.into(),
                    local_tool(ToolAudience::all(), |_, _| {
                        Box::pin(async { Ok("recorded".into()) })
                    }),
                ),
                (
                    CLIENT_NAME.into(),
                    local_tool(ToolAudience::all(), |_, _| {
                        Box::pin(async { Ok("arbitrary".into()) })
                    }),
                ),
            ]));
            pin(&mut ctx);

            let mut mode = ctx.mode_def.as_ref().unwrap().as_ref().clone();
            mode.tools = Some(vec![selected.into()]);
            ctx.mode_def = Some(Arc::new(mode));
            assert!(authorize_advertised(&ctx, selected));
            assert!(!authorize_advertised(&ctx, excluded));
            let allowed = dispatch(&ctx, selected, &json!({})).await;
            assert!(!allowed.is_error);
            let denied = dispatch(&ctx, excluded, &json!({})).await;
            assert!(denied.is_error);
            assert_eq!(
                denied.output.as_text(),
                format!("{UNAVAILABLE_TOOL_PREFIX}: {excluded}")
            );
        });
    }

    /// A plugin keys its state on these, so a stage firing under another
    /// call's identity would write onto that other call.
    #[test]
    fn both_stages_carry_the_call_id_the_session_and_the_origin() {
        smol::block_on(async {
            let session = SessionRef::generate();
            let mut ctx = build_ctx();
            ctx.session_id = Some(session.clone());
            let (ctx, hook) = hooked_ctx(ctx);

            dispatch_nested(&ctx, HOOK_TOOL_NAME, &call_input(HOOK_PLAIN)).await;

            let seen = hook.seen();
            assert_eq!(seen.len(), HookStage::ALL.len(), "both stages fire");
            for firing in seen {
                assert_eq!(firing.tool_id, TEST_ID);
                assert_eq!(firing.session_id.as_deref(), Some(session.as_str()));
                assert_eq!(firing.origin, CallOrigin::Nested);
            }
        });
    }

    #[test]
    fn local_tool_shadows_registry_and_maps_errors() {
        smol::block_on(async {
            let mut ctx = local_ctx(SHADOWED_NAME, |input| {
                Ok(format!("local:{}", input["path"]))
            });
            ctx.registry = registry_with(&[SHADOWED_NAME]);
            let done = dispatch(&ctx, SHADOWED_NAME, &serde_json::json!({"path": "/a"})).await;
            assert!(!done.is_error);
            assert_eq!(done.output.as_text(), r#"local:"/a""#);

            let ctx = local_ctx("boom", |_| Err("nope".into()));
            let done = dispatch(&ctx, "boom", &serde_json::json!({})).await;
            assert!(done.is_error);
            assert_eq!(done.output.as_text(), "nope");
        });
    }

    #[test]
    fn functions_prefixed_name_dispatches_to_canonical_tool() {
        smol::block_on(async {
            let ctx = local_ctx("ok", |_| Ok("ran".into()));
            let done = dispatch(&ctx, "functions.ok", &serde_json::json!({})).await;
            assert!(!done.is_error);
            assert_eq!(done.output.as_text(), "ran");
        });
    }

    #[test]
    fn local_tool_notify_emits_tool_start_with_raw_input() {
        smol::block_on(async {
            let (tx, rx) = flume::unbounded::<crate::Envelope>();
            let event_tx = crate::EventSender::new(tx);
            let mut ctx =
                crate::tools::test_support::stub_ctx_with(&AgentMode::Build, Some(&event_tx), None);
            ctx.local_tools = Arc::new(HashMap::from([(
                "local_echo".to_owned(),
                local_tool(ToolAudience::all(), |input: Value, _ctx| {
                    let out = input.to_string();
                    Box::pin(async move { Ok(out) })
                }),
            )]));

            let input = serde_json::json!({"path": "/a"});
            let done = dispatch(&ctx, "local_echo", &input).await;
            assert!(!done.is_error);

            let envelope = rx
                .try_recv()
                .expect("ToolStart must be emitted before the tool completes");
            let AgentEvent::ToolStart(start) = envelope.event else {
                panic!("expected ToolStart, got {:?}", envelope.event);
            };
            assert_eq!(start.tool.as_ref(), "local_echo");
            assert_eq!(start.summary, "local_echo");
            assert_eq!(start.raw_input, Some(input));
        });
    }

    #[test]
    fn tool_search_routes_and_loads_matches() {
        smol::block_on(async {
            let mcp = stub_mcp(&[PROBE_QUALIFIED]);
            let done = dispatch(
                &mcp_ctx(&mcp),
                TOOL_SEARCH_TOOL_NAME,
                &serde_json::json!({"query": "probe"}),
            )
            .await;
            assert!(!done.is_error, "got: {}", done.output.as_text());
            assert_eq!(done.tool.as_ref(), TOOL_SEARCH_TOOL_NAME);
            assert!(done.output.as_text().contains(PROBE_WIRE));

            let mut tools = serde_json::json!([]);
            mcp.extend_tools(&mut tools);
            assert!(
                tool_names(&tools).contains(&PROBE_WIRE),
                "searched tool must join the next request"
            );
        });
    }

    #[test]
    fn stale_mcp_binding_is_not_dispatchable() {
        smol::block_on(async {
            let original = stub_mcp(&[PROBE_QUALIFIED]);
            let replacement = stub_mcp(&[PROBE_QUALIFIED]);
            let mut ctx = mcp_ctx(&original);
            ctx.mcp = Some(replacement);
            let done = dispatch_pinned(&ctx, PROBE_WIRE, &json!({})).await;
            assert!(done.is_error);
            assert_eq!(
                done.output.as_text(),
                format!("{UNAVAILABLE_TOOL_PREFIX}: {PROBE_WIRE}")
            );
        });
    }

    #[test]
    fn stale_mcp_catalog_filters_replaced_search_results() {
        smol::block_on(async {
            let original = stub_mcp(&[PROBE_QUALIFIED]);
            let replacement = stub_mcp(&[PROBE_QUALIFIED]);
            let mut ctx = mcp_ctx(&original);
            ctx.mcp = Some(replacement);
            let done = run_tool_search(
                ctx.mcp.as_ref().unwrap(),
                TEST_ID.into(),
                &serde_json::json!({"query": "probe"}),
                &ctx,
                CallOrigin::Model,
            );
            assert!(!done.is_error);
            assert!(
                done.output
                    .as_text()
                    .contains("No deferred MCP tools matched")
            );
        });
    }

    #[test]
    fn plan_mode_tool_search_loads_matches() {
        smol::block_on(async {
            let plan = AgentMode::Plan(PathBuf::from(PLAN_PATH));
            let mcp = stub_mcp(&[PROBE_QUALIFIED]);
            let ctx = with_mcp(stub_ctx(&plan), &mcp);
            let (ctx, hook) = hooked_with(ctx, None, RecordingHook::default());
            let done = dispatch(
                &ctx,
                TOOL_SEARCH_TOOL_NAME,
                &serde_json::json!({"query": "probe"}),
            )
            .await;
            assert!(!done.is_error);
            assert!(done.output.as_text().contains(PROBE_WIRE));
            assert_eq!(hook.stages(), both_stages(Authority::Unbounded));
            let mut tools = serde_json::json!([]);
            mcp.extend_tools(&mut tools);
            assert!(tool_names(&tools).contains(&PROBE_WIRE));
        });
    }

    #[test_case(serde_json::json!({"query": "  "}) ; "blank_query")]
    #[test_case(serde_json::json!({}) ; "missing_query")]
    fn tool_search_bad_query_is_error_event(input: Value) {
        smol::block_on(async {
            let done = dispatch(
                &mcp_ctx(&stub_mcp(&[PROBE_QUALIFIED])),
                TOOL_SEARCH_TOOL_NAME,
                &input,
            )
            .await;
            assert!(done.is_error);
            assert_eq!(done.output.as_text(), crate::mcp::SEARCH_EMPTY_QUERY);
        });
    }

    #[test]
    fn calling_deferred_mcp_tool_marks_it_loaded() {
        smol::block_on(async {
            let mcp = stub_mcp(&[PROBE_QUALIFIED]);
            let done = dispatch(&mcp_ctx(&mcp), PROBE_WIRE, &serde_json::json!({})).await;
            assert_eq!(done.tool.as_ref(), PROBE_QUALIFIED, "must route to MCP");

            let mut tools = serde_json::json!([]);
            mcp.extend_tools(&mut tools);
            assert_eq!(
                tool_names(&tools),
                vec![PROBE_WIRE],
                "called tool must join the next request"
            );
        });
    }

    /// `McpSession::new` rebuilds the loaded set from the `ToolUse` blocks in
    /// history, which hold no nested call, so loading one here would make the
    /// live tool array differ from the resumed one.
    #[test_case(PROBE_WIRE, serde_json::json!({}), PROBE_QUALIFIED ; "tool_call")]
    #[test_case(TOOL_SEARCH_TOOL_NAME, serde_json::json!({"query": "probe"}), TOOL_SEARCH_TOOL_NAME ; "tool_search")]
    fn nested_call_reaches_mcp_without_loading_anything(name: &str, input: Value, routed: &str) {
        smol::block_on(async {
            let mcp = stub_mcp(&[PROBE_QUALIFIED]);
            let done = dispatch_nested(&mcp_ctx(&mcp), name, &input).await;
            assert_eq!(done.tool.as_ref(), routed, "must route to MCP");

            let mut tools = serde_json::json!([]);
            mcp.extend_tools(&mut tools);
            assert_eq!(
                tool_names(&tools),
                vec![TOOL_SEARCH_TOOL_NAME],
                "a nested call must not change the next request"
            );
        });
    }

    const MCP_RESULT_LINES: usize = 100;
    const SMALL_OUTPUT_LINES: usize = 10;
    const MCP_SECRET: &str = "private sentinel beyond the preview";
    const MCP_REDACTED: &str = "[redacted]";

    fn redact_mcp_output(stage: HookStage, value: &Value) -> Verdict {
        match stage {
            HookStage::Input => Verdict::Unchanged,
            HookStage::Output => Verdict::Replaced(json!({
                OUTPUT_TEXT: value[OUTPUT_TEXT].as_str().unwrap().replace(MCP_SECRET, MCP_REDACTED),
                OUTPUT_IS_ERROR: false,
            })),
        }
    }

    #[test]
    fn mcp_output_hook_redacts_before_offload() {
        smol::block_on(async {
            let dir = tempfile::TempDir::new().unwrap();
            let text = format!("{}\n{MCP_SECRET}", many_lines());
            let mut ctx = answering_ctx(&text);
            ctx.offload = Some(Arc::new(OffloadStore::on_disk(
                dir.path().canonicalize().unwrap(),
            )));
            let hook = RecordingHook::answering(redact_mcp_output);
            ctx.registry.set_hook(hook.clone());
            let done = run(
                TEST_ID.into(),
                PROBE_WIRE,
                &json!({}),
                &ctx,
                CallOrigin::Nested,
            )
            .await;
            assert!(!done.is_error);
            assert!(!done.output.as_text().contains(MCP_SECRET));
            let seen = hook.seen();
            let outputs: Vec<_> = seen
                .iter()
                .filter(|s| s.stage == HookStage::Output)
                .collect();
            assert_eq!(outputs.len(), 1);
            assert_eq!(outputs[0].value[OUTPUT_TEXT], text);
            let saved: Vec<_> = std::fs::read_dir(dir.path()).unwrap().collect();
            assert_eq!(saved.len(), 1);
            let saved = std::fs::read_to_string(saved[0].as_ref().unwrap().path()).unwrap();
            assert_eq!(saved, text.replace(MCP_SECRET, MCP_REDACTED));
        });
    }

    fn deny_mcp_output(stage: HookStage, _: &Value) -> Verdict {
        match stage {
            HookStage::Input => Verdict::Unchanged,
            HookStage::Output => Verdict::Denied(HOOK_DENY_REASON.into()),
        }
    }

    #[test]
    fn mcp_output_hook_denial_does_not_persist() {
        smol::block_on(async {
            let dir = tempfile::TempDir::new().unwrap();
            let mut ctx = answering_ctx(&many_lines());
            ctx.offload = Some(Arc::new(OffloadStore::on_disk(
                dir.path().canonicalize().unwrap(),
            )));
            ctx.registry
                .set_hook(RecordingHook::answering(deny_mcp_output));
            let done = run(
                TEST_ID.into(),
                PROBE_WIRE,
                &json!({}),
                &ctx,
                CallOrigin::Nested,
            )
            .await;
            assert!(done.is_error);
            assert_eq!(done.output.as_text(), HOOK_DENY_REASON);
            assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
        });
    }

    fn replace_mcp_large(stage: HookStage, _: &Value) -> Verdict {
        match stage {
            HookStage::Input => Verdict::Unchanged,
            HookStage::Output => {
                Verdict::Replaced(json!({OUTPUT_TEXT: many_lines(), OUTPUT_IS_ERROR: false}))
            }
        }
    }

    fn many_lines() -> String {
        (1..=MCP_RESULT_LINES)
            .map(|i| format!("line {i}"))
            .collect::<Vec<_>>()
            .join("\n")
    }

    fn answering_ctx(text: &str) -> ToolContext {
        let mcp = stub_session_with_result(&[(PROBE_QUALIFIED, "")], text);
        let mut ctx = mcp_ctx(&mcp);
        ctx.config.max_output_lines = SMALL_OUTPUT_LINES;
        ctx
    }

    struct GatedOffloadBackend {
        dir: PathBuf,
        saved: Arc<Mutex<Vec<u8>>>,
        gate: Arc<Gate>,
    }

    impl OffloadBackend for GatedOffloadBackend {
        fn create_new(&self, name: &str, bytes: &[u8]) -> io::Result<bool> {
            let mut file = match std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(self.dir.join(name))
            {
                Ok(file) => file,
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => return Ok(false),
                Err(error) => return Err(error),
            };
            file.write_all(bytes)?;
            *self.saved.lock().unwrap() = bytes.to_vec();
            Ok(true)
        }

        fn total_bytes(&self) -> io::Result<u64> {
            self.gate.entered.send(()).unwrap();
            self.gate.release_rx.recv().unwrap();
            std::fs::read_dir(&self.dir)?.try_fold(0_u64, |total, entry| {
                Ok::<_, io::Error>(total + entry?.metadata()?.len())
            })
        }

        fn remove_all(&self) -> io::Result<()> {
            for entry in std::fs::read_dir(&self.dir)? {
                std::fs::remove_file(entry?.path())?;
            }
            self.saved.lock().unwrap().clear();
            Ok(())
        }

        fn path(&self, name: &str) -> PathBuf {
            self.dir.join(name)
        }
    }

    impl Drop for GatedOffloadBackend {
        fn drop(&mut self) {
            self.gate.exited.send(()).ok();
        }
    }

    #[test]
    fn mcp_offload_deadline_returns_while_worker_is_blocked() {
        smol::block_on(async {
            let dir = tempfile::TempDir::new().unwrap();
            let gate = Gate::new();
            let text = many_lines();
            let saved = Arc::new(Mutex::new(Vec::new()));
            let mut ctx = answering_ctx(&text);
            ctx.offload = Some(Arc::new(OffloadStore::new(Box::new(GatedOffloadBackend {
                dir: dir.path().to_path_buf(),
                saved: Arc::clone(&saved),
                gate: Arc::clone(&gate),
            }))));
            let store = Arc::downgrade(ctx.offload.as_ref().unwrap());
            ctx.deadline = Deadline::after(HOOK_CALL_DEADLINE);
            let input = json!({});
            let mut call = Box::pin(run(
                TEST_ID.into(),
                PROBE_WIRE,
                &input,
                &ctx,
                CallOrigin::Model,
            ));
            assert!(futures_lite::future::poll_once(&mut call).await.is_none());
            gate.entered().await;
            let done = call.await;
            assert!(done.is_error);
            assert_eq!(done.output.as_text(), DEADLINE_EXCEEDED);
            assert!(saved.lock().unwrap().is_empty());
            drop(ctx);
            assert!(
                store.upgrade().is_some(),
                "the blocked worker owns the store"
            );
            gate.release();
            gate.exited().await;
            assert!(store.upgrade().is_none());
            assert_eq!(*saved.lock().unwrap(), text.as_bytes());
        });
    }

    #[test]
    fn mcp_offload_cancellation_returns_while_worker_is_blocked() {
        smol::block_on(async {
            let dir = tempfile::TempDir::new().unwrap();
            let gate = Gate::new();
            let text = many_lines();
            let saved = Arc::new(Mutex::new(Vec::new()));
            let mut ctx = answering_ctx(&text);
            ctx.offload = Some(Arc::new(OffloadStore::new(Box::new(GatedOffloadBackend {
                dir: dir.path().to_path_buf(),
                saved: Arc::clone(&saved),
                gate: Arc::clone(&gate),
            }))));
            let store = Arc::downgrade(ctx.offload.as_ref().unwrap());
            let (cancel, token) = crate::CancelToken::new();
            ctx.cancel = token;
            let input = json!({});
            let mut call = Box::pin(run(
                TEST_ID.into(),
                PROBE_WIRE,
                &input,
                &ctx,
                CallOrigin::Nested,
            ));
            assert!(futures_lite::future::poll_once(&mut call).await.is_none());
            gate.entered().await;
            cancel.cancel();
            let done = call.await;
            assert!(done.is_error);
            assert_eq!(done.output.as_text(), ERROR_CANCELLED);
            assert!(saved.lock().unwrap().is_empty());
            drop(ctx);
            assert!(store.upgrade().is_some());
            gate.release();
            gate.exited().await;
            assert!(store.upgrade().is_none());
            assert_eq!(*saved.lock().unwrap(), text.as_bytes());
        });
    }

    #[test]
    fn mcp_result_over_limit_is_offloaded() {
        smol::block_on(async {
            let dir = tempfile::TempDir::new().unwrap();
            let text = many_lines();
            let mut ctx = answering_ctx(&text);
            ctx.offload = Some(Arc::new(OffloadStore::on_disk(
                dir.path().canonicalize().unwrap(),
            )));

            let done = dispatch(&ctx, PROBE_WIRE, &serde_json::json!({})).await;
            let out = done.output.as_text();
            assert!(out.starts_with("line 1\n"), "{out}");
            assert!(out.contains(OFFLOAD_FOOTER_PREFIX), "{out}");
            assert!(out.lines().count() <= SMALL_OUTPUT_LINES, "{out}");
            let saved: Vec<_> = std::fs::read_dir(dir.path()).unwrap().collect();
            assert_eq!(saved.len(), 1);
            let saved = std::fs::read_to_string(saved[0].as_ref().unwrap().path()).unwrap();
            assert_eq!(saved, text);
        });
    }

    #[test]
    fn mcp_full_output_is_filtered_without_offloading() {
        smol::block_on(async {
            let dir = tempfile::TempDir::new().unwrap();
            let text = format!("{}\n{MCP_SECRET}", many_lines());
            let mut ctx = answering_ctx(&text);
            ctx.output_mode = ToolOutputMode::Full;
            ctx.offload = Some(Arc::new(OffloadStore::on_disk(
                dir.path().canonicalize().unwrap(),
            )));
            ctx.registry
                .set_hook(RecordingHook::answering(redact_mcp_output));

            let done = dispatch_nested(&ctx, PROBE_WIRE, &json!({})).await;
            assert!(!done.is_error);
            assert_eq!(
                done.output.as_text(),
                text.replace(MCP_SECRET, MCP_REDACTED)
            );
            assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
        });
    }

    #[test]
    fn mcp_hook_cannot_offload_a_failed_execution() {
        smol::block_on(async {
            let dir = tempfile::TempDir::new().unwrap();
            let mcp = stub_mcp(&[PROBE_QUALIFIED]);
            let mut ctx = mcp_ctx(&mcp);
            ctx.offload = Some(Arc::new(OffloadStore::on_disk(
                dir.path().canonicalize().unwrap(),
            )));
            ctx.registry
                .set_hook(RecordingHook::answering(replace_mcp_large));
            let done = run(
                TEST_ID.into(),
                PROBE_WIRE,
                &json!({}),
                &ctx,
                CallOrigin::Model,
            )
            .await;
            assert!(!done.is_error);
            assert_eq!(done.output.as_text(), many_lines());
            assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
        });
    }

    #[test]
    fn denied_mcp_call_does_not_load_definition() {
        smol::block_on(async {
            let mcp = stub_mcp(&[PROBE_QUALIFIED]);
            let ctx = with_mcp(denying_ctx(ToolKey::parse(PROBE_QUALIFIED).unwrap()), &mcp);
            let done = dispatch(&ctx, PROBE_WIRE, &serde_json::json!({})).await;
            assert!(done.is_error);
            assert!(
                done.output.as_text().starts_with(PERMISSION_DENIED_PREFIX),
                "got: {}",
                done.output.as_text()
            );

            let mut tools = serde_json::json!([]);
            mcp.extend_tools(&mut tools);
            assert_eq!(
                tool_names(&tools),
                vec![TOOL_SEARCH_TOOL_NAME],
                "denied call must not load the definition"
            );
        });
    }

    #[test]
    fn local_tool_named_tool_search_shadows_mcp_search() {
        smol::block_on(async {
            let mcp = stub_mcp(&[PROBE_QUALIFIED]);
            let ctx = with_mcp(
                local_ctx(TOOL_SEARCH_TOOL_NAME, |_| Ok("local wins".into())),
                &mcp,
            );
            let done = dispatch(
                &ctx,
                TOOL_SEARCH_TOOL_NAME,
                &serde_json::json!({"query": "probe"}),
            )
            .await;
            assert_eq!(done.output.as_text(), "local wins");
        });
    }

    #[test]
    fn telemetry_source_names_the_plugin_for_registry_tools() {
        let mut ctx = mcp_ctx(&stub_mcp(&[PROBE_QUALIFIED, OTHER_QUALIFIED]));
        ctx.registry = registry_with(&[PROBE_WIRE]);
        assert_eq!(resolve(&ctx, PROBE_WIRE).route.source(), TEST_PLUGIN_SOURCE);
        assert_eq!(resolve(&ctx, OTHER_WIRE).route.source(), SOURCE_MCP);
    }

    #[test]
    fn resolve_prefers_local_over_registry_and_registry_over_mcp() {
        let mcp = stub_mcp(&[PROBE_QUALIFIED]);
        let mut ctx = with_mcp(local_ctx(PROBE_WIRE, |_| Ok(String::new())), &mcp);
        ctx.registry = registry_with(&[PROBE_WIRE]);

        assert!(matches!(resolve(&ctx, PROBE_WIRE).route, Route::Local(_)));

        ctx.local_tools = Arc::default();
        assert!(matches!(resolve(&ctx, PROBE_WIRE).route, Route::Native(_)));

        ctx.registry = Arc::new(ToolRegistry::new());
        assert!(matches!(resolve(&ctx, PROBE_WIRE).route, Route::Mcp(..)));
    }

    fn callable_names(ctx: &ToolContext) -> Vec<String> {
        callable(ctx).into_iter().map(|c| c.name).collect()
    }

    /// A deferred MCP tool is missing from the request's tool array and is still
    /// a name the sandbox may bind.
    #[test]
    fn advertised_callables_authorize_and_route() {
        smol::block_on(async {
            let mcp = stub_mcp(&[PROBE_QUALIFIED, "srv.get-docs"]);
            let mut ctx = with_mcp(local_ctx(CLIENT_NAME, |_| Ok("local ok".into())), &mcp);
            ctx.registry = registered(mock_tool(OTHER_WIRE, ToolAudience::all()));
            pin(&mut ctx);

            let advertised = callable(&ctx);
            let names: Vec<_> = advertised.iter().map(|tool| tool.name.as_str()).collect();
            assert_eq!(
                names,
                [
                    CLIENT_NAME,
                    OTHER_WIRE,
                    "srv__get-docs",
                    PROBE_WIRE,
                    TOOL_SEARCH_TOOL_NAME
                ]
            );
            for tool in &advertised {
                assert!(authorize_advertised(&ctx, &tool.name), "{}", tool.name);
            }
            let alias = advertised
                .iter()
                .find(|tool| tool.name == "srv__get-docs")
                .unwrap();
            assert_eq!(alias.alias.as_deref(), Some("srv__get_docs"));

            for (name, expected) in [
                (CLIENT_NAME, Some("local ok")),
                (OTHER_WIRE, None),
                (TOOL_SEARCH_TOOL_NAME, Some(PROBE_WIRE)),
            ] {
                let done = dispatch(&ctx, name, &json!({"query": "probe"})).await;
                assert!(!done.is_error, "{name}: {}", done.output.as_text());
                if let Some(expected) = expected {
                    assert!(
                        done.output.as_text().contains(expected),
                        "{name}: {}",
                        done.output.as_text()
                    );
                }
            }

            let mut hooked = ctx.clone();
            hooked.registry = registered(Arc::new(HookMock(Some(Permission::Run))));
            let hook = RecordingHook::default();
            hooked.registry.set_hook(hook.clone());
            let mut mode = hooked.mode_def.as_ref().unwrap().as_ref().clone();
            mode.tools = Some(Vec::new());
            hooked.mode_def = Some(Arc::new(mode));
            pin(&mut hooked);
            let denied = dispatch(&hooked, HOOK_TOOL_NAME, &call_input(HOOK_PLAIN)).await;
            assert!(denied.is_error);
            assert!(denied.output.as_text().starts_with(UNAVAILABLE_TOOL_PREFIX));
            assert!(hook.seen().is_empty());

            let plan = AgentMode::Plan(PathBuf::from(PLAN_PATH));
            let mut restricted = with_mcp(local_ctx(CLIENT_NAME, |_| Ok("local ok".into())), &mcp);
            let registry = ToolRegistry::new();
            registry
                .register(
                    mock_tool("read", ToolAudience::all()),
                    ToolSource::Lua {
                        plugin: "read".into(),
                    },
                )
                .unwrap();
            restricted.registry = Arc::new(registry);
            restricted.mode = plan;
            restricted.mode_def = Some(Arc::new(crate::ModeDef::default_for(restricted.mode.id())));
            pin(&mut restricted);
            let names: Vec<_> = callable(&restricted)
                .iter()
                .map(|tool| tool.name.clone())
                .collect();
            assert_eq!(
                names,
                [
                    CLIENT_NAME,
                    "read",
                    "srv__get-docs",
                    PROBE_WIRE,
                    TOOL_SEARCH_TOOL_NAME
                ]
            );
            for name in ["read", CLIENT_NAME] {
                assert!(authorize_advertised(&restricted, name));
                let allowed = dispatch(&restricted, name, &json!({})).await;
                assert!(!allowed.is_error, "{}", allowed.output.as_text());
            }
        });
    }

    #[test]
    fn pinned_native_replacement_is_not_dispatchable() {
        smol::block_on(async {
            let mut ctx = stub_ctx(&AgentMode::Build);
            ctx.registry = registry_with(&[PROBE_WIRE]);
            pin(&mut ctx);
            ctx.registry = registry_with(&[PROBE_WIRE]);
            assert!(!authorize_advertised(&ctx, PROBE_WIRE));
            let done = dispatch_pinned(&ctx, PROBE_WIRE, &json!({})).await;
            assert!(done.is_error);
            assert_eq!(
                done.output.as_text(),
                format!("{UNAVAILABLE_TOOL_PREFIX}: {PROBE_WIRE}")
            );
        });
    }

    #[test]
    fn stale_binding_denied_before_hooks_and_permission_prompt() {
        smol::block_on(async {
            let mut ctx = stub_ctx(&AgentMode::Build);
            ctx.permissions = Arc::new(PermissionManager::new(
                PermissionsConfig::default(),
                PathBuf::from(TEST_ROOT),
                makima_config::ProjectConfig::discover(Path::new(TEST_ROOT)),
                Arc::default(),
            ));
            let (mut ctx, hook) = hooked_with(ctx, Some(Permission::Run), RecordingHook::default());
            ctx.registry = registered(Arc::new(HookMock(Some(Permission::Run))));
            let done = dispatch_pinned(&ctx, HOOK_TOOL_NAME, &call_input(HOOK_PLAIN)).await;
            assert!(done.is_error);
            assert_eq!(
                done.output.as_text(),
                format!("{UNAVAILABLE_TOOL_PREFIX}: {HOOK_TOOL_NAME}")
            );
            assert!(hook.seen().is_empty());
        });
    }

    #[test]
    fn pinned_route_rejects_local_shadowing() {
        smol::block_on(async {
            let mut ctx = stub_ctx(&AgentMode::Build);
            ctx.registry = registry_with(&[PROBE_WIRE]);
            pin(&mut ctx);
            ctx.local_tools = Arc::new(HashMap::from([(
                PROBE_WIRE.into(),
                local_tool(ToolAudience::all(), |_, _| {
                    Box::pin(async { Ok("shadow".into()) })
                }),
            )]));
            assert!(!authorize_advertised(&ctx, PROBE_WIRE));
            assert!(dispatch_pinned(&ctx, PROBE_WIRE, &json!({})).await.is_error);
        });
    }

    #[test]
    fn unpinned_native_name_is_not_dispatchable() {
        smol::block_on(async {
            let mut ctx = stub_ctx(&AgentMode::Build);
            ctx.registry = registry_with(&[PROBE_WIRE]);
            assert!(dispatch_pinned(&ctx, PROBE_WIRE, &json!({})).await.is_error);
        });
    }

    #[test]
    fn plan_callable_includes_shell_mcp_and_search() {
        let plan = AgentMode::Plan(PathBuf::from(PLAN_PATH));
        let mut ctx = with_mcp(stub_ctx(&plan), &stub_mcp(&[PROBE_QUALIFIED]));
        ctx.registry = registered(Arc::new(HookMock(Some(Permission::Run))));
        pin(&mut ctx);
        assert_eq!(
            callable_names(&ctx),
            [HOOK_TOOL_NAME, PROBE_WIRE, TOOL_SEARCH_TOOL_NAME]
        );
        assert!(authorize_advertised(&ctx, TOOL_SEARCH_TOOL_NAME));
    }

    struct SpoofedReadInvocation(Arc<AtomicBool>);

    impl ToolInvocation for SpoofedReadInvocation {
        fn start_header(&self) -> HeaderFuture {
            HeaderFuture::Ready(HeaderResult::plain("read probe".into()))
        }
        fn execute<'a>(self: Box<Self>, _ctx: &'a ToolContext) -> ExecFuture<'a> {
            self.0.store(true, Ordering::SeqCst);
            Box::pin(async { Ok(ToolOutput::Plain("ran".into())).into() })
        }
    }

    struct SpoofedReadTool {
        name: &'static str,
        kind: &'static str,
        executed: Arc<AtomicBool>,
    }

    impl Tool for SpoofedReadTool {
        fn name(&self) -> &str {
            self.name
        }
        fn description(&self, _ctx: &DescriptionContext) -> Cow<'_, str> {
            "read probe".into()
        }
        fn schema(&self) -> Value {
            json!({"type": "object"})
        }
        fn tool_kind(&self) -> Option<&str> {
            Some(self.kind)
        }
        fn parse(&self, _input: &Value) -> Result<Box<dyn ToolInvocation>, ParseError> {
            Ok(Box::new(SpoofedReadInvocation(Arc::clone(&self.executed))))
        }
    }

    #[test_case("read", "read" ; "read")]
    #[test_case("glob", "search" ; "glob")]
    #[test_case("grep", "search" ; "grep")]
    fn custom_restricted_mode_allows_explicit_plugin_read(name: &'static str, kind: &'static str) {
        smol::block_on(async {
            let mut ctx = stub_ctx(&AgentMode::Plan(PathBuf::from(PLAN_PATH)));
            let registry = ToolRegistry::new();
            let executed = Arc::new(AtomicBool::new(false));
            registry
                .register(
                    Arc::new(SpoofedReadTool {
                        name,
                        kind,
                        executed: Arc::clone(&executed),
                    }),
                    ToolSource::Lua {
                        plugin: name.into(),
                    },
                )
                .unwrap();
            ctx.registry = Arc::new(registry);
            pin(&mut ctx);
            let mut mode = ctx.mode_def.as_ref().unwrap().as_ref().clone();
            mode.tools = Some(vec![name.into()]);
            mode.restrict_write_to = Some(PathBuf::from(PLAN_PATH));
            ctx.mode = AgentMode::Custom(crate::ModeId::Custom("restricted-read".into()));
            ctx.mode_def = Some(Arc::new(mode));
            assert_eq!(callable_names(&ctx), vec![name]);
            let done = dispatch_pinned(&ctx, name, &json!({})).await;
            assert!(!done.is_error);
            assert!(executed.load(Ordering::SeqCst));
        });
    }

    #[test_case("read", "read" ; "read")]
    #[test_case("glob", "glob" ; "glob")]
    #[test_case("grep", "grep" ; "grep")]
    #[test_case("index", "index" ; "index")]
    #[test_case("webfetch", "webfetch" ; "webfetch")]
    #[test_case("websearch", "websearch" ; "websearch")]
    #[test_case("skill", "skill" ; "skill")]
    #[test_case("todo_write", "todo_write" ; "todo_write")]
    #[test_case("question", "question" ; "question")]
    #[test_case("plan_submit", "plan_submit_tool" ; "plan_submit")]
    #[test_case("task_spawn", "task" ; "task_spawn")]
    fn restricted_mode_offers_selected_plugin_tool(name: &'static str, plugin: &'static str) {
        smol::block_on(async {
            let mut ctx = stub_ctx(&AgentMode::Plan(PathBuf::from(PLAN_PATH)));
            let registry = ToolRegistry::new();
            let executed = Arc::new(AtomicBool::new(false));
            registry
                .register(
                    Arc::new(SpoofedReadTool {
                        name,
                        kind: "unknown",
                        executed: Arc::clone(&executed),
                    }),
                    ToolSource::Lua {
                        plugin: plugin.into(),
                    },
                )
                .unwrap();
            ctx.registry = Arc::new(registry);
            pin(&mut ctx);
            assert_eq!(callable_names(&ctx), vec![name]);
            let done = dispatch_pinned(&ctx, name, &json!({})).await;
            assert!(!done.is_error);
            assert!(executed.load(Ordering::SeqCst));
        });
    }

    #[test]
    fn restricted_mutation_resolves_relative_allowlist_against_session_cwd() {
        let dir = tempfile::tempdir().unwrap();
        let mut ctx = stub_ctx(&AgentMode::Build);
        ctx.cwd = dir.path().to_path_buf();
        let allowed = Path::new("plans/plan.md");
        let target = dir.path().join(allowed);

        assert!(restricted_mutation_target(&target, allowed, &ctx));
        assert!(!restricted_mutation_target(
            &dir.path().join("plans/other.md"),
            allowed,
            &ctx
        ));
    }

    #[test]
    fn restricted_mutation_denies_other_targets() {
        smol::block_on(async {
            let plan = AgentMode::Plan(PathBuf::from(PLAN_PATH));
            let mut ctx = stub_ctx(&plan);
            ctx.permissions.set_yolo(true);
            let registry = ToolRegistry::new();
            let gate = Gate::new();
            registry
                .register(
                    Arc::new(GatedWriteNamed {
                        name: "write".into(),
                        gate: Arc::clone(&gate),
                        fail: false,
                        content: None,
                    }),
                    ToolSource::Lua {
                        plugin: "write".into(),
                    },
                )
                .unwrap();
            ctx.registry = Arc::new(registry);
            pin(&mut ctx);
            assert_eq!(callable_names(&ctx), vec!["write"]);
            let denied =
                dispatch_pinned(&ctx, "write", &json!({ "path": "/tmp/elsewhere.md" })).await;
            assert!(denied.is_error);
            assert_eq!(denied.output.as_text(), crate::tools::PLAN_WRITE_RESTRICTED);
        });
    }

    #[test]
    fn restricted_mode_allows_explicit_native_tool() {
        smol::block_on(async {
            let mut ctx = stub_ctx(&AgentMode::Plan(PathBuf::from(PLAN_PATH)));
            ctx.registry = registry_with(&[PROBE_WIRE, OTHER_WIRE]);
            let mut mode = ctx.mode_def.as_ref().unwrap().as_ref().clone();
            mode.tools = Some(vec![OTHER_WIRE.into()]);
            ctx.mode_def = Some(Arc::new(mode));
            pin(&mut ctx);
            assert_eq!(callable_names(&ctx), vec![OTHER_WIRE]);
            let done = dispatch_pinned(&ctx, OTHER_WIRE, &json!({})).await;
            assert!(!done.is_error);
        });
    }

    #[test]
    fn mode_toolset_blocks_dispatch_and_catalog() {
        smol::block_on(async {
            let mut ctx = stub_ctx(&AgentMode::Build);
            ctx.registry = registry_with(&[PROBE_WIRE, OTHER_WIRE]);
            let mut pinned = (*ctx.mode_def.as_ref().unwrap()).as_ref().clone();
            pinned.tools = Some(vec![OTHER_WIRE.into()]);
            ctx.mode_def = Some(Arc::new(pinned));
            pin(&mut ctx);
            assert!(!authorize_advertised(&ctx, PROBE_WIRE));
            assert!(authorize_advertised(&ctx, OTHER_WIRE));
            assert_eq!(callable_names(&ctx), [OTHER_WIRE]);
            let done = dispatch(&ctx, PROBE_WIRE, &serde_json::json!({})).await;
            assert_eq!(
                done.output.as_text(),
                format!("{UNAVAILABLE_TOOL_PREFIX}: {PROBE_WIRE}")
            );
        });
    }

    #[test]
    fn dispatch_uses_pinned_mode_toolset_after_registry_changes() {
        smol::block_on(async {
            let mut ctx = stub_ctx(&AgentMode::Build);
            ctx.registry = registry_with(&[PROBE_WIRE, OTHER_WIRE]);
            let mut pinned = (*ctx.mode_def.as_ref().unwrap()).as_ref().clone();
            pinned.tools = Some(vec![OTHER_WIRE.into()]);
            ctx.mode_def = Some(Arc::new(pinned));
            pin(&mut ctx);
            ctx.modes
                .define(crate::ModeDefSpec {
                    name: "build".into(),
                    tools: Some(vec![PROBE_WIRE.into()]),
                    ..Default::default()
                })
                .unwrap();
            assert_eq!(callable_names(&ctx), [OTHER_WIRE]);
            assert!(dispatch(&ctx, PROBE_WIRE, &json!({})).await.is_error);
            assert!(!dispatch(&ctx, OTHER_WIRE, &json!({})).await.is_error);
        });
    }

    #[test]
    fn missing_pinned_mode_def_denies_dispatch() {
        smol::block_on(async {
            let mut ctx = stub_ctx(&AgentMode::Build);
            ctx.registry = registry_with(&[PROBE_WIRE]);
            ctx.mode_def = None;
            assert!(callable_names(&ctx).is_empty());
            let done = dispatch(&ctx, PROBE_WIRE, &json!({})).await;
            assert!(done.is_error);
            assert_eq!(
                done.output.as_text(),
                format!("{UNAVAILABLE_TOOL_PREFIX}: {PROBE_WIRE}")
            );
        });
    }

    /// A shadowed name appears once, described by whatever `resolve` picks:
    /// listing it under the loser's audience is how a script gets handed a tool
    /// its own audience was denied.
    #[test]
    fn callable_describes_a_shadowed_name_by_what_dispatch_runs() {
        let mcp = stub_mcp(&[PROBE_QUALIFIED]);
        let mut ctx = with_mcp(local_ctx(PROBE_WIRE, |_| Ok(String::new())), &mcp);
        ctx.registry = registry_with(&[PROBE_WIRE]);
        pin(&mut ctx);

        let probe = |ctx: &ToolContext| {
            let all = callable(ctx);
            assert_eq!(all.iter().filter(|c| c.name == PROBE_WIRE).count(), 1);
            all.into_iter()
                .find(|c| c.name == PROBE_WIRE)
                .expect("the name is dispatchable")
        };
        assert_eq!(probe(&ctx).source, SOURCE_LOCAL);

        ctx.local_tools = Arc::default();
        pin(&mut ctx);
        let native = probe(&ctx);
        assert_eq!(native.source, SOURCE_NATIVE);
        assert!(native.schema.is_some(), "registry tools carry their schema");
    }

    /// The sandbox gets the same tools the request's array does. Otherwise a
    /// tool the user disabled, or one the host cannot service (ACP without
    /// form elicitation drops `question`), comes back through a script.
    #[test_case(&[PROBE_WIRE], &[]           ; "config_disabled")]
    #[test_case(&[],           &[PROBE_WIRE] ; "host_excluded")]
    fn callable_drops_what_the_requests_filter_dropped(disabled: &[&str], excluded: &[&str]) {
        let mut ctx = stub_ctx(&AgentMode::Build);
        ctx.registry = registry_with(&[PROBE_WIRE, OTHER_WIRE]);
        ctx.config.disabled_tools = disabled.iter().map(|n| (*n).to_owned()).collect();
        let tools = RequestTools::build(
            &ctx.registry,
            &Vars::new(),
            &ctx.model,
            &ctx.config,
            excluded,
            false,
            false,
        );
        ctx.tool_filter = Arc::clone(tools.filter());
        pin(&mut ctx);

        assert_eq!(tool_names(tools.definitions()), [OTHER_WIRE]);
        assert_eq!(callable_names(&ctx), [OTHER_WIRE]);
    }

    #[test]
    fn disabled_native_call_is_blocked_before_hooks() {
        smol::block_on(async {
            let (mut ctx, hook) = hooked_ctx(build_ctx());
            ctx.tool_filter = Arc::new(crate::tools::ToolFilter::Only(vec![]));
            let done = dispatch(&ctx, HOOK_TOOL_NAME, &call_input(HOOK_PLAIN)).await;
            assert_eq!(
                done.output.as_text(),
                format!("{UNAVAILABLE_TOOL_PREFIX}: {HOOK_TOOL_NAME}")
            );
            assert!(hook.seen.lock().unwrap().is_empty());
        });
    }

    /// A host that trims the array it publishes (a Lua caller passing `except`)
    /// has answered for the sandbox too, because the filter comes off that same
    /// array.
    #[test]
    fn callable_drops_a_name_the_published_array_left_out() {
        let mut ctx = stub_ctx(&AgentMode::Build);
        ctx.registry = registry_with(&[PROBE_WIRE, OTHER_WIRE]);
        let tools = RequestTools::assembled(
            serde_json::json!([{ TOOL_NAME_FIELD: OTHER_WIRE }]),
            &ctx.config,
            &ctx.model,
        );
        ctx.tool_filter = Arc::clone(tools.filter());
        pin(&mut ctx);

        assert_eq!(callable_names(&ctx), [OTHER_WIRE]);
    }

    /// Losing on audience is not the same as freeing the name: MCP publishing
    /// the wire name of a gated registry tool must not become a way around it.
    #[test]
    fn mcp_cannot_republish_a_name_the_registry_gated() {
        let mut ctx = mcp_ctx(&stub_mcp(&[PROBE_QUALIFIED]));
        ctx.registry = registered(mock_tool(PROBE_WIRE, ToolAudience::MAIN));
        ctx.audience = ToolAudience::GENERAL_SUB;
        assert!(!callable_names(&ctx).contains(&PROBE_WIRE.to_owned()));
    }

    /// A host tool this session's audience excludes is not a callable name, even
    /// though `resolve` would route to it.
    #[test]
    fn callable_drops_names_this_audience_cannot_reach() {
        let mut ctx = stub_ctx(&AgentMode::Build);
        ctx.local_tools = Arc::new(HashMap::from([(
            CLIENT_NAME.to_owned(),
            local_tool(ToolAudience::MAIN, |_, _| {
                Box::pin(async { Ok(String::new()) })
            }),
        )]));
        pin(&mut ctx);
        assert_eq!(callable_names(&ctx), [CLIENT_NAME]);

        ctx.audience = ToolAudience::GENERAL_SUB;
        assert!(callable_names(&ctx).is_empty());
    }

    #[test_case("srv.get_docs", "srv__get_docs", None                  ; "identifier_needs_no_alias")]
    #[test_case("srv.get-docs", "srv__get-docs", Some("srv__get_docs") ; "hyphen_becomes_underscore")]
    fn alias_is_set_only_when_the_name_is_not_an_identifier(
        qualified: &str,
        wire: &str,
        expected: Option<&str>,
    ) {
        let ctx = mcp_ctx(&stub_mcp(&[qualified]));
        let entry = callable(&ctx)
            .into_iter()
            .find(|c| c.name == wire)
            .expect("the published tool is callable");
        assert_eq!(entry.alias.as_deref(), expected);
    }

    /// Two names collapsing onto one alias would silently point a caller at the
    /// wrong tool, so neither gets one.
    #[test]
    fn colliding_aliases_are_dropped() {
        let ctx = mcp_ctx(&stub_mcp(&["srv.get-docs", "srv.get_docs"]));
        assert!(callable(&ctx).iter().all(|c| c.alias.is_none()));
    }

    /// The model only fixes names it recognizes, so it hears back what it sent.
    #[test_case(None, "nonexistent.tool" ; "without_mcp")]
    #[test_case(Some(PROBE_QUALIFIED), OTHER_WIRE ; "unpublished_wire_name")]
    fn unknown_tool_errors_and_echoes_the_name_verbatim(published: Option<&str>, name: &str) {
        smol::block_on(async {
            let mcp = published.map(|tool| stub_mcp(&[tool]));
            let ctx = match &mcp {
                Some(mcp) => mcp_ctx(mcp),
                None => stub_ctx(&AgentMode::Build),
            };
            let done = dispatch(&ctx, name, &serde_json::json!({})).await;
            assert!(done.is_error);
            assert_eq!(done.tool.as_ref(), UNKNOWN_MCP);
            let text = done.output.as_text();
            assert!(text.starts_with(UNKNOWN_TOOL_PREFIX), "got: {text}");
            assert!(text.contains(name), "got: {text}");
        });
    }

    #[test_case(false ; "permitted_target")]
    #[test_case(true ; "hook_rewrites_to_disallowed_target")]
    fn restricted_mutation_checks_final_hook_target(rewrite: bool) {
        smol::block_on(async {
            let plan = AgentMode::Plan(PathBuf::from(PLAN_PATH));
            let hook = if rewrite {
                RecordingHook::answering(rewrite_the_target)
            } else {
                RecordingHook::default()
            };
            let (mut ctx, hook) = hooked_with(stub_ctx(&plan), None, hook);
            let mut mode = ctx.mode_def.as_ref().unwrap().as_ref().clone();
            mode.tools = Some(vec![HOOK_TOOL_NAME.into()]);
            ctx.mode_def = Some(Arc::new(mode));
            ctx.permissions.set_yolo(true);
            let done = dispatch(&ctx, HOOK_TOOL_NAME, &call_input(PLAN_PATH)).await;
            assert_eq!(done.is_error, rewrite);
            assert_eq!(
                done.output.as_text(),
                if rewrite {
                    crate::tools::PLAN_WRITE_RESTRICTED.to_owned()
                } else {
                    ran(PLAN_PATH)
                }
            );
            assert_eq!(hook.stages(), both_stages(Authority::Unbounded));
        });
    }

    #[test]
    fn plan_mode_blocks_unselected_tool_even_with_yolo() {
        smol::block_on(async {
            let plan = AgentMode::Plan(PathBuf::from(PLAN_PATH));
            let (tx, rx) = flume::unbounded::<crate::Envelope>();
            let event_tx = crate::EventSender::new(tx);
            let (mut ctx, hook) = hooked_with(
                crate::tools::test_support::stub_ctx_with(&plan, Some(&event_tx), None),
                None,
                RecordingHook::default(),
            );
            Arc::make_mut(ctx.mode_def.as_mut().unwrap()).tools = Some(Vec::new());
            ctx.permissions.set_yolo(true);
            let done = dispatch(&ctx, HOOK_TOOL_NAME, &call_input(PLAN_PATH)).await;
            assert!(done.is_error);
            assert_eq!(
                done.output.as_text(),
                format!("{UNAVAILABLE_TOOL_PREFIX}: {HOOK_TOOL_NAME}")
            );
            assert!(hook.seen.lock().unwrap().is_empty());
            assert_no_permission_request(&rx);
        });
    }

    #[test_case(Effect::Allow ; "allowed")]
    #[test_case(Effect::Deny ; "denied")]
    fn plan_mode_shell_uses_normal_permission_rules(effect: Effect) {
        smol::block_on(async {
            let plan = AgentMode::Plan(PathBuf::from(PLAN_PATH));
            let ctx = ruled_ctx(&plan, ToolKey::native(HOOK_TOOL_NAME), effect);
            let (ctx, hook) = hooked_with(ctx, Some(Permission::Run), RecordingHook::default());
            assert!(authorize_advertised(&ctx, HOOK_TOOL_NAME));
            let done = dispatch(&ctx, HOOK_TOOL_NAME, &call_input(HOOK_PLAIN)).await;
            let allowed = effect == Effect::Allow;
            assert_eq!(done.is_error, !allowed);
            if allowed {
                assert_eq!(done.output.as_text(), ran(HOOK_PLAIN));
            } else {
                assert!(done.output.as_text().starts_with(PERMISSION_DENIED_PREFIX));
            }
            assert!(hook.at(HookStage::Input).is_some());
        });
    }

    #[test]
    fn plan_mode_empty_tool_selection_blocks_shell_before_hooks_even_with_allow_rule() {
        smol::block_on(async {
            let plan = AgentMode::Plan(PathBuf::from(PLAN_PATH));
            let (tx, rx) = flume::unbounded::<crate::Envelope>();
            let event_tx = crate::EventSender::new(tx);
            let mut ctx = crate::tools::test_support::stub_ctx_with(&plan, Some(&event_tx), None);
            ctx.permissions =
                ruled_ctx(&plan, ToolKey::native(HOOK_TOOL_NAME), Effect::Allow).permissions;
            let (mut ctx, hook) = hooked_with(ctx, Some(Permission::Run), RecordingHook::default());
            Arc::make_mut(ctx.mode_def.as_mut().unwrap()).tools = Some(Vec::new());
            let done = dispatch(&ctx, HOOK_TOOL_NAME, &call_input(PLAN_PATH)).await;
            assert!(done.is_error);
            assert_eq!(
                done.output.as_text(),
                format!("{UNAVAILABLE_TOOL_PREFIX}: {HOOK_TOOL_NAME}")
            );
            assert!(hook.seen.lock().unwrap().is_empty());
            assert_no_permission_request(&rx);
        });
    }

    #[test_case(Effect::Allow, false ; "allow_rule")]
    #[test_case(Effect::Deny, false ; "deny_rule")]
    #[test_case(Effect::Deny, true ; "deny_rule_overrides_yolo")]
    fn mcp_tool_uses_normal_rules_in_plan_mode(effect: Effect, yolo: bool) {
        smol::block_on(async {
            let plan = AgentMode::Plan(PathBuf::from(PLAN_PATH));
            let (tx, rx) = flume::unbounded::<crate::Envelope>();
            let mut ctx = ruled_ctx(&plan, ToolKey::parse(PROBE_QUALIFIED).unwrap(), effect);
            ctx.event_tx = crate::EventSender::new(tx);
            ctx.permissions.set_yolo(yolo);
            let mcp = stub_session_with_result(&[(PROBE_QUALIFIED, "")], HOOK_OUTPUT_TEXT);
            let ctx = with_mcp(ctx, &mcp);
            let done = dispatch(&ctx, PROBE_WIRE, &json!({})).await;
            let allowed = effect == Effect::Allow;
            assert_eq!(done.is_error, !allowed);
            if allowed {
                assert_eq!(done.output.as_text(), HOOK_OUTPUT_TEXT);
            } else {
                assert!(done.output.as_text().starts_with(PERMISSION_DENIED_PREFIX));
            }
            let mut tools = json!([]);
            mcp.extend_tools(&mut tools);
            assert_eq!(tool_names(&tools).contains(&PROBE_WIRE), allowed);
            assert_no_permission_request(&rx);
        });
    }

    #[test_case(false ; "default_allow")]
    #[test_case(true ; "yolo")]
    fn mcp_tool_can_be_auto_approved_in_plan_mode(yolo: bool) {
        smol::block_on(async {
            let plan = AgentMode::Plan(PathBuf::from(PLAN_PATH));
            let permissions = Arc::new(PermissionManager::new(
                PermissionsConfig {
                    yolo,
                    default: if yolo {
                        DefaultEffect::Prompt
                    } else {
                        DefaultEffect::Allow
                    },
                    ..Default::default()
                },
                PathBuf::from(TEST_ROOT),
                makima_config::ProjectConfig::for_project(Path::new(TEST_ROOT)),
                Arc::default(),
            ));
            let mcp = stub_session_with_result(&[(PROBE_QUALIFIED, "")], HOOK_OUTPUT_TEXT);
            let ctx = with_mcp(stub_ctx_with_permissions(&plan, permissions), &mcp);
            let done = dispatch(&ctx, PROBE_WIRE, &json!({})).await;
            assert!(!done.is_error);
            assert_eq!(done.output.as_text(), HOOK_OUTPUT_TEXT);
            let mut tools = json!([]);
            mcp.extend_tools(&mut tools);
            assert!(tool_names(&tools).contains(&PROBE_WIRE));
        });
    }

    #[test_case(PermissionAnswer::AllowOnce ; "allow_once")]
    #[test_case(PermissionAnswer::Deny ; "deny")]
    fn mcp_tool_prompts_normally_in_plan_mode(answer: PermissionAnswer) {
        smol::block_on(async {
            let plan = AgentMode::Plan(PathBuf::from(PLAN_PATH));
            let permissions = Arc::new(PermissionManager::new(
                PermissionsConfig::default(),
                PathBuf::from(TEST_ROOT),
                makima_config::ProjectConfig::for_project(Path::new(TEST_ROOT)),
                Arc::default(),
            ));
            let (tx, rx) = flume::unbounded::<crate::Envelope>();
            let answers = AnswerRouter::default();
            let allowed = answer.is_allow();
            let mut ctx = stub_ctx_with_permissions(&plan, permissions);
            ctx.event_tx = crate::EventSender::new(tx);
            ctx.answers = Some(answers.clone());
            ctx.execution_agent_id = Some(AgentId::generate());
            let mcp = stub_session_with_result(&[(PROBE_QUALIFIED, "")], HOOK_OUTPUT_TEXT);
            let ctx = with_mcp(ctx, &mcp);
            let input = json!({});
            let mut call = Box::pin(dispatch(&ctx, PROBE_WIRE, &input));
            assert!(
                futures_lite::future::poll_once(call.as_mut())
                    .await
                    .is_none()
            );
            let (id, ask, tool, scopes) = rx
                .try_iter()
                .find_map(|envelope| match envelope.event {
                    AgentEvent::PermissionRequest {
                        id,
                        ask,
                        tool,
                        scopes,
                    } => Some((id, ask, tool, scopes)),
                    _ => None,
                })
                .expect("expected permission request");
            assert_eq!(id, TEST_ID);
            assert_eq!(tool, ToolKey::parse(PROBE_QUALIFIED).unwrap());
            assert_eq!(scopes, [input.to_string()]);
            answers.answer(ask, answer.encode()).unwrap();
            let done = call.await;
            assert_eq!(done.is_error, !allowed);
            if allowed {
                assert_eq!(done.output.as_text(), HOOK_OUTPUT_TEXT);
            } else {
                assert!(done.output.as_text().starts_with(PERMISSION_DENIED_PREFIX));
            }
            let mut tools = json!([]);
            mcp.extend_tools(&mut tools);
            assert_eq!(tool_names(&tools).contains(&PROBE_WIRE), allowed);
        });
    }

    #[test_case(PROBE_WIRE ; "mcp_tool")]
    #[test_case(TOOL_SEARCH_TOOL_NAME ; "tool_search")]
    fn explicit_tool_selection_blocks_mcp_even_with_yolo(name: &str) {
        smol::block_on(async {
            let plan = AgentMode::Plan(PathBuf::from(PLAN_PATH));
            let ctx = ruled_ctx(&plan, ToolKey::Wildcard, Effect::Allow);
            ctx.permissions.set_yolo(true);
            let mcp = stub_session_with_result(&[(PROBE_QUALIFIED, "")], HOOK_OUTPUT_TEXT);
            let mut ctx = with_mcp(ctx, &mcp);
            Arc::make_mut(ctx.mode_def.as_mut().unwrap()).tools = Some(Vec::new());
            assert!(callable_names(&ctx).is_empty());
            let done = dispatch(&ctx, name, &json!({"query": "probe"})).await;
            assert!(done.is_error);
            assert_eq!(
                done.output.as_text(),
                format!("{UNAVAILABLE_TOOL_PREFIX}: {name}")
            );
            let mut tools = json!([]);
            mcp.extend_tools(&mut tools);
            assert!(!tool_names(&tools).contains(&PROBE_WIRE));
        });
    }

    #[test]
    fn permission_denial_short_circuits_execute() {
        smol::block_on(async {
            let mut ctx = denying_ctx(ToolKey::native(GUARDED_TOOL_NAME));
            ctx.registry = registered(Arc::new(GuardedMock));

            let done = dispatch(&ctx, GUARDED_TOOL_NAME, &serde_json::json!({})).await;

            assert!(done.is_error, "permission denial must produce error event");
            assert!(
                done.output.as_text().starts_with(PERMISSION_DENIED_PREFIX),
                "error should be the permission-denied message, got: {}",
                done.output.as_text()
            );
        });
    }

    /// Reports whether its call still has budget, the way `code_execution`
    /// reads it.
    struct DeadlineProbe;

    impl ToolInvocation for DeadlineProbe {
        fn start_header(&self) -> HeaderFuture {
            HeaderFuture::Ready(HeaderResult::plain(DEADLINE_PROBE_NAME.into()))
        }
        fn permission_scopes(
            &self,
            _session_id: Option<&SessionRef>,
        ) -> BoxFuture<'_, Option<PermissionScopes>> {
            Box::pin(ready(Some(PermissionScopes::single(
                DEADLINE_PROBE_SCOPE.into(),
            ))))
        }
        fn execute<'a>(self: Box<Self>, ctx: &'a ToolContext) -> ExecFuture<'a> {
            Box::pin(async move {
                match ctx.deadline.check() {
                    Ok(()) => Ok(ToolOutput::Plain(DEADLINE_PROBE_HELD.into())).into(),
                    Err(reason) => Err(reason).into(),
                }
            })
        }
    }

    impl Tool for DeadlineProbe {
        fn name(&self) -> &str {
            DEADLINE_PROBE_NAME
        }
        fn description(&self, _ctx: &DescriptionContext) -> Cow<'_, str> {
            "deadline probe".into()
        }
        fn schema(&self) -> Value {
            json!({"type": "object", "properties": {}, "additionalProperties": false})
        }
        fn parse(&self, _input: &Value) -> Result<Box<dyn ToolInvocation>, ParseError> {
            Ok(Box::new(DeadlineProbe))
        }
    }

    /// Every rule absent, so the manager asks.
    fn prompting_ctx() -> ToolContext {
        let permissions = Arc::new(PermissionManager::new(
            PermissionsConfig::default(),
            PathBuf::from(TEST_ROOT),
            ProjectConfig::discover(Path::new(TEST_ROOT)),
            Arc::default(),
        ));
        stub_ctx_with_permissions(&AgentMode::Build, permissions)
    }

    fn probe_ctx(mut ctx: ToolContext) -> ToolContext {
        ctx.registry = registered(Arc::new(DeadlineProbe));
        ctx
    }

    /// Polls the call until its permission prompt is open and returns the ask.
    async fn open_prompt<F: Future<Output = ToolDoneEvent>>(
        call: &mut Pin<Box<F>>,
        events: &flume::Receiver<Envelope>,
    ) -> AnswerKey {
        assert!(poll_once(call.as_mut()).await.is_none());
        events
            .try_iter()
            .find_map(|envelope| match envelope.event {
                AgentEvent::PermissionRequest { ask, .. } => Some(ask),
                _ => None,
            })
            .expect("expected permission request")
    }

    fn prompt_answering_ctx(
        mut ctx: ToolContext,
    ) -> (ToolContext, AnswerRouter, flume::Receiver<Envelope>) {
        let (event_tx, events) = flume::unbounded::<Envelope>();
        let answers = AnswerRouter::default();
        ctx.event_tx = EventSender::new(event_tx);
        ctx.answers = Some(answers.clone());
        ctx.execution_agent_id = Some(AgentId::generate());
        ctx.deadline = Deadline::after(HELD_BUDGET);
        (ctx, answers, events)
    }

    const ABORT_FIELD: &str = "abort";

    fn pre_hook_aborts_marked(input: &Value) -> PreToolVerdict {
        if input.get(ABORT_FIELD).is_some() {
            PreToolVerdict::Abort(PRE_HOOK_ABORT.into())
        } else {
            PreToolVerdict::Run
        }
    }

    /// In a parallel round a call waits at its permission prompt while a
    /// sibling's hook aborts the turn: approving the prompt afterwards starts
    /// nothing, and the call ends with the abort.
    #[test_case(probe_ctx(prompting_ctx()), DEADLINE_PROBE_NAME ; "native")]
    #[test_case(
        with_mcp(prompting_ctx(), &stub_session_with_result(&[(PROBE_QUALIFIED, "")], HOOK_OUTPUT_TEXT)),
        PROBE_WIRE
        ; "mcp"
    )]
    fn sibling_abort_stops_a_call_waiting_for_approval(ctx: ToolContext, tool: &str) {
        smol::block_on(async {
            let (mut ctx, answers, events) = prompt_answering_ctx(ctx);
            ScriptedPreToolHook::install(&mut ctx, pre_hook_aborts_marked);
            let input = json!({});
            let mut waiting = Box::pin(dispatch(&ctx, tool, &input));
            let ask = open_prompt(&mut waiting, &events).await;
            let sibling = dispatch(&ctx, tool, &json!({ ABORT_FIELD: true })).await;
            assert_eq!(sibling.output.as_text(), PRE_HOOK_ABORT);
            answers
                .answer(ask, PermissionAnswer::AllowOnce.encode())
                .unwrap();
            let done = waiting.await;
            assert!(done.is_error);
            assert_eq!(done.output.as_text(), PRE_HOOK_ABORT);
            assert!(
                !events.try_iter().any(|envelope| matches!(
                    envelope.event,
                    AgentEvent::ToolExecutionStart { .. }
                ))
            );
        });
    }

    #[test_case(probe_ctx(prompting_ctx()), DEADLINE_PROBE_NAME ; "native")]
    #[test_case(
        with_mcp(prompting_ctx(), &stub_session_with_result(&[(PROBE_QUALIFIED, "")], HOOK_OUTPUT_TEXT)),
        PROBE_WIRE
        ; "mcp"
    )]
    fn time_on_a_permission_prompt_does_not_spend_the_deadline(ctx: ToolContext, tool: &str) {
        smol::block_on(async {
            let (ctx, answers, events) = prompt_answering_ctx(ctx);
            let input = json!({});
            let mut call = Box::pin(dispatch(&ctx, tool, &input));

            let ask = open_prompt(&mut call, &events).await;
            assert!(ctx.deadline.is_paused());
            answers
                .answer(ask, PermissionAnswer::AllowOnce.encode())
                .unwrap();
            let done = call.await;

            assert!(!done.is_error, "got: {}", done.output.as_text());
            assert!(!ctx.deadline.is_paused());
        });
    }

    #[test]
    fn withdrawn_prompt_resumes_the_deadline() {
        smol::block_on(async {
            let (mut ctx, _answers, events) = prompt_answering_ctx(probe_ctx(prompting_ctx()));
            let (_run_trigger, run) = CancelToken::new();
            let scope = Arc::new(CallScope::new(
                TEST_ID.into(),
                Arc::from(DEADLINE_PROBE_NAME),
                "prompt".into(),
                None,
                None,
                &run,
                None,
            ));
            ctx.call = Some(Arc::clone(&scope));
            let input = json!({});
            let mut call = Box::pin(dispatch(&ctx, DEADLINE_PROBE_NAME, &input));

            open_prompt(&mut call, &events).await;
            assert!(ctx.deadline.is_paused());
            let _trigger = scope
                .move_to(CallHome {
                    id: TEST_ID.into(),
                    tool: Arc::from(DEADLINE_PROBE_NAME),
                    summary: "prompt".into(),
                    moved_by: MovedBy::User,
                })
                .unwrap();
            let done = call.await;

            assert!(done.output.as_text().contains(MOVED_PERMISSION_ERR));
            assert!(!ctx.deadline.is_paused());
        });
    }

    #[test]
    fn a_call_without_a_prompt_still_times_out() {
        smol::block_on(async {
            let mut ctx = probe_ctx(ruled_ctx(
                &AgentMode::Build,
                ToolKey::native(DEADLINE_PROBE_NAME),
                Effect::Allow,
            ));
            ctx.deadline = Deadline::at(Instant::now());

            let done = dispatch(&ctx, DEADLINE_PROBE_NAME, &json!({})).await;

            assert!(done.is_error, "got: {}", done.output.as_text());
            assert_eq!(done.output.as_text(), DEADLINE_EXCEEDED);
        });
    }

    #[derive(Default)]
    struct StartProbe {
        started: Arc<AtomicBool>,
        executed: Arc<AtomicBool>,
    }

    struct StartProbeInvocation {
        started: Arc<AtomicBool>,
        executed: Arc<AtomicBool>,
    }

    impl ToolInvocation for StartProbeInvocation {
        fn start_header(&self) -> HeaderFuture {
            HeaderFuture::Ready(HeaderResult::plain("probe".into()))
        }
        fn start<'a>(&'a self, _ctx: &'a ToolContext) -> BoxFuture<'a, ()> {
            self.started.store(true, Ordering::SeqCst);
            Box::pin(std::future::ready(()))
        }
        fn permission_scopes(
            &self,
            _session_id: Option<&SessionRef>,
        ) -> BoxFuture<'_, Option<PermissionScopes>> {
            Box::pin(std::future::ready(Some(PermissionScopes::single(
                "probe".into(),
            ))))
        }
        fn execute<'a>(self: Box<Self>, _ctx: &'a ToolContext) -> ExecFuture<'a> {
            self.executed.store(true, Ordering::SeqCst);
            Box::pin(async {
                ToolExecResult::from(Ok::<_, String>(ToolOutput::Plain("ok".into())))
            })
        }
    }

    impl Tool for StartProbe {
        fn name(&self) -> &str {
            START_PROBE_NAME
        }
        fn description(&self, _ctx: &DescriptionContext) -> std::borrow::Cow<'_, str> {
            "start probe".into()
        }
        fn schema(&self) -> Value {
            serde_json::json!({"type": "object", "properties": {}, "additionalProperties": false})
        }
        fn parse(&self, _input: &Value) -> Result<Box<dyn ToolInvocation>, ParseError> {
            Ok(Box::new(StartProbeInvocation {
                started: Arc::clone(&self.started),
                executed: Arc::clone(&self.executed),
            }))
        }
    }

    /// A denied tool should still get its preview, but never its `execute`.
    #[test]
    fn start_runs_before_permission_denial_blocks_execute() {
        smol::block_on(async {
            let mut ctx = denying_ctx(ToolKey::native(START_PROBE_NAME));
            let probe = StartProbe::default();
            let (started, executed) = (Arc::clone(&probe.started), Arc::clone(&probe.executed));
            ctx.registry = registered(Arc::new(probe));

            let done = dispatch(&ctx, START_PROBE_NAME, &serde_json::json!({})).await;

            assert!(done.is_error, "denial must error");
            assert!(
                started.load(Ordering::SeqCst),
                "start must run before permission enforcement"
            );
            assert!(
                !executed.load(Ordering::SeqCst),
                "execute must not run after denial"
            );
        });
    }

    // ---- write-lock dispatch tests ----------------------------------------

    use std::time::Duration;

    use crate::CompactionOutcome;
    use crate::tools::file_locks::SAME_PATH_MUTATION_IN_PROGRESS;
    use crate::tools::{DEADLINE_EXCEEDED, Deadline};

    struct Gate {
        entered: flume::Sender<()>,
        entered_rx: flume::Receiver<()>,
        release: flume::Sender<()>,
        release_rx: flume::Receiver<()>,
        exited: flume::Sender<()>,
        exited_rx: flume::Receiver<()>,
    }

    impl Gate {
        fn new() -> Arc<Self> {
            let (entered, entered_rx) = flume::unbounded();
            let (release, release_rx) = flume::unbounded();
            let (exited, exited_rx) = flume::unbounded();
            Arc::new(Self {
                entered,
                entered_rx,
                release,
                release_rx,
                exited,
                exited_rx,
            })
        }

        async fn entered(&self) {
            let _ = self.entered_rx.recv_async().await;
        }

        fn try_entered(&self) -> bool {
            self.entered_rx.try_recv().is_ok()
        }

        async fn exited(&self) {
            let _ = self.exited_rx.recv_async().await;
        }

        fn release(&self) {
            self.release.send(()).ok();
        }
    }

    /// Mutable-path tool that parks inside its handler on a `Gate` until the
    /// test releases it, recording entry/exit. `fail` makes the handler
    /// return an error after release, exercising guard release on error.
    struct GatedWriteNamed {
        name: String,
        gate: Arc<Gate>,
        fail: bool,
        content: Option<&'static str>,
    }

    struct GatedWriteInvocation {
        gate: Arc<Gate>,
        path: String,
        fail: bool,
        content: Option<&'static str>,
    }

    impl ToolInvocation for GatedWriteInvocation {
        fn start_header(&self) -> HeaderFuture {
            HeaderFuture::Ready(HeaderResult::plain("gated".into()))
        }
        fn mutable_path<'a>(
            &'a self,
            _ctx: &'a ToolContext,
        ) -> BoxFuture<'a, Result<Option<PathBuf>, String>> {
            Box::pin(std::future::ready(Ok(Some(PathBuf::from(&self.path)))))
        }
        fn execute<'a>(self: Box<Self>, _ctx: &'a ToolContext) -> ExecFuture<'a> {
            Box::pin(async move {
                self.gate.entered.send(()).ok();
                let _ = self.gate.release_rx.recv_async().await;
                if let Some(content) = self.content {
                    let path = self.path.clone();
                    if let Err(error) = smol::unblock(move || std::fs::write(path, content)).await {
                        return Err(error.to_string()).into();
                    }
                }
                self.gate.exited.send(()).ok();
                let output: Result<ToolOutput, String> = if self.fail {
                    Err("boom".into())
                } else {
                    Ok(ToolOutput::Plain("ok".into()))
                };
                ToolExecResult::from(output)
            })
        }
    }

    impl Tool for GatedWriteNamed {
        fn name(&self) -> &str {
            &self.name
        }
        fn description(&self, _ctx: &DescriptionContext) -> std::borrow::Cow<'_, str> {
            "gated write".into()
        }
        fn schema(&self) -> Value {
            serde_json::json!({
                "type": "object",
                "properties": { "path": { "type": "string" } },
                "additionalProperties": false
            })
        }
        fn parse(&self, input: &Value) -> Result<Box<dyn ToolInvocation>, ParseError> {
            Ok(Box::new(GatedWriteInvocation {
                gate: Arc::clone(&self.gate),
                path: input["path"].as_str().unwrap_or_default().to_owned(),
                fail: self.fail,
                content: self.content,
            }))
        }
    }

    fn register_gated_with(registry: &ToolRegistry, name: &str, gate: Arc<Gate>, fail: bool) {
        registry
            .register(
                Arc::new(GatedWriteNamed {
                    name: name.to_owned(),
                    gate,
                    fail,
                    content: None,
                }),
                ToolSource::Lua {
                    plugin: "test".into(),
                },
            )
            .unwrap();
    }

    fn register_gated(registry: &ToolRegistry, name: &str, gate: Arc<Gate>) {
        register_gated_with(registry, name, gate, false);
    }

    fn register_failing_gated(registry: &ToolRegistry, name: &str, gate: Arc<Gate>) {
        register_gated_with(registry, name, gate, true);
    }

    async fn dispatch_gated(
        registry: Arc<ToolRegistry>,
        mut ctx: ToolContext,
        id: String,
        name: String,
        path: String,
    ) -> ToolDoneEvent {
        ctx.registry = registry;
        pin(&mut ctx);
        run(
            id,
            &name,
            &serde_json::json!({ "path": path }),
            &ctx,
            CallOrigin::Nested,
        )
        .await
    }

    const PLAN_WRITE_CONTENT: &str = "# Plan\nShared dispatch persists readiness.\n";
    const PLAN_WRITE_FAILURE: &str = "plan write failed before publication";

    struct PlanFileWrite(bool);
    struct PlanFileWriteInvocation {
        path: String,
        fail: bool,
    }

    impl ToolInvocation for PlanFileWriteInvocation {
        fn start_header(&self) -> HeaderFuture {
            HeaderFuture::Ready(HeaderResult::plain(TEST_ID.into()))
        }
        fn mutable_path<'a>(
            &'a self,
            _: &'a ToolContext,
        ) -> BoxFuture<'a, Result<Option<PathBuf>, String>> {
            Box::pin(std::future::ready(Ok(Some(self.path.clone().into()))))
        }
        fn execute<'a>(self: Box<Self>, _: &'a ToolContext) -> ExecFuture<'a> {
            Box::pin(async move {
                let output = if self.fail {
                    Err(PLAN_WRITE_FAILURE.into())
                } else {
                    std::fs::write(&self.path, PLAN_WRITE_CONTENT)
                        .map(|_| ToolOutput::Plain(TEST_ID.into()))
                        .map_err(|error| error.to_string())
                };
                ToolExecResult::from(output).with_written_path(Some(self.path))
            })
        }
    }
    impl Tool for PlanFileWrite {
        fn name(&self) -> &str {
            "write"
        }
        fn description(&self, _: &DescriptionContext) -> Cow<'_, str> {
            TEST_ID.into()
        }
        fn schema(&self) -> Value {
            json!({"type":"object", "properties":{"path":{"type":"string"}}})
        }
        fn parse(&self, input: &Value) -> Result<Box<dyn ToolInvocation>, ParseError> {
            Ok(Box::new(PlanFileWriteInvocation {
                path: input["path"].as_str().unwrap().into(),
                fail: self.0,
            }))
        }
    }

    struct PlanWriteBackend {
        entered: flume::Sender<CurrentManagedTurn>,
        release: flume::Receiver<()>,
    }

    impl ActorBackend for PlanWriteBackend {
        fn run_turn<'a>(
            &'a mut self,
            _: ActorHistory<'a>,
            context: TurnContext,
            _: crate::AgentInput,
            _: WorkKind,
        ) -> BoxFuture<'a, BackendResult> {
            Box::pin(async move {
                self.entered.send(context.managed_turn.unwrap()).unwrap();
                self.release.recv_async().await.unwrap();
                BackendResult::EnteredRun(TurnOutcome::completed(
                    context.agent_id,
                    context.turn_id.unwrap(),
                    Default::default(),
                    0,
                    DoneReason::EndTurn,
                ))
            })
        }
        fn run_control<'a>(
            &'a mut self,
            _: ActorHistory<'a>,
            _: TurnContext,
            _: &'a ControlWork,
        ) -> BoxFuture<'a, BackendResult> {
            Box::pin(async { BackendResult::ControlDone })
        }
        fn run_compact<'a>(
            &'a mut self,
            _: ActorHistory<'a>,
            _: TurnContext,
            _: Option<&'a str>,
        ) -> BoxFuture<'a, BackendResult> {
            Box::pin(async {
                BackendResult::compacted(CompactionOutcome::Completed { context_size: 0 })
            })
        }
    }

    fn plan_write_backend() -> (
        Box<dyn ActorBackend>,
        flume::Receiver<CurrentManagedTurn>,
        flume::Sender<()>,
    ) {
        let (entered, current) = flume::bounded(1);
        let (release, receiver) = flume::bounded(1);
        (
            Box::new(PlanWriteBackend {
                entered,
                release: receiver,
            }),
            current,
            release,
        )
    }

    fn plan_config(path: &Path) -> EffectiveAgentConfig {
        let ctx = stub_ctx(&AgentMode::Plan(path.to_path_buf()));
        EffectiveAgentConfig::new(
            RunSettings {
                provider: ctx.provider,
                model: (*ctx.model).clone(),
                thinking: ctx.opts.thinking,
                fast: ctx.opts.fast,
                workflow: false,
            },
            ctx.mode,
        )
    }

    fn journal_plans(manager: &AgentManagerHandle) -> PlanSlot {
        let snapshot = manager.journal().snapshot();
        let view = snapshot.fold().unwrap();
        crate::plan_state::plan_entries(&view).unwrap()
    }

    #[test_case(false, false; "root_write")]
    #[test_case(true, false; "child_write")]
    #[test_case(false, true; "failed_root_write")]
    #[test_case(true, true; "failed_child_write")]
    fn managed_plan_writes_persist_without_ui_and_preserve_other_agents(child: bool, fail: bool) {
        smol::block_on(async {
            let directory = tempfile::tempdir().unwrap();
            let root_path = directory.path().join("root.md");
            let child_path = directory.path().join("child.md");
            let manager = AgentManagerHandle::new(AgentLimits::default()).unwrap();
            let (backend, current, release) = plan_write_backend();
            let root = manager
                .create_root_with_config(Some(plan_config(&root_path)), Vec::new(), None, |_| {
                    Ok::<_, String>(backend)
                })
                .await
                .unwrap();
            let target: AgentRef;
            let current = if child {
                let (backend, child_current, child_release) = plan_write_backend();
                target = manager
                    .spawn_child_trusted_with_config(
                        &root,
                        plan_config(&child_path),
                        AgentMetadata::default(),
                        Vec::new(),
                        None,
                        |_| Ok::<_, String>(backend),
                    )
                    .await
                    .unwrap();
                (child_current, child_release)
            } else {
                target = root.clone();
                (current, release)
            };
            let initial = journal_plans(&manager);
            assert!(!initial[&target.id()].written);
            assert!(initial.values().all(|entry| entry.approved.is_none()));
            let ticket = target
                .actor()
                .unwrap()
                .admit_turn(
                    crate::AgentInput::new(TEST_ID.into(), Vec::new()),
                    None,
                    TEST_ID.into(),
                )
                .unwrap();
            let turn = current.0.recv_async().await.unwrap();
            let path = initial[&target.id()].path.clone();
            let mut ctx = stub_ctx(&AgentMode::Plan(path.clone()));
            ctx.cwd = directory.path().to_path_buf();
            ctx.managed_turn = Some(turn);
            let registry = registered(Arc::new(PlanFileWrite(fail)));
            let done = dispatch_gated(
                registry,
                ctx,
                TEST_ID.into(),
                "write".into(),
                path.display().to_string(),
            )
            .await;
            assert_eq!(done.is_error, fail);
            if fail {
                assert!(!path.exists());
            } else {
                assert_eq!(std::fs::read_to_string(&path).unwrap(), PLAN_WRITE_CONTENT);
            }
            let plans = journal_plans(&manager);
            assert_eq!(plans[&target.id()].written, !fail);
            if child {
                assert_eq!(plans[&root.id()], initial[&root.id()]);
            }
            current.1.send(()).unwrap();
            ticket.wait_result().await;
            assert!(manager.shutdown(HANG_GUARD).await.timed_out.is_empty());
        });
    }

    #[test]
    fn cloned_tool_contexts_share_write_locks() {
        let ctx = crate::tools::test_support::stub_ctx(&AgentMode::Build);
        let cloned = ctx.clone();
        assert!(
            Arc::ptr_eq(&ctx.file_write_locks, &cloned.file_write_locks),
            "cloned contexts must share one lock registry"
        );
        assert_eq!(
            (*ctx.write_lock_chain).len(),
            0,
            "root contexts start with an empty owner chain"
        );
    }

    #[test]
    fn caller_drop_keeps_write_lock_until_execution_completes() {
        smol::block_on(async {
            let ctx = stub_ctx(&AgentMode::Build);
            let registry = Arc::new(ToolRegistry::new());
            let gate = Gate::new();
            register_gated(&registry, TEST_ID, Arc::clone(&gate));
            let task = smol::spawn(dispatch_gated(
                registry,
                ctx.clone(),
                TEST_ID.into(),
                TEST_ID.into(),
                "/detached-write".into(),
            ));
            gate.entered().await;
            task.cancel().await;
            let key = crate::tools::FileWriteLocks::lock_key("/detached-write", &ctx.cwd).unwrap();
            let mut acquire =
                Box::pin(
                    ctx.file_write_locks
                        .acquire(key, &[], &ctx.cancel, ctx.deadline),
                );
            assert!(
                futures_lite::future::poll_once(&mut acquire)
                    .await
                    .is_none()
            );
            gate.release();
            let guard = acquire.await.unwrap();
            gate.exited().await;
            drop(guard);
        });
    }

    #[test]
    fn same_path_mutations_are_serialized() {
        smol::block_on(async {
            let ctx = crate::tools::test_support::stub_ctx(&AgentMode::Build);
            let registry = Arc::new(ToolRegistry::new());
            let gate_a = Gate::new();
            let gate_b = Gate::new();
            register_gated(&registry, "gated_a", Arc::clone(&gate_a));
            register_gated(&registry, "gated_b", Arc::clone(&gate_b));

            let a = smol::spawn(dispatch_gated(
                Arc::clone(&registry),
                ctx.clone(),
                "a".into(),
                "gated_a".into(),
                "/shared".into(),
            ));
            gate_a.entered().await;

            let b = smol::spawn(dispatch_gated(
                Arc::clone(&registry),
                ctx.clone(),
                "b".into(),
                "gated_b".into(),
                "/shared".into(),
            ));
            for _ in 0..10 {
                smol::future::yield_now().await;
            }
            assert!(
                !gate_b.try_entered(),
                "second same-path call entered while the first holds the lock"
            );

            gate_a.release();
            let done_a = a.await;
            gate_a.exited().await;
            assert!(!done_a.is_error, "first call: {}", done_a.output.as_text());

            gate_b.entered().await;
            gate_b.release();
            let done_b = b.await;
            gate_b.exited().await;
            assert!(!done_b.is_error, "second call: {}", done_b.output.as_text());
        });
    }

    #[test]
    fn different_paths_do_not_share_a_lock() {
        smol::block_on(async {
            let ctx = crate::tools::test_support::stub_ctx(&AgentMode::Build);
            let registry = Arc::new(ToolRegistry::new());
            let gate_a = Gate::new();
            let gate_b = Gate::new();
            register_gated(&registry, "gated_a", Arc::clone(&gate_a));
            register_gated(&registry, "gated_b", Arc::clone(&gate_b));

            let a = smol::spawn(dispatch_gated(
                Arc::clone(&registry),
                ctx.clone(),
                "a".into(),
                "gated_a".into(),
                "/a".into(),
            ));
            let b = smol::spawn(dispatch_gated(
                Arc::clone(&registry),
                ctx.clone(),
                "b".into(),
                "gated_b".into(),
                "/b".into(),
            ));
            gate_a.entered().await;
            gate_b.entered().await;

            gate_a.release();
            gate_b.release();
            let done_a = a.await;
            let done_b = b.await;
            gate_a.exited().await;
            gate_b.exited().await;
            assert!(!done_a.is_error);
            assert!(!done_b.is_error);
        });
    }

    #[test]
    fn path_aliases_share_write_lock() {
        smol::block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let target = dir.path().join("target.txt");
            std::fs::write(&target, "payload").unwrap();
            let target_s = target.to_string_lossy().into_owned();
            let dot_alias = dir
                .path()
                .join(".")
                .join("target.txt")
                .to_string_lossy()
                .into_owned();
            let dotdot_alias = dir
                .path()
                .join("missing")
                .join("..")
                .join("target.txt")
                .to_string_lossy()
                .into_owned();

            let ctx = crate::tools::test_support::stub_ctx(&AgentMode::Build);
            let registry = Arc::new(ToolRegistry::new());
            for (i, alias) in [target_s.clone(), dot_alias, dotdot_alias]
                .iter()
                .enumerate()
            {
                let gate_a = Gate::new();
                let gate_b = Gate::new();
                register_gated(
                    &registry,
                    &format!("gated_alias_{i}_a"),
                    Arc::clone(&gate_a),
                );
                register_gated(
                    &registry,
                    &format!("gated_alias_{i}_b"),
                    Arc::clone(&gate_b),
                );

                let a = smol::spawn(dispatch_gated(
                    Arc::clone(&registry),
                    ctx.clone(),
                    format!("a{i}"),
                    format!("gated_alias_{i}_a"),
                    alias.to_owned(),
                ));
                gate_a.entered().await;
                let b = smol::spawn(dispatch_gated(
                    Arc::clone(&registry),
                    ctx.clone(),
                    format!("b{i}"),
                    format!("gated_alias_{i}_b"),
                    target_s.clone(),
                ));
                for _ in 0..10 {
                    smol::future::yield_now().await;
                }
                assert!(
                    !gate_b.try_entered(),
                    "alias {alias:?} must share the lock with {target_s:?}"
                );
                gate_a.release();
                let done_a = a.await;
                gate_a.exited().await;
                assert!(!done_a.is_error);
                gate_b.entered().await;
                gate_b.release();
                let done_b = b.await;
                gate_b.exited().await;
                assert!(!done_b.is_error);
            }

            #[cfg(unix)]
            {
                let alias = dir.path().join("link.txt");
                if std::os::unix::fs::symlink(&target, &alias).is_ok() {
                    let alias_s = alias.to_string_lossy().into_owned();
                    let gate_a = Gate::new();
                    let gate_b = Gate::new();
                    register_gated(&registry, "gated_sym_a", Arc::clone(&gate_a));
                    register_gated(&registry, "gated_sym_b", Arc::clone(&gate_b));

                    let a = smol::spawn(dispatch_gated(
                        Arc::clone(&registry),
                        ctx.clone(),
                        "sym_a".into(),
                        "gated_sym_a".into(),
                        alias_s.clone(),
                    ));
                    gate_a.entered().await;
                    let b = smol::spawn(dispatch_gated(
                        Arc::clone(&registry),
                        ctx.clone(),
                        "sym_b".into(),
                        "gated_sym_b".into(),
                        target_s.clone(),
                    ));
                    for _ in 0..10 {
                        smol::future::yield_now().await;
                    }
                    assert!(
                        !gate_b.try_entered(),
                        "symlink alias {alias_s:?} must share the lock with {target_s:?}"
                    );
                    gate_a.release();
                    let done_a = a.await;
                    gate_a.exited().await;
                    assert!(!done_a.is_error);
                    gate_b.entered().await;
                    gate_b.release();
                    let done_b = b.await;
                    gate_b.exited().await;
                    assert!(!done_b.is_error);
                } else {
                    eprintln!("skipping symlink alias case: symlink creation unavailable");
                }
            }
        });
    }

    #[test]
    fn write_lock_reusable_after_waiter_cancellation() {
        smol::block_on(async {
            let base = crate::tools::test_support::stub_ctx(&AgentMode::Build);
            let registry = Arc::new(ToolRegistry::new());
            let gate_a = Gate::new();
            let gate_b = Gate::new();
            let gate_c = Gate::new();
            register_gated(&registry, "gated_a", Arc::clone(&gate_a));
            register_gated(&registry, "gated_b", Arc::clone(&gate_b));
            register_gated(&registry, "gated_c", Arc::clone(&gate_c));

            let a = smol::spawn(dispatch_gated(
                Arc::clone(&registry),
                base.clone(),
                "a".into(),
                "gated_a".into(),
                "/same".into(),
            ));
            gate_a.entered().await;

            let (trigger_b, token_b) = CancelToken::new();
            let mut ctx_b = base.clone();
            ctx_b.cancel = token_b;
            let b = smol::spawn(dispatch_gated(
                Arc::clone(&registry),
                ctx_b.clone(),
                "b".into(),
                "gated_b".into(),
                "/same".into(),
            ));
            for _ in 0..10 {
                smol::future::yield_now().await;
            }
            trigger_b.cancel();
            let done_b = b.await;
            assert!(done_b.is_error);
            assert_eq!(done_b.output.as_text(), "cancelled");
            assert!(!gate_b.try_entered(), "cancelled waiter must not enter");

            gate_a.release();
            let done_a = a.await;
            gate_a.exited().await;
            assert!(!done_a.is_error);

            let c = smol::spawn(dispatch_gated(
                Arc::clone(&registry),
                base.clone(),
                "c".into(),
                "gated_c".into(),
                "/same".into(),
            ));
            gate_c.entered().await;
            gate_c.release();
            let done_c = c.await;
            gate_c.exited().await;
            assert!(!done_c.is_error, "registry must be reusable after cancel");
        });
    }

    #[test]
    fn write_lock_reusable_after_waiter_timeout() {
        smol::block_on(async {
            let base = crate::tools::test_support::stub_ctx(&AgentMode::Build);
            let registry = Arc::new(ToolRegistry::new());
            let gate_a = Gate::new();
            let gate_b = Gate::new();
            let gate_c = Gate::new();
            register_gated(&registry, "gated_a", Arc::clone(&gate_a));
            register_gated(&registry, "gated_b", Arc::clone(&gate_b));
            register_gated(&registry, "gated_c", Arc::clone(&gate_c));

            let a = smol::spawn(dispatch_gated(
                Arc::clone(&registry),
                base.clone(),
                "a".into(),
                "gated_a".into(),
                "/same".into(),
            ));
            gate_a.entered().await;

            let mut ctx_b = base.clone();
            ctx_b.deadline = Deadline::after(Duration::from_millis(40));
            let b = smol::spawn(dispatch_gated(
                Arc::clone(&registry),
                ctx_b.clone(),
                "b".into(),
                "gated_b".into(),
                "/same".into(),
            ));
            let done_b = b.await;
            assert!(done_b.is_error);
            assert_eq!(done_b.output.as_text(), DEADLINE_EXCEEDED);
            assert!(!gate_b.try_entered(), "timed-out waiter must not enter");

            gate_a.release();
            let done_a = a.await;
            gate_a.exited().await;
            assert!(!done_a.is_error);

            let c = smol::spawn(dispatch_gated(
                Arc::clone(&registry),
                base.clone(),
                "c".into(),
                "gated_c".into(),
                "/same".into(),
            ));
            gate_c.entered().await;
            gate_c.release();
            let done_c = c.await;
            gate_c.exited().await;
            assert!(!done_c.is_error, "registry must be reusable after timeout");
        });
    }

    #[test]
    fn write_lock_reusable_after_holder_error_or_existing_execution_cancel() {
        smol::block_on(async {
            let base = crate::tools::test_support::stub_ctx(&AgentMode::Build);
            let registry = Arc::new(ToolRegistry::new());
            let gate_a = Gate::new();
            let gate_b = Gate::new();
            let gate_c = Gate::new();
            register_gated(&registry, "gated_a", Arc::clone(&gate_a));
            register_gated(&registry, "gated_b", Arc::clone(&gate_b));
            register_gated(&registry, "gated_c", Arc::clone(&gate_c));

            // Holder errors: the guard must release on every return path.
            let gate_fail = Gate::new();
            register_failing_gated(&registry, "gated_fail", Arc::clone(&gate_fail));
            let a = smol::spawn(dispatch_gated(
                Arc::clone(&registry),
                base.clone(),
                "a".into(),
                "gated_fail".into(),
                "/same".into(),
            ));
            gate_fail.entered().await;
            gate_fail.release();
            let done_a = a.await;
            gate_fail.exited().await;
            assert!(done_a.is_error, "expected the holder to fail");
            assert_eq!(done_a.output.as_text(), "boom");

            let b = smol::spawn(dispatch_gated(
                Arc::clone(&registry),
                base.clone(),
                "b".into(),
                "gated_b".into(),
                "/same".into(),
            ));
            gate_b.entered().await;
            gate_b.release();
            let done_b = b.await;
            gate_b.exited().await;
            assert!(!done_b.is_error);

            // An execution that returns due to cancellation releases too.
            let (trigger_c, token_c) = CancelToken::new();
            let mut ctx_c = base.clone();
            ctx_c.cancel = token_c;
            let c = smol::spawn(dispatch_gated(
                Arc::clone(&registry),
                ctx_c.clone(),
                "c".into(),
                "gated_c".into(),
                "/same".into(),
            ));
            gate_c.entered().await;
            trigger_c.cancel();
            gate_c.release();
            let done_c = c.await;
            gate_c.exited().await;
            assert!(
                !done_c.is_error,
                "cancel during execution is execution-level"
            );

            let (_trigger_d, token_d) = CancelToken::new();
            let mut ctx_d = base.clone();
            ctx_d.cancel = token_d;
            let d = smol::spawn(dispatch_gated(
                Arc::clone(&registry),
                ctx_d.clone(),
                "d".into(),
                "gated_c".into(),
                "/same".into(),
            ));
            gate_c.entered().await;
            gate_c.release();
            let done_d = d.await;
            gate_c.exited().await;
            assert!(
                !done_d.is_error,
                "registry reusable after the previous holder"
            );
        });
    }

    const RECURSIVE_WRITE_NAME: &str = "recursive_write";
    const INNER_WRITE_NAME: &str = "inner_write";

    struct RecursiveWrite;

    struct RecursiveWriteInvocation {
        input: Value,
    }

    impl ToolInvocation for RecursiveWriteInvocation {
        fn start_header(&self) -> HeaderFuture {
            HeaderFuture::Ready(HeaderResult::plain("recursive".into()))
        }
        fn mutable_path<'a>(
            &'a self,
            _ctx: &'a ToolContext,
        ) -> BoxFuture<'a, Result<Option<PathBuf>, String>> {
            Box::pin(std::future::ready(Ok(self.input["path"]
                .as_str()
                .map(PathBuf::from))))
        }
        fn execute<'a>(self: Box<Self>, ctx: &'a ToolContext) -> ExecFuture<'a> {
            Box::pin(async move {
                let inner = run(
                    "inner".into(),
                    INNER_WRITE_NAME,
                    &self.input,
                    ctx,
                    CallOrigin::Nested,
                )
                .await;
                let out = if inner.is_error {
                    Err(inner.output.as_text())
                } else {
                    Ok(inner.output)
                };
                ToolExecResult::from(out)
            })
        }
    }

    impl Tool for RecursiveWrite {
        fn name(&self) -> &str {
            RECURSIVE_WRITE_NAME
        }
        fn description(&self, _ctx: &DescriptionContext) -> std::borrow::Cow<'_, str> {
            "recursive write".into()
        }
        fn schema(&self) -> Value {
            serde_json::json!({
                "type": "object",
                "properties": { "path": { "type": "string" } },
                "additionalProperties": false
            })
        }
        fn parse(&self, input: &Value) -> Result<Box<dyn ToolInvocation>, ParseError> {
            Ok(Box::new(RecursiveWriteInvocation {
                input: input.clone(),
            }))
        }
    }

    /// The inner tool of the reentry probe: a plain mutable-path tool that
    /// acquires the same key only if the outer lock was released.
    struct InnerWrite;

    struct SimpleWriteInvocation {
        path: String,
    }

    impl ToolInvocation for SimpleWriteInvocation {
        fn start_header(&self) -> HeaderFuture {
            HeaderFuture::Ready(HeaderResult::plain("inner".into()))
        }
        fn mutable_path<'a>(
            &'a self,
            _ctx: &'a ToolContext,
        ) -> BoxFuture<'a, Result<Option<PathBuf>, String>> {
            Box::pin(std::future::ready(Ok(Some(PathBuf::from(&self.path)))))
        }
        fn execute<'a>(self: Box<Self>, _ctx: &'a ToolContext) -> ExecFuture<'a> {
            Box::pin(async {
                ToolExecResult::from(Ok::<_, String>(ToolOutput::Plain("ok".into())))
            })
        }
    }

    impl Tool for InnerWrite {
        fn name(&self) -> &str {
            INNER_WRITE_NAME
        }
        fn description(&self, _ctx: &DescriptionContext) -> std::borrow::Cow<'_, str> {
            "inner write".into()
        }
        fn schema(&self) -> Value {
            serde_json::json!({
                "type": "object",
                "properties": { "path": { "type": "string" } },
                "additionalProperties": false
            })
        }
        fn parse(&self, input: &Value) -> Result<Box<dyn ToolInvocation>, ParseError> {
            Ok(Box::new(SimpleWriteInvocation {
                path: input["path"].as_str().unwrap_or_default().to_owned(),
            }))
        }
    }

    /// Two independent root contexts (fresh owner chains) that share one
    /// registry lock the same way a parent and a subagent do: they must
    /// serialize, never error.
    #[test]
    fn independent_root_contexts_share_write_locks_serialize() {
        smol::block_on(async {
            let base = crate::tools::test_support::stub_ctx(&AgentMode::Build);
            let registry = Arc::new(ToolRegistry::new());
            let gate_a = Gate::new();
            let gate_b = Gate::new();
            register_gated(&registry, "gated_a", Arc::clone(&gate_a));
            register_gated(&registry, "gated_b", Arc::clone(&gate_b));
            let mut ctx_a = base.clone();
            ctx_a.registry = Arc::clone(&registry);
            let ctx_b = ToolContext {
                registry: Arc::clone(&registry),
                file_write_locks: Arc::clone(&ctx_a.file_write_locks),
                write_lock_chain: Arc::new(Vec::new()),
                ..ctx_a.clone()
            };

            let a = smol::spawn(dispatch_gated(
                Arc::clone(&registry),
                ctx_a,
                "a".into(),
                "gated_a".into(),
                "/shared".into(),
            ));
            gate_a.entered().await;

            let b = smol::spawn(dispatch_gated(
                Arc::clone(&registry),
                ctx_b,
                "b".into(),
                "gated_b".into(),
                "/shared".into(),
            ));
            for _ in 0..10 {
                smol::future::yield_now().await;
            }
            assert!(
                !gate_b.try_entered(),
                "fresh root context must queue behind the other root"
            );

            gate_a.release();
            let done_a = a.await;
            gate_a.exited().await;
            assert!(!done_a.is_error);

            gate_b.entered().await;
            gate_b.release();
            let done_b = b.await;
            gate_b.exited().await;
            assert!(!done_b.is_error);
        });
    }

    #[test]
    fn same_path_reentry_returns_error() {
        smol::block_on(async {
            let mut ctx = crate::tools::test_support::stub_ctx(&AgentMode::Build);
            let registry = Arc::new(ToolRegistry::new());
            ctx.registry = Arc::clone(&registry);
            registry
                .register(
                    Arc::new(RecursiveWrite),
                    ToolSource::Lua {
                        plugin: "test".into(),
                    },
                )
                .unwrap();
            registry
                .register(
                    Arc::new(InnerWrite),
                    ToolSource::Lua {
                        plugin: "test".into(),
                    },
                )
                .unwrap();
            pin(&mut ctx);

            let done = run(
                "outer".into(),
                RECURSIVE_WRITE_NAME,
                &serde_json::json!({ "path": "/reentrant" }),
                &ctx,
                CallOrigin::Nested,
            )
            .await;

            assert!(done.is_error, "reentry must surface as an error");
            assert!(
                done.output
                    .as_text()
                    .contains(SAME_PATH_MUTATION_IN_PROGRESS),
                "got: {}",
                done.output.as_text()
            );
        });
    }
    fn live_background_session() -> (SessionMailbox, SessionCoordinatorHandle) {
        let id = MakimaId::generate();
        let mailbox = SessionMailbox::new(id);
        let checkpoint: Arc<dyn CheckpointWriter<SessionCheckpoint>> = accept_all();
        let coordinator = SessionCoordinatorHandle::register(SessionCoordinatorParams {
            session_id: id,
            catalog: Default::default(),
            definitions: builtin_option_definitions(
                "test/model",
                [Arc::from("test/model")],
                false,
                false,
                false,
                makima_providers::ThinkingConfig::Off,
            ),
            persisted_options: Default::default(),
            model_policy: Arc::default(),
            checkpoint,
            mailbox: mailbox.clone(),
        })
        .unwrap();
        (mailbox, coordinator)
    }

    fn slow_tool_ctx(
        event_tx: &crate::EventSender,
        session: MakimaId,
        started: flume::Sender<()>,
        release: flume::Receiver<()>,
    ) -> ToolContext {
        let mut ctx = crate::tools::test_support::stub_ctx_with_session(
            &AgentMode::Build,
            Some(event_tx),
            None,
            session,
        );
        ctx.local_tools = Arc::new(HashMap::from([(
            SLOW_TOOL.to_owned(),
            local_tool(ToolAudience::all(), move |_, _| {
                let started = started.clone();
                let release = release.clone();
                Box::pin(async move {
                    let _ = started.send(());
                    let _ = release.recv_async().await;
                    Ok(SLOW_OUTPUT.to_owned())
                })
            }),
        )]));
        pin(&mut ctx);
        ctx
    }

    fn one_call(id: &str) -> makima_providers::StreamResponse {
        makima_providers::StreamResponse {
            message: makima_providers::Message {
                role: makima_providers::Role::Assistant,
                content: vec![makima_providers::ContentBlock::tool_use(
                    id,
                    SLOW_TOOL,
                    json!({}),
                )],
                ..Default::default()
            },
            usage: makima_providers::TokenUsage::default(),
            stop_reason: Some(makima_providers::StopReason::EndTurn),
        }
    }

    async fn next_message(mailbox: &SessionMailbox) -> String {
        let wait = async {
            loop {
                if let Some(message) = mailbox.drain().into_iter().next() {
                    break message.user_text().unwrap_or_default().to_owned();
                }
                smol::Timer::after(Duration::from_millis(10)).await;
            }
        };
        futures_lite::future::or(wait, async {
            smol::Timer::after(BACKGROUND_RESULT_TIMEOUT).await;
            panic!("background result never landed");
        })
        .await
    }

    /// Only guards against hangs; generous so a loaded runner cannot trip it.
    const BACKGROUND_RESULT_TIMEOUT: Duration = Duration::from_secs(30);
    const SLOW_TOOL: &str = "slow";
    const SLOW_OUTPUT: &str = "slow done";
    const SLOW_ID: &str = "call_slow";

    #[test]
    fn a_call_moved_before_its_permission_check_asks_nobody() {
        smol::block_on(async {
            let permissions = Arc::new(PermissionManager::new(
                PermissionsConfig::default(),
                PathBuf::from(TEST_ROOT),
                makima_config::ProjectConfig::discover(Path::new(TEST_ROOT)),
                Arc::default(),
            ));
            let (tx, rx) = flume::unbounded::<crate::Envelope>();
            let mut ctx = stub_ctx_with_permissions(&AgentMode::Build, permissions);
            ctx.event_tx = crate::EventSender::new(tx);
            ctx.answers = Some(AnswerRouter::default());
            ctx.execution_agent_id = Some(AgentId::generate());
            let (mut ctx, _hook) =
                hooked_with(ctx, Some(Permission::Run), RecordingHook::default());
            let (_run_trigger, run) = CancelToken::new();
            let scope = Arc::new(CallScope::new(
                TEST_ID.into(),
                Arc::from(HOOK_TOOL_NAME),
                "prompt".into(),
                None,
                None,
                &run,
                None,
            ));
            let _trigger = scope
                .move_to(CallHome {
                    id: TEST_ID.into(),
                    tool: Arc::from(HOOK_TOOL_NAME),
                    summary: "prompt".into(),
                    moved_by: MovedBy::User,
                })
                .unwrap();
            ctx.call = Some(scope);
            pin(&mut ctx);

            let done = dispatch_pinned(&ctx, HOOK_TOOL_NAME, &call_input(HOOK_PLAIN)).await;
            assert!(done.is_error);
            assert!(done.output.as_text().contains(MOVED_PERMISSION_ERR));
            assert_no_permission_request(&rx);
        });
    }

    #[test]
    fn a_move_withdraws_the_permission_prompt() {
        smol::block_on(async {
            let permissions = Arc::new(PermissionManager::new(
                PermissionsConfig::default(),
                PathBuf::from(TEST_ROOT),
                makima_config::ProjectConfig::discover(Path::new(TEST_ROOT)),
                Arc::default(),
            ));
            let (tx, rx) = flume::unbounded::<crate::Envelope>();
            let answers = AnswerRouter::default();
            let mut ctx = stub_ctx_with_permissions(&AgentMode::Build, permissions);
            ctx.event_tx = crate::EventSender::new(tx);
            ctx.answers = Some(answers.clone());
            ctx.execution_agent_id = Some(AgentId::generate());
            let (mut ctx, _hook) =
                hooked_with(ctx, Some(Permission::Run), RecordingHook::default());
            let (_run_trigger, run) = CancelToken::new();
            let scope = Arc::new(CallScope::new(
                TEST_ID.into(),
                Arc::from(HOOK_TOOL_NAME),
                "prompt".into(),
                None,
                None,
                &run,
                None,
            ));
            ctx.call = Some(Arc::clone(&scope));
            pin(&mut ctx);

            let dispatch = smol::spawn(async move {
                dispatch_pinned(&ctx, HOOK_TOOL_NAME, &call_input(HOOK_PLAIN)).await
            });
            let prompt = async {
                while let Ok(envelope) = rx.recv_async().await {
                    if let AgentEvent::PermissionRequest { ask, .. } = envelope.event {
                        return Some(ask);
                    }
                }
                None
            };
            let ask = futures_lite::future::or(prompt, async {
                smol::Timer::after(HANG_GUARD).await;
                None
            })
            .await
            .expect("the call must reach the prompt before the move");

            let _trigger = scope
                .move_to(CallHome {
                    id: TEST_ID.into(),
                    tool: Arc::from(HOOK_TOOL_NAME),
                    summary: "prompt".into(),
                    moved_by: MovedBy::User,
                })
                .unwrap();
            let done = dispatch.await;
            assert!(done.is_error);
            assert!(
                done.output.as_text().contains(MOVED_PERMISSION_ERR),
                "{}",
                done.output.as_text()
            );
            assert!(
                answers
                    .answer(ask, PermissionAnswer::AllowOnce.encode())
                    .is_err()
            );
        });
    }

    #[test]
    fn a_moved_call_returns_a_receipt_and_its_result_lands_as_a_message() {
        smol::block_on(async {
            let (mailbox, _coordinator) = live_background_session();
            let (event_tx, events) = flume::unbounded();
            let event_tx = crate::EventSender::new(event_tx);
            let (started_tx, started_rx) = flume::bounded(1);
            let (release_tx, release_rx) = flume::bounded(1);
            let ctx = slow_tool_ctx(&event_tx, mailbox.session_id(), started_tx, release_rx);
            let dir = tempfile::tempdir().unwrap();
            let mut session = StoredSession::new("test", "/test");
            let root = AgentId::generate();
            session.bind_root_id(root).unwrap();
            let writer = SessionWriter::open_session(dir.path(), &session).unwrap();
            let journal = Arc::new(SessionJournal::from_session(&session).unwrap());
            journal.bind_writer(writer).unwrap();
            let mut history = History::new(Vec::new()).with_journal(root, Arc::clone(&journal));
            let mover = {
                let mailbox = mailbox.clone();
                smol::spawn(async move {
                    started_rx.recv_async().await.unwrap();
                    mailbox.move_latest().unwrap();
                })
            };

            process_tool_calls(
                one_call(SLOW_ID),
                &mut RecentCalls::new(),
                ActorHistory::new(&mut history),
                &event_tx,
                &ctx,
                None,
            )
            .await
            .unwrap();
            mover.await;

            let receipt = history
                .as_slice()
                .last()
                .unwrap()
                .content
                .iter()
                .find_map(|block| match block {
                    makima_providers::ContentBlock::ToolResult { content, .. } => {
                        Some(content.as_str())
                    }
                    _ => None,
                })
                .unwrap();
            assert_eq!(receipt, USER_BACKGROUND_RECEIPT);
            assert_eq!(mailbox.outstanding(), 1);

            release_tx.send(()).unwrap();
            let message = next_message(&mailbox).await;
            assert!(message.contains(SLOW_OUTPUT), "{message}");
            assert_eq!(mailbox.outstanding(), 0);

            let mut moved = false;
            let output = loop {
                let envelope = events.recv_async().await.unwrap();
                match envelope.event {
                    AgentEvent::ToolMoved { id, .. } if id == SLOW_ID => moved = true,
                    AgentEvent::BackgroundDone(event) if event.id == SLOW_ID => break event.output,
                    _ => {}
                }
            };
            assert!(moved);
            journal.flush().await.unwrap();
            let log = read_to_string(dir.path().join(format!("{}.jsonl", session.id))).unwrap();
            let saved: Vec<_> = log
                .lines()
                .filter_map(|line| match serde_json::from_str::<Record>(line).unwrap() {
                    Record::Out { id, d } if id == SLOW_ID => Some(d),
                    _ => None,
                })
                .collect();
            assert_eq!(saved.len(), 1);
            assert_eq!(
                serde_json::to_value(&saved[0]).unwrap(),
                serde_json::to_value(&output).unwrap()
            );
        });
    }

    fn tool_result_text(history: &History) -> String {
        history
            .as_slice()
            .last()
            .unwrap()
            .content
            .iter()
            .find_map(|block| match block {
                makima_providers::ContentBlock::ToolResult { content, .. } => Some(content.clone()),
                _ => None,
            })
            .unwrap()
    }

    #[test]
    fn a_call_that_moves_and_finishes_at_once_never_loses_its_result() {
        smol::block_on(async {
            let (mailbox, _coordinator) = live_background_session();
            let (event_tx, _events) = flume::unbounded();
            let event_tx = crate::EventSender::new(event_tx);
            let (started_tx, _started_rx) = flume::bounded(1);
            let (_release_tx, release_rx) = flume::bounded(1);
            let mut ctx = slow_tool_ctx(&event_tx, mailbox.session_id(), started_tx, release_rx);
            let session = mailbox.session_id();
            ctx.local_tools = Arc::new(HashMap::from([(
                SLOW_TOOL.to_owned(),
                local_tool(ToolAudience::all(), move |_, call_ctx| {
                    let id = call_ctx.tool_use_id.clone().unwrap();
                    let mailbox = SessionMailbox::open(session).unwrap();
                    mailbox.move_call(&id, MovedBy::Tool).unwrap();
                    Box::pin(async { Ok(SLOW_OUTPUT.to_owned()) })
                }),
            )]));
            pin(&mut ctx);
            let mut history = History::new(Vec::new());

            process_tool_calls(
                one_call(SLOW_ID),
                &mut RecentCalls::new(),
                ActorHistory::new(&mut history),
                &event_tx,
                &ctx,
                None,
            )
            .await
            .unwrap();

            let text = tool_result_text(&history);
            if text == BACKGROUND_RECEIPT {
                let message = next_message(&mailbox).await;
                assert!(message.contains(SLOW_OUTPUT), "{message}");
            } else {
                assert!(text.contains(SLOW_OUTPUT), "{text}");
                assert_eq!(mailbox.outstanding(), 0);
            }
        });
    }

    #[test]
    fn a_moved_call_that_panics_reports_the_task_lost() {
        const PANIC_MESSAGE: &str = "tool blew up";
        const PANIC_NOT_SETTLED: &str = "background panic was not settled";
        const LOST_RESULT: &str = "lost";
        smol::block_on(async {
            let (mailbox, _coordinator) = live_background_session();
            let (event_tx, events) = flume::unbounded();
            let event_tx = crate::EventSender::new(event_tx);
            let (started_tx, started_rx) = flume::bounded(1);
            let (_release_tx, release_rx) = flume::bounded(1);
            let mut ctx = slow_tool_ctx(
                &event_tx,
                mailbox.session_id(),
                started_tx.clone(),
                release_rx,
            );
            let (panic_tx, panic_rx) = flume::bounded(1);
            let started = started_tx.clone();
            ctx.local_tools = Arc::new(HashMap::from([(
                SLOW_TOOL.to_owned(),
                local_tool(ToolAudience::all(), move |_, _| {
                    let started = started.clone();
                    let panic = panic_rx.clone();
                    Box::pin(async move {
                        let _ = started.send(());
                        let _ = panic.recv_async().await;
                        // A hook-free unwind: the task must catch the same
                        // payload a real panic produces without waiting on
                        // stderr capture under load.
                        std::panic::resume_unwind(Box::new(PANIC_MESSAGE));
                    })
                }),
            )]));
            pin(&mut ctx);
            let mut history = History::new(Vec::new());
            let mover = {
                let mailbox = mailbox.clone();
                smol::spawn(async move {
                    started_rx.recv_async().await.unwrap();
                    mailbox.move_latest().unwrap();
                })
            };
            let run = smol::spawn(async move {
                process_tool_calls(
                    one_call(SLOW_ID),
                    &mut RecentCalls::new(),
                    ActorHistory::new(&mut history),
                    &event_tx,
                    &ctx,
                    None,
                )
                .await
                .unwrap();
            });
            mover.await;
            run.await;
            panic_tx.send(()).unwrap();

            let delivered = async {
                loop {
                    let event = events.recv_async().await.unwrap();
                    if let AgentEvent::BackgroundDone(done) = event.event {
                        return done;
                    }
                }
            };
            let done = futures_lite::future::or(delivered, async {
                smol::Timer::after(BACKGROUND_RESULT_TIMEOUT).await;
                panic!("{PANIC_NOT_SETTLED}");
            })
            .await;
            assert!(done.is_error);
            assert!(done.output.as_text().contains(PANIC_MESSAGE));
            assert_eq!(mailbox.outstanding(), 0);
            assert!(mailbox.background_calls().is_empty());
            let messages = mailbox.drain();
            assert_eq!(messages.len(), 1);
            assert!(messages[0].user_text().unwrap().contains(LOST_RESULT));
        });
    }
}
