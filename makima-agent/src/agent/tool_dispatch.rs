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
use crate::calls::{CallGuard, CallScope, MovedBy, ToolPass};
use crate::mcp::{McpSession, TOOL_SEARCH_TOOL_NAME, UNKNOWN_MCP};
use crate::tools::hook::{
    Authority, HOOK_FAILED_REJECTION, HookCall, HookStage, OUTPUT_IS_ERROR, OUTPUT_TEXT,
    OUTPUT_TRAILER, PreToolCall, PreToolVerdict, Verdict,
};
use crate::tools::offload::{OutputLimitOptions, OutputLimits, PreviewShape};
use crate::tools::registry::{InstalledHook, RegisteredTool, ToolExecResult, ToolInvocation};
use crate::tools::{
    BATCH_TOOL_NAME, CallOrigin, DEADLINE_EXCEEDED, Deadline, LocalTool, LocalToolFn, ToolAudience,
    ToolContext, ToolOutputMode, TurnToolRoute, canonical_tool_name, is_file_write_tool,
    truncate_scope,
};
use crate::{
    AgentError, AgentEvent, EventSender, ReasonedCancelToken, ToolDoneEvent, ToolOutput, ToolRun,
    ToolStartEvent,
};
use makima_config::ToolKey;
use makima_domain::id::SessionRef;
use makima_providers::StreamResponse;
use makima_storage::session_state::{StoredCallResult, StoredCallStatus};

const MOVED_PERMISSION_ERR: &str = "tool moved to the background before permission was answered";
const BACKGROUND_RECEIPT: &str =
    "Running in the background. Its result will arrive as a message when it finishes.";
pub(crate) const USER_BACKGROUND_RECEIPT: &str = "The user moved this call to the background. Its result will arrive as a message when it finishes.";
const DOOM_LOOP_THRESHOLD: usize = 3;
const UNKNOWN_TOOL_PREFIX: &str = "unknown tool";
const UNAVAILABLE_TOOL_PREFIX: &str = "tool not available for this agent";
const MCP_PERM_SCOPE_MAX_BYTES: usize = 200;

const SOURCE_NATIVE: &str = "native";
const SOURCE_LOCAL: &str = "local";
const SOURCE_MCP: &str = "mcp";

const ERROR_CANCELLED: &str = "cancelled";
const UNFILTERABLE_LIMITED_OUTPUT: &str = "output limits with an output hook require filterable text without instructions, structured state, image, or diff";

/// The window a chain gets when the call carries no deadline of its own.
/// Generous, because a layer may shell out before it decides, but a layer that
/// parks and never comes back has to end somewhere short of "when the user
/// gives up".
const HOOK_CHAIN_MAX: Duration = Duration::from_secs(60);

fn doom_loop_message() -> String {
    format!(
        "You have called this tool with the same (or nearly identical) input {DOOM_LOOP_THRESHOLD} times in a row. You are stuck in a loop. Break out and try a different approach."
    )
}

pub(super) struct RecentCalls(VecDeque<(String, u64)>);

impl RecentCalls {
    pub(super) fn new() -> Self {
        Self(VecDeque::new())
    }

    /// Key order never matters, as `Value` hashes objects by sorted key.
    /// Whitespace around a string does not either, except to a tool that writes
    /// files, or a batch that may hold one: there a call may differ only in the
    /// indentation it corrects.
    fn hash_input(name: &str, input: &Value) -> u64 {
        let name = canonical_tool_name(name);
        let mut input = Cow::Borrowed(input);
        if !is_file_write_tool(name) && name != BATCH_TOOL_NAME {
            trim_strings(input.to_mut());
        }
        let mut h = DefaultHasher::new();
        input.hash(&mut h);
        h.finish()
    }

    fn is_doom_loop(&self, name: &str, input: &Value) -> bool {
        let hash = Self::hash_input(name, input);
        self.0.len() >= DOOM_LOOP_THRESHOLD - 1
            && self
                .0
                .iter()
                .rev()
                .take(DOOM_LOOP_THRESHOLD - 1)
                .all(|(n, h)| n == name && *h == hash)
    }

    fn record(&mut self, name: String, input: &Value) {
        let hash = Self::hash_input(&name, input);
        self.0.push_back((name, hash));
        if self.0.len() > DOOM_LOOP_THRESHOLD {
            self.0.pop_front();
        }
    }
}

fn trim_strings(value: &mut Value) {
    match value {
        Value::String(text) => *text = text.trim().to_owned(),
        Value::Array(items) => items.iter_mut().for_each(trim_strings),
        Value::Object(fields) => fields.values_mut().for_each(trim_strings),
        _ => {}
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
                run: None,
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

fn finished_run(input: &Value, started: Instant) -> Option<ToolRun> {
    Some(ToolRun {
        input: Arc::new(input.clone()),
        duration: started.elapsed(),
    })
}

fn rejected(id: String, name: &str, reason: String) -> ToolDoneEvent {
    ToolDoneEvent {
        id,
        tool: Arc::from(name),
        output: ToolOutput::Plain(reason.into()),
        is_error: true,
        annotation: None,
        written_path: None,
        run: None,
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
                run: None,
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
        run: None,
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
    let execution_started = Instant::now();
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
    let run = finished_run(input, execution_started);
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
                run,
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
            ToolDoneEvent {
                run,
                ..done_error(message)
            }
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
    let started = Instant::now();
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
        run: finished_run(input, started),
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
    let started = Instant::now();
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
        run: finished_run(input, started),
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
        run: None,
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
    if ctx.cancel.is_cancelled() {
        return done(ERROR_CANCELLED.into(), true);
    }
    mcp.mark_loaded(&tool, origin);
    let started = Instant::now();
    let Ok(result) = ctx.cancel.race(mcp.call_bound_tool(binding, input)).await else {
        return done(ERROR_CANCELLED.into(), true);
    };
    let run = finished_run(input, started);
    let done = match result {
        Ok(text) => done(text, false),
        Err(e) => done(e.to_string(), true),
    };
    ToolDoneEvent { run, ..done }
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

    let owner = ctx.managed_turn.as_ref().and_then(|turn| {
        let actor = turn
            .manager()
            .actor(turn.agent_id())
            .inspect_err(|error| warn!(%error, "tool calls cannot move to the background"))
            .ok()?;
        Some((actor, turn.turn_id()))
    });
    // Kept until the results are in the history, and by a call that moves to
    // the background until its agent has the result.
    let passes = pass_gate(&runnable, ctx, cancel_reason).await;
    if ctx.managed_turn.is_some() && passes.len() < runnable.len() {
        if restarting || cancel_reason.is_some_and(ReasonedCancelToken::is_suspended) {
            return Err(AgentError::Cancelled);
        }
        for (id, ..) in runnable.drain(..) {
            let done = ToolDoneEvent::error(id, ERROR_CANCELLED);
            if let Some(journal) = &journal {
                journal.record_tool_output(&done.id, &done.output);
            }
            event_tx.try_send(AgentEvent::ToolDone(Box::new(done.clone())));
            immediate_errors.push(done);
        }
    }
    let (move_tx, move_rx) = flume::unbounded::<String>();
    let (result_tx, result_rx) = flume::unbounded::<ToolDoneEvent>();
    let mut pending: HashMap<String, smol::Task<()>> = HashMap::new();
    let mut scopes: HashMap<String, Arc<CallScope>> = HashMap::new();

    for (index, (id, name, input, repeated)) in runnable.into_iter().enumerate() {
        let pass = passes.get(index).cloned();
        let tool_name: Arc<str> = Arc::from(name.as_str());
        let scope = Arc::new(CallScope::new(
            id.clone(),
            Arc::clone(&tool_name),
            call_summary(&ctx.registry, &name, &input),
            owner.as_ref().map(|(actor, _)| actor.agent_id()),
            &ctx.cancel,
            Some(move_tx.clone()),
        ));
        let registered = owner
            .as_ref()
            .map(|(actor, turn)| actor.register_call(*turn, Arc::clone(&scope)));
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
        let task_scope = Arc::clone(&scope);
        let cancel_reason = cancel_reason.cloned();
        let journal = journal.clone();
        let task = smol::spawn(async move {
            let _pass = pass;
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
                drop(registered);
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
                // receipt. Either way the result arrives as a message.
                let _ = task_scope.claim_receipt();
                if let Some(registered) = registered {
                    registered.settle(StoredCallResult {
                        status: match (lost, done.is_error) {
                            (true, _) => StoredCallStatus::Lost,
                            (false, true) => StoredCallStatus::Failed,
                            (false, false) => StoredCallStatus::Finished,
                        },
                        text: done.output.as_text().to_string(),
                    });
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
    let mut moved = Vec::new();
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
                    // No result reaches the history, receipts included, and
                    // the calls stay pending for the next resume to run again.
                    if let Some((actor, _)) = &owner {
                        actor.end_calls(&scopes.into_values().collect::<Vec<_>>());
                    }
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
                moved.push(Arc::clone(scope));
                results.push(ToolDoneEvent {
                    id,
                    tool: Arc::from(scope.tool()),
                    output: ToolOutput::Plain(moved_receipt(scope).into()),
                    is_error: false,
                    annotation: None,
                    written_path: None,
                    run: None,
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
        let mut push = || history.push_observation(tool_msg.clone());
        match &owner {
            Some((actor, _)) if !moved.is_empty() => actor.save_receipts(&moved, push),
            _ => push(),
        }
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

/// Waits until {calls} may start. Fewer passes than calls mean that the turn
/// was cancelled meanwhile.
async fn pass_gate(
    calls: &[(String, String, Value, bool)],
    ctx: &ToolContext,
    cancel_reason: Option<&ReasonedCancelToken>,
) -> Vec<ToolPass> {
    let mut passes = Vec::with_capacity(calls.len());
    let Some(turn) = &ctx.managed_turn else {
        return passes;
    };
    let manager = turn.manager();
    let passing = async {
        for (_, name, input, _) in calls {
            let summary = call_summary(&ctx.registry, name, input);
            let what = format!("{name}: {}", summary.lines().next().unwrap_or_default());
            passes.push(manager.tool_gate().pass(what).await);
        }
    };
    let cancelled = async {
        match cancel_reason {
            Some(cancel) => {
                futures_lite::future::or(ctx.cancel.cancelled(), cancel.suspended()).await;
            }
            None => ctx.cancel.cancelled().await,
        }
    };
    futures_lite::future::or(passing, cancelled).await;
    passes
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
mod tests;
