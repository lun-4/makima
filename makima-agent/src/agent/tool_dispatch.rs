use makima_domain::LockExt;
use std::borrow::Cow;
use std::collections::hash_map::DefaultHasher;
use std::collections::{HashMap, HashSet, VecDeque};
use std::hash::{Hash, Hasher};
use std::mem;
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures_lite::FutureExt;
use serde_json::{Value, json};
use tracing::{debug, error, warn};

use crate::actor::ActorHistory;
use crate::actor::calls::RegisteredCall;
use crate::calls::{
    Answers, CallFeed, CallSaver, CallScope, CallSpec, ModelCall, MovedBy, StartedCall, ToolPass,
};
use crate::mcp::{McpSession, TOOL_SEARCH_TOOL_NAME, wire_tool_name};
use crate::permissions::PermissionError;
use crate::tools::hook::{
    Authority, HOOK_FAILED_REJECTION, HookCall, HookStage, Layers, OUTPUT_IS_ERROR, OUTPUT_TEXT,
    OUTPUT_TRAILER, PreToolCall, PreToolVerdict, Verdict,
};
use crate::tools::hook_output;
use crate::tools::offload::{OutputLimitOptions, OutputLimits, PreviewShape};
use crate::tools::registry::{InstalledHook, RegisteredTool, ToolExecResult, ToolInvocation};
use crate::tools::{
    DEADLINE_EXCEEDED, Deadline, LocalTool, LocalToolFn, TIMEOUT_CLEANUP_FINALIZATION_TIMEOUT,
    ToolAudience, ToolContext, ToolOutputMode, TurnToolRoute, canonical_tool_name,
    is_file_write_tool, truncate_scope,
};
use crate::{
    AgentError, AgentEvent, CancelToken, EventSender, ReasonedCancelToken, ToolDoneEvent,
    ToolOutput, ToolRun,
};
use makima_config::ToolKey;
use makima_domain::id::SessionRef;
use makima_providers::{ContentBlock, Message, StreamResponse};
use makima_storage::session_state::{StoredCallResult, StoredCallStatus};

const BACKGROUND_RECEIPT: &str =
    "Running in the background. Its result will arrive as a message when it finishes.";
pub(crate) const USER_BACKGROUND_RECEIPT: &str = "The user moved this call to the background. Its result will arrive as a message when it finishes.";
/// Each reader of a session stops at 128 levels, and a record, its group and a line of the wire are around
/// an input. A deeper one would leave a session that nobody opens again.
const MOST_INPUT_LEVELS: usize = 100;
const TOO_DEEP: &str = "The arguments are nested more than 100 levels deep, so the call did not run. Call it again with flatter arguments.";
const DOOM_LOOP_THRESHOLD: usize = 3;
const UNKNOWN_TOOL_PREFIX: &str = "unknown tool";
/// Starts the error for a hook whose answer is no output, before its slot.
const BAD_HOOK_OUTPUT: &str = "output held back: invalid answer from hook";
/// Starts the error for an output whose hook a cancel cut off, before the plugins
/// that have a layer on it.
pub(crate) const HOOK_CUT_OFF: &str =
    "output held back: the call was cancelled, and the output hook of plugin";
pub(crate) const NOT_FINISHED: &str = "did not finish";
const NO_OUTPUT_TEXT: &str = "it has no text";
const BAD_OUTPUT_FIELDS: &str = "its diff does not parse";
const MAY_HAVE_RUN: &str = "The call may have run all the same.";
const DID_NOT_RUN: &str = "The call did not run.";
const UNAVAILABLE_TOOL_PREFIX: &str = "tool not available for this agent";
const MCP_PERM_SCOPE_MAX_BYTES: usize = 200;

const SOURCE_NATIVE: &str = "native";
const SOURCE_LOCAL: &str = "local";
const SOURCE_MCP: &str = "mcp";

const ERROR_CANCELLED: &str = "cancelled";

/// The window a chain gets when the call carries no deadline of its own.
/// Generous, because a layer may shell out before it decides, but a layer that
/// parks and never comes back has to end somewhere short of "when the user
/// gives up".
const HOOK_CHAIN_MAX: Duration = Duration::from_secs(60);

/// How long the output hooks may go on after a cancel, to filter what the calls
/// did until then. It counts from the cancel, so all calls that it reached share
/// it. The next turn waits for it, since its request holds the results.
#[cfg(not(test))]
const CANCELLED_FILTER_MAX: Duration = Duration::from_secs(2);
/// The tests of this crate end it themselves, however slow the machine is.
#[cfg(test)]
pub(crate) const CANCELLED_FILTER_MAX: Duration = Duration::from_secs(60);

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
    /// files, or to one that makes calls ({holds_calls}) and may hold such a
    /// call: there a call may differ only in the indentation it corrects.
    fn hash_input(name: &str, input: &Value, holds_calls: bool) -> u64 {
        let mut input = Cow::Borrowed(input);
        if !is_file_write_tool(canonical_tool_name(name)) && !holds_calls {
            trim_strings(input.to_mut());
        }
        let mut h = DefaultHasher::new();
        input.hash(&mut h);
        h.finish()
    }

    fn is_doom_loop(&self, name: &str, hash: u64) -> bool {
        self.0.len() >= DOOM_LOOP_THRESHOLD - 1
            && self
                .0
                .iter()
                .rev()
                .take(DOOM_LOOP_THRESHOLD - 1)
                .all(|(n, h)| n == name && *h == hash)
    }

    /// Whether the call repeats the ones before it. It counts for the next one.
    fn repeats(&mut self, name: &str, input: &Value, holds_calls: bool) -> bool {
        let hash = Self::hash_input(name, input, holds_calls);
        let repeats = self.is_doom_loop(name, hash);
        self.record(name.to_owned(), hash);
        repeats
    }

    fn record(&mut self, name: String, hash: u64) {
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
///
/// This runs what a tool or a plugin calls, and settles it. The model's own
/// calls go through [`process_tool_calls`], because they can leave their turn.
pub async fn run(name: &str, input: &Value, ctx: &ToolContext) -> ToolDoneEvent {
    let done = run_call(name, input, ctx, false).await;
    if let Some(call) = &ctx.call {
        call.settle(done.clone());
    }
    done
}

/// A call that a tool or a plugin makes from {ctx}.
pub fn nested_call(ctx: &ToolContext, name: &str, input: &Value) -> Arc<CallScope> {
    let spec = call_spec(&ctx.registry, &resolve(ctx, name).name, input);
    CallScope::nested(ctx.call.as_ref(), spec, &ctx.event_tx, &ctx.cancel)
}

/// Records a call that the tool in {ctx} decides not to make, because of
/// {reason}. Like one whose permission was denied, it says what it would have
/// done.
pub async fn refuse_call(ctx: &ToolContext, name: &str, input: &Value, reason: &str) {
    let call = nested_call(ctx, name, input);
    let ctx = ctx.for_child(Arc::clone(&call));
    let tool = Arc::from(name);
    let entry = ctx.registry.get(name);
    match entry.and_then(|entry| entry.try_parse(input)) {
        Some(invocation) => start_native(&ctx, &tool, invocation.as_ref(), input).await,
        None => start_raw(&ctx, &tool, call.summary().to_owned(), input),
    }
    call.settle(rejected(&ctx, name, reason));
}

/// The agent's pre-tool-call hook on {input}: the input to go on with, or
/// why the call is rejected. An abort also stops the calls that follow.
async fn judge<'a>(
    ctx: &ToolContext,
    name: &str,
    input: &'a Value,
) -> Result<Cow<'a, Value>, String> {
    match pre_tool_call(ctx, name, input).await {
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
async fn run_call(name: &str, input: &Value, ctx: &ToolContext, repeated: bool) -> ToolDoneEvent {
    let resolved = resolve(ctx, name);
    let name = &*resolved.name;
    if let Some(reason) = ctx.tool_abort.get() {
        return rejected(ctx, name, reason.clone());
    }
    if let Some(refusal) = ctx.withheld_refusal(name) {
        debug!(tool = %name, "call to a withheld tool refused");
        return rejected(ctx, name, refusal);
    }
    let unavailable = matches!(resolved.route, Route::Unknown);
    let denied = if unavailable {
        None
    } else {
        authorize_mode(&resolved, ctx).err()
    };
    let input = match judge(ctx, name, input).await {
        Ok(input) => input,
        Err(reason) => return rejected(ctx, name, reason),
    };
    // The agent's hook judges every call it makes, so a budget it keeps
    // holds for calls that cannot run too; the gate still stops them.
    if unavailable {
        return run_inner(&resolved, &input, ctx).await.done;
    }
    if let Some(reason) = denied {
        warn!(tool = %name, reason = %reason, "tool blocked by mode");
        return rejected(ctx, name, reason);
    }
    if repeated {
        warn!(tool = %name, "doom loop detected, skipping execution");
        return rejected(ctx, name, doom_loop_message());
    }
    let hook = Hook::of(ctx, &resolved);

    let verdict = match &hook {
        Some(hook) => hook.filter_input(&input).await,
        None => Verdict::Unchanged,
    };
    let input = match verdict {
        Verdict::Unchanged => input,
        Verdict::Replaced(value) => {
            debug!(tool = %name, "input hook rewrote the call");
            Cow::Owned(value)
        }
        Verdict::Denied(reason) | Verdict::Broken(reason) => {
            warn!(tool = %name, reason = %reason, "input hook stopped the call");
            return rejected(ctx, name, reason);
        }
    };

    if let Err(reason) = authorize_mode(&resolved, ctx) {
        return rejected(ctx, name, reason);
    }
    if let Some(reason) = ctx.tool_abort.get() {
        return rejected(ctx, name, reason.clone());
    }
    let is_mcp = matches!(resolved.route, Route::Mcp(..));
    let mut execution_ctx = ctx.clone();
    execution_ctx.tool_claim = None;
    execution_ctx.pending_output_limits = hook
        .as_ref()
        .filter(|hook| !hook.promised.is_empty())
        .map(|_| Arc::new(Mutex::new(None)));
    if execution_ctx.pending_output_limits.is_some()
        && let Some(call) = &ctx.call
    {
        call.feed().await_hook();
    }
    let Finished { mut done, refusal } = run_inner(&resolved, &input, &execution_ctx).await;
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
        authority: hook.authority,
        promised: Arc::clone(&hook.promised),
    });
    let mut pending = finalization.and_then(|metadata| metadata.limits);
    if let Some(opts) = pending.as_mut()
        && let Some(text) = done.output.text_mut()
    {
        opts.prepare_for_output_hook(text);
    }
    let deadline = output_ctx
        .deadline
        .instant()
        .or_else(|| pending.as_ref().and_then(|opts| opts.deadline));
    let denied = if let Some(hook) = &output_hook {
        hook.filter_output(&mut done, refusal.as_deref(), deadline, pending.as_mut())
            .await
    } else {
        false
    };
    if !denied
        && let Some(mut opts) = pending
        && let Some(text) = done.output.text_mut()
    {
        opts.recover_filtered_trailer(text);
        if ctx.output_mode == ToolOutputMode::Full {
            *text = opts.apply_trailer(mem::take(text));
        } else {
            // A partial output still gets the time to be saved, as without a hook,
            // while somebody waits for it.
            let cancelled = ctx.cancel.is_cancelled();
            let cancel = match &ctx.call {
                Some(call) if cancelled => call.output_hooks(),
                _ => &ctx.cancel,
            };
            opts.deadline = match (deadline, opts.deadline) {
                _ if cancelled => Some(Instant::now() + TIMEOUT_CLEANUP_FINALIZATION_TIMEOUT),
                (Some(left), Some(right)) => Some(left.min(right)),
                (left, right) => left.or(right),
            };
            *text = opts
                .apply(
                    mem::take(text),
                    ctx.offload.clone(),
                    ctx.saved_output_advice(),
                    Some(cancel),
                )
                .await;
        }
    }
    if mcp_succeeded
        && !done.is_error
        && ctx.output_mode == ToolOutputMode::Compact
        && let Some(store) = ctx.offload.clone()
    {
        let text = done.output.as_text();
        let opts = OutputLimitOptions {
            deadline: ctx.deadline.instant(),
            trailer: None,
            shape: PreviewShape::Head,
            lines_clipped: false,
            limits: OutputLimits::from_config(&ctx.config),
        };
        let limited = opts
            .apply(
                text,
                Some(store),
                ctx.saved_output_advice(),
                Some(&ctx.cancel),
            )
            .await;
        done.output = ToolOutput::Plain(limited.into());
    }
    if let Some(path) = ctx.mode.plan_path().filter(|path| done.wrote_to(path))
        && let Some(turn) = &ctx.managed_turn
    {
        let access = turn.state_access();
        let result = CancelToken::with_effect(&[&ctx.cancel], || {
            crate::plan_state::set_written_with_access(&access, path, true)
        });
        if !matches!(result, Some(Ok(_))) {
            // A frontend offers a plan for approval by this.
            done.written_path = None;
        }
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
async fn pre_tool_call(ctx: &ToolContext, tool: &str, input: &Value) -> PreToolVerdict {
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
        tool_id: ctx.call_id().unwrap_or_default(),
        input,
        origin: ctx.origin(),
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

/// Why an output is held back whose hook answered with {what}.
fn bad_hook_output(tool: &str, what: &str) -> String {
    let reason = format!("{BAD_HOOK_OUTPUT} tool.{tool}.output: {what}");
    warn!(tool, reason, "output held back by a broken hook");
    reason
}

/// A call that dispatch is done with.
struct Finished {
    done: ToolDoneEvent,
    /// Why the host refused the call, in words that quote nothing of it. The text
    /// in {done} can quote what an input hook put into the call.
    refusal: Option<String>,
}

impl From<ToolDoneEvent> for Finished {
    fn from(done: ToolDoneEvent) -> Self {
        Self {
            done,
            refusal: None,
        }
    }
}

/// What the model reads of {done} when its hook broke in the way {broken} says.
/// A text that nobody filtered can hold what the hook takes out, so all that
/// stands is a {refusal}.
fn unfiltered(done: &ToolDoneEvent, refusal: Option<&str>, broken: &str) -> String {
    if let Some(refusal) = refusal {
        return refusal.to_owned();
    }
    let ran = match done.run {
        Some(_) => MAY_HAVE_RUN,
        None => DID_NOT_RUN,
    };
    format!("{broken}. {ran}")
}

/// The hook installed on this registry, bound to one call. `None` when nobody
/// installed one, or when the name routes nowhere to run.
struct Hook<'a> {
    installed: InstalledHook,
    ctx: &'a ToolContext,
    tool: &'a str,
    authority: Authority,
    /// The layers on the output when the call began.
    promised: Layers,
}

impl<'a> Hook<'a> {
    fn of(ctx: &'a ToolContext, resolved: &'a Resolved<'_>) -> Option<Self> {
        let installed = ctx.registry.hook()?;
        Some(Self {
            ctx,
            tool: &resolved.name,
            authority: resolved.route.authority()?,
            promised: installed.layers(&resolved.name, HookStage::Output),
            installed,
        })
    }

    async fn filter_input(&self, input: &Value) -> Verdict {
        if !self.installed.wraps(self.tool, HookStage::Input) {
            return Verdict::Unchanged;
        }
        self.fire(HookStage::Input, input.clone(), None).await
    }

    /// Makes the finished event what the hook left of it. Returns whether that
    /// is an error in place of the output, which has nothing to limit or save.
    async fn filter_output(
        &self,
        done: &mut ToolDoneEvent,
        refusal: Option<&str>,
        deadline: Option<Instant>,
        limits: Option<&mut OutputLimitOptions>,
    ) -> bool {
        if self.promised.is_empty() && !self.installed.wraps(self.tool, HookStage::Output) {
            return false;
        }
        // The hook can drop the diff that says so.
        done.written_path = done.written_path().map(str::to_owned);
        let trailer = limits.as_ref().and_then(|opts| opts.trailer.as_deref());
        let given = hook_output::describe(&done.output, done.is_error, trailer);
        let verdict = self.fire(HookStage::Output, given.clone(), deadline).await;
        let broken = |reason: &str| {
            let text = unfiltered(done, refusal, reason);
            (json!({ OUTPUT_TEXT: text, OUTPUT_IS_ERROR: true }), true)
        };
        let (answer, denied) = match verdict {
            Verdict::Unchanged => {
                if let Some(call) = &self.ctx.call {
                    call.feed().pass_hook();
                }
                return false;
            }
            // Nothing left to stop, so the reason becomes what the model reads.
            Verdict::Denied(reason) => {
                (json!({ OUTPUT_TEXT: reason, OUTPUT_IS_ERROR: true }), true)
            }
            Verdict::Replaced(answer) if answer[OUTPUT_TEXT].is_string() => (answer, false),
            Verdict::Replaced(_) => broken(&bad_hook_output(self.tool, NO_OUTPUT_TEXT)),
            Verdict::Broken(reason) => broken(&reason),
        };
        let text = answer[OUTPUT_TEXT].as_str().unwrap_or_default().to_owned();
        if let Some(opts) = limits {
            opts.trailer = answer[OUTPUT_TRAILER].as_str().map(str::to_owned);
        }
        if let Some(is_error) = answer[OUTPUT_IS_ERROR].as_bool() {
            done.is_error = is_error;
        }
        // What the tool drew came before the hook.
        if let Some(call) = &self.ctx.call {
            call.feed().clear_body();
        }
        debug!(tool = %self.tool, "output hook rewrote the output");
        let output = mem::replace(&mut done.output, ToolOutput::Plain(String::new().into()));
        let left = if denied {
            Ok(hook_output::withhold(output, text))
        } else {
            hook_output::rewrite(output, text, &given, answer)
        };
        match left {
            Ok(output) => {
                done.output = output;
                denied
            }
            // The error can quote the output.
            Err(_) => {
                let reason = bad_hook_output(self.tool, BAD_OUTPUT_FIELDS);
                done.output = ToolOutput::Plain(unfiltered(done, refusal, &reason).into());
                done.is_error = true;
                true
            }
        }
    }

    /// Asks the hook, until the deadline or a cancel ends the wait. Those are
    /// looked at first, so an answer that comes after them does not count, and a
    /// hook that has no time left is not asked at all.
    async fn fire(&self, stage: HookStage, value: Value, deadline: Option<Instant>) -> Verdict {
        let cancel = match (stage, &self.ctx.call) {
            (HookStage::Output, Some(call)) => call.output_hooks(),
            _ => &self.ctx.cancel,
        };
        let call = HookCall {
            tool: self.tool,
            tool_id: self.ctx.call_id().unwrap_or_default(),
            session_id: self.ctx.session_id.as_ref().map(SessionRef::as_str),
            agent: self
                .ctx
                .managed_turn
                .as_ref()
                .map(|turn| turn.manager().reference(turn.agent_id())),
            origin: self.ctx.origin(),
            output_mode: self.ctx.output_mode,
            authority: self.authority,
            cancel,
            deadline: deadline.map_or_else(|| self.window(), |at| at.min(self.window())),
            promised: match stage {
                HookStage::Input => &[],
                HookStage::Output => &self.promised,
            },
        };
        let expired = async {
            smol::Timer::at(call.deadline).await;
            Verdict::Denied(DEADLINE_EXCEEDED.to_owned())
        };
        let answered = async { self.installed.run(stage, value, &call).await };
        let _limit = self.limit(stage);
        futures_lite::future::or(
            self.cut_off(stage, cancel),
            futures_lite::future::or(expired, answered),
        )
        .await
    }

    /// Ends the wait for a hook after a cancel, with what stands then. Nobody
    /// needs what an input hook has to say about a call that will not run. An
    /// output hook gets [`CANCELLED_FILTER_MAX`], or less when {hooks} fires.
    async fn cut_off(&self, stage: HookStage, hooks: &CancelToken) -> Verdict {
        self.ctx.cancel.cancelled().await;
        if stage == HookStage::Input {
            return Verdict::Denied(ERROR_CANCELLED.to_owned());
        }
        futures_lite::future::or(hooks.cancelled(), filter_time_over(&self.ctx.cancel)).await;
        if let Some(call) = &self.ctx.call {
            call.end_now();
        }
        let cancelled_at = self.ctx.cancel.cancelled_at();
        let what = if cancelled_at.is_some_and(|at| at.elapsed() >= CANCELLED_FILTER_MAX) {
            let limit = CANCELLED_FILTER_MAX.as_secs();
            format!("{NOT_FINISHED} within {limit} seconds")
        } else {
            NOT_FINISHED.to_owned()
        };
        let mut plugins = self.promised.to_vec();
        if plugins.is_empty() {
            plugins = self.installed.layers(self.tool, stage).to_vec();
        }
        plugins.dedup();
        let plugins = plugins.join("', '");
        warn!(
            tool = self.tool,
            plugins, what, "output of a cancelled call held back"
        );
        Verdict::Broken(format!("{HOOK_CUT_OFF} '{plugins}' {what}"))
    }

    /// Ends the output hook when its time after a cancel is over. A call that a
    /// Lua tool made is dispatched on the Lua thread, and a hook that loops holds
    /// that up, so the limit runs elsewhere.
    fn limit(&self, stage: HookStage) -> Option<smol::Task<()>> {
        let call = self
            .ctx
            .call
            .as_ref()
            .filter(|_| stage == HookStage::Output)?;
        let call = Arc::clone(call);
        Some(smol::spawn(async move {
            filter_time_over(call.cancel()).await;
            call.end_now();
        }))
    }

    /// Read when a stage fires, not once per call: the input chain and the tool
    /// spend from the same budget, so an output chain handed the entry-time
    /// answer would inherit a window the call already used up.
    fn window(&self) -> Instant {
        let cap = Instant::now() + HOOK_CHAIN_MAX;
        self.ctx.deadline.instant().map_or(cap, |at| at.min(cap))
    }
}

/// Waits until {cancel} has fired and [`CANCELLED_FILTER_MAX`] has passed since.
async fn filter_time_over(cancel: &CancelToken) {
    cancel.cancelled().await;
    if let Some(at) = cancel.cancelled_at() {
        smol::Timer::at(at + CANCELLED_FILTER_MAX).await;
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

/// The one name of a tool, whatever the call wrote, paired with where it goes.
/// An MCP tool has the name it is offered under, `server__tool`. Hooks, modes and
/// the turn's bindings decide by this name, so only [`resolve`] builds one, and no
/// caller can act on a name it forgot to canonicalize.
struct Resolved<'a> {
    name: Cow<'a, str>,
    route: Route<'a>,
}

/// Precedence, highest first: client (ACP) tools, the registry, then MCP.
/// The context is the only input, because resolving against one session and
/// executing against another is how a tool escapes its audience.
fn resolve<'a>(ctx: &'a ToolContext, name: &'a str) -> Resolved<'a> {
    // Names coming back from model JSON (batch children, `call_tool`, the
    // interpreter bridge) never passed through streaming.rs.
    let name = Cow::Borrowed(canonical_tool_name(name));
    if let Some(route) = own_route(ctx, &name) {
        return Resolved { name, route };
    }
    let Some(mcp) = ctx.mcp.as_ref() else {
        let route = Route::Unknown;
        return Resolved { name, route };
    };
    let Some(qualified) = mcp.resolve(&name) else {
        let route = if name == TOOL_SEARCH_TOOL_NAME {
            Route::ToolSearch(mcp)
        } else {
            Route::Unknown
        };
        return Resolved { name, route };
    };
    let name = Cow::Owned(wire_tool_name(&qualified).into_owned());
    // A tool that has this name hides the MCP tool under the other one too.
    let route = own_route(ctx, &name).unwrap_or(Route::Mcp(mcp, qualified));
    Resolved { name, route }
}

fn own_route<'a>(ctx: &'a ToolContext, name: &str) -> Option<Route<'a>> {
    match ctx.local_tools.get(name) {
        Some(local) => Some(Route::Local(local)),
        None => ctx.registry.get(name).map(Route::Native),
    }
}

/// Whether {names}, as the user wrote them, have the tool {resolved}. Only an MCP
/// tool can be there as `server.tool` too: a plugin tool that took the name
/// `server__tool` is not the tool the user meant.
fn lists_tool(names: &[String], resolved: &Resolved<'_>) -> bool {
    names.iter().any(|listed| {
        *listed == *resolved.name
            || matches!(&resolved.route, Route::Mcp(_, qualified) if **listed == **qualified)
    })
}

fn finished_run(input: &Value, started: Instant) -> Option<ToolRun> {
    Some(ToolRun {
        input: Arc::new(input.clone()),
        duration: started.elapsed(),
    })
}

fn rejected(ctx: &ToolContext, name: &str, reason: impl Into<String>) -> ToolDoneEvent {
    ToolDoneEvent::failed(ctx.call_ref(), Arc::from(name), reason)
}

fn binding_matches(resolved: &Resolved<'_>, ctx: &ToolContext) -> bool {
    let Some(pinned) = ctx.turn_bindings.get(&resolved.name) else {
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
            &resolved.name,
            &ctx.registry,
            &ctx.local_tools,
            ctx.mcp.as_ref(),
        )
}

pub(crate) fn authorize_advertised(ctx: &ToolContext, name: &str) -> bool {
    let resolved = resolve(ctx, name);
    in_mode(ctx, &resolved) && offered(ctx, &resolved)
}

/// Whether {name} could be advertised in a mode that allows every tool.
pub(crate) fn offered_in_any_mode(ctx: &ToolContext, name: &str) -> bool {
    offered(ctx, &resolve(ctx, name))
}

/// Whether the current mode allows {name}.
pub(crate) fn mode_allows(ctx: &ToolContext, name: &str) -> bool {
    in_mode(ctx, &resolve(ctx, name))
}

fn in_mode(ctx: &ToolContext, resolved: &Resolved<'_>) -> bool {
    ctx.mode_def.as_ref().is_some_and(|mode| {
        mode.tools
            .as_ref()
            .is_none_or(|names| lists_tool(names, resolved))
    })
}

fn offered(ctx: &ToolContext, resolved: &Resolved<'_>) -> bool {
    let available = match &resolved.route {
        Route::Native(entry) => {
            entry.tool.audience().contains(ctx.audience)
                && ctx.tool_filter.matches(&resolved.name)
                && (entry.tool.enabled_by_default() || ctx.advertised_attachment(entry).is_some())
        }
        Route::Local(local) => local.audience.contains(ctx.audience),
        Route::Mcp(_, qualified) => ctx.tool_filter.matches_mcp(qualified),
        Route::ToolSearch(_) => ctx.tool_filter.matches_mcp(TOOL_SEARCH_TOOL_NAME),
        Route::Unknown => false,
    };
    available && binding_matches(resolved, ctx)
}

fn authorize_mode(resolved: &Resolved<'_>, ctx: &ToolContext) -> Result<(), String> {
    if authorize_advertised(ctx, &resolved.name) {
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
async fn run_inner(resolved: &Resolved<'_>, input: &Value, ctx: &ToolContext) -> Finished {
    let name = &*resolved.name;
    match &resolved.route {
        Route::Local(local) => run_local_tool(&local.handler, name, input, ctx)
            .await
            .into(),
        Route::Native(entry) => run_native_tool(entry.clone(), name, input, ctx).await,
        Route::ToolSearch(mcp) => run_tool_search(mcp, input, ctx).into(),
        Route::Mcp(mcp, qualified) => {
            execute_mcp_tool(ctx, mcp, name, Arc::clone(qualified), input).await
        }
        Route::Unknown => {
            warn!(tool = %name, "unknown tool");
            rejected(ctx, name, format!("{UNKNOWN_TOOL_PREFIX}: {name}")).into()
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

async fn start_native(
    ctx: &ToolContext,
    tool: &Arc<str>,
    invocation: &dyn ToolInvocation,
    input: &Value,
) {
    let header = invocation.start_header().await;
    if let Some(call) = &ctx.call {
        call.feed().start(StartedCall {
            tool: Arc::clone(tool),
            summary: header.text(),
            input: Arc::new(input.clone()),
            header: header.snapshot(),
            annotation: invocation.start_annotation(),
            output: invocation.start_output(ctx),
        });
    }
}

async fn run_native_tool(
    entry: RegisteredTool,
    name: &str,
    input: &Value,
    ctx: &ToolContext,
) -> Finished {
    let tool_id: Arc<str> = Arc::from(entry.tool.name());
    let started = Instant::now();

    let failed = |msg: String| ToolDoneEvent::failed(ctx.call_ref(), Arc::clone(&tool_id), msg);
    let done_error = |msg: String| Finished::from(failed(msg));
    let refused = |reason: String| Finished {
        done: failed(reason.clone()),
        refusal: Some(reason),
    };

    if !entry.tool.audience().contains(ctx.audience) {
        warn!(tool = %name, audience = ?ctx.audience, "tool blocked by audience");
        return refused(format!("{UNAVAILABLE_TOOL_PREFIX}: {name}"));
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
                return refused(crate::tools::PLAN_WRITE_RESTRICTED.into());
            }
        }
        if let Some(reason) = ctx.permissions.boundary_block_reason(target) {
            return done_error(reason);
        }
    }

    start_native(ctx, &tool_id, invocation.as_ref(), input).await;
    invocation.start(ctx).await;

    if name.contains('.') {
        return done_error(format!("native tool with a dotted name: {name}"));
    }
    if let Err(error) = enforce_permission(invocation.as_ref(), name, ctx).await {
        return Finished {
            done: failed(error.to_string()),
            refusal: Some(error.without_scope()),
        };
    }
    let locked = match mutable_path {
        Some(target) => {
            if let Some(allowed) = ctx.restrict_write_to()
                && !restricted_mutation_target(&target, &allowed, ctx)
            {
                return refused(crate::tools::PLAN_WRITE_RESTRICTED.into());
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
                name: Cow::Borrowed(name),
                route: Route::Native(entry.clone()),
            },
            ctx,
        )
    {
        return refused(format!("{UNAVAILABLE_TOOL_PREFIX}: {name}"));
    }
    // A sibling may have aborted the turn while this call waited for its
    // permission or lock: nothing starts once the latch is set.
    if let Some(reason) = ctx.tool_abort.get() {
        return refused(reason.clone());
    }
    if let Some(call) = &ctx.call {
        call.feed().execute();
    }

    let claim = if ctx.origin().is_model() && !entry.tool.enabled_by_default() {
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
        Err(_) => {
            return ToolDoneEvent {
                run: finished_run(input, execution_started),
                ..failed("Tool completion owner disconnected".into())
            }
            .into();
        }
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
                output,
                is_error: false,
                annotation: result.annotation,
                written_path: result.written_path,
                run,
                ..failed(String::new())
            }
            .into()
        }
        Err(message) => {
            warn!(
                tool = %name,
                source = %entry.source.as_log_field(),
                elapsed_ms = elapsed.as_millis() as u64,
                error = %loggable(&message, ctx),
                "tool failed"
            );
            ToolDoneEvent {
                run,
                ..failed(message)
            }
            .into()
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
fn start_raw(ctx: &ToolContext, tool: &Arc<str>, summary: String, input: &Value) {
    if let Some(call) = &ctx.call {
        call.feed().start(StartedCall {
            tool: Arc::clone(tool),
            summary,
            input: Arc::new(input.clone()),
            header: None,
            annotation: None,
            output: None,
        });
    }
}

/// Runs without a permission gate: search only reveals names the deferred
/// catalog already showed the model.
fn run_tool_search(mcp: &McpSession, input: &Value, ctx: &ToolContext) -> ToolDoneEvent {
    let tool_id: Arc<str> = Arc::from(TOOL_SEARCH_TOOL_NAME);
    let query = input["query"].as_str().unwrap_or_default();
    start_raw(ctx, &tool_id, query.to_owned(), input);
    let started = Instant::now();
    let search = ctx
        .turn_bindings
        .search_mcp_tools(mcp, &ctx.tool_filter, query, ctx.origin());
    let (output, is_error) = match search {
        Ok(out) => (out, false),
        Err(e) => (e, true),
    };
    ToolDoneEvent {
        output: ToolOutput::Markdown(output.into()),
        is_error,
        run: finished_run(input, started),
        ..ToolDoneEvent::failed(ctx.call_ref(), tool_id, String::new())
    }
}

/// The error of a tool as the log may have it. It can hold all that the tool
/// printed, and the output hook has not seen it yet.
fn loggable<'a>(error: &'a str, ctx: &ToolContext) -> Cow<'a, str> {
    if ctx.pending_output_limits.is_none() {
        return error.into();
    }
    format!("{} bytes, left out for the output hook", error.len()).into()
}

async fn run_local_tool(
    local: &LocalToolFn,
    name: &str,
    input: &Value,
    ctx: &ToolContext,
) -> ToolDoneEvent {
    let tool_id: Arc<str> = Arc::from(name);
    start_raw(ctx, &tool_id, name.to_owned(), input);
    if let Some(call) = &ctx.call {
        call.feed().execute();
    }
    let started = Instant::now();
    let (output, is_error) = match local(input.clone(), ctx.clone()).await {
        Ok(output) => (output, false),
        Err(e) => {
            warn!(tool = %name, error = %loggable(&e, ctx), "local tool failed");
            (e, true)
        }
    };
    ToolDoneEvent {
        is_error,
        run: finished_run(input, started),
        ..ToolDoneEvent::failed(ctx.call_ref(), tool_id, output)
    }
}

/// Enforce permission for a native tool, whose {name} has no dots. MCP tools
/// bypass this: they go through `execute_mcp_tool`, which handles permission
/// checking internally.
async fn enforce_permission(
    inv: &dyn ToolInvocation,
    name: &str,
    ctx: &ToolContext,
) -> Result<(), PermissionError> {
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
        ctx.deadline
            .paused_while(
                ctx.permissions
                    .enforce(&ToolKey::native(name), &scopes, ctx),
            )
            .await?;
    }
    Ok(())
}

async fn execute_mcp_tool(
    ctx: &ToolContext,
    mcp: &McpSession,
    name: &str,
    tool: Arc<str>,
    input: &Value,
) -> Finished {
    start_raw(ctx, &tool, format!("mcp: {tool}"), input);
    let done = |output: String, is_error: bool| ToolDoneEvent {
        is_error,
        ..ToolDoneEvent::failed(ctx.call_ref(), Arc::clone(&tool), output)
    };
    let refused = |reason: String| Finished {
        done: done(reason.clone(), true),
        refusal: Some(reason),
    };

    let perm_tool = match ToolKey::parse(&tool) {
        Ok(k) => k,
        Err(e) => {
            return done(format!("invalid MCP tool key '{tool}': {e}"), true).into();
        }
    };
    let perm_scope = truncate_scope(&input.to_string(), MCP_PERM_SCOPE_MAX_BYTES);
    let perm_scopes = crate::tools::PermissionScopes::single(perm_scope);

    let decision =
        ctx.deadline
            .paused_while(ctx.permissions.enforce(&perm_tool, &perm_scopes, ctx));
    if let Err(error) = decision.await {
        return Finished {
            done: done(error.to_string(), true),
            refusal: Some(error.without_scope()),
        };
    }
    if let Some(reason) = ctx.tool_abort.get() {
        return refused(reason.clone());
    }

    if let Some(call) = &ctx.call {
        call.feed().execute();
    }

    // A permitted call counts as loading the tool, so its definition joins the
    // next request; a denied one must not load anything.
    let Some(TurnToolRoute::Mcp(binding)) = ctx.resolve_turn_route(name) else {
        return refused(format!("{UNAVAILABLE_TOOL_PREFIX}: {tool}"));
    };
    if ctx.cancel.is_cancelled() {
        return done(ERROR_CANCELLED.into(), true).into();
    }
    mcp.mark_loaded(&tool, ctx.origin());
    let started = Instant::now();
    let Ok(result) = ctx.cancel.race(mcp.call_bound_tool(binding, input)).await else {
        return done(ERROR_CANCELLED.into(), true).into();
    };
    let run = finished_run(input, started);
    let done = match result {
        Ok(text) => done(text, false),
        Err(e) => done(e.to_string(), true),
    };
    ToolDoneEvent { run, ..done }.into()
}

/// Takes away every input that no journal can keep, and gives the calls that had them. Those must not run.
pub(super) fn take_deep_inputs(message: &mut Message) -> Vec<String> {
    let mut calls = Vec::new();
    for block in &mut message.content {
        if let ContentBlock::ToolUse {
            id, name, input, ..
        } = block
            && is_deeper(input, MOST_INPUT_LEVELS)
        {
            warn!(tool = %name, "an input is nested too deeply");
            *input = json!({});
            calls.push(id.clone());
        }
    }
    calls
}

fn is_deeper(value: &Value, levels: usize) -> bool {
    let is_too_deep = |value: &Value| levels == 0 || is_deeper(value, levels - 1);
    match value {
        Value::Array(items) => levels == 0 || items.iter().any(is_too_deep),
        Value::Object(items) => levels == 0 || items.values().any(is_too_deep),
        _ => false,
    }
}

/// Gives each call the one name of its tool, flags doom-loop repeats, then runs
/// the calls in parallel. Those that are `too_deep`, from [`take_deep_inputs`], only fail.
pub(super) async fn process_tool_calls(
    mut response: StreamResponse,
    too_deep: &[String],
    recent_calls: &mut RecentCalls,
    mut history: ActorHistory<'_>,
    event_tx: &EventSender,
    ctx: &ToolContext,
    cancel_reason: Option<&ReasonedCancelToken>,
) -> Result<(), AgentError> {
    for block in &mut response.message.content {
        if let ContentBlock::ToolUse { name, .. } = block {
            *name = resolve(ctx, name).name.into_owned();
        }
    }
    let tool_uses: Vec<(String, String, Value)> = response
        .message
        .tool_uses()
        .map(|(id, name, input)| (id.to_owned(), name.to_owned(), input.clone()))
        .collect();

    history.push_observation(response.message)?;

    execute_tool_calls(
        tool_uses,
        too_deep,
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
        &[],
        true,
        recent_calls,
        history,
        event_tx,
        ctx,
        cancel_reason,
    )
    .await
}

#[expect(clippy::too_many_arguments, reason = "one for each part of a turn")]
async fn execute_tool_calls(
    tool_uses: Vec<(String, String, Value)>,
    too_deep: &[String],
    restarting: bool,
    recent_calls: &mut RecentCalls,
    mut history: ActorHistory<'_>,
    event_tx: &EventSender,
    ctx: &ToolContext,
    cancel_reason: Option<&ReasonedCancelToken>,
) -> Result<(), AgentError> {
    let mut immediate_errors: Vec<ToolDoneEvent> = Vec::new();
    let mut refused: Vec<(ToolDoneEvent, &str)> = Vec::new();
    let mut runnable: Vec<(String, String, Value, bool)> = Vec::new();

    for (id, name, input) in tool_uses {
        debug!(
            tool = %name,
            id = %id,
            input_preview = %crate::tools::schema::preview(&input.to_string()),
            "parsing tool call"
        );
        let holds_calls = ctx
            .registry
            .get(canonical_tool_name(&name))
            .is_some_and(|entry| entry.tool.children().is_some());
        let repeated = recent_calls.repeats(&name, &input, holds_calls);
        let failed = |reason| ToolDoneEvent::failed(id.clone(), Arc::from(name.as_str()), reason);
        if too_deep.contains(&id) {
            refused.push((failed(TOO_DEEP), TOO_DEEP));
        } else if restarting
            && !matches!(resolve(ctx, &name).route, Route::Native(ref entry) if entry.tool.resumable())
        {
            let reason = super::history::RESTART_TOOL_INTERRUPTION;
            refused.push((failed(reason), reason));
        } else {
            runnable.push((id, name, input, repeated));
        }
    }

    let journal = history.journal().cloned();
    let refuse = |done: &ToolDoneEvent, reason: &str| {
        if let Some(journal) = &journal {
            journal.cut_call_short(&done.call.id, &done.tool, reason);
        }
        CallFeed::of_ended(done.call.clone(), Arc::clone(&done.tool), event_tx.clone())
            .end(done.clone());
    };
    for (done, reason) in refused {
        refuse(&done, reason);
        immediate_errors.push(done);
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
        for (id, name, ..) in runnable.drain(..) {
            let done = ToolDoneEvent::failed(id, Arc::from(name), ERROR_CANCELLED);
            refuse(&done, ERROR_CANCELLED);
            immediate_errors.push(done);
        }
    }
    let (move_tx, move_rx) = flume::unbounded::<String>();
    let (result_tx, result_rx) = flume::unbounded::<ToolDoneEvent>();
    let mut pending: HashMap<String, smol::Task<()>> = HashMap::new();
    let mut calls: HashMap<String, Arc<DispatchedCall>> = HashMap::new();

    let agent = owner.as_ref().map(|(actor, _)| actor.agent_id());
    let saver = || {
        let journal = Arc::clone(journal.as_ref()?);
        Some(CallSaver::new(journal, agent, &ctx.config))
    };

    for (index, (id, name, input, repeated)) in runnable.into_iter().enumerate() {
        let pass = passes.get(index).cloned();
        let scope = Arc::new(CallScope::new(
            ModelCall {
                id: id.clone(),
                spec: call_spec(&ctx.registry, &name, &input),
                agent,
                saver: saver(),
                limits: OutputLimits::from_config(&ctx.config),
                events: ctx.event_tx.clone(),
                moves: Some(move_tx.clone()),
            },
            &ctx.cancel,
        ));
        if restarting {
            scope.feed().announce();
        }
        let registered = owner
            .as_ref()
            .map(|(actor, turn)| actor.register_call(*turn, Arc::clone(&scope)));
        let call = Arc::new(DispatchedCall {
            scope: Arc::clone(&scope),
            registered: Mutex::new(registered),
            results: result_tx.clone(),
            cancel: cancel_reason.cloned(),
        });
        let mut tool_ctx = ctx.for_child(Arc::clone(&scope));
        if let Some(turn) = &mut tool_ctx.managed_turn {
            turn.tool_call = Some(scope);
        }
        let guard = DispatchGuard(Arc::clone(&call));
        let task = smol::spawn(async move {
            let _pass = pass;
            let call = &guard.0;
            let outcome = AssertUnwindSafe(run_call(&name, &input, &tool_ctx, repeated))
                .catch_unwind()
                .await;
            match outcome {
                Ok(done) => call.settle(done, false),
                Err(payload) => {
                    let message = panic_to_string(payload);
                    error!(error = %message, "tool task panicked");
                    let message = format!("internal error: tool panicked: {message}");
                    call.settle(rejected(&tool_ctx, &name, message), true);
                }
            }
        });
        pending.insert(id.clone(), task);
        calls.insert(id, call);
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
                        let scopes: Vec<_> =
                            calls.values().map(|call| Arc::clone(&call.scope)).collect();
                        actor.end_calls(&scopes);
                    }
                    calls.values().for_each(|call| call.abandon());
                    return Err(AgentError::Cancelled);
                }
                results.extend(result_rx.try_iter());
                break;
            }
            Next::Result(done) => {
                if pending.remove(&done.call.id).is_some() {
                    results.push(*done);
                }
            }
            Next::Moved(id) => {
                let Some(scope) = calls.get(&id).map(|call| &call.scope) else {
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
                let tool: Arc<str> = Arc::from(scope.tool());
                moved.push(Arc::clone(scope));
                results.push(ToolDoneEvent {
                    is_error: false,
                    ..ToolDoneEvent::failed(id, tool, moved_receipt(scope))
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
        }?;
        if !suspended {
            event_tx.send(AgentEvent::ToolResultsSubmitted {
                message: Box::new(tool_msg),
            })?;
        }
    }
    if suspended {
        for id in pending.keys() {
            calls[id].abandon();
        }
        return Err(AgentError::Cancelled);
    }
    Ok(())
}

/// A call of the model on its way to its turn, or to its agent once it moved.
struct DispatchedCall {
    scope: Arc<CallScope>,
    registered: Mutex<Option<RegisteredCall>>,
    results: flume::Sender<ToolDoneEvent>,
    cancel: Option<ReasonedCancelToken>,
}

impl DispatchedCall {
    /// {lost} says that the tool did not get to answer.
    fn settle(&self, done: ToolDoneEvent, lost: bool) {
        self.scope.settle_with(done, |done| {
            let registered = self.registered.lock_unpoisoned().take();
            if done.answers == Answers::Background {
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
                return;
            }
            // Its agent has to forget the call before the turn can go on.
            drop(registered);
            let publish = || {
                let _ = self.results.send(done.clone());
            };
            match &self.cancel {
                Some(cancel) => cancel.unless_suspended(publish),
                None => publish(),
            }
        });
    }

    /// Ends a call that nobody waits for anymore. It can run again later.
    fn abandon(&self) {
        self.scope.end_now();
        self.settle(self.scope.cancelled(), true);
    }
}

/// Ends the call with the task that runs it.
struct DispatchGuard(Arc<DispatchedCall>);

impl Drop for DispatchGuard {
    fn drop(&mut self) {
        self.0.abandon();
    }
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
            let summary = call_spec(&ctx.registry, name, input).summary;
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

fn call_spec(
    registry: &crate::tools::registry::ToolRegistry,
    name: &str,
    input: &Value,
) -> CallSpec {
    let summary = input
        .get("command")
        .and_then(Value::as_str)
        .or_else(|| input.get("description").and_then(Value::as_str))
        .map(str::to_owned)
        .unwrap_or_else(|| registry.resolve_header(name, input));
    CallSpec {
        tool: Arc::from(name),
        summary,
        input: Arc::new(input.clone()),
        children: registry.get(name).and_then(|entry| entry.tool.children()),
    }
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
mod lifecycle_tests;
#[cfg(test)]
mod tests;
