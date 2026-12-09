#![allow(clippy::too_many_arguments)]

use makima_domain::LockExt;
use std::borrow::Cow;

use std::cell::RefCell;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_lock::OnceCell;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use flume::Sender;
use makima_agent::prompt::{PromptId, Slot, SlotKind, ValidNames};
use makima_agent::tools::Tool;
use makima_agent::tools::offload::{OutputLimitOptions, OutputLimits, PreviewShape};
use makima_agent::tools::registry::{RegisteredTool, ToolRegistry};
use makima_agent::tools::schema::{ParamSchema, to_json_schema, try_from_json, validate};
use makima_agent::tools::{
    BoxFuture, Deadline, DescriptionContext, ExecFuture, HeaderFuture, HeaderResult,
    OutputFinalization, ParseError, PermissionScopes, TIMEOUT_CLEANUP_FINALIZATION_TIMEOUT,
    ToolAudience, ToolContext, ToolExecResult, ToolFilter, ToolInvocation, ToolOutputMode,
    is_tool_enabled, timeout_annotation,
};
use makima_agent::{
    AgentEvent, BufferSnapshot, ImageMediaType, ImageSource, InstructionBlock, SharedBuf,
    TextOutput, ToolOutput,
};
use makima_commands::{
    ArgumentKind, CommandArguments, CommandContent, CompletionPolicy, PositionalArgument,
};
use makima_config::{AgentConfig, Effect, Permission, PermissionRule, ToolKey, ToolOutputLines};
use makima_lua_macro::{lua_fn, lua_table};
use makima_storage::id::SessionRef;
use mlua::{
    Function, Lua, LuaSerdeExt, MultiValue, RegistryKey, Result as LuaResult, Table, UserDataRef,
    Value as LuaValue,
};
use serde_json::{Value, json};

use crate::agent_errors::AgentApiError;
use crate::api::completion::add_completion_fns;
use crate::api::options::{PluginOpts, register_options__doc, register_options__register};
use crate::api::registry::{PluginRegistrations, release_keys};
use crate::api::session_option::add_session_option_fn;
use crate::api::ui::buf::{BufHandle, line_to_lua};
use crate::api::util::command::{
    ArgumentCompletion, ArgumentCompletionNavigation, CommandEntry, CommandHandlerMap,
    PendingCommandMap,
};
use crate::api::util::convert::{json_to_lua, lua_to_json};
use crate::api::util::ctx::LuaCtx;
use crate::api::util::pair::{Pair, err_pair, try_pair};
use crate::orchestration::{PinnedCommandTarget, TrustedTarget, detached_outcome, services};
use crate::plugin_permissions::PluginPermissions;
use crate::runtime::{
    HintContent, LiveCtx, PromptHintRegistration, Request, command_depth, command_invocation,
};

const TOOL_NAME_MAX: usize = 64;
const TOOL_HANDLER_RETURN_ERR: &str =
    "tool handler must return string or {output=string, is_error?=bool}";
const OUTPUT_TIMEOUT_ERR: &str = "timeout exceeded";
const OUTPUT_CANCELLED_ERR: &str = "cancelled";
const TIMEOUT_PARSE_ERR: &str = "register_tool: 'timeout' must be a positive number, 0, or false";
const RESUMABLE_PARSE_ERR: &str = "register_tool: 'resumable' must be a boolean";
const TUI_ONLY_ERR: &str = "register_command: 'tui_only' must be a boolean";
const ARGUMENT_HINT_ERR: &str = "register_command: 'argument_hint' must be a string";
const ARGUMENTS_ERR: &str = "register_command: 'arguments' must be an array of argument tables";
const ARGUMENT_NAME_ERR: &str = "register_command: argument 'name' must be a non-empty string";
const ARGUMENT_TYPE_ERR: &str =
    "register_command: argument 'type' must be string, integer, enum, file, directory, or model";
const ARGUMENT_ENUM_ERR: &str =
    "register_command: enum argument 'choices' must be a non-empty array of strings";
const ARGUMENT_OPTIONAL_ERR: &str = "register_command: argument 'optional' must be a boolean";
const ARGUMENT_VARIADIC_ERR: &str = "register_command: argument 'variadic' must be a boolean";
const ARGUMENT_KEYS: &[&str] = &["name", "type", "optional", "variadic", "completion"];
const ENUM_ARGUMENT_KEYS: &[&str] = &[
    "name",
    "type",
    "choices",
    "optional",
    "variadic",
    "completion",
];
const COMPLETION_KEYS: &[&str] = &[
    "items",
    "get_items",
    "mode",
    "policy",
    "on_highlight",
    "on_accept",
    "on_cancel",
    "navigation",
];
const PERMISSION_RULE_KEYS: &[&str] = &["tool", "scope", "effect"];
const MAX_HINT_CONTENT_SIZE: usize = 1024 * 1024;
const DESCRIBE_TIMEOUT: Duration = Duration::from_secs(3);
const MUTABLE_PATH_TIMEOUT: Duration = Duration::from_secs(3);
const MUTABLE_PATH_DISCONNECTED: &str = "mutable_path callback runtime disconnected";
const MUTABLE_PATH_TIMED_OUT: &str = "mutable_path callback timed out";
const MUTABLE_PATH_INVALID_FIELD: &str = "mutable_path field must contain a string";
const PLAIN_HEADER_STYLE: &str = "tool";

type DescribeFn = Box<dyn Fn(&str, &str, &Value) -> Option<String>>;

thread_local! {
    /// Lives on the Lua runtime thread only. Calling `Request::Describe` from
    /// that same thread would self-deadlock, so we resolve in-thread instead.
    static LOCAL_DESCRIBE: RefCell<Option<DescribeFn>> = const { RefCell::new(None) };
}

pub(crate) fn set_local_describe(f: impl Fn(&str, &str, &Value) -> Option<String> + 'static) {
    LOCAL_DESCRIBE.with(|c| *c.borrow_mut() = Some(Box::new(f)));
}

fn local_describe(plugin: &str, tool: &str, dctx: &Value) -> Option<Option<String>> {
    LOCAL_DESCRIBE.with(|c| c.borrow().as_ref().map(|f| f(plugin, tool, dctx)))
}

type ToolHandles = (Option<Function>, Option<Function>);
type ToolHandlesFn = Box<dyn Fn(&str) -> Option<ToolHandles>>;

thread_local! {
    static LOCAL_TOOL_HANDLES: RefCell<Option<ToolHandlesFn>> = const { RefCell::new(None) };
}

pub(crate) fn set_local_tool_handles(f: impl Fn(&str) -> Option<ToolHandles> + 'static) {
    LOCAL_TOOL_HANDLES.with(|c| *c.borrow_mut() = Some(Box::new(f)));
}

pub(crate) fn clear_local_callbacks() {
    LOCAL_DESCRIBE.with(|cell| cell.borrow_mut().take());
    LOCAL_TOOL_HANDLES.with(|cell| cell.borrow_mut().take());
}

fn local_tool_handles(tool: &str) -> Option<ToolHandles> {
    LOCAL_TOOL_HANDLES.with(|c| c.borrow().as_ref().and_then(|f| f(tool)))
}

fn dctx_json(ctx: &DescriptionContext) -> Value {
    let mut obj = json!({
        "audience": if ctx.audience.is_empty() { "reference" } else { ctx.audience.name().unwrap_or("main") },
        "workflow": ctx.workflow,
        "mcp": ctx.mcp,
    });
    match ctx.filter {
        ToolFilter::All => {}
        ToolFilter::Only(names) => obj["only"] = json!(names),
        ToolFilter::AllExcept(names) => obj["except"] = json!(names),
    }
    obj
}

#[derive(Clone)]
pub(crate) enum StartAnnotation {
    Count(Arc<str>),
    Timeout(Arc<str>),
}

#[derive(Clone)]
pub(crate) enum PermissionScopeKind {
    Field(Arc<str>),
    Callback,
}

pub(crate) enum PermissionScopeSpec {
    Field(Arc<str>),
    Callback(RegistryKey),
}

/// How a tool declares the primary path it mutates when dispatched. A
/// schema field name reads the raw input value; a callback computes the
/// resolved target from the full input and the plugin environment (e.g. a
/// path relative to a tool-specific directory). The callback receives the
/// input table and returns the path string, or nil when the call does not
/// mutate.
pub(crate) enum MutablePathSpec {
    Field(Arc<str>),
    Callback(RegistryKey),
}

/// Cloneable projection of `MutablePathSpec`. The callback's registry key
/// lives in the runtime plugin map; tool and invocation copies only need the
/// marker to trigger the round trip.
#[derive(Clone)]
pub(crate) enum MutablePathKind {
    Field(Arc<str>),
    Callback,
}

impl MutablePathSpec {
    pub(crate) fn kind(&self) -> MutablePathKind {
        match self {
            Self::Field(f) => MutablePathKind::Field(Arc::clone(f)),
            Self::Callback(_) => MutablePathKind::Callback,
        }
    }
}

impl PermissionScopeSpec {
    pub(crate) fn kind(&self) -> PermissionScopeKind {
        match self {
            Self::Field(f) => PermissionScopeKind::Field(Arc::clone(f)),
            Self::Callback(_) => PermissionScopeKind::Callback,
        }
    }
}

pub(crate) struct PendingTool {
    pub(crate) name: Arc<str>,
    pub(crate) description: String,
    pub(crate) schema: &'static ParamSchema,
    pub(crate) enabled_by_default: bool,
    pub(crate) audience: ToolAudience,
    pub(crate) resumable: bool,
    pub(crate) kind: Option<Arc<str>>,
    pub(crate) handler_key: RegistryKey,
    pub(crate) header_key: Option<RegistryKey>,
    pub(crate) restore_key: Option<RegistryKey>,
    pub(crate) start_key: Option<RegistryKey>,
    pub(crate) permission_scopes: Option<PermissionScopeSpec>,
    pub(crate) permission: Option<Permission>,
    pub(crate) mutable_path: Option<MutablePathSpec>,
    pub(crate) timeout: Option<Duration>,
    pub(crate) start_annotation: Option<StartAnnotation>,
    pub(crate) examples: Option<Value>,
    pub(crate) describe_key: Option<RegistryKey>,
    pub(crate) lifecycle_key: Option<RegistryKey>,
}

pub(crate) type PendingTools = Arc<Mutex<Vec<PendingTool>>>;

impl PendingTool {
    pub(crate) fn into_keys(self) -> impl Iterator<Item = RegistryKey> {
        let permission_scopes = match self.permission_scopes {
            Some(PermissionScopeSpec::Callback(key)) => Some(key),
            _ => None,
        };
        let mutable_path = match self.mutable_path {
            Some(MutablePathSpec::Callback(key)) => Some(key),
            _ => None,
        };
        std::iter::once(self.handler_key).chain(
            [
                self.header_key,
                self.restore_key,
                self.start_key,
                permission_scopes,
                mutable_path,
                self.describe_key,
                self.lifecycle_key,
            ]
            .into_iter()
            .flatten(),
        )
    }
}

pub(crate) struct PendingRule {
    pub(crate) tool: Arc<str>,
    pub(crate) scope: String,
    pub(crate) effect: Effect,
}

pub(crate) type PendingRules = Arc<Mutex<Vec<PendingRule>>>;

pub(crate) struct LuaTool {
    pub(crate) name: Arc<str>,
    pub(crate) description: String,
    pub(crate) schema: &'static ParamSchema,
    pub(crate) enabled_by_default: bool,
    pub(crate) audience: ToolAudience,
    pub(crate) resumable: bool,
    pub(crate) kind: Option<Arc<str>>,
    pub(crate) tx: Sender<Request>,
    pub(crate) plugin: Arc<str>,
    pub(crate) generation: u64,
    pub(crate) has_header_fn: bool,
    pub(crate) has_start_fn: bool,
    pub(crate) permission_scope_kind: Option<PermissionScopeKind>,
    pub(crate) permission: Option<Permission>,
    pub(crate) mutable_path: Option<MutablePathKind>,
    pub(crate) timeout: Option<Duration>,
    pub(crate) start_annotation: Option<StartAnnotation>,
    pub(crate) examples: Option<Value>,
    pub(crate) has_describe_fn: bool,
    pub(crate) has_lifecycle_controller: bool,
}

impl Tool for LuaTool {
    fn has_lifecycle_controller(&self) -> bool {
        self.has_lifecycle_controller
    }

    fn reconcile<'a>(
        &'a self,
        root: makima_agent::AgentRef,
        trigger: makima_agent::actor::ToolLifecycleTrigger,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            let (reply, rx) = flume::bounded(1);
            self.tx
                .send_async(Request::ToolLifecycle {
                    plugin: self.plugin.clone(),
                    tool: self.name.clone(),
                    generation: self.generation,
                    root,
                    trigger,
                    reply,
                })
                .await
                .map_err(|_| "tool lifecycle host is unavailable".to_owned())?;
            rx.recv_async()
                .await
                .map_err(|_| "tool lifecycle host is unavailable".to_owned())?
        })
    }

    fn name(&self) -> &str {
        &self.name
    }

    fn description(&self, ctx: &DescriptionContext) -> Cow<'_, str> {
        if !self.has_describe_fn {
            return Cow::Borrowed(&self.description);
        }
        let dctx = dctx_json(ctx);
        if let Some(result) = local_describe(&self.plugin, &self.name, &dctx) {
            return match result {
                Some(s) => Cow::Owned(s),
                None => Cow::Borrowed(&self.description),
            };
        }
        let (reply_tx, reply_rx) = flume::bounded(1);
        let sent = self
            .tx
            .send(Request::Describe {
                plugin: Arc::clone(&self.plugin),
                tool: Arc::clone(&self.name),
                dctx,
                reply: reply_tx,
            })
            .is_ok();
        if sent {
            match reply_rx.recv_timeout(DESCRIBE_TIMEOUT) {
                Ok(Some(s)) => return Cow::Owned(s),
                Ok(None) => {}
                Err(e) => tracing::warn!(
                    tool = %self.name,
                    error = %e,
                    "describe round trip failed; falling back to static description"
                ),
            }
        }
        Cow::Borrowed(&self.description)
    }

    fn schema(&self) -> Value {
        to_json_schema(self.schema)
    }

    fn enabled_by_default(&self) -> bool {
        self.enabled_by_default
    }

    fn audience(&self) -> ToolAudience {
        self.audience
    }

    fn resumable(&self) -> bool {
        self.resumable
    }

    fn tool_kind(&self) -> Option<&str> {
        self.kind.as_deref()
    }

    fn examples(&self) -> Option<Value> {
        self.examples.clone()
    }

    fn required_permission(&self) -> Option<Permission> {
        self.permission
    }

    fn parse(&self, input: &Value) -> Result<Box<dyn ToolInvocation>, ParseError> {
        let validated = validate(self.schema, input.clone())?;
        let permission_state = match &self.permission_scope_kind {
            Some(PermissionScopeKind::Field(field)) => {
                let scope = validated.get(field.as_ref()).and_then(|v| v.as_str());
                PermissionState::Ready(Some(match scope {
                    Some(s) => PermissionScopes::single(s.to_owned()),
                    None => PermissionScopes::force_prompt(validated.to_string()),
                }))
            }
            Some(PermissionScopeKind::Callback) => PermissionState::NeedsCompute,
            None => PermissionState::Ready(None),
        };
        Ok(Box::new(LuaToolInvocation {
            tool: Arc::clone(&self.name),
            plugin: Arc::clone(&self.plugin),
            generation: self.generation,
            has_header_fn: self.has_header_fn,
            has_start_fn: self.has_start_fn,
            input: validated,
            tx: self.tx.clone(),
            permission_state,
            mutable_path: self.mutable_path.clone(),
            mutable_path_once: OnceCell::new(),
            nested: crate::runtime::under_inflight_slot(),
            timeout: self.timeout,
            start_annotation: self.start_annotation.clone(),
        }))
    }
}

enum PermissionState {
    Ready(Option<PermissionScopes>),
    NeedsCompute,
}

struct LuaToolInvocation {
    tool: Arc<str>,
    plugin: Arc<str>,
    generation: u64,
    has_header_fn: bool,
    has_start_fn: bool,
    input: Value,
    tx: Sender<Request>,
    permission_state: PermissionState,
    mutable_path: Option<MutablePathKind>,
    /// Cache for the registry-key callback form: the per-invocation Lua
    /// round trip runs at most once.
    mutable_path_once: OnceCell<Result<Option<PathBuf>, String>>,
    timeout: Option<Duration>,
    start_annotation: Option<StartAnnotation>,
    nested: bool,
}

impl ToolInvocation for LuaToolInvocation {
    fn start_header(&self) -> HeaderFuture {
        if !self.has_header_fn {
            return HeaderFuture::Ready(HeaderResult::plain(self.tool.to_string()));
        }
        let (reply_tx, reply_rx) = flume::bounded::<HeaderResult>(1);
        let tool = Arc::clone(&self.tool);
        let plugin = Arc::clone(&self.plugin);
        let input = self.input.clone();
        let tx = self.tx.clone();
        let fallback = tool.to_string();
        HeaderFuture::Pending {
            fallback: fallback.clone(),
            fut: Box::pin(async move {
                let sent = tx
                    .send_async(Request::ComputeHeader {
                        plugin: Arc::clone(&plugin),
                        tool: Arc::clone(&tool),
                        input,
                        reply: reply_tx,
                    })
                    .await;
                if sent.is_err() {
                    return HeaderResult::plain(fallback);
                }
                reply_rx
                    .recv_async()
                    .await
                    .unwrap_or_else(|_| HeaderResult::plain(fallback))
            }),
        }
    }

    fn start_annotation(&self) -> Option<String> {
        match self.start_annotation.as_ref()? {
            StartAnnotation::Timeout(field) => {
                let secs = self.input.get(field.as_ref())?.as_u64()?;
                Some(timeout_annotation(secs))
            }
            StartAnnotation::Count(field) => {
                let field = field.as_ref();
                let n = self.input.get(field)?.as_array()?.len();
                let (singular, plural) = if let Some(stem) = field.strip_suffix('s') {
                    (stem, field)
                } else {
                    (field, &*format!("{field}s"))
                };
                let label = if n == 1 { singular } else { plural };
                Some(format!("{n} {label}"))
            }
        }
    }

    fn start<'a>(&'a self, ctx: &'a ToolContext) -> BoxFuture<'a, ()> {
        let id = ctx.tool_use_id.as_ref().filter(|_| self.has_start_fn);
        let Some(id) = id else {
            return Box::pin(std::future::ready(()));
        };
        let (reply_tx, reply_rx) = flume::bounded::<()>(1);
        let req = Request::StartTool {
            plugin: Arc::clone(&self.plugin),
            tool: Arc::clone(&self.tool),
            input: self.input.clone(),
            live: LiveCtx {
                event_tx: ctx.event_tx.clone(),
                tool_use_id: id.clone(),
            },
            ctx: Box::new(LuaCtx::start(ctx)),
            reply: reply_tx,
            nested: self.nested,
        };
        let tx = self.tx.clone();
        Box::pin(async move {
            if tx.send_async(req).await.is_ok() {
                let _ = reply_rx.recv_async().await;
            }
        })
    }

    fn permission_scopes(
        &self,
        session_id: Option<&SessionRef>,
    ) -> BoxFuture<'_, Option<PermissionScopes>> {
        match &self.permission_state {
            PermissionState::Ready(v) => Box::pin(std::future::ready(v.clone())),
            PermissionState::NeedsCompute => {
                let (reply_tx, reply_rx) = flume::bounded(1);
                let tx = self.tx.clone();
                let plugin = Arc::clone(&self.plugin);
                let tool = Arc::clone(&self.tool);
                let input = self.input.clone();
                let fallback = input.to_string();
                let session_id = session_id.cloned();
                Box::pin(async move {
                    if tx
                        .send_async(Request::ComputePermissionScopes {
                            plugin,
                            tool,
                            input,
                            session_id,
                            reply: reply_tx,
                        })
                        .await
                        .is_err()
                    {
                        return Some(PermissionScopes::force_prompt(fallback));
                    }
                    match reply_rx.recv_async().await {
                        Ok(Some(scopes)) => Some(scopes),
                        // Intentional "nothing to enforce" (Lua returned nil or
                        // empty scopes): skip the permission gate.
                        Ok(None) => None,
                        Err(_) => Some(PermissionScopes::force_prompt(fallback)),
                    }
                })
            }
        }
    }

    fn mutable_path<'a>(
        &'a self,
        ctx: &'a ToolContext,
    ) -> BoxFuture<'a, Result<Option<PathBuf>, String>> {
        Box::pin(async move {
            match &self.mutable_path {
                Some(MutablePathKind::Field(field)) => self
                    .input
                    .get(field.as_ref())
                    .and_then(Value::as_str)
                    .map(|path| Some(PathBuf::from(path)))
                    .ok_or_else(|| MUTABLE_PATH_INVALID_FIELD.into()),
                Some(MutablePathKind::Callback) => self
                    .mutable_path_once
                    .get_or_init(|| self.compute_callback_mutable_path(ctx))
                    .await
                    .clone(),
                None => Ok(None),
            }
        })
    }

    fn execute<'a>(self: Box<Self>, ctx: &'a ToolContext) -> ExecFuture<'a> {
        let nested = self.nested;
        let deadline = ctx.deadline.clone();
        let plugin = self.plugin;
        let tool = self.tool;
        let generation = self.generation;
        let input = self.input;
        let tx = self.tx;
        let tool_timeout = self.timeout;

        Box::pin(async move {
            let now = Instant::now();
            let invocation = invocation_deadline(&deadline, tool_timeout, now);
            if let Err(error) = deadline.check() {
                return Err(error).into();
            }
            let mut invocation_ctx = ctx.clone();
            invocation_ctx.deadline = invocation;
            let ctx = &invocation_ctx;
            let (reply_tx, reply_rx) = flume::bounded::<ToolCallReply>(1);
            let live = ctx.tool_use_id.clone().map(|id| LiveCtx {
                event_tx: ctx.event_tx.clone(),
                tool_use_id: id,
            });
            let lua_ctx = LuaCtx::handler(ctx);

            if tx
                .send_async(Request::CallTool {
                    plugin: Arc::clone(&plugin),
                    tool: Arc::clone(&tool),
                    generation,
                    input,
                    ctx: Box::new(lua_ctx),
                    reply: reply_tx,
                    live,
                    nested,
                })
                .await
                .is_err()
            {
                return Err("lua thread disconnected".to_string()).into();
            }

            match reply_rx.recv_async().await {
                Err(_) => Err("lua thread disconnected".to_string()).into(),
                Ok(mut reply) => {
                    reply.deadline = if reply.timeout_cleanup {
                        Some(Instant::now() + TIMEOUT_CLEANUP_FINALIZATION_TIMEOUT)
                    } else {
                        match (reply.deadline, ctx.deadline.instant()) {
                            (Some(runtime), Some(invocation)) => Some(runtime.min(invocation)),
                            (runtime, invocation) => runtime.or(invocation),
                        }
                    };
                    let limiting =
                        reply.has_output_limits() && ctx.output_mode == ToolOutputMode::Compact;
                    let already_cancelled = ctx.cancel.is_cancelled();
                    let finalization_deadline = if limiting && already_cancelled {
                        Some(Instant::now() + TIMEOUT_CLEANUP_FINALIZATION_TIMEOUT)
                    } else {
                        reply.deadline.filter(|_| limiting)
                    };
                    if !limiting {
                        reply = reply.finalize(ctx).await;
                    } else {
                        let finalize = reply.finalize(ctx);
                        let finalize = async {
                            match finalization_deadline {
                                Some(deadline) if deadline <= Instant::now() => {
                                    ToolCallReply::err(OUTPUT_TIMEOUT_ERR)
                                }
                                Some(deadline) => {
                                    futures_lite::future::race(finalize, async {
                                        smol::Timer::at(deadline).await;
                                        ToolCallReply::err(OUTPUT_TIMEOUT_ERR)
                                    })
                                    .await
                                }
                                None => finalize.await,
                            }
                        };
                        if already_cancelled {
                            reply = finalize.await;
                        } else {
                            let finalized = ctx.cancel.race(finalize).await;
                            reply = match finalized {
                                _ if ctx.cancel.is_cancelled() => {
                                    ToolCallReply::err(OUTPUT_CANCELLED_ERR)
                                }
                                Ok(reply) => reply,
                                Err(reason) => ToolCallReply::err(reason),
                            };
                        }
                    }
                    if let Some(ref id) = ctx.tool_use_id {
                        if let Some(live_buf) = reply.live_buf {
                            crate::runtime::send_render_event(
                                &ctx.event_tx,
                                id,
                                "live_buf",
                                AgentEvent::LiveToolBuf {
                                    id: id.clone(),
                                    body: live_buf,
                                },
                            );
                        }
                        crate::runtime::RestoreReply {
                            body: reply.snapshot,
                            header: reply.header,
                        }
                        .emit(id, None, &ctx.event_tx);
                    }
                    let format = reply.format;
                    let instructions = reply.instructions;
                    let image = reply.image;
                    let state = reply.state;
                    ToolExecResult {
                        output: reply.result.map(|s| {
                            if let Some(source) = image {
                                ToolOutput::Image { source, text: s }
                            } else if let Some(diff) = reply.diff {
                                ToolOutput::Diff {
                                    summary: s,
                                    path: diff.path,
                                    before: diff.before,
                                    after: diff.after,
                                }
                            } else {
                                let inner = TextOutput {
                                    text: s,
                                    instructions: instructions.filter(|b| !b.is_empty()),
                                    state,
                                };
                                match format {
                                    LuaOutputFormat::Markdown => ToolOutput::Markdown(inner),
                                    LuaOutputFormat::Plain => ToolOutput::Plain(inner),
                                }
                            }
                        }),
                        annotation: reply.annotation,
                        written_path: reply.written_path,
                    }
                }
            }
        })
    }
}

fn invocation_deadline(inherited: &Deadline, timeout: Option<Duration>, now: Instant) -> Deadline {
    match timeout {
        Some(timeout) => inherited.min(&Deadline::at(now + timeout)),
        None => inherited.clone(),
    }
}

fn parse_slot(spec: &Table) -> LuaResult<Slot> {
    spec.get::<String>("slot")
        .map_err(|_| mlua::Error::runtime("'slot' is required"))?
        .parse()
        .map_err(|_| {
            mlua::Error::runtime(format!("unknown 'slot'. Valid: {}", Slot::valid_names()))
        })
}

fn parse_prompt_field(spec: &Table) -> LuaResult<Option<Vec<PromptId>>> {
    let parse_one = |s: &str| -> mlua::Result<PromptId> {
        s.parse().map_err(|_| {
            mlua::Error::runtime(format!(
                "unknown 'prompt'. Valid: {}",
                PromptId::valid_names()
            ))
        })
    };
    match spec.get::<LuaValue>("prompt") {
        Ok(LuaValue::String(s)) => Ok(Some(vec![parse_one(&s.to_str()?)?])),
        Ok(LuaValue::Table(t)) => {
            let mut ids = Vec::new();
            for pair in t.sequence_values::<mlua::String>() {
                ids.push(parse_one(&pair?.to_str()?)?);
            }
            if ids.is_empty() {
                return Err(mlua::Error::runtime(
                    "'prompt' table is empty or has no sequence entries; expected a list like {\"system\", \"general\"}",
                ));
            }
            Ok(Some(ids))
        }
        Ok(LuaValue::Nil) | Err(_) => Ok(None),
        Ok(_) => Err(mlua::Error::runtime(
            "'prompt' must be a string or list of strings",
        )),
    }
}

fn validate_slot_prompt_compatibility(
    slot: Slot,
    prompts: &Option<Vec<PromptId>>,
) -> LuaResult<()> {
    if let Some(prompts) = prompts {
        for &pid in prompts {
            if !pid.has_slot(slot) {
                return Err(mlua::Error::runtime(format!(
                    "slot '{}' is not available for prompt '{}'",
                    slot, pid
                )));
            }
        }
    }
    Ok(())
}

fn parse_hint_content(lua: &Lua, spec: &Table) -> LuaResult<HintContent> {
    let has_content = spec.contains_key("content")?;
    if !has_content {
        return Err(mlua::Error::runtime("'content' is required"));
    }

    match spec.get("content")? {
        LuaValue::String(s) => {
            let text = s.to_string_lossy();
            if text.is_empty() {
                return Err(mlua::Error::runtime("'content' must not be empty"));
            }
            if text.len() > MAX_HINT_CONTENT_SIZE {
                return Err(mlua::Error::runtime(format!(
                    "content exceeds the {} byte limit",
                    MAX_HINT_CONTENT_SIZE
                )));
            }
            Ok(HintContent::Static(text))
        }
        LuaValue::Function(f) => Ok(HintContent::Callback(lua.create_registry_value(f)?)),
        _ => Err(mlua::Error::runtime(
            "'content' must be a string or function",
        )),
    }
}

/// Register a new tool the agent can call. This is the main way plugins add
/// capabilities to the agent. The tool is queued during plugin load and
/// committed to the registry once the plugin finishes loading.
///
/// Your {spec} table must include a name, a description (the model reads it
/// to decide when to use the tool), a JSON Schema for the input, and a handler
/// function. The handler receives `(input, ctx)` and returns either a plain
/// string or a table with richer output fields.
/// `ctx:output_mode()` is "full" or "compact". Apply presentation limits
/// only in compact mode so Python and other code callers get complete text.
///
/// @param spec table Tool specification:
///   name            (string)   Required. ASCII identifier, up to 64 chars ([a-zA-Z_][a-zA-Z0-9_]*).
///   description     (string)   Required. Non-empty description shown to the model.
///   schema          (table)    Required. JSON Schema object describing the tool's input parameters.
///   handler         (function) Required. Called with `(input, ctx)` when the tool is invoked.
///                              Must return a string or a table with any of these fields:
///                                llm_output  (string)  Text returned to the caller, including the model.
///                                is_error    (boolean) When true, the result is treated as an error.
///                                output_limits (table) Bounds raw plain-text `llm_output` after the handler or `ctx:finish` returns.
///                                body        (BufHandle) Rich rendered body shown in the UI.
///                                header      (BufHandle) One-line header shown before the body.
///                                format      (string)  "plain" (default) or "markdown".
///                                annotation  (string)  Short label shown next to the tool call.
///                                written_path (string) Path of a file written by the tool.
///                                diff_path   (string)  Path for a diff output block.
///                                diff_before (string)  Before text of the diff.
///                                diff_after  (string)  After text of the diff.
///                                image       (table)   { media_type: string, data: string } base64 image.
///                                instructions (table)  Array of { path, content } blocks injected as context.
///                                state       (any)     Serializable state forwarded to restore.
///   enabled_by_default (boolean) Default true. When false, the tool is hidden and cannot dispatch unless the answering request advertised its exact binding. Its owning plugin may attach it to a pinned TUI root with `Agent:add_tool`; mode, audience, and permissions still apply.
///   lifecycle       (function) Optional synchronous controller for an opt-in tool. Receives `(trigger, ctx)` for request reconciliation, pending facts, idle admission, or graceful closure (`"request"`, `"facts"`, `"idle"`, `"closing"`). Use `Agent:tool_transition` to reconcile the root. This callback must not yield.
///   audiences       (string[]) Which model audiences see the tool. Values: "main", "sub", "all". Default: all audiences.
///   kind            (string)   Optional grouping label (e.g. "filesystem").
///   resumable       (boolean)  Default false. Stateless tools are resumable: opt in only when an in-flight call can safely run or wait again after restart. Makima records an interruption result for other in-flight calls instead of running them again.
///   timeout         (number)   Execution timeout in seconds. 0 or false disables. Default: inherits agent deadline.
///   header          (function) Optional. Called before execution, returns a string or BufHandle for the one-line header.
///   restore         (function) Optional. Called to re-render a previous tool result. Receives `(tool_name, input, output, ctx)`.
///   start           (function) Optional. Called when the tool call starts, before the handler runs.
///   describe        (function) Optional. Returns a custom description string for the current context.
///   examples        (table)    Optional. Array of example input objects for documentation.
///   permission_scopes (string|function) Field name in schema (string) or `function(input, ctx)` returning a list of path scopes that need write permission. `ctx.session_id` identifies the invocation session when available, and `ctx.options` maps its session option ids to their values.
///   mutable_path    (string|function) Schema field name (type: string) for the primary path the tool writes, or `function(input, ctx)` returning the resolved target path (nil when the call does not mutate). `ctx.cwd` is the invocation session's working directory. When dispatched through the agent, tools declaring a `mutable_path` participate in same-process per-path mutation serialization: concurrent calls mutating the same normalized path run in non-overlapping order. Recursive same-path reentry from inside a locked mutable tool is unsupported and fails with `same-path mutation is already in progress`.
///   start_annotation (string|table) Schema field used to annotate the start header with a count (string) or timeout (`{ field, kind="timeout" }`).
///
/// The handler can bound its model-facing output by returning `output_limits` with `llm_output`, or by passing the same reply table to `ctx:finish(reply)`. Options are `preview` ("head" or "head_tail"), `trailer` (a line that always comes last and is never cut), `lines_clipped` (the text already has long lines cut), and `max_lines` / `max_bytes` (per-tool limits; zero returns metadata only). The fixed output label is "output". Limits require plain-text `llm_output` and cannot be combined with markdown, image, diff, `state`, or `instructions` fields. Trailing newlines are removed before limiting, hashing, and saving. Longer output is saved to the session's offload store and replaced by a preview and footer; without a store it is cut instead.
///
/// Job exit and cancellation hooks are synchronous callbacks and cannot yield, so pass the reply table with `output_limits` to `ctx:finish(reply)`. The host applies limits after receiving the reply and preserves `is_error`. With an output hook, dispatch filters the full output before limiting. Persistence retains its absolute deadline, including any per-tool timeout or deadline set with `ctx:set_deadline`. Cancellation or an expired deadline denies filtering without saving output. The body is saved without trailing newlines or the protected trailer. A started worker retains its owned text, options, and store even when its caller is dropped; session cleanup closes the store before removing its files.
/// @return
/// @example
/// makima.api.register_tool({
///   name = "word_count",
///   description = "Count words in a file.",
///   kind = "read",
///   schema = {
///     properties = { path = { type = "string", description = "File path" } },
///     required = { "path" },
///   },
///   handler = function(input)
///     local f = io.open(input.path, "r")
///     if not f then return { llm_output = "file not found", is_error = true } end
///     local n = 0
///     for _ in f:read("*a"):gmatch("%S+") do n = n + 1 end
///     f:close()
///     return tostring(n) .. " words"
///   end,
/// })
#[lua_fn]
fn register_tool(lua: &Lua, #[ctx] pending: PendingTools, spec: Table) -> LuaResult<()> {
    register_tool_from_lua(lua, &spec, pending)
}

/// Declare an agent permission rule for a native tool. Use it to pre-allow
/// (or pre-deny) tool calls on paths your plugin owns, like a storage
/// directory outside the working dir, so the user is not prompted for them.
///
/// Rules live as long as the plugin is loaded: a reload replaces them, and a
/// reload that registers none clears the old ones. User config and session
/// deny rules always win over a plugin allow.
///
/// @param spec table Rule specification:
///   tool   (string) Required. Native tool name (e.g. "edit", "write").
///                   MCP tools and the "*" wildcard are not allowed.
///   scope  (string) Required. Scope pattern the rule applies to, e.g.
///                   "/abs/dir/**" for a directory subtree.
///   effect (string) Optional. "allow" (default) or "deny".
/// @return
/// @example
/// makima.api.register_permission_rule({
///   tool = "write",
///   scope = notes_dir .. "/**",
/// })
#[lua_fn]
fn register_permission_rule(
    _lua: &Lua,
    #[ctx] pending_rules: PendingRules,
    spec: Table,
) -> LuaResult<()> {
    for entry in spec.pairs::<String, LuaValue>() {
        let (key, _) = entry.map_err(|_| {
            mlua::Error::runtime("register_permission_rule: spec keys must be strings")
        })?;
        if !PERMISSION_RULE_KEYS.contains(&key.as_str()) {
            return Err(mlua::Error::runtime(format!(
                "register_permission_rule: unknown key '{key}' (valid: tool, scope, effect)"
            )));
        }
    }

    let tool: String = spec.get("tool").map_err(|_| {
        mlua::Error::runtime("register_permission_rule: 'tool' must be a native tool name string")
    })?;
    let tool = match ToolKey::parse(&tool) {
        Ok(ToolKey::Native(name)) => name,
        Ok(_) => {
            return Err(mlua::Error::runtime(
                "register_permission_rule: only native tools are allowed (no wildcard or MCP)",
            ));
        }
        Err(e) => {
            return Err(mlua::Error::runtime(format!(
                "register_permission_rule: {e}"
            )));
        }
    };

    let scope: String = spec
        .get("scope")
        .map_err(|_| mlua::Error::runtime("register_permission_rule: 'scope' must be a string"))?;
    if scope.is_empty() {
        return Err(mlua::Error::runtime(
            "register_permission_rule: 'scope' must be non-empty",
        ));
    }

    let effect = spec
        .get::<Option<String>>("effect")
        .map_err(|_| mlua::Error::runtime("register_permission_rule: 'effect' must be a string"))?;
    let effect = match effect.as_deref() {
        None | Some("allow") => Effect::Allow,
        Some("deny") => Effect::Deny,
        Some(other) => {
            return Err(mlua::Error::runtime(format!(
                "register_permission_rule: invalid effect '{other}' (expected \"allow\" or \"deny\")"
            )));
        }
    };

    // A deny that covers everything is the safest rule a plugin can write, so
    // only an allow is refused.
    if effect == Effect::Allow && makima_agent::permissions::is_universal_scope(&scope) {
        return Err(mlua::Error::runtime(format!(
            "register_permission_rule: '{scope}' matches every scope; name the paths or commands the rule covers"
        )));
    }

    pending_rules.lock_unpoisoned().push(PendingRule {
        tool,
        scope,
        effect,
    });
    Ok(())
}

/// Turns the rules a load declared into the rules that take effect. Runs once,
/// at the commit point of that load, so the answer never depends on which
/// plugin happened to run first and the plugin's own tools already exist.
///
/// A rule that does not survive is dropped with a warning rather than failing
/// the load: losing an allow only puts the call back in front of the user,
/// which is no reason to take the plugin's tools and commands down with it.
pub(crate) fn resolve_rules(
    registry: &ToolRegistry,
    plugin: &str,
    permissions: &PluginPermissions,
    rules: Vec<PendingRule>,
) -> Vec<PermissionRule> {
    rules
        .into_iter()
        .filter(|rule| {
            rule.effect != Effect::Allow || allow_is_delegated(registry, plugin, permissions, rule)
        })
        .map(|rule| PermissionRule {
            tool: ToolKey::Native(rule.tool),
            scope: Some(rule.scope),
            effect: rule.effect,
        })
        .collect()
}

/// An allow has to name a tool that exists, is permission checked at all, and
/// exposes no more than the plugin already holds.
fn allow_is_delegated(
    registry: &ToolRegistry,
    plugin: &str,
    permissions: &PluginPermissions,
    rule: &PendingRule,
) -> bool {
    let dropped = |reason: &str| {
        tracing::warn!(plugin, tool = %rule.tool, reason, "permission rule dropped");
        false
    };
    let Some(registered) = registry.get(&rule.tool) else {
        // Disabled by config, or owned by a plugin nobody loaded.
        return dropped("no such tool is registered");
    };
    let Some(required) = registered.tool.required_permission() else {
        return dropped(
            "the tool declares no permission_scopes, so it is never permission checked",
        );
    };
    permissions.is_allowed(required)
        || dropped(&format!(
            "allowing it exposes '{required}', which this plugin was not granted"
        ))
}

/// Register a slash-command that appears in the user input bar.
///
/// Slash commands let the user trigger plugin actions by typing `/name` in the
/// input. Use them for interactive workflows that do not need the model, such as
/// browsing memory files or toggling settings.
///
/// @param spec table Command specification:
///   name        (string)   Required. The command name (e.g. "/hello"; a leading
///                            slash is added when missing).
///   description (string)   Optional. Short description shown in the command palette.
///   tui_only    (boolean)   Required. If true, the command is available only in the interactive TUI.
///   argument_hint (string)  Optional. Short hint describing the command arguments.
///   arguments   (array)    Optional. A dense typed positional schema. Each
///                            descriptor has a unique non-empty `name` and a
///                            `type` of `string`, `integer`, `enum`, `file`,
///                            `directory`, or `model`. Enum descriptors also require a
///                            non-empty `choices` array of distinct strings.
///                            A `model` value is a string: a model spec with
///                            optional `key=value` options (trailing tokens on a
///                            variadic argument, or the brace form
///                            `spec{key=value,...}`). The handler receives the
///                            raw string in `opts.values`/`fargs` and parses it
///                            itself. Trailing options complete only on a
///                            variadic model argument; the brace form completes
///                            in any position.
///                            `optional` and `variadic` are false by default.
///                            A required scalar consumes exactly one value. An
///                            optional scalar consumes zero or one value. A
///                            required variadic consumes one or more values.
///                            An optional variadic consumes zero or more values.
///                            Optional descriptors follow required descriptors.
///                            A variadic descriptor is last and consumes the
///                            remaining values. Typed input uses one quote-aware
///                            grammar. Unicode
///                            whitespace separates tokens outside quotes. Single
///                            and double quotes group text, adjacent quoted and
///                            unquoted fragments concatenate, and empty quotes
///                            produce an empty value. Backslashes are literal
///                            outside quotes and inside single quotes. Inside
///                            double quotes, only `\\"` and `\\\\` decode to a
///                            quote or backslash. Other backslashes stay literal.
///                            Shell expansion and operators are not supported.
///                            The command parser outer-trims the argument
///                            remainder before this grammar runs. Inner spaces,
///                            quotes, newlines inside quotes, and decoded values
///                            remain significant. Newlines separate tokens only
///                            outside quotes.
///   arguments   (table)    Use `{ raw = true }` for an unparsed argument
///                          remainder. Add `required = true` to reject empty
///                          input. Raw handlers receive `opts.args` only.
///   handler     (function) Required. Called as `handler(opts, ctx)` after the
///                          command arguments pass validation. `ctx` is a trusted
///                          invocation-scoped LuaCtx, or nil if the host has no
///                          agent target. `ctx:agent()` resolves its
///                          pinned agent; later focus changes do not retarget it.
///                          Retaining ctx does not extend its authority beyond
///                          the handler. Existing one-argument handlers still work.
///                          The command finishes when the handler returns, and
///                          fails with the handler's error if it raises.
///                          `opts.args` is
///                          the outer-trimmed original argument remainder. It
///                          keeps inner whitespace and source quotes. For typed
///                          commands, `opts.fargs` is the decoded token array
///                          and `opts.values` is a name-keyed table. String,
///                          enum, file, directory, and model values are strings.
///                          Integer values are Lua integers. A missing optional
///                          scalar is `nil`. A missing optional variadic is an
///                          empty array. A variadic value is always an array.
///                          File and directory values retain their decoded,
///                          non-empty, NUL-free spelling and are not expanded
///                          or checked for existence by type validation. Raw
///                          commands do not set `opts.fargs` or `opts.values`.
///                          Typed integers are signed decimal values with no
///                          separators or alternate bases. The inclusive exact
///                          range is `-9007199254740991` to
///                          `9007199254740991`.
///                            Completion is declared on each typed descriptor
///                            with `completion = false`, `completion = "disabled"`,
///                            or a provider table. A provider table contains exactly
///                            one of `items` and `get_items`, and may set `mode` to
///                            `"replace"` or `"extend"` (`"replace"` is the default).
///                            Defaults are enum choices in the core, file or
///                            directory discovery and model specs/options in
///                            the TUI. String and integer defaults are empty.
///                            Frontends that supply no model default (headless,
///                            ACP) offer no model completions. Provider callbacks receive the
///                            typed argument name, type, parsed preceding values,
///                            and the command completion context. Raw commands do
///                            not have argument completion providers.
/// @return
/// @return (boolean|nil, string|nil) true, or nil and an error. Returns nil and an error when called from a delegated tool handler.
/// @example
/// -- Documentation and test example. It is not bundled and never copies files.
/// local recorded
/// makima.api.register_command({
///   name = "/copy",
///   description = "Record typed path arguments",
///   tui_only = false,
///   arguments = {
///     { name = "source", type = "file" },
///     { name = "destination", type = "directory" },
///     { name = "policy", type = "enum", choices = { "skip", "overwrite" }, optional = true },
///   },
///   handler = function(opts)
///     recorded = opts.values
///   end,
/// })
/// -- `/copy "input file.txt" "build output" overwrite` records decoded values.
///
/// -- Raw commands preserve the complete argument remainder:
/// makima.api.register_command({
///   name = "/hello",
///   description = "Say hello",
///   tui_only = false,
///   arguments = { raw = true, required = true },
///   handler = function(opts)
///     recorded = opts.args
///   end,
/// })
#[lua_fn]
fn register_command(
    lua: &Lua,
    #[ctx] pending: PendingCommandMap,
    #[ctx] plugin: Arc<str>,
    spec: Table,
) -> LuaResult<Pair<bool>> {
    if crate::runtime::in_delegated_tool(lua) {
        return Ok(err_pair(AgentApiError::DelegatedRegistration));
    }
    try_pair!(crate::runtime::validate_plugin_effect(lua));
    let registered = || -> LuaResult<()> { register_command_from_lua(lua, &spec, plugin, pending) };
    registered()?;
    Ok((Some(true), None))
}

/// Runs a slash command by name, as the explicit name-based executor: the
/// leading slash is optional, extra leading slashes are stripped, and the
/// name must resolve to a registered command (unknown names error, and the
/// `//` input escape does not apply to this API).
/// Works for built-ins, custom `/project:` and `/user:` commands, MCP
/// prompts, and commands other plugins registered.
///
/// Use it to alias a command you like under a name you prefer, instead of
/// reimplementing what it does. See `makima.ui.action` for the same idea
/// applied to keybound UI actions.
///
/// Pass the whole command line, arguments included: `"/cd ~/src"`. The
/// leading slash is optional. Names match exactly apart from case, so a typo
/// reports an error instead of running the closest command, and a cycle of
/// aliases stops with one too.
///
/// The call waits for the command's handler and returns its error when it
/// fails. A model turn, `/compact` or another long command it starts keeps
/// running after the call returns, so aliasing `/compact` does not block
/// your handler.
///
/// The command runs on the agent {ctx} is pinned to, through the frontend's
/// own command target for it, the same way in every frontend: a model turn
/// starts on that agent's session. Only `/btw` needs the TUI, because its
/// answer has nowhere else to show. Inside another command's handler the
/// nested command shares that handler's invocation, so one that needs more
/// than its handler -- a model turn, a custom Markdown command, `/compact`,
/// `/btw` -- reports an error instead of pretending it ran. Call it from a
/// keybinding or an autocmd if you need those. Only a trusted ctx (command,
/// keymap, autocmd) can run commands; delegated tool handlers cannot.
///
/// @param ctx LuaCtx? Trusted context naming the agent to run the command for. Required outside a command handler; a nested call shares its handler's invocation.
/// @param cmdline string Command line, e.g. `"/new"` or `"/cd ~/src"`.
/// @return (boolean|nil, string|nil) `true` once the command ran, or nil and an error message if it is unknown, failed or cannot run here.
/// @example
/// -- /resume as an alias for the built-in session picker:
/// makima.api.register_command({
///   name = "/resume",
///   description = "Alias for /sessions",
///   tui_only = false,
///   handler = function(_, ctx)
///     local ok, err = makima.api.run_command(ctx, "/sessions")
///     if not ok then
///       makima.ui.flash("could not run /sessions: " .. err)
///     end
///   end,
/// })
#[lua_fn]
async fn run_command(
    lua: Lua,
    ctx: Option<UserDataRef<LuaCtx>>,
    cmdline: String,
) -> LuaResult<Pair<bool>> {
    if crate::runtime::in_delegated_tool(&lua) {
        return Ok(err_pair(AgentApiError::TrustedRunCommandRequired));
    }
    try_pair!(crate::runtime::validate_plugin_effect(&lua));
    let depth = command_depth(&lua).saturating_add(1);
    let cmdline = format!("/{}", cmdline.trim().trim_start_matches('/'));
    if let Some(invocation) = command_invocation(&lua) {
        if let Some(ctx) = &ctx {
            try_pair!(
                ctx.trusted(&lua)
                    .and_then(|trusted| trusted.validate_incarnation())
            );
        }
        let result = invocation
            .invocation
            .dispatch(CommandContent::from(cmdline.as_str()))
            .await;
        try_pair!(detached_outcome(&cmdline, result));
        return Ok((Some(true), None));
    }
    let Some(ctx) = ctx else {
        return Ok(err_pair(AgentApiError::TrustedRunCommandRequired));
    };
    let trusted = try_pair!(
        ctx.trusted(&lua)
            .map_err(|_| AgentApiError::TrustedRunCommandRequired.message())
    );
    try_pair!(trusted.validate_incarnation());
    let target = TrustedTarget {
        target: trusted.target.clone(),
        template: trusted.template.clone(),
    };
    let incarnation = try_pair!(trusted.target_incarnation(&trusted.target));
    let target = try_pair!(PinnedCommandTarget::pin_incarnation(target, incarnation));
    drop(ctx);
    let services = try_pair!(services(&lua).ok_or(AgentApiError::NoOrchestrationServices));
    let run = try_pair!(services.command_runner(&target.target));
    try_pair!(run(cmdline, depth, target).await);
    Ok((Some(true), None))
}

/// Add a piece of text to an aggregate prompt slot. Multiple plugins can each
/// contribute to the same slot, and all contributions are concatenated.
///
/// Good for things like tool usage guidelines or extra context that should
/// appear alongside other plugins' hints. If you need to own the whole slot
/// (e.g. identity or tone), use `set_prompt` instead.
///
/// Throws for singleton slots or duplicate names within the same plugin and slot.
///
/// @param spec table Hint specification:
///   slot    (string)         Required. Aggregate slot name (e.g. "tool_usage").
///   name    (string)         Optional. Stable name for recorded context. Omit it to use an ordinal. Names must not begin with `#`.
///   content (string|function) Required. Static text, or a `function()` that returns a string. Max 1 MiB.
///   prompt  (string|string[]) Optional. Restrict to specific prompt ids (e.g. "system").
/// @return
/// @example
/// makima.api.register_prompt_hint({
///   slot = "tool_usage",
///   content = "- Prefer **grep** over reading entire files.",
/// })
#[lua_fn]
fn register_prompt_hint(
    lua: &Lua,
    #[ctx] pending: crate::runtime::PendingPromptHintCallbacks,
    #[ctx] plugin: Arc<str>,
    spec: Table,
) -> LuaResult<()> {
    crate::runtime::require_plugin_load(lua, &plugin, "register_prompt_hint")?;
    let slot = parse_slot(&spec)?;
    if slot.kind() == SlotKind::Singleton {
        return Err(mlua::Error::runtime(format!(
            "register_prompt_hint is for aggregate slots ({}); \
             use set_prompt for singleton slots ({})",
            Slot::names_for_kind(SlotKind::Aggregate),
            Slot::names_for_kind(SlotKind::Singleton),
        )));
    }
    let prompts = parse_prompt_field(&spec)?;
    validate_slot_prompt_compatibility(slot, &prompts)?;

    let name = match spec.get::<LuaValue>("name")? {
        LuaValue::Nil => None,
        LuaValue::String(name) => {
            let name = name.to_str()?;
            if name.is_empty() || name.starts_with('#') {
                return Err(mlua::Error::runtime(
                    "'name' must be non-empty and must not start with '#'",
                ));
            }
            Some(Arc::<str>::from(&*name))
        }
        _ => return Err(mlua::Error::runtime("'name' must be a UTF-8 string")),
    };
    let content = parse_hint_content(lua, &spec)?;
    let mut pending = pending.lock_unpoisoned();
    let registrations = pending.entry(plugin).or_default();
    let name = name.unwrap_or_else(|| {
        let ordinal = registrations
            .iter()
            .filter(|registration| registration.slot == slot && registration.name.starts_with('#'))
            .count();
        format!("#{ordinal}").into()
    });
    if registrations
        .iter()
        .any(|r| r.slot == slot && r.name == name)
    {
        if let HintContent::Callback(key) = content {
            lua.remove_registry_value(key)?;
        }
        return Err(mlua::Error::runtime(format!(
            "duplicate prompt hint name '{name}' in slot '{slot}'"
        )));
    }
    registrations.push(PromptHintRegistration {
        prompts,
        slot,
        name,
        content,
    });
    Ok(())
}

/// Set a singleton prompt slot. Only one plugin owns each singleton slot at a
/// time, so calling this replaces any previous value from your plugin.
///
/// Use this for slots like "identity" or "tone" where a single coherent value
/// makes more sense than combining fragments. For aggregate slots like
/// "tool_usage", use `register_prompt_hint` instead.
///
/// Throws if you pass an aggregate slot name.
///
/// @param spec table Singleton prompt specification:
///   slot    (string)         Required. Singleton slot name (e.g. "identity", "tone").
///   content (string|function) Required. Static text or a `function()` returning a string. Max 1 MiB.
///   prompt  (string|string[]) Optional. Restrict to specific prompt ids.
/// @return
/// @example
/// makima.api.set_prompt({
///   slot = "tone",
///   content = "Be concise. No filler words.",
/// })
#[lua_fn]
fn set_prompt(
    lua: &Lua,
    #[ctx] pending: crate::runtime::PendingPromptHintCallbacks,
    #[ctx] plugin: Arc<str>,
    spec: Table,
) -> LuaResult<()> {
    crate::runtime::require_plugin_load(lua, &plugin, "set_prompt")?;
    let slot: Slot = parse_slot(&spec)?;
    if slot.kind() == SlotKind::Aggregate {
        return Err(mlua::Error::runtime(format!(
            "set_prompt is for singleton slots ({}); \
             use register_prompt_hint for aggregate slots ({})",
            Slot::names_for_kind(SlotKind::Singleton),
            Slot::names_for_kind(SlotKind::Aggregate),
        )));
    }
    let prompts = parse_prompt_field(&spec)?;
    validate_slot_prompt_compatibility(slot, &prompts)?;
    let content = parse_hint_content(lua, &spec)?;
    let reg = PromptHintRegistration {
        prompts,
        slot,
        name: "default".into(),
        content,
    };
    let mut pending = pending.lock_unpoisoned();
    let registrations = pending.entry(plugin).or_default();
    if let Some(previous) = registrations.iter_mut().find(|r| r.slot == slot) {
        let previous = std::mem::replace(previous, reg);
        if let HintContent::Callback(key) = previous.content {
            lua.remove_registry_value(key)?;
        }
    } else {
        registrations.push(reg);
    }
    Ok(())
}

/// Return a list of all registered tools. Useful for building UI that shows
/// available tools or for checking which tools are enabled.
///
/// Each entry has the tool's name, schema, audiences, and an `enabled` flag.
/// `enabled` reflects default and config eligibility, not request attachments.
/// Describe callbacks are not invoked (the static description is used).
///
/// @param opts table? Options:
///   config (table) Optional config table with a `disabled_tools` string[] field used to compute the `enabled` flag on each entry.
/// @return (table[]) Array of tool entries: { name, schema, audiences, kind?, enabled_by_default, enabled }.
/// @example
/// local tools = makima.api.get_tools()
/// for _, t in ipairs(tools) do
///   print(t.name, t.enabled)
/// end
#[lua_fn]
fn get_tools(lua: &Lua, opts: Option<Table>) -> LuaResult<Table> {
    let registry = lua
        .app_data_ref::<Arc<ToolRegistry>>()
        .map(|r| Arc::clone(&r))
        .ok_or_else(|| mlua::Error::runtime("get_tools: tool registry not available"))?;
    let mut disabled: Vec<String> = Vec::new();
    if let Some(o) = opts
        && let Some(config) = o.get::<Option<Table>>("config")?
    {
        disabled = config
            .get::<Option<Vec<String>>>("disabled_tools")?
            .unwrap_or_default();
    }

    let out = lua.create_table()?;
    for (i, entry) in registry.iter().iter().enumerate() {
        let t = tool_entry_to_lua(lua, entry)?;
        t.set(
            "enabled",
            entry.tool.enabled_by_default() && is_tool_enabled(&disabled, entry.name()),
        )?;
        out.set(i + 1, t)?;
    }
    Ok(out)
}

/// Look up a single tool by name. Returns its metadata table or nil if the
/// tool does not exist. For Lua-registered tools the returned table also
/// includes `header` and `restore` handle functions (wrapped so they never
/// throw).
///
/// @param name string Exact tool name.
/// @return (table|nil) Tool entry with fields { name, schema, audiences, kind?, enabled_by_default, header?, restore? }, or nil if not found.
/// @example
/// local t = makima.api.get_tool("bash")
/// if t then
///   print("bash audiences:", table.concat(t.audiences, ", "))
/// end
#[lua_fn]
fn get_tool(lua: &Lua, name: String) -> LuaResult<LuaValue> {
    let registry = lua
        .app_data_ref::<Arc<ToolRegistry>>()
        .map(|r| Arc::clone(&r))
        .ok_or_else(|| mlua::Error::runtime("get_tool: tool registry not available"))?;
    let Some(entry) = registry.get(&name) else {
        return Ok(LuaValue::Nil);
    };
    let t = tool_entry_to_lua(lua, &entry)?;
    if let Some((header, restore)) = local_tool_handles(&name) {
        if let Some(f) = header {
            t.set("header", wrap_header(lua, name.clone(), f)?)?;
        }
        if let Some(f) = restore {
            t.set("restore", wrap_restore(lua, name, f)?)?;
        }
    }
    Ok(LuaValue::Table(t))
}

lua_table! {
    /// Plugin registration. This is where you tell makima about your tools,
    /// slash commands, and prompt contributions.
    ///
    /// Most plugins only need `register_tool` and maybe `register_prompt_hint`.
    /// Call these at the top level of your plugin file (during load).
    ///
    /// ```lua
    /// makima.api.register_tool({ name = "greet", ... })
    /// makima.api.register_prompt_hint({ slot = "tool_usage", content = "..." })
    /// ```
    extend "makima.api" => pub(crate) fn add_tool_fns(pending: PendingTools, pending_rules: PendingRules, pending_commands: PendingCommandMap, pending_options: crate::api::options::PendingPluginOptionSpecs, pending_prompts: crate::runtime::PendingPromptHintCallbacks, plugin: Arc<str>, opts: PluginOpts), DOCS [
        register_tool(pending), register_permission_rule(pending_rules), register_command(pending_commands, plugin),
        register_prompt_hint(pending_prompts, plugin), register_options(pending_options, plugin, opts), set_prompt(pending_prompts, plugin),
        get_tools, get_tool,
        manual run_command,
    ]
}

pub(crate) fn create_api_table(
    lua: &Lua,
    registrations: &PluginRegistrations,
    plugin: Arc<str>,
    opts: PluginOpts,
) -> LuaResult<Table> {
    let t = lua.create_table()?;
    add_tool_fns(
        &t,
        lua,
        registrations.tools.clone(),
        registrations.rules.clone(),
        registrations.commands.clone(),
        registrations.options.clone(),
        registrations.prompts.clone(),
        Arc::clone(&plugin),
        opts,
    )?;
    add_completion_fns(
        &t,
        lua,
        Arc::clone(&plugin),
        registrations.sources.clone(),
        registrations.expanders.clone(),
    )?;
    add_session_option_fn(&t, lua, registrations.session_options.clone())?;
    run_command__register(&t, lua)?;
    Ok(t)
}

pub(crate) fn audiences_to_lua(lua: &Lua, audience: ToolAudience) -> LuaResult<Table> {
    let out = lua.create_table()?;
    for (flag, name) in makima_agent::tools::registry::AUDIENCE_NAMES {
        if audience.contains(*flag) {
            out.push(*name)?;
        }
    }
    Ok(out)
}

fn tool_entry_to_lua(lua: &Lua, entry: &RegisteredTool) -> LuaResult<Table> {
    let t = lua.create_table()?;
    t.set("name", entry.name())?;
    t.set("schema", json_to_lua(lua, &entry.tool.schema())?)?;
    t.set("audiences", audiences_to_lua(lua, entry.tool.audience())?)?;
    t.set("enabled_by_default", entry.tool.enabled_by_default())?;
    if let Some(kind) = entry.tool.tool_kind() {
        t.set("kind", kind)?;
    }
    Ok(t)
}

/// Async so wrapped fns can yield (e.g. bash restore highlights inline).
fn wrap_nothrow(
    lua: &Lua,
    tool: String,
    handle: &'static str,
    f: Function,
    norm: fn(&Lua, LuaValue) -> LuaResult<LuaValue>,
) -> LuaResult<Function> {
    lua.create_async_function(move |lua, args: MultiValue| {
        let (f, tool) = (f.clone(), tool.clone());
        async move {
            match f.call_async::<LuaValue>(args).await {
                Ok(v) => norm(&lua, v),
                Err(e) => {
                    tracing::warn!(tool, handle, error = %e, "get_tool handle failed");
                    Ok(LuaValue::Nil)
                }
            }
        }
    })
}

/// Normalizes a header fn to one spans line or nil: a plain string gets
/// the standalone header style, a buf return contributes its first line.
fn wrap_header(lua: &Lua, tool: String, f: Function) -> LuaResult<Function> {
    wrap_nothrow(lua, tool, "header", f, |lua, v| match v {
        LuaValue::String(s) => {
            let span = lua.create_table()?;
            span.raw_set(1, s)?;
            span.raw_set(2, PLAIN_HEADER_STYLE)?;
            let line = lua.create_table()?;
            line.raw_set(1, span)?;
            Ok(LuaValue::Table(line))
        }
        LuaValue::UserData(ud) => {
            let Ok(h) = ud.borrow::<BufHandle>() else {
                return Ok(LuaValue::Nil);
            };
            match h.buf.read().first() {
                Some(line) => Ok(LuaValue::Table(line_to_lua(lua, line)?)),
                None => Ok(LuaValue::Nil),
            }
        }
        _ => Ok(LuaValue::Nil),
    })
}

/// Normalizes a restore fn to its body buf or nil (whether it returned
/// the buf directly or a `{ body = buf }` reply), so callers composing
/// another tool's rendering need no pcall of their own. The ctx arg may be
/// a real `LuaCtx` or a plain `{ tool_output_lines =, state = }` table (how
/// batch drives child restores); either way the fn sees a restore `LuaCtx`.
fn wrap_restore(lua: &Lua, tool: String, f: Function) -> LuaResult<Function> {
    let prepped = lua.create_async_function(move |lua, mut args: MultiValue| {
        let f = f.clone();
        async move {
            let ctx = normalize_restore_ctx(&lua, args.get(3))?;
            while args.len() < 4 {
                args.push_back(LuaValue::Nil);
            }
            args[3] = ctx;
            f.call_async::<MultiValue>(args).await
        }
    })?;
    wrap_nothrow(lua, tool, "restore", prepped, |_lua, v| {
        Ok(match &v {
            LuaValue::UserData(ud) if ud.is::<BufHandle>() => v,
            LuaValue::Table(t) => t
                .get::<mlua::AnyUserData>("body")
                .ok()
                .filter(|ud| ud.is::<BufHandle>())
                .map(LuaValue::UserData)
                .unwrap_or(LuaValue::Nil),
            _ => LuaValue::Nil,
        })
    })
}

fn normalize_restore_ctx(lua: &Lua, v: Option<&LuaValue>) -> LuaResult<LuaValue> {
    if let Some(LuaValue::UserData(ud)) = v
        && ud.is::<LuaCtx>()
    {
        return Ok(LuaValue::UserData(ud.clone()));
    }
    let (tol, state) = match v {
        Some(LuaValue::Table(t)) => (
            t.get::<LuaValue>("tool_output_lines")
                .ok()
                .and_then(|v| lua.from_value::<ToolOutputLines>(v).ok())
                .unwrap_or_default(),
            t.get::<LuaValue>("state")
                .ok()
                .and_then(|v| lua_to_json(lua, &v).ok())
                .filter(|v| !v.is_null()),
        ),
        _ => (ToolOutputLines::default(), None),
    };
    let mut ctx = LuaCtx::restore(tol, state, None);
    ctx.bind_origin(&crate::runtime::active_task(lua));
    let ud = lua.create_userdata(ctx)?;
    Ok(LuaValue::UserData(ud))
}

fn is_valid_tool_name(name: &str) -> bool {
    if name.is_empty() || name.len() > TOOL_NAME_MAX {
        return false;
    }
    let mut chars = name.chars();
    let first = chars.next().unwrap();
    if !first.is_ascii_alphabetic() && first != '_' {
        return false;
    }
    chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

pub(crate) fn parse_audience(
    audiences: Option<mlua::Table>,
    default: ToolAudience,
) -> LuaResult<ToolAudience> {
    let Some(arr) = audiences else {
        return Ok(default);
    };
    let mut flags = ToolAudience::empty();
    let mut count = 0;
    for item in arr.sequence_values::<String>() {
        let s = item?;
        count += 1;
        flags |= match s.as_str() {
            "all" => ToolAudience::all(),
            other => ToolAudience::parse_name(other)
                .ok_or_else(|| mlua::Error::runtime(format!("unknown audience: {other}")))?,
        };
    }
    if count == 0 {
        return Err(mlua::Error::runtime(
            "register_tool: 'audiences' must be omitted or non-empty",
        ));
    }
    Ok(flags)
}

fn parse_timeout(spec: &Table) -> LuaResult<Option<Duration>> {
    let value: LuaValue = spec.get("timeout").unwrap_or(LuaValue::Nil);
    match value {
        LuaValue::Nil | LuaValue::Boolean(false) => Ok(None),
        LuaValue::Integer(0) => Ok(None),
        LuaValue::Integer(n) if n > 0 => Ok(Some(Duration::from_secs(n as u64))),
        LuaValue::Number(n) if n > 0.0 && n.is_finite() => Ok(Some(Duration::from_secs(n as u64))),
        LuaValue::Number(0.0) => Ok(None),
        _ => Err(mlua::Error::runtime(TIMEOUT_PARSE_ERR)),
    }
}

fn spec_opt<T: mlua::FromLua>(spec: &Table, key: &str, expected: &str) -> LuaResult<Option<T>> {
    spec.get::<Option<T>>(key)
        .map_err(|_| mlua::Error::runtime(format!("register_tool: '{key}' must be {expected}")))
}

fn check_schema_field(schema: &Value, key: &str, field: &str, expected: &str) -> LuaResult<()> {
    let matches = schema
        .get("properties")
        .and_then(|p| p.get(field))
        .and_then(|s| s.get("type"))
        .and_then(|t| t.as_str())
        .is_some_and(|t| t == expected);
    if matches {
        Ok(())
    } else {
        Err(mlua::Error::runtime(format!(
            "register_tool: {key} field '{field}' not in schema properties or not type '{expected}'"
        )))
    }
}

fn parse_start_annotation(spec: &Table, schema: &Value) -> LuaResult<Option<StartAnnotation>> {
    match spec.get::<Option<LuaValue>>("start_annotation")? {
        None => Ok(None),
        Some(LuaValue::String(s)) => {
            let field = s.to_str()?.to_owned();
            check_schema_field(schema, "start_annotation", &field, "array")?;
            Ok(Some(StartAnnotation::Count(Arc::from(field.as_str()))))
        }
        Some(LuaValue::Table(t)) => {
            let field: String = t.get("field").map_err(|_| {
                mlua::Error::runtime("register_tool: start_annotation.field required")
            })?;
            if t.get::<Option<String>>("kind")?.as_deref() != Some("timeout") {
                return Err(mlua::Error::runtime(
                    "register_tool: start_annotation.kind must be 'timeout'",
                ));
            }
            check_schema_field(schema, "start_annotation", &field, "integer")?;
            Ok(Some(StartAnnotation::Timeout(Arc::from(field.as_str()))))
        }
        Some(_) => Err(mlua::Error::runtime(
            "register_tool: 'start_annotation' must be a string field name or a table",
        )),
    }
}

fn register_tool_from_lua(lua: &Lua, spec: &Table, pending: PendingTools) -> LuaResult<()> {
    let name: String = spec
        .get("name")
        .map_err(|_| mlua::Error::runtime("register_tool: missing 'name'"))?;
    if !is_valid_tool_name(&name) {
        return Err(mlua::Error::runtime(format!(
            "register_tool: invalid name '{name}'"
        )));
    }
    let description: String = spec.get("description").unwrap_or_default();
    if description.trim().is_empty() {
        return Err(mlua::Error::runtime(
            "register_tool: description must be non-empty",
        ));
    }
    let handler: Function = spec
        .get("handler")
        .map_err(|_| mlua::Error::runtime("register_tool: missing 'handler'"))?;
    let schema_table: LuaValue = spec
        .get("schema")
        .map_err(|_| mlua::Error::runtime("register_tool: missing 'schema'"))?;
    let audiences: Option<Table> = spec_opt(spec, "audiences", "a table of audience names")?;

    let schema_val: Value = lua.from_value(schema_table)?;
    let param_schema = try_from_json(&schema_val).map_err(mlua::Error::runtime)?;

    if !spec.get::<LuaValue>("permission_scope")?.is_nil() {
        return Err(mlua::Error::runtime(
            "register_tool: 'permission_scope' was removed; use permission_scopes = \"<field>\" or permission_scopes = function(input) ... end",
        ));
    }
    let mutable_path = match spec.get::<Option<LuaValue>>("mutable_path")? {
        None => None,
        Some(LuaValue::String(s)) => {
            let field = s.to_str()?.to_owned();
            check_schema_field(&schema_val, "mutable_path", &field, "string")?;
            Some(MutablePathSpec::Field(Arc::from(field.as_str())))
        }
        Some(LuaValue::Function(f)) => {
            Some(MutablePathSpec::Callback(lua.create_registry_value(f)?))
        }
        Some(_) => {
            return Err(mlua::Error::runtime(
                "register_tool: 'mutable_path' must be a string field name or a function",
            ));
        }
    };
    let declared_permission = spec.get::<Option<String>>("permission")?;
    let permission = match declared_permission {
        Some(ref key) => Some(Permission::from_key(key).ok_or_else(|| {
            mlua::Error::runtime(format!(
                "register_tool: unknown permission '{key}' (valid: {})",
                Permission::ALL
                    .iter()
                    .map(|p| p.manifest_key())
                    .collect::<Vec<_>>()
                    .join(", ")
            ))
        })?),
        None => None,
    };
    if mutable_path.is_none() && permission == Some(Permission::FsWrite) {
        return Err(mlua::Error::runtime(format!(
            "register_tool: '{name}' declares permission 'fs_write' but no 'mutable_path', \
             so write serialization, the stale-read check, the plan-mode block and the \
             boundary check would all be silently skipped. Add 'mutable_path' naming the \
             schema field that holds the path it writes"
        )));
    }

    let permission_scopes = match spec.get::<LuaValue>("permission_scopes")? {
        LuaValue::Nil => None,
        LuaValue::String(s) => {
            let field = s.to_str()?.to_owned();
            check_schema_field(&schema_val, "permission_scopes", &field, "string")?;
            Some(PermissionScopeSpec::Field(Arc::from(field.as_str())))
        }
        LuaValue::Function(f) => Some(PermissionScopeSpec::Callback(lua.create_registry_value(f)?)),
        _ => {
            return Err(mlua::Error::runtime(
                "register_tool: 'permission_scopes' must be a string field name or a function",
            ));
        }
    };

    let header_fn: Option<Function> = spec_opt(spec, "header", "a function")?;
    let restore_fn: Option<Function> = spec_opt(spec, "restore", "a function")?;
    let start_fn: Option<Function> = spec_opt(spec, "start", "a function")?;
    let kind: Option<Arc<str>> =
        spec_opt::<String>(spec, "kind", "a string")?.map(|s| Arc::from(s.as_str()));
    let audience = parse_audience(audiences, ToolAudience::default())?;
    let enabled_by_default = match spec.get::<LuaValue>("enabled_by_default")? {
        LuaValue::Nil => true,
        LuaValue::Boolean(enabled) => enabled,
        _ => {
            return Err(mlua::Error::runtime(
                "register_tool: 'enabled_by_default' must be a boolean",
            ));
        }
    };
    let lifecycle_key = spec
        .get::<Option<Function>>("lifecycle")?
        .map(|callback| lua.create_registry_value(callback))
        .transpose()?;
    if lifecycle_key.is_some() && enabled_by_default {
        return Err(mlua::Error::runtime(
            "tool lifecycle requires enabled_by_default = false",
        ));
    }
    let resumable = match spec.get::<LuaValue>("resumable")? {
        LuaValue::Nil => false,
        LuaValue::Boolean(value) => value,
        _ => return Err(mlua::Error::runtime(RESUMABLE_PARSE_ERR)),
    };
    let timeout = parse_timeout(spec)?;
    let start_annotation = parse_start_annotation(spec, &schema_val)?;
    let handler_key: RegistryKey = lua.create_registry_value(handler)?;
    let header_key = header_fn
        .map(|f| lua.create_registry_value(f))
        .transpose()?;
    let restore_key = restore_fn
        .map(|f| lua.create_registry_value(f))
        .transpose()?;
    let start_key = start_fn.map(|f| lua.create_registry_value(f)).transpose()?;

    let describe_fn: Option<Function> = spec_opt(spec, "describe", "a function")?;
    let describe_key = describe_fn
        .map(|f| lua.create_registry_value(f))
        .transpose()?;

    let examples: Option<Value> =
        spec_opt::<Table>(spec, "examples", "a table (array of example inputs)")?
            .map(|t| lua.from_value(LuaValue::Table(t)))
            .transpose()
            .map_err(|e| mlua::Error::runtime(format!("register_tool: invalid examples: {e}")))?;

    let name: Arc<str> = Arc::from(name.as_str());

    pending.lock_unpoisoned().push(PendingTool {
        name,
        description,
        schema: param_schema,
        enabled_by_default,
        audience,
        resumable,
        kind,
        handler_key,
        header_key,
        restore_key,
        start_key,
        permission_scopes,
        permission,
        mutable_path,
        timeout,
        start_annotation,
        examples,
        describe_key,
        lifecycle_key,
    });

    Ok(())
}

fn parse_arguments(
    lua: &Lua,
    spec: &Table,
) -> LuaResult<(CommandArguments, Vec<Option<ArgumentCompletion>>)> {
    let value = spec.get::<LuaValue>("arguments")?;
    let Some(value) = (!matches!(value, LuaValue::Nil)).then_some(value) else {
        return Ok((CommandArguments::Positional(Arc::from([])), Vec::new()));
    };
    let LuaValue::Table(arguments) = value else {
        return Err(mlua::Error::runtime(ARGUMENTS_ERR));
    };
    if arguments.get::<Option<bool>>("raw")? == Some(true) {
        let required_value = arguments.get::<Option<LuaValue>>("required")?;
        let required = match required_value {
            None => false,
            Some(LuaValue::Boolean(value)) => value,
            Some(_) => return Err(mlua::Error::runtime(ARGUMENTS_ERR)),
        };
        if arguments.raw_len() != 0
            || arguments.pairs::<LuaValue, LuaValue>().count()
                != 1 + usize::from(required_value.is_some())
        {
            return Err(mlua::Error::runtime(ARGUMENTS_ERR));
        }
        return Ok((CommandArguments::Raw { required }, Vec::new()));
    }
    let mut parsed = Vec::new();
    let mut completions = Vec::new();
    let result = (|| {
        for argument in dense_sequence_values::<LuaValue>(&arguments, ARGUMENTS_ERR)? {
            let argument = match argument {
                LuaValue::Table(argument) => argument,
                _ => return Err(mlua::Error::runtime(ARGUMENTS_ERR)),
            };
            let name: String = argument
                .get("name")
                .map_err(|_| mlua::Error::runtime(ARGUMENT_NAME_ERR))?;
            if name.is_empty()
                || parsed
                    .iter()
                    .any(|item: &PositionalArgument| item.name.as_ref() == name)
            {
                return Err(mlua::Error::runtime(ARGUMENT_NAME_ERR));
            }
            let optional = match argument.get::<LuaValue>("optional")? {
                LuaValue::Nil => false,
                LuaValue::Boolean(value) => value,
                _ => return Err(mlua::Error::runtime(ARGUMENT_OPTIONAL_ERR)),
            };
            let variadic = match argument.get::<LuaValue>("variadic")? {
                LuaValue::Nil => false,
                LuaValue::Boolean(value) => value,
                _ => return Err(mlua::Error::runtime(ARGUMENT_VARIADIC_ERR)),
            };
            let kind = parse_argument_kind(&argument)?;
            let completion_value = argument.get::<LuaValue>("completion")?;
            let (completion, policy) = match &completion_value {
                LuaValue::Table(table) => {
                    let mode = table.get::<Option<LuaValue>>("mode")?;
                    let policy = table.get::<Option<LuaValue>>("policy")?;
                    if mode.is_some() && policy.is_some() {
                        return Err(mlua::Error::runtime(
                            "register_command: argument completion accepts only one of 'mode' or 'policy'",
                        ));
                    }
                    let policy = mode
                        .or(policy)
                        .map_or(Ok(CompletionPolicy::Replace), parse_completion_policy)?;
                    (Some(parse_argument_completion(lua, table)?), policy)
                }
                LuaValue::Nil | LuaValue::Boolean(false) | LuaValue::String(_) => {
                    (None, parse_completion_policy(completion_value)?)
                }
                _ => {
                    return Err(mlua::Error::runtime(
                        "register_command: argument 'completion' must be false, a policy string, or a table",
                    ));
                }
            };
            parsed.push(PositionalArgument {
                name: Arc::from(name),
                kind,
                optional,
                variadic,
                completion: policy,
            });
            completions.push(completion);
        }
        Ok(())
    })();
    if let Err(error) = result {
        for completion in completions.into_iter().flatten() {
            release_keys(lua, completion.into_keys());
        }
        return Err(error);
    }
    Ok((CommandArguments::Positional(parsed.into()), completions))
}

fn dense_sequence_values<T: mlua::FromLua>(
    table: &Table,
    error: &'static str,
) -> LuaResult<Vec<T>> {
    let length = table.raw_len();
    let values = (1..=length)
        .map(|index| table.raw_get(index))
        .collect::<LuaResult<Vec<T>>>()?;
    let key_count = table.pairs::<LuaValue, LuaValue>().count();
    if key_count != length {
        return Err(mlua::Error::runtime(error));
    }
    Ok(values)
}

fn reject_unknown_keys(table: &Table, allowed: &[&str], context: &str) -> LuaResult<()> {
    for pair in table.clone().pairs::<LuaValue, LuaValue>() {
        let (key, _) = pair?;
        let LuaValue::String(key) = key else {
            return Err(mlua::Error::runtime(format!(
                "register_command: {context} fields must use string keys"
            )));
        };
        let key = key.to_string_lossy();
        if !allowed.contains(&key.as_ref()) {
            return Err(mlua::Error::runtime(format!(
                "register_command: unknown {context} field '{key}'"
            )));
        }
    }
    Ok(())
}

fn parse_argument_kind(argument: &Table) -> LuaResult<ArgumentKind> {
    let kind: String = argument
        .get("type")
        .map_err(|_| mlua::Error::runtime(ARGUMENT_TYPE_ERR))?;
    reject_unknown_keys(
        argument,
        if kind == "enum" {
            ENUM_ARGUMENT_KEYS
        } else {
            ARGUMENT_KEYS
        },
        "argument",
    )?;
    match kind.as_str() {
        "string" => Ok(ArgumentKind::String),
        "integer" => Ok(ArgumentKind::Integer),
        "file" => Ok(ArgumentKind::File),
        "directory" => Ok(ArgumentKind::Directory),
        "model" => Ok(ArgumentKind::Model),
        "enum" => {
            let choices: Table = argument
                .get("choices")
                .map_err(|_| mlua::Error::runtime(ARGUMENT_ENUM_ERR))?;
            let choices = dense_sequence_values::<String>(&choices, ARGUMENT_ENUM_ERR)?
                .into_iter()
                .map(Arc::<str>::from)
                .collect::<Vec<_>>();
            let mut unique = std::collections::HashSet::new();
            if choices.is_empty() || choices.iter().any(|choice| !unique.insert(choice.as_ref())) {
                return Err(mlua::Error::runtime(ARGUMENT_ENUM_ERR));
            }
            Ok(ArgumentKind::Enum(choices.into()))
        }
        _ => Err(mlua::Error::runtime(ARGUMENT_TYPE_ERR)),
    }
}

fn parse_argument_completion(lua: &Lua, spec: &Table) -> LuaResult<ArgumentCompletion> {
    reject_unknown_keys(spec, COMPLETION_KEYS, "completion")?;
    let items = spec.get::<Option<Table>>("items")?;
    let get_items = spec.get::<Option<Function>>("get_items")?;
    if items.is_some() == get_items.is_some() {
        return Err(mlua::Error::runtime(
            "register_command: completion requires exactly one of 'items' or 'get_items'",
        ));
    }
    let on_highlight = spec.get::<Option<Function>>("on_highlight")?;
    let on_accept = spec.get::<Option<Function>>("on_accept")?;
    let on_cancel = spec.get::<Option<Function>>("on_cancel")?;
    let navigation = match spec.get::<Option<String>>("navigation")? {
        None => None,
        Some(value) if value == "directory" => Some(ArgumentCompletionNavigation::Directory),
        Some(_) => {
            return Err(mlua::Error::runtime(
                "register_command: completion navigation must be \"directory\"",
            ));
        }
    };
    let completion = if let Some(items) = items {
        lua.create_registry_value(items)?
    } else {
        lua.create_registry_value(get_items.expect("validated get_items"))?
    };
    let mut staged = ArgumentCompletion {
        completion,
        on_highlight: None,
        on_accept: None,
        on_cancel: None,
        navigation,
    };
    let result = (|| {
        staged.on_highlight = on_highlight
            .map(|function| lua.create_registry_value(function))
            .transpose()?;
        staged.on_accept = on_accept
            .map(|function| lua.create_registry_value(function))
            .transpose()?;
        staged.on_cancel = on_cancel
            .map(|function| lua.create_registry_value(function))
            .transpose()?;
        Ok(())
    })();
    if let Err(error) = result {
        release_keys(lua, staged.into_keys());
        return Err(error);
    }
    Ok(staged)
}

fn parse_completion_policy(value: LuaValue) -> LuaResult<CompletionPolicy> {
    match value {
        LuaValue::Nil => Ok(CompletionPolicy::Default),
        LuaValue::Boolean(false) => Ok(CompletionPolicy::Disabled),
        LuaValue::Boolean(true) => Err(mlua::Error::runtime(
            "register_command: argument completion policy must be false, disabled, replace, or extend",
        )),
        LuaValue::String(value) => match value.to_string_lossy().as_ref() {
            "disabled" => Ok(CompletionPolicy::Disabled),
            "replace" => Ok(CompletionPolicy::Replace),
            "extend" => Ok(CompletionPolicy::Extend),
            _ => Err(mlua::Error::runtime(
                "register_command: argument completion policy must be disabled, replace, or extend",
            )),
        },
        _ => Err(mlua::Error::runtime(
            "register_command: argument completion policy must be false or a string",
        )),
    }
}

fn register_command_from_lua(
    lua: &Lua,
    spec: &Table,
    plugin: Arc<str>,
    pending: PendingCommandMap,
) -> LuaResult<()> {
    let mut name: String = spec
        .get("name")
        .map_err(|_| mlua::Error::runtime("register_command: missing 'name'"))?;
    if name.is_empty() {
        return Err(mlua::Error::runtime(
            "register_command: name must be non-empty",
        ));
    }
    if !name.starts_with('/') {
        name.insert(0, '/');
    }
    let description: String = spec.get("description").unwrap_or_default();
    let argument_hint = match spec.get::<LuaValue>("argument_hint")? {
        LuaValue::Nil => None,
        LuaValue::String(value) => Some(Arc::<str>::from(value.to_string_lossy().as_ref())),
        _ => return Err(mlua::Error::runtime(ARGUMENT_HINT_ERR)),
    };
    let tui_only = match spec.get::<LuaValue>("tui_only")? {
        LuaValue::Boolean(value) => value,
        _ => return Err(mlua::Error::runtime(TUI_ONLY_ERR)),
    };
    for (key, replacement) in [
        ("nargs", "use typed descriptors in 'arguments'"),
        (
            "completion",
            "set 'completion' on each typed descriptor in 'arguments'",
        ),
        (
            "argument_completion",
            "set 'completion' on each typed descriptor in 'arguments'",
        ),
        (
            "completions",
            "set 'completion' on each typed descriptor in 'arguments'",
        ),
    ] {
        if spec.contains_key(key)? {
            return Err(mlua::Error::runtime(format!(
                "register_command: unsupported field '{key}'; {replacement}"
            )));
        }
    }
    let handler: Function = spec
        .get("handler")
        .map_err(|_| mlua::Error::runtime("register_command: missing 'handler'"))?;
    if lua.app_data_ref::<CommandHandlerMap>().is_none() {
        return Err(mlua::Error::runtime("register_command: not initialized"));
    }
    let (arguments, argument_completions) = parse_arguments(lua, spec)?;
    let handler_key = match lua.create_registry_value(handler) {
        Ok(key) => key,
        Err(error) => {
            for completion in argument_completions.into_iter().flatten() {
                release_keys(lua, completion.into_keys());
            }
            return Err(error);
        }
    };
    let name: Arc<str> = Arc::from(name.as_str());
    let description: Arc<str> = Arc::from(description.as_str());

    let entry = CommandEntry {
        generation: crate::runtime::next_command_generation(),
        handler: handler_key,
        description,
        argument_hint,
        arguments,
        tui_only,
        argument_completions,
    };

    if crate::runtime::loading_plugin_is(lua, &plugin) {
        let mut pending = pending.lock_unpoisoned();
        if let Some(previous) = pending.insert(Arc::clone(&name), entry) {
            release_keys(lua, previous.into_keys());
        }
        return Ok(());
    }

    let mut previous = {
        let mut map = lua
            .app_data_mut::<CommandHandlerMap>()
            .expect("command handler map checked before staging registry keys");
        let commands = map.entry(Arc::clone(&plugin)).or_default();
        commands.insert(Arc::clone(&name), entry)
    };

    if let Err(error) = crate::runtime::publish_registered_commands(lua, &plugin) {
        let failed = if let Some(mut map) = lua.app_data_mut::<CommandHandlerMap>() {
            let (failed, empty) = if let Some(commands) = map.get_mut(&plugin) {
                let failed = commands.remove(&name);
                if let Some(previous) = previous.take() {
                    commands.insert(name.clone(), previous);
                }
                (failed, commands.is_empty())
            } else {
                (None, false)
            };
            if empty {
                map.remove(&plugin);
            }
            failed
        } else {
            None
        };
        if let Some(failed) = failed {
            release_keys(lua, failed.into_keys());
        }
        return Err(error);
    }
    if let Some(previous) = previous {
        release_keys(lua, previous.into_keys());
    }
    Ok(())
}

pub(crate) type ToolCallResult = Result<String, String>;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum LuaOutputFormat {
    #[default]
    Plain,
    Markdown,
}

const LUA_FORMAT_MARKDOWN: &str = "markdown";
const LUA_FORMAT_PLAIN: &str = "plain";
const OUTPUT_PREVIEW_HEAD: &str = "head";
const OUTPUT_PREVIEW_HEAD_TAIL: &str = "head_tail";

pub(crate) struct DiffPayload {
    pub path: String,
    pub before: String,
    pub after: String,
}

pub(crate) struct ToolCallReply {
    pub result: ToolCallResult,
    pub snapshot: Option<BufferSnapshot>,
    pub header: Option<BufferSnapshot>,
    pub live_buf: Option<Arc<SharedBuf>>,
    pub format: LuaOutputFormat,
    pub annotation: Option<String>,
    pub instructions: Option<Vec<InstructionBlock>>,
    pub written_path: Option<String>,
    pub diff: Option<DiffPayload>,
    /// Set via `image = { media_type = "image/png", data = <base64> }` in the
    /// handler return; becomes `ToolOutput::Image` with `llm_output` as caption.
    pub image: Option<ImageSource>,
    pub state: Option<Value>,
    output_limits: Option<OutputLimitOptions>,
    pub(crate) deadline: Option<Instant>,
    pub(crate) timeout_cleanup: bool,
}

impl ToolCallReply {
    #[cfg(test)]
    pub fn from_lua_value(lua: &Lua, val: &LuaValue) -> Self {
        Self::from_lua_value_with_limits(lua, val, OutputLimits::from_config(&Default::default()))
    }

    pub(crate) fn from_lua_value_with_config(
        lua: &Lua,
        val: &LuaValue,
        config: &AgentConfig,
    ) -> Self {
        Self::from_lua_value_with_limits(lua, val, OutputLimits::from_config(config))
    }

    pub(crate) fn from_lua_value_with_limits(
        lua: &Lua,
        val: &LuaValue,
        limits: OutputLimits,
    ) -> Self {
        let mut result = coerce_tool_result(val);
        let LuaValue::Table(t) = val else {
            return Self::plain(result);
        };
        let (snapshot, live_buf) = Self::extract_body_handle(t);
        let header = t
            .get::<LuaValue>("header")
            .ok()
            .and_then(|v| Self::extract_snapshot(&v));
        let format = extract_format(t);
        let annotation = t.get::<String>("annotation").ok();
        let instructions = extract_instructions(t);
        let written_path = t.get::<String>("written_path").ok();
        let diff = t.get::<String>("diff_path").ok().map(|path| DiffPayload {
            path,
            before: t.get::<String>("diff_before").ok().unwrap_or_default(),
            after: t.get::<String>("diff_after").ok().unwrap_or_default(),
        });
        // A malformed image fails the call; dropping it silently would leave
        // a caption claiming pixels the model never receives.
        let image = match extract_image(t) {
            Ok(image) => image,
            Err(e) => {
                result = Err(e);
                None
            }
        };
        let output_limits = match extract_output_limits(t, limits) {
            Ok(limits) => limits,
            Err(error) => {
                result = Err(format!("output_limits: {error}"));
                None
            }
        };
        let state = match t.get::<LuaValue>("state") {
            Ok(LuaValue::Nil) | Err(_) => None,
            Ok(v) => crate::api::util::convert::lua_to_json(lua, &v)
                .inspect_err(|e| tracing::warn!(error = %e, "tool state is not JSON-serializable, dropping it"))
                .ok(),
        };
        Self {
            result,
            snapshot,
            header,
            live_buf,
            format,
            annotation,
            instructions,
            written_path,
            diff,
            image,
            state,
            output_limits,
            deadline: None,
            timeout_cleanup: false,
        }
    }

    pub(crate) fn has_output_limits(&self) -> bool {
        self.output_limits.is_some()
    }

    async fn finalize(mut self, ctx: &ToolContext) -> Self {
        let mut ctx = ctx.clone();
        ctx.deadline = Deadline::from(self.deadline);
        if let Some(pending) = &ctx.pending_output_limits {
            let mut pending = pending.lock_unpoisoned();
            let metadata = pending.get_or_insert_with(|| OutputFinalization {
                limits: None,
                deadline: self.deadline,
                terminal_cleanup: self.timeout_cleanup,
            });
            metadata.deadline = self.deadline;
            metadata.terminal_cleanup = self.timeout_cleanup;
            if let Some(opts) = metadata.limits.as_mut() {
                opts.deadline = self.deadline;
            }
        }
        if let Some(mut opts) = self.output_limits.take() {
            opts.deadline = self.deadline;
            if ctx.pending_output_limits.is_some() {
                ctx.defer_output_limits(opts);
                return self;
            }
            // Full results skip presentation limits and offload: the nested
            // caller asked for the complete text.
            let full = ctx.output_mode == ToolOutputMode::Full;
            let result = std::mem::replace(&mut self.result, Ok(String::new()));
            let is_error = result.is_err();
            let body = match result {
                Ok(body) | Err(body) => body,
            };
            let body = if full {
                opts.apply_trailer(body)
            } else {
                opts.apply(body, ctx.offload.clone()).await
            };
            self.result = if is_error { Err(body) } else { Ok(body) };
        }
        self
    }

    fn extract_body_handle(t: &mlua::Table) -> (Option<BufferSnapshot>, Option<Arc<SharedBuf>>) {
        t.get::<LuaValue>("body")
            .ok()
            .and_then(|v| {
                let ud = v.as_userdata()?;
                let h = ud.borrow::<BufHandle>().ok()?;
                Some((Some(h.buf.take()), Some(Arc::clone(&h.buf))))
            })
            .unwrap_or((None, None))
    }

    fn extract_snapshot(val: &LuaValue) -> Option<BufferSnapshot> {
        let ud = val.as_userdata()?;
        let h = ud.borrow::<BufHandle>().ok()?;
        Some(h.buf.take())
    }

    pub fn plain(result: ToolCallResult) -> Self {
        Self {
            result,
            snapshot: None,
            header: None,
            live_buf: None,
            format: LuaOutputFormat::default(),
            annotation: None,
            instructions: None,
            written_path: None,
            diff: None,
            image: None,
            state: None,
            output_limits: None,
            deadline: None,
            timeout_cleanup: false,
        }
    }

    pub fn err(msg: impl Into<String>) -> Self {
        Self::plain(Err(msg.into()))
    }
}

fn extract_output_limits(
    t: &Table,
    mut limits: OutputLimits,
) -> mlua::Result<Option<OutputLimitOptions>> {
    let opts = match t.get::<LuaValue>("output_limits")? {
        LuaValue::Nil => return Ok(None),
        LuaValue::Table(opts) => opts,
        _ => return Err(mlua::Error::runtime("expected an options table")),
    };
    match t.get::<LuaValue>("llm_output")? {
        LuaValue::String(output) if output.to_str().is_ok() => {}
        _ => return Err(mlua::Error::runtime("requires a text llm_output")),
    }
    for field in [
        "image",
        "diff_path",
        "diff_before",
        "diff_after",
        "state",
        "instructions",
    ] {
        if !matches!(t.get::<LuaValue>(field)?, LuaValue::Nil) {
            return Err(mlua::Error::runtime(format!(
                "cannot be combined with {field}"
            )));
        }
    }
    if !matches!(t.get::<LuaValue>("format")?, LuaValue::Nil)
        && t.get::<String>("format")? != LUA_FORMAT_PLAIN
    {
        return Err(mlua::Error::runtime("requires plain text format"));
    }

    let trailer = opts.get("trailer")?;
    let shape = match opts.get::<Option<String>>("preview")?.as_deref() {
        None | Some(OUTPUT_PREVIEW_HEAD) => PreviewShape::Head,
        Some(OUTPUT_PREVIEW_HEAD_TAIL) => PreviewShape::HeadTail,
        Some(other) => {
            return Err(mlua::Error::runtime(format!(
                "preview must be \"{OUTPUT_PREVIEW_HEAD}\" or \"{OUTPUT_PREVIEW_HEAD_TAIL}\", got \"{other}\""
            )));
        }
    };
    let lines_clipped = opts.get::<Option<bool>>("lines_clipped")?.unwrap_or(false);
    if let Some(max_lines) = opts.get("max_lines")? {
        limits.max_lines = max_lines;
    }
    if let Some(max_bytes) = opts.get("max_bytes")? {
        limits.max_bytes = max_bytes;
    }

    Ok(Some(OutputLimitOptions {
        deadline: None,
        trailer,
        shape,
        lines_clipped,
        limits,
    }))
}

fn extract_format(t: &mlua::Table) -> LuaOutputFormat {
    let Ok(LuaValue::String(s)) = t.get::<LuaValue>("format") else {
        return LuaOutputFormat::default();
    };
    let Ok(s) = s.to_str() else {
        return LuaOutputFormat::default();
    };
    match &*s {
        LUA_FORMAT_MARKDOWN => LuaOutputFormat::Markdown,
        LUA_FORMAT_PLAIN => LuaOutputFormat::Plain,
        _ => LuaOutputFormat::default(),
    }
}

fn extract_image(t: &mlua::Table) -> Result<Option<ImageSource>, String> {
    let entry = match t.get::<LuaValue>("image") {
        Ok(LuaValue::Table(entry)) => entry,
        Ok(LuaValue::Nil) | Err(_) => return Ok(None),
        Ok(other) => {
            return Err(format!(
                "tool 'image' field must be a table {{ media_type, data }}, got {}",
                other.type_name()
            ));
        }
    };
    let media_type = entry
        .get::<String>("media_type")
        .map_err(|_| "tool image is missing 'media_type'".to_owned())?;
    let media_type = ImageMediaType::from_mime(&media_type).ok_or_else(|| {
        let supported: Vec<&str> = ImageMediaType::ALL.iter().map(|m| m.mime()).collect();
        format!(
            "unsupported tool image media_type '{media_type}' ({})",
            supported.join(", ")
        )
    })?;
    let data = entry
        .get::<String>("data")
        .map_err(|_| "tool image is missing base64 'data'".to_owned())?;
    // Bad base64 would land in history and fail every later request;
    // validate once at the boundary.
    if data.is_empty() {
        return Err("tool image 'data' is empty".to_owned());
    }
    BASE64
        .decode(data.as_bytes())
        .map_err(|e| format!("tool image 'data' is not valid base64: {e}"))?;
    Ok(Some(ImageSource::new(media_type, Arc::from(data))))
}

fn extract_instructions(t: &mlua::Table) -> Option<Vec<InstructionBlock>> {
    let Ok(LuaValue::Table(arr)) = t.get::<LuaValue>("instructions") else {
        return None;
    };
    let mut blocks = Vec::new();
    for pair in arr.sequence_values::<LuaValue>() {
        let Ok(LuaValue::Table(entry)) = pair else {
            continue;
        };
        let Ok(path) = entry.get::<String>("path") else {
            continue;
        };
        let Ok(content) = entry.get::<String>("content") else {
            continue;
        };
        blocks.push(InstructionBlock { path, content });
    }
    if blocks.is_empty() {
        None
    } else {
        Some(blocks)
    }
}

fn extract_tool_output(t: &Table) -> mlua::Result<Option<String>> {
    match t.get::<LuaValue>("llm_output")? {
        LuaValue::Nil => Ok(None),
        LuaValue::String(output) => output.to_str().map(|output| Some(output.to_owned())),
        _ => Err(mlua::Error::runtime("tool output must be a string")),
    }
}

pub(crate) fn coerce_tool_result(result: &LuaValue) -> ToolCallResult {
    match result {
        LuaValue::String(s) => s.to_str().map(|s| s.to_owned()).map_err(|e| e.to_string()),
        LuaValue::Table(t) => match extract_tool_output(t) {
            Ok(Some(output))
                if matches!(t.get::<LuaValue>("is_error"), Ok(LuaValue::Boolean(true))) =>
            {
                Err(output)
            }
            Ok(Some(output)) => Ok(output),
            Ok(None) | Err(_) => Err(TOOL_HANDLER_RETURN_ERR.to_string()),
        },
        _ => Err(TOOL_HANDLER_RETURN_ERR.to_string()),
    }
}

impl LuaToolInvocation {
    async fn compute_callback_mutable_path(
        &self,
        ctx: &ToolContext,
    ) -> Result<Option<PathBuf>, String> {
        let cap = Instant::now() + MUTABLE_PATH_TIMEOUT;
        let deadline = ctx
            .deadline
            .instant()
            .map_or(cap, |deadline| deadline.min(cap));
        let (_abandon, cancel) = ctx.cancel.child();
        let (reply_tx, reply_rx) = flume::bounded(1);
        self.tx
            .send_async(Request::MutablePath {
                plugin: Arc::clone(&self.plugin),
                tool: Arc::clone(&self.tool),
                generation: self.generation,
                input: self.input.clone(),
                cwd: ctx.cwd.clone(),
                session: ctx.session_id.as_ref().map(SessionRef::id),
                cancel: cancel.clone(),
                deadline,
                reply: reply_tx,
            })
            .await
            .map_err(|_| MUTABLE_PATH_DISCONNECTED.to_owned())?;
        let received = async {
            reply_rx
                .recv_async()
                .await
                .map_err(|_| MUTABLE_PATH_DISCONNECTED.to_owned())?
                .map(|path| path.map(PathBuf::from))
        };
        let timed_out = async {
            smol::Timer::at(deadline).await;
            Err(MUTABLE_PATH_TIMED_OUT.to_owned())
        };
        cancel
            .race(futures_lite::future::or(received, timed_out))
            .await?
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test_case::test_case(false; "request_disconnected")]
    #[test_case::test_case(true; "reply_disconnected")]
    fn mutable_path_transport_failure_is_cached(reply_disconnected: bool) {
        let (tx, rx) = flume::unbounded();
        let invocation = LuaToolInvocation {
            tx,
            mutable_path: Some(MutablePathKind::Callback),
            ..invocation(json!({}))
        };
        let worker = if reply_disconnected {
            Some(std::thread::spawn(move || {
                let Request::MutablePath { reply, .. } = rx.recv().unwrap() else {
                    panic!("expected mutable path request");
                };
                drop(reply);
                assert!(rx.recv().is_err());
            }))
        } else {
            drop(rx);
            None
        };
        let ctx = makima_agent::tools::test_support::stub_ctx(&makima_agent::AgentMode::Build);
        let result = smol::block_on(invocation.mutable_path(&ctx));
        assert_eq!(result, Err(MUTABLE_PATH_DISCONNECTED.into()));
        assert_eq!(smol::block_on(invocation.mutable_path(&ctx)), result);
        drop(invocation);
        if let Some(worker) = worker {
            worker.join().unwrap();
        }
    }

    #[test]
    fn mutable_path_reply_timeout_is_an_error() {
        let (tx, rx) = flume::unbounded();
        let invocation = LuaToolInvocation {
            tx,
            mutable_path: Some(MutablePathKind::Callback),
            ..invocation(json!({}))
        };
        let mut ctx = makima_agent::tools::test_support::stub_ctx(&makima_agent::AgentMode::Build);
        ctx.deadline = Deadline::at(Instant::now());
        assert_eq!(
            smol::block_on(invocation.mutable_path(&ctx)),
            Err(MUTABLE_PATH_TIMED_OUT.into())
        );
        drop(rx);
    }

    #[test_case::test_case(None, Some(Duration::from_millis(1900)), Some(Duration::from_millis(1900)); "fractional_inherited")]
    #[test_case::test_case(Some(Duration::from_secs(1)), Some(Duration::from_millis(1900)), Some(Duration::from_secs(1)); "tool_timeout_caps_inherited")]
    #[test_case::test_case(Some(Duration::from_secs(2)), Some(Duration::from_millis(1900)), Some(Duration::from_millis(1900)); "inherited_caps_tool_timeout")]
    #[test_case::test_case(Some(Duration::from_secs(2)), None, Some(Duration::from_secs(2)); "tool_timeout_only")]
    #[test_case::test_case(None, None, None; "unbounded")]
    fn invocation_preserves_exact_deadline(
        timeout: Option<Duration>,
        inherited: Option<Duration>,
        expected: Option<Duration>,
    ) {
        let now = Instant::now();
        let inherited = Deadline::from(inherited.map(|duration| now + duration));
        assert_eq!(
            invocation_deadline(&inherited, timeout, now).instant(),
            expected.map(|duration| now + duration)
        );
    }

    fn collect_twice(lua: &Lua) {
        lua.gc_collect().unwrap();
        lua.gc_collect().unwrap();
    }

    #[test]
    fn failed_completion_hook_validation_releases_callback_capture() {
        let lua = Lua::new();
        lua.set_app_data(CommandHandlerMap::new());
        let captured = Arc::new(());
        {
            let held = Arc::clone(&captured);
            let get_items = lua
                .create_function(move |lua, ()| {
                    let _ = &held;
                    lua.create_table()
                })
                .unwrap();
            let completion = lua.create_table().unwrap();
            completion.set("get_items", get_items).unwrap();
            completion.set("on_accept", true).unwrap();
            let descriptor = lua.create_table().unwrap();
            descriptor.set("name", "value").unwrap();
            descriptor.set("type", "string").unwrap();
            descriptor.set("completion", completion).unwrap();
            let arguments = lua.create_table().unwrap();
            arguments.raw_set(1, descriptor).unwrap();
            let spec = lua.create_table().unwrap();
            spec.set("name", "/test").unwrap();
            spec.set("tui_only", false).unwrap();
            spec.set("arguments", arguments).unwrap();
            spec.set("handler", lua.create_function(|_, ()| Ok(())).unwrap())
                .unwrap();
            register_command_from_lua(&lua, &spec, Arc::from("test"), Arc::default())
                .expect_err("invalid completion hook");
        }
        collect_twice(&lua);
        assert_eq!(Arc::strong_count(&captured), 1);
    }

    #[test_case::test_case(true, "replace"; "conflicting_mode_and_policy")]
    #[test_case::test_case(false, "invalid"; "invalid_policy")]
    fn failed_completion_policy_validation_releases_callback_capture(
        include_mode: bool,
        policy: &str,
    ) {
        let lua = Lua::new();
        lua.set_app_data(CommandHandlerMap::new());
        let captured = Arc::new(());
        {
            let held = Arc::clone(&captured);
            let get_items = lua
                .create_function(move |lua, ()| {
                    let _ = &held;
                    lua.create_table()
                })
                .unwrap();
            let completion = lua.create_table().unwrap();
            completion.set("get_items", get_items).unwrap();
            completion.set("policy", policy).unwrap();
            if include_mode {
                completion.set("mode", "replace").unwrap();
            }
            let descriptor = lua.create_table().unwrap();
            descriptor.set("name", "value").unwrap();
            descriptor.set("type", "string").unwrap();
            descriptor.set("completion", completion).unwrap();
            let arguments = lua.create_table().unwrap();
            arguments.raw_set(1, descriptor).unwrap();
            let spec = lua.create_table().unwrap();
            spec.set("name", "/test").unwrap();
            spec.set("tui_only", false).unwrap();
            spec.set("arguments", arguments).unwrap();
            spec.set("handler", lua.create_function(|_, ()| Ok(())).unwrap())
                .unwrap();
            register_command_from_lua(&lua, &spec, Arc::from("test"), Arc::default())
                .expect_err("invalid completion policy");
        }
        collect_twice(&lua);
        assert_eq!(Arc::strong_count(&captured), 1);
    }

    #[test]
    fn missing_handler_releases_parsed_completion_capture() {
        let lua = Lua::new();
        lua.set_app_data(CommandHandlerMap::new());
        let captured = Arc::new(());
        {
            let held = Arc::clone(&captured);
            let get_items = lua
                .create_function(move |lua, ()| {
                    let _ = &held;
                    lua.create_table()
                })
                .unwrap();
            let completion = lua.create_table().unwrap();
            completion.set("get_items", get_items).unwrap();
            let descriptor = lua.create_table().unwrap();
            descriptor.set("name", "value").unwrap();
            descriptor.set("type", "string").unwrap();
            descriptor.set("completion", completion).unwrap();
            let arguments = lua.create_table().unwrap();
            arguments.raw_set(1, descriptor).unwrap();
            let spec = lua.create_table().unwrap();
            spec.set("name", "/test").unwrap();
            spec.set("tui_only", false).unwrap();
            spec.set("arguments", arguments).unwrap();
            register_command_from_lua(&lua, &spec, Arc::from("test"), Arc::default())
                .expect_err("missing handler");
        }
        collect_twice(&lua);
        assert_eq!(Arc::strong_count(&captured), 1);
    }

    #[test]
    fn local_callbacks_release_captured_runtime_before_thread_teardown() {
        let runtime = Arc::new(());
        let weak = Arc::downgrade(&runtime);
        let describe_runtime = Arc::clone(&runtime);
        set_local_describe(move |_, _, _| {
            let _ = &describe_runtime;
            None
        });
        let handles_runtime = Arc::clone(&runtime);
        set_local_tool_handles(move |_| {
            let _ = &handles_runtime;
            None
        });
        drop(runtime);

        assert!(weak.upgrade().is_some());
        clear_local_callbacks();
        assert!(weak.upgrade().is_none());
    }

    #[test_case::test_case("echo", true ; "simple_name")]
    #[test_case::test_case("tool123", true ; "trailing_digits")]
    #[test_case::test_case("_leading", true ; "leading_underscore")]
    #[test_case::test_case("_", true ; "single_underscore")]
    #[test_case::test_case("snake_case_123", true ; "snake_with_digits")]
    #[test_case::test_case(&"a".repeat(TOOL_NAME_MAX), true ; "max_length_ok")]
    #[test_case::test_case("", false ; "empty")]
    #[test_case::test_case("../../bash", false ; "path_traversal")]
    #[test_case::test_case("foo bar", false ; "space")]
    #[test_case::test_case("1foo", false ; "leading_digit")]
    #[test_case::test_case("foo-bar", false ; "hyphen")]
    #[test_case::test_case("foo.bar", false ; "dot")]
    #[test_case::test_case("foo@bar", false ; "at_sign")]
    #[test_case::test_case("café", false ; "non_ascii")]
    #[test_case::test_case(&"a".repeat(TOOL_NAME_MAX + 1), false ; "too_long")]
    fn tool_name_validation(name: &str, expected: bool) {
        assert_eq!(is_valid_tool_name(name), expected);
    }

    #[test_case::test_case(
        r#"{ llm_output = "c", image = { data = "aGVsbG8=" } }"#,
        "missing 'media_type'" ; "missing_media_type")]
    #[test_case::test_case(
        r#"{ llm_output = "c", image = { media_type = "image/png" } }"#,
        "missing base64 'data'" ; "missing_data")]
    #[test_case::test_case(
        r#"{ llm_output = "c", image = { media_type = "image/png", data = "" } }"#,
        "'data' is empty" ; "empty_data")]
    #[test_case::test_case(
        r#"{ llm_output = "c", image = "nope" }"#,
        "must be a table" ; "image_not_a_table")]
    #[test_case::test_case(
        r#"{ llm_output = "c", image = { media_type = "image/bmp", data = "aGVsbG8=" } }"#,
        "unsupported tool image media_type" ; "unsupported_media_type")]
    #[test_case::test_case(
        r#"{ llm_output = "c", image = { media_type = "image/png", data = "!!!not base64!!!" } }"#,
        "not valid base64" ; "data_not_base64")]
    fn malformed_image_reply_fails_the_call(src: &str, expected: &str) {
        let lua = Lua::new();
        let val: LuaValue = lua.load(format!("return {src}")).eval().unwrap();
        let reply = ToolCallReply::from_lua_value(&lua, &val);
        assert!(reply.image.is_none());
        let err = reply.result.expect_err("malformed image must error");
        assert!(err.contains(expected), "got: {err}");
    }

    fn invocation(input: Value) -> LuaToolInvocation {
        let (tx, _rx) = flume::unbounded();
        LuaToolInvocation {
            tool: Arc::from("test_tool"),
            plugin: Arc::from("test"),
            generation: 1,
            has_header_fn: false,
            input,
            tx,
            permission_state: PermissionState::Ready(None),
            mutable_path: None,
            mutable_path_once: OnceCell::new(),
            nested: crate::runtime::under_inflight_slot(),
            timeout: Some(Duration::from_secs(60)),
            start_annotation: None,
            has_start_fn: false,
        }
    }

    #[test_case::test_case(serde_json::json!({"timeout": 90}), Some(timeout_annotation(90)) ; "present")]
    #[test_case::test_case(serde_json::json!({}),              None                        ; "absent")]
    fn start_annotation_timeout(input: Value, expected: Option<String>) {
        let inv = LuaToolInvocation {
            start_annotation: Some(StartAnnotation::Timeout(Arc::from("timeout"))),
            ..invocation(input)
        };
        assert_eq!(inv.start_annotation(), expected);
    }

    #[test]
    fn describe_falls_back_to_static_description_when_runtime_unavailable() {
        use makima_agent::tools::ToolFilter;

        let mut tool = make_lua_tool(None);
        tool.has_describe_fn = true;
        let ctx = DescriptionContext {
            filter: &ToolFilter::All,
            audience: ToolAudience::MAIN,
            workflow: false,
            mcp: false,
        };
        assert_eq!(tool.description(&ctx), "test");
    }

    #[test_case::test_case(None, false; "defaults_to_not_resumable")]
    #[test_case::test_case(Some(false), false; "explicit_not_resumable")]
    #[test_case::test_case(Some(true), true; "opt_in_resumable")]
    fn register_tool_parses_resumable(value: Option<bool>, expected: bool) {
        let lua = Lua::new();
        let spec: Table = lua
            .load(
                r#"{
            name = "restart_probe", description = "Restart probe", schema = {},
            handler = function() return "done" end,
        }"#,
            )
            .eval()
            .unwrap();
        if let Some(value) = value {
            spec.set("resumable", value).unwrap();
        }
        let pending = Arc::new(Mutex::new(Vec::new()));
        register_tool_from_lua(&lua, &spec, Arc::clone(&pending)).unwrap();
        let tools = pending.lock().unwrap();
        assert_eq!(tools[0].resumable, expected);
        let tool = LuaTool {
            resumable: tools[0].resumable,
            ..make_lua_tool(None)
        };
        assert_eq!(tool.resumable(), expected);
    }

    #[test_case::test_case("\"true\""; "string")]
    #[test_case::test_case("1"; "number")]
    #[test_case::test_case("{}"; "table")]
    fn register_tool_rejects_non_boolean_resumable(value: &str) {
        let lua = Lua::new();
        let spec: Table = lua
            .load(
                r#"{
            name = "restart_probe", description = "Restart probe", schema = {},
            handler = function() return "done" end,
        }"#,
            )
            .eval()
            .unwrap();
        spec.set("resumable", lua.load(value).eval::<LuaValue>().unwrap())
            .unwrap();
        let pending = Arc::new(Mutex::new(Vec::new()));
        let error = register_tool_from_lua(&lua, &spec, Arc::clone(&pending)).unwrap_err();
        assert!(
            matches!(&error, mlua::Error::RuntimeError(message) if message == RESUMABLE_PARSE_ERR),
            "{error:#}"
        );
        assert!(pending.lock().unwrap().is_empty());
    }

    fn make_lua_tool(permission_scope_kind: Option<PermissionScopeKind>) -> LuaTool {
        let schema = try_from_json(&serde_json::json!({
            "type": "object",
            "properties": {
                "url": { "type": "string" },
                "format": { "type": "string" },
                "count": { "type": "integer" },
            },
            "required": ["url"],
        }))
        .unwrap();
        let (tx, _rx) = flume::unbounded();
        LuaTool {
            name: Arc::from("test_tool"),
            description: "test".into(),
            schema,
            enabled_by_default: true,
            audience: ToolAudience::default(),
            resumable: false,
            kind: None,
            tx,
            plugin: Arc::from("test"),
            generation: 1,
            has_header_fn: false,
            permission_scope_kind,
            permission: None,
            mutable_path: None,
            timeout: Some(Duration::from_secs(60)),
            start_annotation: None,
            has_start_fn: false,
            examples: None,
            has_describe_fn: false,
            has_lifecycle_controller: false,
        }
    }

    #[test]
    fn parsed_nested_tool_keeps_its_slot_after_execution_moves() {
        const URL: &str = "https://example.com";
        let (tx, rx) = flume::unbounded();
        let tool = LuaTool {
            tx,
            ..make_lua_tool(None)
        };
        let invocation = smol::block_on(crate::runtime::covered_for_test(async {
            tool.parse(&json!({ "url": URL })).unwrap()
        }));
        assert!(!crate::runtime::under_inflight_slot());
        let ctx = makima_agent::tools::test_support::stub_ctx(&makima_agent::AgentMode::Build);
        smol::block_on(async {
            let mut execution = invocation.execute(&ctx);
            assert!(
                futures_lite::future::poll_once(execution.as_mut())
                    .await
                    .is_none()
            );
            let Request::CallTool { nested, reply, .. } = rx.recv_async().await.unwrap() else {
                panic!("expected tool execution request");
            };
            assert!(nested);
            reply
                .send(ToolCallReply::err(crate::runtime::CANCELLED_MSG))
                .unwrap();
            execution.await;
        });
    }

    #[test]
    fn permission_scope_extracted_at_parse_time() {
        let tool = make_lua_tool(Some(PermissionScopeKind::Field(Arc::from("url"))));
        let inv = tool
            .parse(&serde_json::json!({"url": "https://example.com"}))
            .unwrap();
        let scopes = smol::block_on(inv.permission_scopes(None));
        assert_eq!(
            scopes.unwrap().scopes,
            vec!["https://example.com".to_string()]
        );
    }

    #[test_case::test_case("format" ; "absent_field")]
    #[test_case::test_case("count" ; "non_string_field")]
    fn permission_scope_field_invalid_forces_prompt(field: &str) {
        let input = serde_json::json!({"url": "https://example.com", "count": 42});
        let inv = make_lua_tool(Some(PermissionScopeKind::Field(Arc::from(field))))
            .parse(&input)
            .unwrap();
        let scopes = smol::block_on(inv.permission_scopes(None)).expect("should fail closed");
        assert!(scopes.force_prompt);
        assert_eq!(scopes.scopes, vec![input.to_string()]);
    }

    #[test]
    fn permission_scope_none_when_unconfigured() {
        let unconfigured = make_lua_tool(None)
            .parse(&serde_json::json!({"url": "https://example.com"}))
            .unwrap();
        assert!(smol::block_on(unconfigured.permission_scopes(None)).is_none());
    }

    #[test]
    fn coerce_string_returns_ok() {
        let lua = Lua::new();
        let val = LuaValue::String(lua.create_string("hello").unwrap());
        assert_eq!(coerce_tool_result(&val), Ok("hello".to_string()));
    }

    #[test]
    fn coerce_table_with_is_error_true() {
        let lua = Lua::new();
        let t = lua.create_table().unwrap();
        t.set("llm_output", "boom").unwrap();
        t.set("is_error", true).unwrap();
        assert_eq!(
            coerce_tool_result(&LuaValue::Table(t)),
            Err("boom".to_string())
        );
    }

    #[test]
    fn coerce_error_paths() {
        let lua = Lua::new();
        assert_eq!(
            coerce_tool_result(&LuaValue::Nil),
            Err(TOOL_HANDLER_RETURN_ERR.to_string())
        );
        assert_eq!(
            coerce_tool_result(&LuaValue::Boolean(true)),
            Err(TOOL_HANDLER_RETURN_ERR.to_string())
        );
        assert!(coerce_tool_result(&LuaValue::Table(lua.create_table().unwrap())).is_err());
    }

    #[test_case::test_case(LUA_FORMAT_MARKDOWN, LuaOutputFormat::Markdown ; "markdown")]
    #[test_case::test_case(LUA_FORMAT_PLAIN,    LuaOutputFormat::Plain    ; "plain")]
    #[test_case::test_case("unknown",           LuaOutputFormat::Plain    ; "unknown_defaults_to_plain")]
    fn extract_format_known_values(value: &str, expected: LuaOutputFormat) {
        let lua = Lua::new();
        let t = lua.create_table().unwrap();
        t.set("format", value).unwrap();
        assert_eq!(extract_format(&t), expected);
    }

    #[test]
    fn extract_format_missing_defaults_to_plain() {
        let lua = Lua::new();
        let t = lua.create_table().unwrap();
        assert_eq!(extract_format(&t), LuaOutputFormat::Plain);
    }

    #[test]
    fn needs_compute_fallback_on_failure() {
        // Closed channel → fallback to force_prompt
        let (tx, rx) = flume::bounded(0);
        drop(rx);
        let inv = LuaToolInvocation {
            tool: Arc::from("bash"),
            plugin: Arc::from("test"),
            generation: 1,
            has_header_fn: false,
            input: serde_json::json!({"command": "ls"}),
            tx,
            permission_state: PermissionState::NeedsCompute,
            mutable_path: None,
            mutable_path_once: OnceCell::new(),
            nested: crate::runtime::under_inflight_slot(),
            timeout: None,
            start_annotation: None,
            has_start_fn: false,
        };
        let scopes = smol::block_on(inv.permission_scopes(None)).expect("should fallback");
        assert!(scopes.force_prompt);
        assert!(!scopes.scopes.is_empty());

        // Callback returns None → nothing to enforce: skip the gate
        let (tx2, rx2) = flume::bounded(1);
        let inv2 = LuaToolInvocation {
            tool: Arc::from("bash"),
            plugin: Arc::from("test"),
            generation: 1,
            has_header_fn: false,
            input: serde_json::json!({"command": "echo hi"}),
            tx: tx2,
            permission_state: PermissionState::NeedsCompute,
            mutable_path: None,
            mutable_path_once: OnceCell::new(),
            nested: crate::runtime::under_inflight_slot(),
            timeout: None,
            start_annotation: None,
            has_start_fn: false,
        };
        std::thread::spawn(move || {
            if let Ok(Request::ComputePermissionScopes { reply, .. }) = rx2.recv() {
                let _ = reply.send(None);
            }
        });
        let scopes2 = smol::block_on(inv2.permission_scopes(None));
        assert!(scopes2.is_none(), "nil/empty scopes must skip enforcement");
    }

    #[test]
    fn needs_compute_returns_callback_result() {
        let (tx, rx) = flume::bounded(1);
        let inv = LuaToolInvocation {
            tool: Arc::from("bash"),
            plugin: Arc::from("test"),
            generation: 1,
            has_header_fn: false,
            input: serde_json::json!({"command": "cargo test"}),
            tx,
            permission_state: PermissionState::NeedsCompute,
            mutable_path: None,
            mutable_path_once: OnceCell::new(),
            nested: crate::runtime::under_inflight_slot(),
            timeout: None,
            start_annotation: None,
            has_start_fn: false,
        };
        std::thread::spawn(move || {
            if let Ok(Request::ComputePermissionScopes { reply, .. }) = rx.recv() {
                let _ = reply.send(Some(PermissionScopes {
                    scopes: vec!["cargo".into(), "test".into()],
                    deny_scopes: Vec::new(),
                    force_prompt: false,
                    ignore_command_head_case: false,
                }));
            }
        });
        let result = smol::block_on(inv.permission_scopes(None));
        let scopes = result.unwrap();
        assert_eq!(scopes.scopes, vec!["cargo", "test"]);
        assert!(!scopes.force_prompt);
    }

    fn timeout_spec(lua: &Lua, value: LuaValue) -> Table {
        let t = lua.create_table().unwrap();
        if !matches!(value, LuaValue::Nil) {
            t.set("timeout", value).unwrap();
        }
        t
    }

    fn timeout_ok(lua: &Lua, value: LuaValue) -> Option<Duration> {
        parse_timeout(&timeout_spec(lua, value)).unwrap()
    }

    fn timeout_err(lua: &Lua, value: LuaValue) {
        let err = parse_timeout(&timeout_spec(lua, value)).unwrap_err();
        assert!(err.to_string().contains(TIMEOUT_PARSE_ERR));
    }

    #[test]
    fn timeout_parsing_none_means_infinite() {
        let lua = Lua::new();
        assert_eq!(timeout_ok(&lua, LuaValue::Nil), None);
        assert_eq!(timeout_ok(&lua, LuaValue::Boolean(false)), None);
        assert_eq!(timeout_ok(&lua, LuaValue::Integer(0)), None);
        assert_eq!(timeout_ok(&lua, LuaValue::Number(0.0)), None);
    }

    #[test]
    fn timeout_parsing_valid_values() {
        let lua = Lua::new();
        assert_eq!(
            timeout_ok(&lua, LuaValue::Integer(30)),
            Some(Duration::from_secs(30))
        );
        let big: f64 = 1e10;
        assert_eq!(
            timeout_ok(&lua, LuaValue::Number(big)),
            Some(Duration::from_secs(big as u64))
        );
        assert_eq!(
            timeout_ok(&lua, LuaValue::Number(0.5)),
            Some(Duration::from_secs(0))
        );
    }

    #[test]
    fn timeout_parsing_invalid_rejected() {
        let lua = Lua::new();
        timeout_err(&lua, LuaValue::Integer(-1));
        timeout_err(&lua, LuaValue::Number(-1.5));
        timeout_err(&lua, LuaValue::Boolean(true));
        timeout_err(&lua, LuaValue::Number(f64::INFINITY));
        timeout_err(&lua, LuaValue::Number(f64::NEG_INFINITY));
        timeout_err(&lua, LuaValue::Number(f64::NAN));
        let s = lua.create_string("forever").unwrap();
        timeout_err(&lua, LuaValue::String(s));
    }

    fn reply_table(lua: &Lua, output: &str, format: Option<&str>, is_error: bool) -> LuaValue {
        let t = lua.create_table().unwrap();
        t.set("llm_output", output).unwrap();
        if is_error {
            t.set("is_error", true).unwrap();
        }
        if let Some(f) = format {
            t.set("format", f).unwrap();
        }
        LuaValue::Table(t)
    }

    #[test]
    fn output_limits_parse_preview_and_zero_per_tool_limits() {
        let lua = Lua::new();
        let reply = lua.create_table().unwrap();
        reply.set("llm_output", "body").unwrap();
        let options = lua.create_table().unwrap();
        options.set("preview", OUTPUT_PREVIEW_HEAD_TAIL).unwrap();
        options.set("trailer", "Exit code: 0").unwrap();
        options.set("lines_clipped", true).unwrap();
        options.set("max_lines", 0).unwrap();
        options.set("max_bytes", 0).unwrap();
        reply.set("output_limits", options).unwrap();

        let parsed = ToolCallReply::from_lua_value(&lua, &LuaValue::Table(reply));
        let options = parsed.output_limits.expect("limits should be parsed");
        assert_eq!(options.deadline, None);
        assert_eq!(options.trailer.as_deref(), Some("Exit code: 0"));
        assert_eq!(options.shape, PreviewShape::HeadTail);
        assert!(options.lines_clipped);
        assert_eq!(options.limits.max_lines, 0);
        assert_eq!(options.limits.max_bytes, 0);
    }

    #[test]
    fn output_limits_require_plain_llm_text_without_sidecar_fields() {
        let lua = Lua::new();
        let cases = [
            (
                "format",
                LuaValue::String(lua.create_string(LUA_FORMAT_MARKDOWN).unwrap()),
            ),
            ("state", LuaValue::Boolean(true)),
            ("instructions", LuaValue::Boolean(true)),
            ("image", LuaValue::Boolean(true)),
            (
                "diff_path",
                LuaValue::String(lua.create_string("file.rs").unwrap()),
            ),
        ];
        for (field, value) in cases {
            let reply = lua.create_table().unwrap();
            reply.set("llm_output", "body").unwrap();
            reply
                .set("output_limits", lua.create_table().unwrap())
                .unwrap();
            reply.set(field, value).unwrap();
            let parsed = ToolCallReply::from_lua_value(&lua, &LuaValue::Table(reply));
            assert!(
                parsed.result.is_err(),
                "output_limits accepted incompatible field {field}"
            );
            assert!(parsed.output_limits.is_none());
        }

        let reply = lua.create_table().unwrap();
        reply
            .set("llm_output", lua.create_string(&[0xff][..]).unwrap())
            .unwrap();
        reply
            .set("output_limits", lua.create_table().unwrap())
            .unwrap();
        let parsed = ToolCallReply::from_lua_value(&lua, &LuaValue::Table(reply));
        assert!(
            parsed.result.is_err(),
            "invalid UTF-8 must not satisfy llm_output"
        );

        let reply = lua.create_table().unwrap();
        reply.set("llm_output", "body").unwrap();
        let options = lua.create_table().unwrap();
        options.set("preview", "middle").unwrap();
        reply.set("output_limits", options).unwrap();
        let parsed = ToolCallReply::from_lua_value(&lua, &LuaValue::Table(reply));
        assert!(
            parsed.result.is_err(),
            "unsupported preview shape must be rejected"
        );
    }

    #[test]
    fn from_lua_value_table_with_markdown_format_ok() {
        let lua = Lua::new();
        let val = reply_table(&lua, "hi", Some(LUA_FORMAT_MARKDOWN), false);
        let reply = ToolCallReply::from_lua_value(&lua, &val);
        assert_eq!(reply.result, Ok("hi".to_string()));
        assert_eq!(reply.format, LuaOutputFormat::Markdown);
    }

    #[test]
    fn from_lua_value_table_with_markdown_format_and_is_error_captures_format() {
        // The format field is read on its own, separate from is_error, so a
        // handler that fails can still ask for its error message to be rendered
        // as markdown.
        let lua = Lua::new();
        let val = reply_table(&lua, "boom", Some(LUA_FORMAT_MARKDOWN), true);
        let reply = ToolCallReply::from_lua_value(&lua, &val);
        assert_eq!(reply.result, Err("boom".to_string()));
        assert_eq!(reply.format, LuaOutputFormat::Markdown);
    }

    #[test]
    fn from_lua_value_table_without_format_defaults_to_plain() {
        let lua = Lua::new();
        let val = reply_table(&lua, "hi", None, false);
        let reply = ToolCallReply::from_lua_value(&lua, &val);
        assert_eq!(reply.result, Ok("hi".to_string()));
        assert_eq!(reply.format, LuaOutputFormat::Plain);
    }

    #[test]
    fn from_lua_value_non_table_defaults_to_plain() {
        let lua = Lua::new();
        let string_val = LuaValue::String(lua.create_string("hello").unwrap());
        let reply = ToolCallReply::from_lua_value(&lua, &string_val);
        assert_eq!(reply.result, Ok("hello".to_string()));
        assert_eq!(reply.format, LuaOutputFormat::Plain);

        let bool_reply = ToolCallReply::from_lua_value(&lua, &LuaValue::Boolean(true));
        assert_eq!(bool_reply.result, Err(TOOL_HANDLER_RETURN_ERR.to_string()));
        assert_eq!(bool_reply.format, LuaOutputFormat::Plain);
    }

    #[test]
    fn from_lua_value_extracts_instructions() {
        let lua = Lua::new();
        let t = lua.create_table().unwrap();
        t.set("llm_output", "file contents").unwrap();

        let inst1 = lua.create_table().unwrap();
        inst1.set("path", "AGENTS.md").unwrap();
        inst1.set("content", "be nice").unwrap();

        let instructions = lua.create_table().unwrap();
        instructions.set(1, inst1).unwrap();
        t.set("instructions", instructions).unwrap();

        let reply = ToolCallReply::from_lua_value(&lua, &LuaValue::Table(t));
        assert_eq!(reply.result, Ok("file contents".to_string()));
        let blocks = reply.instructions.expect("instructions should be Some");
        assert_eq!(blocks.len(), 1);
        assert_eq!(blocks[0].path, "AGENTS.md");
        assert_eq!(blocks[0].content, "be nice");
    }

    #[test]
    fn from_lua_value_extracts_diff_fields() {
        let lua = Lua::new();

        let t = lua.create_table().unwrap();
        t.set("llm_output", "edited file.rs").unwrap();
        t.set("diff_path", "/tmp/file.rs").unwrap();
        t.set("diff_before", "old content").unwrap();
        t.set("diff_after", "new content").unwrap();
        let diff = ToolCallReply::from_lua_value(&lua, &LuaValue::Table(t))
            .diff
            .expect("diff should be Some");
        assert_eq!(diff.path, "/tmp/file.rs");
        assert_eq!(diff.before, "old content");
        assert_eq!(diff.after, "new content");

        let partial = lua.create_table().unwrap();
        partial.set("llm_output", "patched").unwrap();
        partial.set("diff_path", "/tmp/file.rs").unwrap();
        let d = ToolCallReply::from_lua_value(&lua, &LuaValue::Table(partial))
            .diff
            .unwrap();
        assert_eq!(d.before, "");
        assert_eq!(d.after, "");
    }

    #[test]
    fn start_annotation_returns_none_for_non_array_or_missing() {
        let no_field = invocation(serde_json::json!({"edits": [1, 2]}));
        assert_eq!(no_field.start_annotation(), None);

        let not_array = LuaToolInvocation {
            start_annotation: Some(StartAnnotation::Count(Arc::from("edit"))),
            ..invocation(serde_json::json!({"edit": "not an array"}))
        };
        assert_eq!(not_array.start_annotation(), None);

        let wrong_key = LuaToolInvocation {
            start_annotation: Some(StartAnnotation::Count(Arc::from("edit"))),
            ..invocation(serde_json::json!({"other_field": [1, 2]}))
        };
        assert_eq!(wrong_key.start_annotation(), None);
    }

    #[test_case::test_case("edits", serde_json::json!({"edits": [1]}),      Some("1 edit")   ; "singular")]
    #[test_case::test_case("edits", serde_json::json!({"edits": [1, 2, 3]}), Some("3 edits")  ; "plural")]
    #[test_case::test_case("item",  serde_json::json!({"item": [1, 2]}),     Some("2 items")  ; "field_without_trailing_s")]
    #[test_case::test_case("edits", serde_json::json!({"edits": []}),        Some("0 edits")  ; "empty_array")]
    fn start_annotation_count(field: &str, input: Value, expected: Option<&str>) {
        let inv = LuaToolInvocation {
            start_annotation: Some(StartAnnotation::Count(Arc::from(field))),
            ..invocation(input)
        };
        assert_eq!(inv.start_annotation(), expected.map(String::from));
    }

    #[test]
    fn start_without_tool_use_id_is_noop() {
        let inv = LuaToolInvocation {
            has_start_fn: true,
            ..invocation(serde_json::json!({"code": "x"}))
        };
        let ctx = makima_agent::tools::test_support::stub_ctx(&makima_agent::AgentMode::Build);
        smol::block_on(inv.start(&ctx));
    }
}
