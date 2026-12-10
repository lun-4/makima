#![allow(clippy::too_many_arguments)]

use makima_domain::LockExt;
use std::borrow::Cow;

use std::cell::RefCell;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_lock::OnceCell;
use flume::Sender;
use makima_agent::tools::Tool;
use makima_agent::tools::registry::{RegisteredTool, ToolRegistry};
use makima_agent::tools::schema::{ParamSchema, to_json_schema, try_from_json, validate};
use makima_agent::tools::{
    BoxFuture, Deadline, DescriptionContext, ExecFuture, HeaderFuture, HeaderResult, ParseError,
    PermissionScopes, TIMEOUT_CLEANUP_FINALIZATION_TIMEOUT, ToolAudience, ToolContext,
    ToolExecResult, ToolFilter, ToolInvocation, ToolOutputMode, is_tool_enabled,
    timeout_annotation,
};
use makima_agent::{AgentEvent, TextOutput, ToolOutput};
use makima_config::{Effect, Permission, ToolOutputLines};
use makima_domain::id::SessionRef;
use makima_lua_macro::{lua_fn, lua_table};
use mlua::{
    Function, Lua, LuaSerdeExt, MultiValue, RegistryKey, Result as LuaResult, Table,
    Value as LuaValue,
};
use serde_json::{Value, json};

use crate::api::completion::add_completion_fns;
use crate::api::options::{PluginOpts, register_options__doc, register_options__register};
use crate::api::registry::PluginRegistrations;
use crate::api::session_option::add_session_option_fn;
use crate::api::ui::buf::{BufHandle, line_to_lua};
use crate::api::util::command::PendingCommandMap;
use crate::api::util::convert::{json_to_lua, lua_to_json};
use crate::api::util::ctx::LuaCtx;
use crate::runtime::{LiveCtx, Request};

mod command;
mod hint;
mod reply;
mod rules;

use self::command::{
    register_command__doc, register_command__register, run_command__doc, run_command__register,
};
use self::hint::{
    register_prompt_hint__doc, register_prompt_hint__register, set_prompt__doc,
    set_prompt__register,
};
pub(crate) use self::reply::{LuaOutputFormat, ToolCallReply};
pub(crate) use self::rules::resolve_rules;
use self::rules::{register_permission_rule__doc, register_permission_rule__register};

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

fn local_describe(plugin: &str, tool: &str, dctx: &Value) -> Option<Option<String>> {
    LOCAL_DESCRIBE.with(|c| c.borrow().as_ref().map(|f| f(plugin, tool, dctx)))
}

type ToolHandles = (Option<Function>, Option<Function>);
type ToolHandlesFn = Box<dyn Fn(&str) -> Option<ToolHandles>>;

thread_local! {
    static LOCAL_TOOL_HANDLES: RefCell<Option<ToolHandlesFn>> = const { RefCell::new(None) };


}

/// Installs the Lua thread's in-thread describe and tool-handle lookups until
/// dropped. The lookups capture the VM, so dropping this releases it.
pub(crate) struct LocalCallbacks(());

impl LocalCallbacks {
    pub(crate) fn install(
        describe: impl Fn(&str, &str, &Value) -> Option<String> + 'static,
        handles: impl Fn(&str) -> Option<ToolHandles> + 'static,
    ) -> Self {
        LOCAL_DESCRIBE.with(|c| *c.borrow_mut() = Some(Box::new(describe)));
        LOCAL_TOOL_HANDLES.with(|c| *c.borrow_mut() = Some(Box::new(handles)));
        Self(())
    }
}

impl Drop for LocalCallbacks {
    fn drop(&mut self) {
        LOCAL_DESCRIBE.with(|cell| cell.borrow_mut().take());
        LOCAL_TOOL_HANDLES.with(|cell| cell.borrow_mut().take());
    }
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
                            agent: reply.agent,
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
///                                agent       (string)  Durable agent id (`agent:id()`, not a handle). The header row becomes a link that opens that agent's chat. Sent with `header`, so return one too.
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
///   restore         (function) Optional. Called to re-render a previous tool result. Receives `(tool_name, input, output, ctx)`. Returns a body BufHandle or a table with `body`, `header` and `agent` (the same fields as the handler's reply).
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
mod tests;
