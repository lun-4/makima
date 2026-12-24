#![allow(clippy::too_many_arguments)]

use makima_domain::LockExt;
use std::borrow::Cow;
use std::cell::RefCell;
use std::fmt;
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
    AnyUserData, FromLua, Function, IntoLua, Lua, MultiValue, RegistryKey, Result as LuaResult,
    Table, Value as LuaValue,
};
use serde::de::{self, Visitor};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Value, json};

use crate::api::completion::add_completion_fns;
use crate::api::options::{PluginOpts, register_options__doc, register_options__register};
use crate::api::registry::PluginRegistrations;
use crate::api::session_option::add_session_option_fn;
use crate::api::ui::buf::{BufHandle, line_to_lua};
use crate::api::util::command::PendingCommandMap;
use crate::api::util::ctx::LuaCtx;
use crate::api::util::lua_serde::{
    LuaJson, from_lua_data, from_lua_serde, into_lua_serde, table_expected, to_lua,
};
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
const TOOL_SPEC_TYPE: &str = "tool spec";
const HANDLER_REQUIRED_ERR: &str = "register_tool: missing 'handler'";
const PERMISSION_SCOPE_REMOVED_ERR: &str = "register_tool: 'permission_scope' was removed; use permission_scopes = \"<field>\" or permission_scopes = function(input) ... end";
const EXAMPLES_TYPE_ERR: &str =
    "register_tool: 'examples' must be a table (array of example inputs)";
const START_ANNOTATION_KIND_ERR: &str = "register_tool: start_annotation.kind must be 'timeout'";
const START_ANNOTATION_TIMEOUT_KIND: &str = "timeout";
const AUDIENCES_EMPTY_ERR: &str = "'audiences' must be omitted or non-empty";
const AUDIENCE_ALL: &str = "all";
const HANDLER_KEY: &str = "handler";
const HEADER_KEY: &str = "header";
const RESTORE_KEY: &str = "restore";
const START_KEY: &str = "start";
const DESCRIBE_KEY: &str = "describe";
const LIFECYCLE_KEY: &str = "lifecycle";
const MUTABLE_PATH_KEY: &str = "mutable_path";
const PERMISSION_SCOPES_KEY: &str = "permission_scopes";
const PERMISSION_SCOPE_KEY: &str = "permission_scope";
const BODY_KEY: &str = "body";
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
        ToolFilter::Only { allowed, .. } => obj["only"] = json!(allowed),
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
                                    body: Arc::clone(&live_buf),
                                },
                            );
                            // Read now, not when the handler returned: a task
                            // it started may have sent newer lines already.
                            crate::runtime::send_live_body(
                                &ctx.event_tx,
                                id,
                                "body_snapshot",
                                &live_buf,
                            );
                        }
                        crate::runtime::RestoreReply {
                            body: None,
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
fn register_tool(lua: &Lua, #[ctx] pending: PendingTools, spec: ToolSpec) -> LuaResult<()> {
    register_tool_from_lua(lua, spec, pending)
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
fn get_tools(lua: &Lua, opts: Option<GetToolsOpts>) -> LuaResult<Vec<ToolEntry>> {
    let registry = lua
        .app_data_ref::<Arc<ToolRegistry>>()
        .map(|r| Arc::clone(&r))
        .ok_or_else(|| mlua::Error::runtime("get_tools: tool registry not available"))?;
    let disabled = opts.unwrap_or_default().config.disabled_tools;
    Ok(registry
        .iter()
        .iter()
        .map(|entry| ToolEntry {
            enabled: Some(
                entry.tool.enabled_by_default() && is_tool_enabled(&disabled, entry.name()),
            ),
            ..ToolEntry::new(entry)
        })
        .collect())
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
fn get_tool(lua: &Lua, name: String) -> LuaResult<Option<ToolHandleEntry>> {
    let registry = lua
        .app_data_ref::<Arc<ToolRegistry>>()
        .map(|r| Arc::clone(&r))
        .ok_or_else(|| mlua::Error::runtime("get_tool: tool registry not available"))?;
    let Some(entry) = registry.get(&name) else {
        return Ok(None);
    };
    let (header, restore) = local_tool_handles(&name).unwrap_or_default();
    Ok(Some(ToolHandleEntry {
        entry: ToolEntry::new(&entry),
        header: header
            .map(|f| wrap_header(lua, name.clone(), f))
            .transpose()?,
        restore: restore.map(|f| wrap_restore(lua, name, f)).transpose()?,
    }))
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

/// A tool's audiences: `{ "main", "sub" }`, where `"all"` names every audience.
#[derive(Clone, Copy, Deserialize, Serialize)]
#[serde(try_from = "Vec<String>", into = "Vec<&'static str>")]
pub(crate) struct ToolAudiences(pub(crate) ToolAudience);

from_lua_serde!(ToolAudiences);
into_lua_serde!(ToolAudiences);

impl TryFrom<Vec<String>> for ToolAudiences {
    type Error = String;

    fn try_from(names: Vec<String>) -> Result<Self, String> {
        if names.is_empty() {
            return Err(AUDIENCES_EMPTY_ERR.to_owned());
        }
        names
            .iter()
            .try_fold(ToolAudience::empty(), |flags, name| {
                let flag = match name.as_str() {
                    AUDIENCE_ALL => ToolAudience::all(),
                    other => ToolAudience::parse_name(other)
                        .ok_or_else(|| format!("unknown audience: {other}"))?,
                };
                Ok(flags | flag)
            })
            .map(Self)
    }
}

impl From<ToolAudiences> for Vec<&'static str> {
    fn from(ToolAudiences(audience): ToolAudiences) -> Self {
        makima_agent::tools::registry::AUDIENCE_NAMES
            .iter()
            .filter(|(flag, _)| audience.contains(*flag))
            .map(|(_, name)| *name)
            .collect()
    }
}

#[derive(Default, Deserialize)]
struct GetToolsOpts {
    #[serde(default)]
    config: DisabledToolsConfig,
}

from_lua_serde!(GetToolsOpts);

#[derive(Default, Deserialize)]
struct DisabledToolsConfig {
    #[serde(default)]
    disabled_tools: Vec<String>,
}

#[derive(Serialize)]
struct ToolEntry {
    name: String,
    schema: LuaJson,
    audiences: ToolAudiences,
    enabled_by_default: bool,
    kind: Option<String>,
    enabled: Option<bool>,
}

into_lua_serde!(ToolEntry);

impl ToolEntry {
    fn new(entry: &RegisteredTool) -> Self {
        Self {
            name: entry.name().to_owned(),
            schema: LuaJson(entry.tool.schema()),
            audiences: ToolAudiences(entry.tool.audience()),
            enabled_by_default: entry.tool.enabled_by_default(),
            kind: entry.tool.tool_kind().map(str::to_owned),
            enabled: None,
        }
    }
}

/// A [`ToolEntry`] plus the never-throwing `header` and `restore` handles of a
/// Lua-registered tool.
struct ToolHandleEntry {
    entry: ToolEntry,
    header: Option<Function>,
    restore: Option<Function>,
}

impl IntoLua for ToolHandleEntry {
    fn into_lua(self, lua: &Lua) -> LuaResult<LuaValue> {
        let value = to_lua(lua, &self.entry)?;
        if let LuaValue::Table(table) = &value {
            table.set(HEADER_KEY, self.header)?;
            table.set(RESTORE_KEY, self.restore)?;
        }
        Ok(value)
    }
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
        LuaValue::String(s) => to_lua(lua, &[(s, PLAIN_HEADER_STYLE)]),
        LuaValue::UserData(ud) => {
            let Ok(h) = ud.borrow::<BufHandle>() else {
                return Ok(LuaValue::Nil);
            };
            match h.buf.read().first() {
                Some(line) => line_to_lua(lua, line),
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
            let ctx = RestoreCtxArg::from_lua(args.get(3).cloned().unwrap_or(LuaValue::Nil), &lua)?
                .into_ctx(&lua)?;
            while args.len() < 4 {
                args.push_back(LuaValue::Nil);
            }
            args[3] = LuaValue::UserData(ctx);
            f.call_async::<MultiValue>(args).await
        }
    })?;
    wrap_nothrow(lua, tool, "restore", prepped, |lua, v| {
        RestoredBody::from_lua(v, lua)?.0.into_lua(lua)
    })
}

/// What a restore fn returned: its body buf, directly or as `{ body = buf }`.
struct RestoredBody(Option<AnyUserData>);

impl FromLua for RestoredBody {
    fn from_lua(value: LuaValue, _: &Lua) -> LuaResult<Self> {
        let body = match value {
            LuaValue::UserData(ud) => Some(ud),
            LuaValue::Table(reply) => reply.get::<AnyUserData>(BODY_KEY).ok(),
            _ => None,
        };
        Ok(Self(body.filter(|ud| ud.is::<BufHandle>())))
    }
}

/// The ctx a restore fn is called with: a real `LuaCtx`, or the plain
/// `{ tool_output_lines =, state = }` table batch drives child restores with.
enum RestoreCtxArg {
    Ctx(AnyUserData),
    Fields(RestoreCtxFields),
}

#[derive(Default, Deserialize)]
struct RestoreCtxFields {
    #[serde(default)]
    tool_output_lines: ToolOutputLines,
    state: Option<LuaJson>,
}

impl FromLua for RestoreCtxArg {
    fn from_lua(value: LuaValue, _: &Lua) -> LuaResult<Self> {
        Ok(match value {
            LuaValue::UserData(ud) if ud.is::<LuaCtx>() => Self::Ctx(ud),
            LuaValue::Table(_) => Self::Fields(from_lua_data(value)?),
            _ => Self::Fields(RestoreCtxFields::default()),
        })
    }
}

impl RestoreCtxArg {
    fn into_ctx(self, lua: &Lua) -> LuaResult<AnyUserData> {
        let fields = match self {
            Self::Ctx(ud) => return Ok(ud),
            Self::Fields(fields) => fields,
        };
        let state = fields
            .state
            .map(|LuaJson(state)| state)
            .filter(|state| !state.is_null());
        let mut ctx = LuaCtx::restore(fields.tool_output_lines, state, None);
        ctx.bind_origin(&crate::runtime::active_task(lua));
        lua.create_userdata(ctx)
    }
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

/// A tool's execution timeout in seconds; `0` or `false` disables it.
#[derive(Default)]
struct ToolTimeout(Option<Duration>);

impl<'de> Deserialize<'de> for ToolTimeout {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(ToolTimeoutVisitor).map(Self)
    }
}

struct ToolTimeoutVisitor;

impl Visitor<'_> for ToolTimeoutVisitor {
    type Value = Option<Duration>;

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str(TIMEOUT_PARSE_ERR)
    }

    fn visit_bool<E: de::Error>(self, value: bool) -> Result<Option<Duration>, E> {
        if value {
            return Err(E::custom(TIMEOUT_PARSE_ERR));
        }
        Ok(None)
    }

    fn visit_i64<E: de::Error>(self, value: i64) -> Result<Option<Duration>, E> {
        u64::try_from(value)
            .map_err(|_| E::custom(TIMEOUT_PARSE_ERR))
            .and_then(|secs| self.visit_u64(secs))
    }

    fn visit_u64<E: de::Error>(self, secs: u64) -> Result<Option<Duration>, E> {
        Ok((secs > 0).then(|| Duration::from_secs(secs)))
    }

    fn visit_f64<E: de::Error>(self, value: f64) -> Result<Option<Duration>, E> {
        if value == 0.0 {
            return Ok(None);
        }
        if value > 0.0 && value.is_finite() {
            return Ok(Some(Duration::from_secs(value as u64)));
        }
        Err(E::custom(TIMEOUT_PARSE_ERR))
    }
}

/// `start_annotation`: a count field name, or `{ field, kind = "timeout" }`.
#[derive(Deserialize)]
#[serde(untagged)]
enum StartAnnotationSpec {
    Count(String),
    Timeout { field: String, kind: String },
}

/// A spec field that names a schema field or computes the value in Lua.
enum FieldOrCallback {
    Field(String),
    Callback(Function),
}

#[derive(Deserialize)]
struct ToolSpecFields {
    name: String,
    #[serde(default)]
    description: String,
    schema: LuaJson,
    audiences: Option<ToolAudiences>,
    permission: Option<String>,
    kind: Option<String>,
    enabled_by_default: Option<bool>,
    #[serde(default)]
    resumable: bool,
    #[serde(default)]
    timeout: ToolTimeout,
    start_annotation: Option<StartAnnotationSpec>,
    examples: Option<LuaJson>,
}

/// The `register_tool` spec: data fields plus the tool's Lua callbacks.
struct ToolSpec {
    fields: ToolSpecFields,
    handler: Function,
    header: Option<Function>,
    restore: Option<Function>,
    start: Option<Function>,
    describe: Option<Function>,
    lifecycle: Option<Function>,
    mutable_path: Option<FieldOrCallback>,
    permission_scopes: Option<FieldOrCallback>,
}

impl FromLua for ToolSpec {
    fn from_lua(value: LuaValue, _: &Lua) -> LuaResult<Self> {
        let LuaValue::Table(spec) = &value else {
            return Err(table_expected(&value, TOOL_SPEC_TYPE));
        };
        if !spec.get::<LuaValue>(PERMISSION_SCOPE_KEY)?.is_nil() {
            return Err(mlua::Error::runtime(PERMISSION_SCOPE_REMOVED_ERR));
        }
        let field_or_callback = |key: &str| match spec.get::<LuaValue>(key)? {
            LuaValue::Nil => Ok(None),
            LuaValue::String(field) => Ok(Some(FieldOrCallback::Field(field.to_str()?.to_owned()))),
            LuaValue::Function(callback) => Ok(Some(FieldOrCallback::Callback(callback))),
            _ => Err(mlua::Error::runtime(format!(
                "register_tool: '{key}' must be a string field name or a function"
            ))),
        };
        let handler = spec
            .get::<Option<Function>>(HANDLER_KEY)?
            .ok_or_else(|| mlua::Error::runtime(HANDLER_REQUIRED_ERR))?;
        Ok(Self {
            handler,
            header: spec.get(HEADER_KEY)?,
            restore: spec.get(RESTORE_KEY)?,
            start: spec.get(START_KEY)?,
            describe: spec.get(DESCRIBE_KEY)?,
            lifecycle: spec.get(LIFECYCLE_KEY)?,
            mutable_path: field_or_callback(MUTABLE_PATH_KEY)?,
            permission_scopes: field_or_callback(PERMISSION_SCOPES_KEY)?,
            fields: from_lua_data(value)?,
        })
    }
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

fn start_annotation(spec: StartAnnotationSpec, schema: &Value) -> LuaResult<StartAnnotation> {
    Ok(match spec {
        StartAnnotationSpec::Count(field) => {
            check_schema_field(schema, "start_annotation", &field, "array")?;
            StartAnnotation::Count(Arc::from(field))
        }
        StartAnnotationSpec::Timeout { field, kind } => {
            if kind != START_ANNOTATION_TIMEOUT_KIND {
                return Err(mlua::Error::runtime(START_ANNOTATION_KIND_ERR));
            }
            check_schema_field(schema, "start_annotation", &field, "integer")?;
            StartAnnotation::Timeout(Arc::from(field))
        }
    })
}

fn register_tool_from_lua(lua: &Lua, spec: ToolSpec, pending: PendingTools) -> LuaResult<()> {
    let ToolSpec {
        fields,
        handler,
        header,
        restore,
        start,
        describe,
        lifecycle,
        mutable_path,
        permission_scopes,
    } = spec;
    let name = fields.name;
    if !is_valid_tool_name(&name) {
        return Err(mlua::Error::runtime(format!(
            "register_tool: invalid name '{name}'"
        )));
    }
    let description = fields.description;
    if description.trim().is_empty() {
        return Err(mlua::Error::runtime(
            "register_tool: description must be non-empty",
        ));
    }
    let LuaJson(schema_val) = fields.schema;
    let param_schema = try_from_json(&schema_val).map_err(mlua::Error::runtime)?;

    let mutable_path = match mutable_path {
        None => None,
        Some(FieldOrCallback::Field(field)) => {
            check_schema_field(&schema_val, "mutable_path", &field, "string")?;
            Some(MutablePathSpec::Field(Arc::from(field)))
        }
        Some(FieldOrCallback::Callback(f)) => {
            Some(MutablePathSpec::Callback(lua.create_registry_value(f)?))
        }
    };
    let permission = match fields.permission {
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

    let permission_scopes = match permission_scopes {
        None => None,
        Some(FieldOrCallback::Field(field)) => {
            check_schema_field(&schema_val, "permission_scopes", &field, "string")?;
            Some(PermissionScopeSpec::Field(Arc::from(field)))
        }
        Some(FieldOrCallback::Callback(f)) => {
            Some(PermissionScopeSpec::Callback(lua.create_registry_value(f)?))
        }
    };

    let enabled_by_default = fields.enabled_by_default.unwrap_or(true);
    if lifecycle.is_some() && enabled_by_default {
        return Err(mlua::Error::runtime(
            "tool lifecycle requires enabled_by_default = false",
        ));
    }
    let start_annotation = fields
        .start_annotation
        .map(|spec| start_annotation(spec, &schema_val))
        .transpose()?;
    let examples = match fields.examples {
        None => None,
        Some(LuaJson(examples @ (Value::Array(_) | Value::Object(_)))) => Some(examples),
        Some(_) => return Err(mlua::Error::runtime(EXAMPLES_TYPE_ERR)),
    };
    let register = |f: Option<Function>| f.map(|f| lua.create_registry_value(f)).transpose();

    pending.lock_unpoisoned().push(PendingTool {
        name: Arc::from(name),
        description,
        schema: param_schema,
        enabled_by_default,
        audience: fields
            .audiences
            .map_or_else(ToolAudience::default, |ToolAudiences(a)| a),
        resumable: fields.resumable,
        kind: fields.kind.map(Arc::from),
        handler_key: lua.create_registry_value(handler)?,
        header_key: register(header)?,
        restore_key: register(restore)?,
        start_key: register(start)?,
        permission_scopes,
        permission,
        mutable_path,
        timeout: fields.timeout.0,
        start_annotation,
        examples,
        describe_key: register(describe)?,
        lifecycle_key: register(lifecycle)?,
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
