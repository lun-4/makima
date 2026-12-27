use makima_domain::LockExt;
use std::ops::Deref;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use makima_agent::agent::LoadedInstructions;
use makima_agent::agent::compaction::CompactionInvocation;
use makima_agent::cancel::CancelToken;
use makima_agent::manager::AgentIncarnation;
use makima_agent::state::StateAccess;
use makima_agent::tools::{
    Deadline, FileReadTracker, QuestionMode, ToolAudience, ToolClaim, ToolContext, ToolOutputMode,
};
use makima_agent::{AgentEvent, AgentRef, MoveError, MovedBy};
use makima_config::{AgentConfig, ToolOutputLines};
use makima_domain::id::SessionRef;
use makima_providers::{Model, ModelReport};
use makima_storage::checkpoint::{CheckpointClaim, CheckpointPublication};
use mlua::{FromLua, LuaSerdeExt, MultiValue, UserData, UserDataMethods, Value as LuaValue};
use serde::{Deserialize, Serialize};

use crate::agent_errors::AgentApiError;
use crate::api::tool::ToolCallReply;
use crate::api::ui::buf::BufHandle;
use crate::api::util::convert::json_to_lua;
use crate::api::util::lua_serde::{LuaJson, from_lua, into_lua_serde, to_lua};
use crate::api::util::offload_log::LuaOffloadLog;
use crate::api::util::pair::{Pair, err_pair, try_pair};
use crate::runtime::{active_task, lock_cell};

const DEADLINE_ALREADY_SET_MSG: &str = "ctx:set_deadline() already called";
const NOT_A_MODEL_CALL_MSG: &str =
    "background: only the handler of a model's tool call can move to the background";
const NO_QUESTIONS_MSG: &str = "ask: needs a list with at least one question";
const NO_SESSION_MSG: &str = "background: this call has no live session";
const NO_AGENT_TURN_MSG: &str =
    "stop_background: only a call in an agent's turn can stop background calls";
pub const NO_OFFLOAD_STORE_MSG: &str = "offload_log: this call has no offload store";
/// An output hook filters the reply before anything is saved, which a log
/// written while the tool runs would bypass.
pub const OUTPUT_HOOKED_MSG: &str =
    "offload_log: an output hook filters this tool's output, so raw output is not saved";

/// `ctx:tool_claim()`: the turn and activation that attributed this call.
#[derive(Serialize)]
struct ToolClaimInfo {
    turn_id: String,
    activation: String,
    current: bool,
}

#[derive(Deserialize)]
struct DeadlineOpts {
    #[serde(default)]
    expire: DeadlineExpiry,
}

/// What happens when a `ctx:set_deadline` deadline passes: the call times out,
/// or it moves to the background.
#[derive(Default, Deserialize)]
#[serde(rename_all = "lowercase")]
enum DeadlineExpiry {
    #[default]
    Timeout,
    Background,
}

#[derive(Serialize)]
struct InstructionFile {
    path: String,
    content: String,
}

into_lua_serde!(ToolClaimInfo, InstructionFile);

fn send_live_buf(lua: &mlua::Lua, buf: &mlua::AnyUserData) -> mlua::Result<()> {
    let shared = buf.borrow::<BufHandle>().map(|h| Arc::clone(&h.buf))?;
    let task = active_task(lua);
    let live = {
        let mut cell = lock_cell(&task);
        cell.root_buf = Some(Arc::clone(&shared));
        cell.live.clone()
    };
    if let Some(live) = live {
        live.show_body(shared);
    }
    Ok(())
}

fn send_agent_link(lua: &mlua::Lua, agent: String) {
    if let Some(live) = lock_cell(&active_task(lua)).live.clone() {
        live.link_agent(agent);
    }
}

/// Captured snapshot of the parent `ToolContext`. Per-call state that must
/// not leak across sibling calls (instructions, output lines, local tools) is
/// reset so child calls start clean. The deadline is preserved: a nested
/// `call_tool` must cap itself to the parent's deadline, never extend it.
#[derive(Clone)]
pub(crate) struct AgentContext(ToolContext);

impl From<&ToolContext> for AgentContext {
    fn from(ctx: &ToolContext) -> Self {
        let mut c = ctx.clone();
        c.clear_tool_claim();
        c.loaded_instructions = LoadedInstructions::new();
        c.tool_output_lines = ToolOutputLines::default();
        Self(c)
    }
}

impl Deref for AgentContext {
    type Target = ToolContext;
    fn deref(&self) -> &ToolContext {
        &self.0
    }
}

/// Holds the one reply `ctx:finish` leaves for the host.
#[derive(Clone)]
pub(crate) struct FinishSlot {
    pub(crate) tx: flume::Sender<ToolCallReply>,
    pub(crate) queued: flume::Receiver<ToolCallReply>,
}

/// One ctx type for handler, `start`, and restore invocations. Each kind's
/// capabilities live in its `Caps` variant, so a capability exists exactly
/// when its data does. Methods a kind lacks return `(nil, err)` instead of
/// not existing, so callers can probe without pcall.
#[derive(Clone)]
pub(crate) struct LuaCtx {
    caps: Caps,
    state_access: Option<StateAccess>,
    origin: Option<crate::runtime::TaskHandle>,
    pub(crate) cancel: CancelToken,
    tool_output_lines: ToolOutputLines,
    pub(crate) finish: Option<FinishSlot>,
    /// Set on the ctx a compaction strategy runs with.
    compaction: Option<Arc<CompactionInvocation>>,
}

#[derive(Clone)]
enum Caps {
    Trusted {
        authority: Box<crate::orchestration::TrustedContext>,
        agent: Box<AgentContext>,
    },
    Handler {
        agent: Box<AgentContext>,
        tool_claim: Option<Box<ToolClaim>>,
        /// Kept apart from `agent`, which resets its copy so child calls
        /// start with a clean instruction set.
        loaded_instructions: LoadedInstructions,
    },
    /// `start` runs before permission checks: it reads config and publishes
    /// previews, but dispatching tools is structurally impossible.
    Start {
        target: Option<AgentRef>,
        config: Box<AgentConfig>,
        workflow: bool,
        audience: ToolAudience,
        output_mode: ToolOutputMode,
        session_id: Option<SessionRef>,
    },
    Restore {
        target: Option<AgentRef>,
        state: Option<serde_json::Value>,
    },
}

impl LuaCtx {
    fn new(ctx: &ToolContext, caps: Caps) -> Self {
        Self {
            caps,
            state_access: ctx
                .managed_turn
                .as_ref()
                .map(|current| current.capture_new_invocation_state_access()),
            origin: None,
            cancel: ctx.cancel.clone(),
            tool_output_lines: ctx.tool_output_lines,
            finish: None,
            compaction: None,
        }
    }

    /// The delegated ctx a compaction strategy runs with: {ctx} carries the
    /// compaction's lease, and the ctx reads and records through {invocation}.
    pub(crate) fn compaction(ctx: &ToolContext, invocation: Arc<CompactionInvocation>) -> Self {
        Self {
            compaction: Some(invocation),
            ..Self::handler(ctx)
        }
    }

    pub(crate) fn compaction_invocation(&self) -> Option<&Arc<CompactionInvocation>> {
        self.compaction.as_ref()
    }

    pub(crate) fn bind_origin(&mut self, task: &crate::runtime::TaskHandle) {
        self.origin = Some(task.clone());
    }

    pub(crate) fn delegated_tool(&self) -> crate::runtime::DelegatedTool {
        crate::runtime::DelegatedTool {
            session: self.session_id().flatten().map(SessionRef::id),
        }
    }

    /// The agent whose call a `start` callback previews.
    pub(crate) fn start_target(&self) -> Option<&AgentRef> {
        match &self.caps {
            Caps::Start { target, .. } => target.as_ref(),
            _ => None,
        }
    }

    pub(crate) fn validate_origin(&self, lua: &mlua::Lua) -> Result<(), String> {
        if matches!(self.caps, Caps::Trusted { .. }) {
            return self.trusted(lua).map(|_| ());
        }
        validate_task_origin(lua, self.origin.as_ref(), false)
    }

    pub(crate) fn handler(ctx: &ToolContext) -> Self {
        Self::new(
            ctx,
            Caps::Handler {
                agent: Box::new(AgentContext::from(ctx)),
                tool_claim: ctx.tool_claim().cloned().map(Box::new),
                loaded_instructions: ctx.loaded_instructions.clone(),
            },
        )
    }

    pub(crate) fn start(ctx: &ToolContext) -> Self {
        Self::new(
            ctx,
            Caps::Start {
                target: ctx
                    .managed_turn
                    .as_ref()
                    .map(|current| current.manager().reference(current.agent_id())),
                config: Box::new(ctx.config.clone()),
                workflow: ctx.workflow,
                audience: ctx.audience,
                output_mode: ctx.output_mode,
                session_id: ctx.session_id.clone(),
            },
        )
    }

    pub(crate) fn restore(
        tool_output_lines: ToolOutputLines,
        state: Option<serde_json::Value>,
        target: Option<AgentRef>,
    ) -> Self {
        Self {
            state_access: target
                .as_ref()
                .map(|target| target.state_access().read_only()),
            caps: Caps::Restore { target, state },
            origin: None,
            cancel: CancelToken::none(),
            tool_output_lines,
            finish: None,
            compaction: None,
        }
    }

    pub(crate) fn trusted_context(
        lua: &mlua::Lua,
        target: crate::orchestration::TrustedTarget,
        plugin: Arc<str>,
    ) -> Self {
        let incarnation = target
            .target
            .incarnation()
            .map_err(|error| error.to_string());
        Self::trusted_context_with_incarnation(lua, target, plugin, incarnation)
    }

    pub(crate) fn trusted_context_with_incarnation(
        lua: &mlua::Lua,
        target: crate::orchestration::TrustedTarget,
        plugin: Arc<str>,
        incarnation: Result<AgentIncarnation, String>,
    ) -> Self {
        let agent = Box::new(AgentContext::from(&target.template));
        let cancel = lock_cell(&active_task(lua)).cancel.clone();
        let task = active_task(lua);
        let owner = lock_cell(&task)
            .plugin_owner
            .clone()
            .unwrap_or_else(|| crate::orchestration::plugin_authority(lua, plugin.clone()));
        let state_access = Some(target.target.state_access());
        let authority = Box::new(crate::orchestration::TrustedContext::new(
            lua,
            target,
            &task,
            plugin,
            owner.clone(),
            incarnation,
        ));
        {
            let mut cell = lock_cell(&task);
            cell.set_plugin_origin(Some((authority.plugin.clone(), authority.generation)));
            cell.plugin_owner = Some(owner);
        }
        Self {
            caps: Caps::Trusted { authority, agent },
            state_access,
            origin: None,
            cancel,
            tool_output_lines: ToolOutputLines::default(),
            finish: None,
            compaction: None,
        }
    }

    pub(crate) fn trusted(
        &self,
        lua: &mlua::Lua,
    ) -> Result<&crate::orchestration::TrustedContext, String> {
        let Caps::Trusted { authority, .. } = &self.caps else {
            return Err(self.cap_err("orchestration"));
        };
        authority.validate(lua)?;
        Ok(authority)
    }

    pub(crate) fn state_target(&self, lua: &mlua::Lua) -> Result<AgentRef, String> {
        self.validate_origin(lua)?;
        match &self.caps {
            Caps::Trusted { authority, .. } => Ok(authority.target.clone()),
            Caps::Handler { agent, .. } => {
                let current = agent
                    .managed_turn
                    .as_ref()
                    .ok_or("state requires a managed invocation")?;
                Ok(current.manager().reference(current.agent_id()))
            }
            Caps::Start { target, .. } | Caps::Restore { target, .. } => {
                target.clone().ok_or("state_target_unavailable".into())
            }
        }
    }

    pub(crate) fn state_access(
        &self,
        lua: &mlua::Lua,
    ) -> Result<makima_agent::state::StateAccess, String> {
        self.validate_origin(lua)?;
        match &self.caps {
            Caps::Trusted { .. } => self
                .state_access
                .clone()
                .ok_or("state_target_unavailable".into()),
            Caps::Handler { agent, .. } => {
                let current = agent
                    .managed_turn
                    .as_ref()
                    .ok_or("state requires a managed invocation")?;
                let active = crate::runtime::current_managed_turn(lua)
                    .ok_or(AgentApiError::InvocationExpired)?;
                if !current.same_authority(&active)
                    || agent.execution_agent_id != Some(current.agent_id())
                {
                    return Err(AgentApiError::InvocationExpired.into());
                }
                self.state_access
                    .clone()
                    .ok_or("state_target_unavailable".into())
            }
            Caps::Start { .. } | Caps::Restore { .. } => self
                .state_access
                .clone()
                .map(StateAccess::read_only)
                .ok_or("state_target_unavailable".into()),
        }
    }

    pub(crate) fn validate_state_write(&self, lua: &mlua::Lua) -> Result<(), String> {
        self.validate_origin(lua)?;
        if matches!(&self.caps, Caps::Start { .. } | Caps::Restore { .. }) {
            return Err("state_read_only".into());
        }
        Ok(())
    }

    pub(crate) fn validate_state_migration(
        &self,
        lua: &mlua::Lua,
        target: makima_agent::AgentId,
    ) -> Result<(), String> {
        self.validate_origin(lua)?;
        match &self.caps {
            Caps::Start { .. } | Caps::Restore { .. } => Err("state_read_only".into()),
            Caps::Handler { agent, .. } if agent.execution_agent_id != Some(target) => {
                Err("state_migration_requires_target".into())
            }
            _ => Ok(()),
        }
    }

    pub(crate) fn claim_state_effect<T>(
        &self,
        lua: &mlua::Lua,
        effect: impl FnOnce() -> Result<T, String>,
    ) -> Result<T, String> {
        self.validate_origin(lua)?;
        if matches!(&self.caps, Caps::Start { .. } | Caps::Restore { .. }) {
            return Err("state_read_only".into());
        }
        let task = active_task(lua);
        let owner = lock_cell(&task)
            .plugin_owner
            .clone()
            .ok_or(AgentApiError::InvocationExpired)?;
        owner.claim_effect(|| {
            let cell = lock_cell(&task);
            if !cell.is_live() {
                return Err(AgentApiError::InvocationExpired.into());
            }
            cell.validate_plugin_effect()?;
            makima_agent::cancel::CancelToken::with_effect(&[&cell.cancel, &self.cancel], effect)
                .ok_or_else(|| AgentApiError::InvocationExpired.message().to_owned())?
        })
    }

    pub(crate) fn agent_publication_claim(
        &self,
        lua: &mlua::Lua,
        target: &AgentRef,
        publication: &CheckpointPublication,
    ) -> Result<CheckpointClaim, String> {
        self.validate_origin(lua)?;
        if let Caps::Trusted { authority, .. } = &self.caps {
            authority.validate_incarnation()?;
        }
        target.validate_live().map_err(|error| error.to_string())?;
        self.publication_claim(lua, publication)
    }

    pub(crate) fn publication_claim(
        &self,
        lua: &mlua::Lua,
        publication: &CheckpointPublication,
    ) -> Result<CheckpointClaim, String> {
        let task = active_task(lua);
        let (plugin_origin, owner) = {
            let cell = lock_cell(&task);
            (cell.plugin_origin.clone(), cell.plugin_owner.clone())
        };
        let plugin_registration = owner
            .as_ref()
            .map(|owner| owner.register_publication(publication));
        let task_registrations = lock_cell(&task).register_publication(publication);
        let cancel_registration = self.cancel.register_publication(publication);
        let task = Arc::downgrade(&task);
        let cancel = self.cancel.clone();
        let request = publication.clone();
        Ok(Arc::new(move |publication| {
            let _registrations = (
                &plugin_registration,
                &task_registrations,
                &cancel_registration,
            );
            if !request.same_request(publication) {
                return Err(Arc::from(AgentApiError::InvocationExpired.message()));
            }
            // Writer guard -> plugin gate -> task scope -> cancellation guard -> request CAS.
            let claim = || {
                let task = task
                    .upgrade()
                    .ok_or_else(|| Arc::<str>::from(AgentApiError::InvocationExpired.message()))?;
                let cell = lock_cell(&task);
                if !cancel.claim_publication_if(publication, || {
                    cell.is_live() && cell.plugin_origin == plugin_origin
                }) {
                    return Err(Arc::from(AgentApiError::InvocationExpired.message()));
                }
                Ok(())
            };
            let result = match &owner {
                Some(owner) => owner.claim_publication(claim),
                None => claim(),
            };
            if result.is_err() {
                publication.cancel();
            }
            result
        }))
    }

    /// Restricted dispatch capability; trusted orchestration uses `trusted`.
    pub(crate) fn agent(&self) -> Option<&AgentContext> {
        match &self.caps {
            Caps::Handler { agent, .. } => Some(agent),
            _ => None,
        }
    }

    /// Read-only agent context for model resolution. Dispatch stays
    /// handler-only, but a trusted invocation carries the pinned target's
    /// template, and resolving a model reads no actor state.
    pub(crate) fn model_context(&self) -> Option<&AgentContext> {
        match &self.caps {
            Caps::Handler { agent, .. } | Caps::Trusted { agent, .. } => Some(agent),
            _ => None,
        }
    }

    fn config(&self) -> Option<&AgentConfig> {
        match &self.caps {
            Caps::Handler { agent, .. } | Caps::Trusted { agent, .. } => Some(&agent.config),
            Caps::Start { config, .. } => Some(config.as_ref()),
            Caps::Restore { .. } => None,
        }
    }

    fn workflow(&self) -> Option<bool> {
        match &self.caps {
            Caps::Handler { agent, .. } | Caps::Trusted { agent, .. } => Some(agent.workflow),
            Caps::Start { workflow, .. } => Some(*workflow),
            Caps::Restore { .. } => None,
        }
    }

    /// Trusted orchestration runs a model, so its tools are model-facing.
    fn output_mode(&self) -> ToolOutputMode {
        match &self.caps {
            Caps::Handler { agent, .. } => agent.output_mode,
            Caps::Start { output_mode, .. } => *output_mode,
            Caps::Trusted { .. } | Caps::Restore { .. } => ToolOutputMode::Compact,
        }
    }

    fn audience(&self) -> Option<ToolAudience> {
        match &self.caps {
            Caps::Handler { agent, .. } | Caps::Trusted { agent, .. } => Some(agent.audience),
            Caps::Start { audience, .. } => Some(*audience),
            Caps::Restore { .. } => None,
        }
    }

    /// Outer `None` means the kind has no session at all, inner `None`
    /// means this run has one but it is not tied to a session.
    fn session_id(&self) -> Option<Option<&SessionRef>> {
        match &self.caps {
            Caps::Handler { agent, .. } | Caps::Trusted { agent, .. } => {
                Some(agent.session_id.as_ref())
            }
            Caps::Start { session_id, .. } => Some(session_id.as_ref()),
            Caps::Restore { .. } => None,
        }
    }

    fn file_tracker(&self) -> Option<&FileReadTracker> {
        self.agent().map(|a| &*a.file_tracker)
    }

    fn loaded_instructions(&self) -> Option<&LoadedInstructions> {
        match &self.caps {
            Caps::Handler {
                loaded_instructions,
                ..
            } => Some(loaded_instructions),
            _ => None,
        }
    }

    fn state(&self) -> Option<&serde_json::Value> {
        match &self.caps {
            Caps::Restore { state, .. } => state.as_ref(),
            _ => None,
        }
    }

    fn kind(&self) -> &'static str {
        match self.caps {
            Caps::Trusted { .. } => "trusted",
            Caps::Handler { .. } => "handler",
            Caps::Start { .. } => "start",
            Caps::Restore { .. } => "restore",
        }
    }

    pub(crate) fn cap_err(&self, method: &str) -> String {
        format!("{method} not available in {} ctx", self.kind())
    }

    fn cap_err_pair<T>(&self, method: &str) -> Pair<T> {
        (None, Some(self.cap_err(method)))
    }
}

impl UserData for LuaCtx {
    fn add_methods<M: UserDataMethods<Self>>(methods: &mut M) {
        methods.add_method("model", |lua, this, ()| {
            if let Err(error) = this.validate_origin(lua) {
                return Ok((None, Some(error)));
            }
            let Some(agent) = this.agent() else {
                return Ok(this.cap_err_pair("model"));
            };
            let report =
                ModelReport::Resolved(Box::new(Model::clone(&agent.model).resolve(agent.opts)));
            Ok((Some(to_lua(lua, &report)?), None))
        });
        methods.add_method("mode", |lua, this, ()| {
            try_pair!(this.validate_origin(lua));
            let Some(agent) = this.agent() else {
                return Ok(this.cap_err_pair("mode"));
            };
            Ok((Some(agent.mode.id().key().to_string()), None))
        });
        methods.add_method("tool_claim", |lua, this, ()| {
            try_pair!(this.validate_origin(lua));
            let Caps::Handler {
                tool_claim: Some(claim),
                agent,
                ..
            } = &this.caps
            else {
                return Ok((None, None));
            };
            // Unlike general agent context, this attribution is not lent to
            // workers or callbacks descended from the answering handler.
            let origin = this.origin.as_ref().map(|task| lock_cell(task).id);
            if origin != crate::runtime::active_task_id(lua)
                || agent.call.as_ref().is_some_and(|call| call.is_moved())
            {
                return Ok((None, None));
            }
            Ok((
                Some(ToolClaimInfo {
                    turn_id: claim.turn_id().to_string(),
                    activation: claim.activation().to_string(),
                    current: claim.is_current(&agent.registry),
                }),
                None,
            ))
        });
        methods.add_method("cancelled", |_, this, ()| Ok(this.cancel.is_cancelled()));

        methods.add_method("output_mode", |_, this, ()| Ok(this.output_mode().as_str()));

        methods.add_method("workflow", |lua, this, ()| {
            let Some(workflow) = this.workflow() else {
                return Ok(this.cap_err_pair("workflow"));
            };
            try_pair!(this.validate_origin(lua));
            Ok((Some(workflow), None))
        });

        methods.add_method("audience", |lua, this, ()| {
            let Some(audience) = this.audience() else {
                return Ok(this.cap_err_pair("audience"));
            };
            try_pair!(this.validate_origin(lua));
            Ok((Some(audience.name().unwrap_or("main").to_string()), None))
        });

        methods.add_function("agent", |lua, ctx: mlua::UserDataRef<LuaCtx>| {
            crate::api::agent::current(lua, ctx)
        });

        // The session that called this tool, which under concurrent
        // sessions is not always the focused one. Nil without an error when
        // the run has no session, as in the `makima index` one-shot.
        methods.add_method("session_id", |lua, this, ()| {
            let Some(session_id) = this.session_id() else {
                return Ok(this.cap_err_pair("session_id"));
            };
            try_pair!(this.validate_origin(lua));
            let Some(session_id) = session_id else {
                return Ok((None, None));
            };
            Ok((Some(session_id.id().to_string()), None))
        });

        methods.add_method("resolve_path", |lua, this, path: String| {
            let Some(agent) = this.agent() else {
                return Ok(this.cap_err_pair("resolve_path"));
            };
            try_pair!(this.validate_origin(lua));
            match agent.resolve_path(&path) {
                Ok(path) => Ok((Some(path), None)),
                Err(error) => Ok((None, Some(error))),
            }
        });

        methods.add_method("live_buf", |lua, this, buf: mlua::AnyUserData| {
            if matches!(this.caps, Caps::Restore { .. }) {
                return Ok(this.cap_err_pair("live_buf"));
            }
            try_pair!(this.validate_origin(lua));
            send_live_buf(lua, &buf)?;
            Ok((Some(true), None))
        });

        methods.add_method("agent_link", |lua, this, agent: String| {
            if matches!(this.caps, Caps::Restore { .. }) {
                return Ok(this.cap_err_pair("agent_link"));
            }
            try_pair!(this.validate_origin(lua));
            send_agent_link(lua, agent);
            Ok((Some(true), None))
        });

        methods.add_method("config", |lua, this, args: MultiValue| {
            let Some(config) = this.config() else {
                return Ok(this.cap_err_pair("config"));
            };
            try_pair!(this.validate_origin(lua));
            let config = serde_json::to_value(config).map_err(mlua::Error::external)?;
            if args.is_empty() {
                return Ok((Some(json_to_lua(lua, &config)?), None));
            }
            let key: String = lua.from_value(args[0].clone())?;
            let val = match config.get(&key).filter(|value| !value.is_null()) {
                Some(value) => json_to_lua(lua, value)?,
                None => args.get(1).cloned().unwrap_or(LuaValue::Nil),
            };
            Ok((Some(val), None))
        });

        methods.add_method("tool_output_lines", |lua, this, ()| {
            lua.to_value(&this.tool_output_lines)
        });

        methods.add_method("state", |lua, this, ()| match this.state() {
            Some(v) => json_to_lua(lua, v),
            None => Ok(LuaValue::Nil),
        });

        methods.add_method(
            "set_deadline",
            |lua, this, (secs, opts): (u64, Option<LuaValue>)| {
                if !matches!(this.caps, Caps::Handler { .. }) {
                    return Ok(this.cap_err_pair("set_deadline"));
                }
                try_pair!(this.validate_origin(lua));
                let expire = opts
                    .map(from_lua::<DeadlineOpts>)
                    .transpose()?
                    .is_some_and(|opts| matches!(opts.expire, DeadlineExpiry::Background));
                let handle = active_task(lua);
                let mut cell = handle.lock_unpoisoned();
                if cell.deadline_secs.get().is_some() {
                    return Err(mlua::Error::runtime(DEADLINE_ALREADY_SET_MSG));
                }
                if cell.call.is_some() {
                    cell.expire_background = expire;
                }
                cell.deadline_secs.set(Some(secs));
                let narrowed = cell
                    .deadline
                    .borrow()
                    .min(&Deadline::after(Duration::from_secs(secs)));
                cell.deadline.replace(narrowed);
                if !cell.is_live() {
                    cell.invalidate_publications();
                }
                cell.deadline_changed.notify(usize::MAX);
                Ok((Some(true), None))
            },
        );

        methods.add_method("background", |lua, this, ()| {
            let Some(agent) = this.agent() else {
                return Ok(this.cap_err_pair("background"));
            };
            try_pair!(this.validate_origin(lua));
            let Some(call) = agent.call.as_ref().filter(|call| call.origin().is_model()) else {
                return Ok(err_pair(NOT_A_MODEL_CALL_MSG));
            };
            if call.agent().is_none() {
                return Ok(err_pair(NO_SESSION_MSG));
            }
            match call.move_home(MovedBy::Tool) {
                Ok(()) | Err(MoveError::AlreadyMoved) => Ok((Some(true), None)),
                Err(error) => Ok(err_pair(error.to_string())),
            }
        });

        methods.add_method("backgrounded", |_, this, ()| {
            Ok(this
                .agent()
                .and_then(|agent| agent.call.as_ref())
                .is_some_and(|call| call.is_moved()))
        });

        methods.add_method("stop_background", |lua, this, id: String| {
            let Some(agent) = this.agent() else {
                return Ok(this.cap_err_pair("stop_background"));
            };
            try_pair!(this.validate_origin(lua));
            let Some(turn) = &agent.managed_turn else {
                return Ok(err_pair(NO_AGENT_TURN_MSG));
            };
            match turn.manager().stop_call(turn.agent_id(), &id) {
                Ok(()) => Ok((Some(true), None)),
                Err(error) => Ok(err_pair(error)),
            }
        });

        methods.add_method("output_hooked", |_, this, ()| {
            Ok(this
                .agent()
                .is_some_and(|agent| agent.pending_output_limits.is_some()))
        });

        methods.add_method("offload_log", |lua, this, ()| {
            let Some(agent) = this.agent() else {
                return Ok(this.cap_err_pair("offload_log"));
            };
            try_pair!(this.validate_origin(lua));
            if agent.pending_output_limits.is_some() {
                return Ok(err_pair(OUTPUT_HOOKED_MSG));
            }
            let Some(store) = &agent.offload else {
                return Ok(err_pair(NO_OFFLOAD_STORE_MSG));
            };
            Ok((Some(LuaOffloadLog::new(try_pair!(store.log()))), None))
        });

        methods.add_method("capture_read", |lua, this, path: String| {
            let Some(agent) = this.agent() else {
                return Ok(this.cap_err_pair("capture_read"));
            };
            try_pair!(this.validate_origin(lua));
            let tracker = Arc::clone(&agent.file_tracker);
            let mut snapshot = tracker.capture_read(Path::new(&path));
            let origin = this.origin.clone();
            let commit = lua.create_function_mut(move |lua, ()| {
                try_pair!(validate_task_origin(lua, origin.as_ref(), false));
                if let Some(snapshot) = snapshot.take() {
                    tracker.commit_read(snapshot);
                }
                Ok((Some(true), None))
            })?;
            Ok((Some(commit), None))
        });

        methods.add_method("record_read", |lua, this, path: String| {
            let Some(tracker) = this.file_tracker() else {
                return Ok(this.cap_err_pair("record_read"));
            };
            try_pair!(this.validate_origin(lua));
            tracker.record_read(Path::new(&path));
            Ok((Some(true), None))
        });

        methods.add_async_method(
            "find_instructions",
            |lua, this, dir_path: String| async move {
                let Some(loaded) = this.loaded_instructions().cloned() else {
                    return Ok(this.cap_err_pair("find_instructions"));
                };
                let Some(cwd) = this.agent().map(|agent| agent.cwd.clone()) else {
                    return Ok(this.cap_err_pair("find_instructions"));
                };
                try_pair!(this.validate_origin(&lua));
                let origin = this.origin.clone();
                // Nothing may hold the ctx borrow across the wait: a cancel
                // hook firing meanwhile needs `ctx:finish`, which takes it
                // mutably.
                drop(this);
                let results = smol::unblock(move || {
                    let abs = resolve_abs_with_cwd(dir_path, &cwd);
                    makima_agent::find_subdirectory_instructions(&abs, &cwd, &loaded)
                })
                .await;
                try_pair!(validate_task_origin(&lua, origin.as_ref(), false));
                let files: Vec<_> = results
                    .into_iter()
                    .map(|(path, content)| InstructionFile { path, content })
                    .collect();
                Ok((Some(files), None))
            },
        );

        methods.add_method("is_instruction_file", |_, _, name: String| {
            Ok(makima_agent::is_instruction_file(&name))
        });

        methods.add_method("question_mode", |lua, this, ()| {
            let Some(agent) = this.agent() else {
                return Ok(this.cap_err_pair("question_mode"));
            };
            try_pair!(this.validate_origin(lua));
            let mode = match agent.question_mode {
                QuestionMode::Elicitation => "elicitation",
                QuestionMode::Headless => "headless",
            };
            Ok((Some(lua.create_string(mode)?), None))
        });

        // Asks whoever is attached to the session for structured input: a form
        // in the TUI, an `elicitation/create` form over ACP. Only available
        // when the run was spawned with somebody to ask; otherwise answers `(nil, err)` so the caller can fail gracefully.
        methods.add_async_method("ask", |lua, this, questions: LuaValue| async move {
            let Some(agent) = this.agent().cloned() else {
                return Ok(this.cap_err_pair("ask"));
            };
            try_pair!(this.validate_origin(&lua));
            let origin = this.origin.clone();
            drop(this);
            if agent.question_mode != QuestionMode::Elicitation {
                return Ok((None, Some("no elicitation-capable host".to_string())));
            }
            // No client can show a form without questions, so nobody would answer.
            let questions = LuaJson::from_lua(questions, &lua).map(|LuaJson(value)| value);
            let Some(questions) = questions
                .ok()
                .filter(|value| value.as_array().is_some_and(|list| !list.is_empty()))
            else {
                return Ok(err_pair(NO_QUESTIONS_MSG));
            };
            let Some((answers, agent_id)) = agent.answer_scope() else {
                return Ok((None, Some("no user response channel".to_string())));
            };
            let pending = answers.register(agent_id);
            if let Err(e) = agent.event_tx.send(AgentEvent::Question {
                call: agent.call_ref(),
                ask: pending.key(),
                questions,
            }) {
                return Ok((None, Some(e.to_string())));
            }
            let answer = agent.cancel.race(pending.recv()).await;
            try_pair!(validate_task_origin(&lua, origin.as_ref(), false));
            let raw = match answer {
                Ok(Ok(raw)) => raw,
                Ok(Err(_)) => return Ok((None, Some("question channel closed".to_string()))),
                Err(_) => return Ok((None, Some("cancelled".to_string()))),
            };
            match serde_json::from_str::<serde_json::Value>(&raw) {
                Ok(payload) => Ok((Some(json_to_lua(&lua, &payload)?), None)),
                Err(e) => Ok((None, Some(format!("invalid question response: {e}")))),
            }
        });

        methods.add_method_mut("finish", |lua, this, val: LuaValue| {
            let Some(agent) = this.agent() else {
                return Ok(this.cap_err_pair("finish"));
            };
            // Cancellation hooks may finish, but only in their original live scope.
            try_pair!(validate_task_origin(lua, this.origin.as_ref(), true));
            let reply = ToolCallReply::from_lua_value_with_config(lua, &val, &agent.config);
            let slot = this
                .finish
                .take()
                .ok_or_else(|| mlua::Error::runtime("ctx:finish() already called"))?;
            // The host waits a while for a cancelled handler. What its calls
            // bring until then makes a better reply than that of a cancel hook.
            // One from before the hooks says how the work ended, and is final.
            let hooks_fired = this
                .origin
                .as_ref()
                .is_some_and(|origin| lock_cell(origin).cancel_hooks_fired);
            if this.cancel.is_cancelled() && hooks_fired {
                slot.queued.drain();
                this.finish = Some(slot.clone());
            }

            if let Some(buf) = crate::api::ui::buf::buf_from_reply(lua, &val) {
                lock_cell(&active_task(lua)).root_buf = Some(buf);
            }
            let _ = slot.tx.send(reply);
            Ok((Some(true), None))
        });
    }
}

fn validate_task_origin(
    lua: &mlua::Lua,
    origin: Option<&crate::runtime::TaskHandle>,
    cleanup: bool,
) -> Result<(), String> {
    let origin = origin.ok_or("context is not bound to an invocation")?;
    {
        let cell = lock_cell(origin);
        if !cell.scope_alive || (!cleanup && !cell.is_live()) {
            return Err(AgentApiError::InvocationExpired.into());
        }
        if !cleanup {
            cell.validate_plugin_effect()?;
        }
    }
    if !crate::runtime::same_invocation(lua, origin) {
        return Err("context belongs to another invocation".into());
    }
    Ok(())
}

fn resolve_abs_with_cwd(path: String, cwd: &Path) -> PathBuf {
    if Path::new(&path).is_absolute() {
        path.into()
    } else {
        cwd.join(&path)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use std::thread;
    use std::time::Instant;

    use makima_agent::agent::tool_dispatch;
    use makima_agent::tools::Deadline;
    use makima_agent::tools::test_support::stub_ctx_with;
    use makima_agent::tools::{LocalTool, ToolAudience};
    use makima_agent::{AgentMode, CallOrigin};

    use super::*;

    #[test]
    fn unmanaged_handler_origin_rejects_sibling_and_expired_scope() {
        let lua = mlua::Lua::new();
        let scope = crate::runtime::TaskScope::detached(&lua);
        let mut ctx = LuaCtx::handler(&populated_ctx());
        ctx.bind_origin(scope.handle());
        assert!(ctx.validate_origin(&lua).is_ok());
        let sibling = crate::runtime::TaskScope::detached(&lua);
        assert_eq!(
            ctx.validate_origin(&lua).unwrap_err(),
            "context belongs to another invocation"
        );
        drop(sibling);
        assert!(ctx.validate_origin(&lua).is_ok());
        drop(scope);
        assert_eq!(
            ctx.validate_origin(&lua).unwrap_err(),
            AgentApiError::InvocationExpired.message()
        );
    }

    #[derive(Clone, Copy, Debug)]
    enum PublicationInvalidation {
        Plugin,
        Invocation,
        Deadline,
        Scope,
        Origin,
    }

    #[test_case::test_case(PublicationInvalidation::Plugin; "plugin_revocation")]
    #[test_case::test_case(PublicationInvalidation::Invocation; "invocation_cancellation")]
    #[test_case::test_case(PublicationInvalidation::Deadline; "deadline_expiry")]
    #[test_case::test_case(PublicationInvalidation::Scope; "scope_exit")]
    #[test_case::test_case(PublicationInvalidation::Origin; "origin_change")]
    fn publication_claim_orders_invalidation(invalidation: PublicationInvalidation) {
        for claim_first in [false, true] {
            let lua = mlua::Lua::new();
            let owner = crate::orchestration::install_plugin_authority(&lua, Arc::from("owner"));
            let (trigger, cancel) = CancelToken::new();
            let scope = crate::runtime::TaskScope::new(
                &lua,
                crate::runtime::TaskCell::new(cancel.clone(), None, None),
            );
            let mut scope = Some(scope);
            crate::runtime::bind_plugin_owner(&lua, Arc::from("owner"), owner).unwrap();
            let mut template = populated_ctx();
            template.cancel = cancel;
            let ctx = LuaCtx::handler(&template);
            let publication = CheckpointPublication::default();
            let claim = ctx.publication_claim(&lua, &publication).unwrap();
            if claim_first {
                let claim = claim.clone();
                let publication = publication.clone();
                assert!(
                    thread::spawn(move || claim(&publication))
                        .join()
                        .unwrap()
                        .is_ok()
                );
            }
            match invalidation {
                PublicationInvalidation::Plugin => {
                    crate::orchestration::revoke_plugin(&lua, "owner")
                }
                PublicationInvalidation::Invocation => trigger.cancel(),
                PublicationInvalidation::Deadline => {
                    lock_cell(scope.as_ref().unwrap().handle())
                        .deadline
                        .replace(Deadline::at(Instant::now() - Duration::from_secs(1)));
                }
                PublicationInvalidation::Scope => drop(scope.take()),
                PublicationInvalidation::Origin => {
                    lock_cell(scope.as_ref().unwrap().handle()).set_plugin_origin(None)
                }
            }
            if !claim_first {
                if !matches!(invalidation, PublicationInvalidation::Deadline) {
                    assert!(publication.is_cancelled());
                }
                let request = publication.clone();
                assert_eq!(
                    thread::spawn(move || claim(&request))
                        .join()
                        .unwrap()
                        .unwrap_err()
                        .as_ref(),
                    AgentApiError::InvocationExpired.message()
                );
                assert!(publication.is_cancelled());
            } else {
                assert!(!publication.is_cancelled());
                assert!(!publication.try_publish());
            }
        }
    }

    #[test_case::test_case(false; "revoked_before_claim")]
    #[test_case::test_case(true; "revoked_after_claim")]
    fn publication_claim_binds_live_plugin_authority(claim_first: bool) {
        let lua = mlua::Lua::new();
        let owner = crate::orchestration::install_plugin_authority(&lua, Arc::from("owner"));
        let scope = crate::runtime::TaskScope::detached(&lua);
        crate::runtime::bind_plugin_owner(&lua, Arc::from("owner"), owner).unwrap();
        let mut ctx = LuaCtx::handler(&populated_ctx());
        ctx.bind_origin(scope.handle());
        let publication = CheckpointPublication::default();
        let aborted = CheckpointPublication::default();
        drop(ctx.publication_claim(&lua, &aborted).unwrap());
        let claim = ctx.publication_claim(&lua, &publication).unwrap();
        let other = CheckpointPublication::default();
        assert_eq!(
            claim(&other).unwrap_err().as_ref(),
            AgentApiError::InvocationExpired.message()
        );
        assert!(!other.is_cancelled());
        assert!(!publication.is_cancelled());
        if claim_first {
            assert!(claim(&publication).is_ok());
        }
        crate::orchestration::revoke_plugin(&lua, "owner");
        assert_eq!(publication.is_cancelled(), !claim_first);
        assert!(!aborted.is_cancelled());
        if claim_first {
            assert!(!publication.try_publish());
        } else {
            assert_eq!(
                claim(&publication).unwrap_err().as_ref(),
                AgentApiError::InvocationExpired.message()
            );
        }
    }

    const FOREIGN_CONTEXT_MSG: &str = "context belongs to another invocation";
    const EXPIRED_CONTEXT_MSG: &str = AgentApiError::InvocationExpired.message();
    const READ_PATH: &str = "/missing/ctx-lifetime-test";

    #[test]
    fn scoped_methods_and_read_commit_reject_foreign_and_expired_contexts() {
        let lua = mlua::Lua::new();
        let scope = crate::runtime::TaskScope::detached(&lua);
        let mut ctx = LuaCtx::handler(&populated_ctx());
        ctx.bind_origin(scope.handle());
        lua.globals().set("ctx", ctx).unwrap();
        lua.globals().set("read_path", READ_PATH).unwrap();
        lua.load("commit = assert(ctx:capture_read(read_path))")
            .exec()
            .unwrap();
        let methods = lua
            .load(
                r#"
                return function(expected)
                    for _, call in ipairs({
                        function() return ctx:workflow() end,
                        function() return ctx:audience() end,
                        function() return ctx:session_id() end,
                        function() return ctx:config() end,
                        function() return ctx:resolve_path(read_path) end,
                        function() return ctx:set_deadline(1) end,
                        function() return ctx:capture_read(read_path) end,
                        function() return ctx:record_read(read_path) end,
                        function() return ctx:question_mode() end,
                        commit,
                    }) do
                        local value, err = call()
                        assert(value == nil and err == expected, tostring(err))
                    end
                end
                "#,
            )
            .eval::<mlua::Function>()
            .unwrap();
        let sibling = crate::runtime::TaskScope::detached(&lua);
        methods.call::<()>(FOREIGN_CONTEXT_MSG).unwrap();
        assert!(lock_cell(sibling.handle()).deadline_secs.get().is_none());
        drop(sibling);
        lua.load("assert(commit())").exec().unwrap();
        drop(scope);
        methods.call::<()>(EXPIRED_CONTEXT_MSG).unwrap();
    }

    #[test]
    fn finish_allows_deadline_cleanup_but_rejects_foreign_and_closed_scopes() {
        let lua = mlua::Lua::new();
        let scope = crate::runtime::TaskScope::detached(&lua);
        let mut ctx = LuaCtx::handler(&populated_ctx());
        ctx.bind_origin(scope.handle());
        let (tx, rx) = flume::bounded(1);
        ctx.finish = Some(FinishSlot {
            tx,
            queued: rx.clone(),
        });
        lua.globals().set("ctx", ctx).unwrap();
        let sibling = crate::runtime::TaskScope::detached(&lua);
        let (_, err): Pair<bool> = lua.load("return ctx:finish('done')").eval().unwrap();
        assert_eq!(err.as_deref(), Some(FOREIGN_CONTEXT_MSG));
        assert!(rx.is_empty());
        drop(sibling);
        let (trigger, cancel) = CancelToken::new();
        lock_cell(scope.handle()).cancel = cancel;
        trigger.cancel();
        lock_cell(scope.handle())
            .deadline
            .replace(Deadline::at(Instant::now() - Duration::from_secs(1)));
        let (value, err): Pair<bool> = lua.load("return ctx:finish('done')").eval().unwrap();
        assert_eq!((value, err), (Some(true), None));
        assert!(rx.try_recv().is_ok());
        drop(scope);
        let (_, err): Pair<bool> = lua.load("return ctx:finish('done')").eval().unwrap();
        assert_eq!(err.as_deref(), Some(EXPIRED_CONTEXT_MSG));
    }

    #[test_case::test_case("{}"; "no_question")]
    #[test_case::test_case("{ question = 'Continue?' }"; "no_list")]
    fn an_ask_that_no_client_can_show_is_refused(questions: &str) {
        let lua = mlua::Lua::new();
        let scope = crate::runtime::TaskScope::detached(&lua);
        let mut template = populated_ctx();
        template.question_mode = QuestionMode::Elicitation;
        let mut ctx = LuaCtx::handler(&template);
        ctx.bind_origin(scope.handle());
        lua.globals().set("ctx", ctx).unwrap();
        let ask = lua.load(format!("return ctx:ask({questions})"));
        let (answer, err): Pair<LuaValue> = smol::block_on(ask.eval_async()).unwrap();
        assert_eq!(answer, None);
        assert_eq!(err.as_deref(), Some(NO_QUESTIONS_MSG));
    }

    #[test]
    fn restore_presentation_methods_remain_scope_independent() {
        let lua = mlua::Lua::new();
        lua.globals()
            .set(
                "ctx",
                LuaCtx::restore(
                    ToolOutputLines::default(),
                    Some(serde_json::json!({"saved": true})),
                    None,
                ),
            )
            .unwrap();
        lua.load(
            "assert(ctx:state().saved); assert(ctx:tool_output_lines()); assert(not ctx:cancelled()); assert(ctx:is_instruction_file('AGENTS.md'))",
        )
        .exec()
        .unwrap();
    }

    const TOOL_USE_ID: &str = "tu-1";
    const INSTRUCTION_PATH: &str = "/tmp/nested/AGENTS.md";
    const LOCAL_TOOL_NAME: &str = "sess_tool";
    /// Arbitrary ids are rejected: `SessionRef` parses base58 only.
    const SESSION_ID: &str = "CNK1hV6GWoysH3KQMm5wu";

    fn session_ref() -> SessionRef {
        SESSION_ID.parse().expect("valid session id")
    }

    fn populated_ctx() -> ToolContext {
        let mut ctx = stub_ctx_with(&AgentMode::Build, None, Some(TOOL_USE_ID));
        ctx.session_id = Some(session_ref());
        ctx.deadline = Deadline::after(Duration::from_secs(60));
        ctx.tool_output_lines = ToolOutputLines {
            bash: 999,
            ..ToolOutputLines::default()
        };
        assert!(
            !ctx.loaded_instructions
                .contains_or_insert(PathBuf::from(INSTRUCTION_PATH))
        );
        let mut tools: HashMap<String, LocalTool> = HashMap::new();
        tools.insert(
            LOCAL_TOOL_NAME.into(),
            makima_agent::tools::local_tool(ToolAudience::MODEL, |_, _| {
                Box::pin(async { Ok(String::new()) })
            }),
        );
        ctx.local_tools = Arc::new(tools);
        ctx
    }

    #[test]
    fn agent_context_keeps_its_call_and_resets_per_call_state() {
        let agent = AgentContext::from(&populated_ctx());
        assert_eq!(agent.call_id(), Some(TOOL_USE_ID));
        assert_eq!(
            agent.session_id,
            Some(session_ref()),
            "the session owns the whole run, so it is not per-call state"
        );
        assert!(
            agent.deadline.instant().is_some(),
            "the parent deadline must be inherited, not discarded"
        );
        assert_eq!(agent.tool_output_lines, ToolOutputLines::default());
        assert!(
            agent.local_tools.contains_key(LOCAL_TOOL_NAME),
            "a nested call must route names exactly like the model's own call"
        );
        assert!(
            !agent
                .loaded_instructions
                .contains_or_insert(PathBuf::from(INSTRUCTION_PATH)),
            "loaded_instructions must be a fresh set, not a shared clone"
        );
    }

    #[test]
    fn a_child_context_serves_its_own_call_and_a_template_serves_none() {
        let agent = AgentContext::from(&populated_ctx());
        let call = tool_dispatch::nested_call(&agent, LOCAL_TOOL_NAME, &serde_json::Value::Null);
        let child = agent.for_child(Arc::clone(&call));
        let template = agent.for_template();

        assert_eq!(child.call_id(), Some(call.id()));
        assert_eq!(call.parent().unwrap().id(), TOOL_USE_ID);
        assert_eq!(child.origin(), CallOrigin::Nested);
        assert_eq!(template.call_id(), None);
        for ctx in [child, template] {
            assert_eq!(ctx.session_id, Some(session_ref()));
        }
    }

    #[test]
    fn session_id_reaches_handler_and_start_but_not_restore() {
        let ctx = populated_ctx();
        assert_eq!(
            LuaCtx::handler(&ctx).session_id(),
            Some(Some(&session_ref()))
        );
        assert_eq!(LuaCtx::start(&ctx).session_id(), Some(Some(&session_ref())));
        assert_eq!(
            LuaCtx::restore(ToolOutputLines::default(), None, None).session_id(),
            None,
            "restore has no ToolContext to take a session from"
        );
    }

    #[test]
    fn session_id_absent_is_distinct_from_kind_lacking_it() {
        let mut ctx = populated_ctx();
        ctx.session_id = None;
        assert_eq!(
            LuaCtx::handler(&ctx).session_id(),
            Some(None),
            "a sessionless run still has the capability, so lua sees nil without an error"
        );
    }

    #[test]
    fn handler_ctx_keeps_parent_instruction_set() {
        let ctx = LuaCtx::handler(&populated_ctx());
        assert!(
            ctx.loaded_instructions()
                .expect("handler has instructions")
                .contains_or_insert(PathBuf::from(INSTRUCTION_PATH)),
            "handler must share the parent's set; AgentContext resets its own copy"
        );
    }
}
