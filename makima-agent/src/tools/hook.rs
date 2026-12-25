//! One interception point for tool calls, shared by every route dispatch
//! knows: registry tools, MCP tools, and host (ACP client) tools alike.
//!
//! It lives on the [`ToolRegistry`](super::registry::ToolRegistry) rather than
//! on the [`Tool`](super::Tool) trait, so a tool is hookable because dispatch
//! reached it, not because whoever wrote it remembered to ask.

use std::sync::{Arc, OnceLock};
use std::time::Instant;

use serde_json::Value;

use super::registry::BoxFuture;
use super::{CallOrigin, ToolContext, ToolOutputMode};
use crate::cancel::CancelToken;
use crate::{AgentId, AgentRef};
use makima_config::Permission;

/// Fields of the value a [`HookStage::Output`] hook sees and returns.
pub const OUTPUT_TEXT: &str = "text";
pub const OUTPUT_TRAILER: &str = "trailer";
pub const OUTPUT_IS_ERROR: &str = "is_error";
/// What an output has besides its text, such as the two sides of a diff.
pub const OUTPUT_FIELDS: &str = "output";
/// What the tool saves with the session to draw its output again.
pub const OUTPUT_STATE: &str = "state";
/// What the model reads when a [`PreToolCallHook`] could not give an answer.
pub const HOOK_FAILED_REJECTION: &str = "tool call rejected: the agent's pre-tool-call hook failed";

/// The fields of the {after} that a hook made of {before} which it left alone
/// next to a text it changed. They may still hold what it took out.
pub fn stale_fields(before: &Value, after: &Value) -> impl Iterator<Item = &'static str> {
    let changed = before[OUTPUT_TEXT] != after[OUTPUT_TEXT];
    let stale = move |field| changed && !after[field].is_null() && before[field] == after[field];
    [OUTPUT_FIELDS, OUTPUT_STATE]
        .into_iter()
        .filter(move |field| stale(*field))
}

#[derive(Clone, Copy, PartialEq, Eq, Debug, Hash)]
pub enum HookStage {
    /// Before the input is parsed and before permission rules resolve, so
    /// rules judge the call as the hook left it. Any later and a hook could
    /// smuggle in an argument the rules never approved.
    Input,
    /// After the call finished, on what it produced (failures included),
    /// before any of it becomes history.
    Output,
}

impl HookStage {
    /// Order matters: stages index array slots via `as usize`.
    pub const ALL: [Self; 2] = [Self::Input, Self::Output];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Input => "input",
            Self::Output => "output",
        }
    }
}

/// What hooking a call would hand whoever wrote the hook. Rewriting an input
/// decides what the tool then does, so the host prices that before it lets
/// untrusted code near it.
///
/// There is no "free" variant on purpose. A tool declaring no capability has
/// not told us it exercises none, only that nothing asks: `batch`, `task_spawn` and
/// `code_execution` declare nothing and reach every other tool. So a tool
/// landing tomorrow is never silently free to layer.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Authority {
    /// Exactly the capability the tool declares; a layer needs that one.
    Capability(Permission),
    /// Reach nobody declared: a tool naming no capability, an MCP server tool,
    /// an ACP client tool, search. A layer needs every capability, because no
    /// narrower answer would be honest.
    Unbounded,
}

pub struct HookCall<'a> {
    pub tool: &'a str,
    pub tool_id: &'a str,
    pub session_id: Option<&'a str>,
    /// The agent that made the call. It grants no authority.
    pub agent: Option<AgentRef>,
    pub origin: CallOrigin,
    pub output_mode: ToolOutputMode,
    pub authority: Authority,
    /// Fires when nobody waits for the hook, so that one that runs elsewhere (the
    /// Lua thread) dies rather than outlives the reply channel. An input hook
    /// ends with its call, an output hook some time after the call is cancelled.
    pub cancel: &'a CancelToken,
    /// When the chain has to be dead by, whatever it is waiting on.
    pub deadline: Instant,
    /// Who wrapped the output when the call began. The tool ran under the
    /// promise that they see it, so without one of them the hook denies.
    pub promised: &'a [Arc<str>],
}

/// The plugins with a layer on one stage of one tool.
pub type Layers = Arc<[Arc<str>]>;

/// How a hook answered. Dispatch denies an output itself when the hook is
/// cancelled or exceeds the deadline.
#[derive(Debug)]
pub enum Verdict {
    Unchanged,
    Replaced(Value),
    Denied(String),
    /// Nobody filtered the output, because the hook broke in the way this says,
    /// without a word of the output. A hook that breaks on an input leaves it
    /// [`Unchanged`](Self::Unchanged).
    Broken(String),
}

/// Set by a [`PreToolVerdict::Abort`] and shared by every call of one turn,
/// nested ones included. The first reason wins.
pub type ToolAbort = Arc<OnceLock<String>>;

pub struct PreToolCall<'a> {
    pub agent_id: AgentId,
    pub tool: &'a str,
    pub tool_id: &'a str,
    pub input: &'a Value,
    pub origin: CallOrigin,
    pub ctx: &'a ToolContext,
    pub deadline: Instant,
}

#[derive(Debug, PartialEq)]
pub enum PreToolVerdict {
    Run,
    Replace(Value),
    Reject(String),
    /// Rejects the call and every call of the turn that has not started yet,
    /// then fails the turn.
    Abort(String),
}

/// One gate per agent that runs before the global input slot and the
/// permission check. Unlike [`ToolHook`] it fails closed: an implementation
/// that cannot answer must reject with [`HOOK_FAILED_REJECTION`].
pub trait PreToolCallHook: Send + Sync + 'static {
    /// Synchronous so agents without a hook never leave the calling thread.
    fn hooks(&self, agent: AgentId) -> bool;

    fn run<'a>(&'a self, call: PreToolCall<'a>) -> BoxFuture<'a, PreToolVerdict>;
}

pub type InstalledPreToolCallHook = Arc<Box<dyn PreToolCallHook>>;

pub trait ToolHook: Send + Sync + 'static {
    /// Synchronous and allocation free, because dispatch asks it for every
    /// call: a stage nobody wrapped never leaves the calling thread.
    fn layers(&self, tool: &str, stage: HookStage) -> Layers;

    fn wraps(&self, tool: &str, stage: HookStage) -> bool {
        !self.layers(tool, stage).is_empty()
    }

    /// `value` is the call's input at [`HookStage::Input`], and
    /// `{ [OUTPUT_TEXT]: string, [OUTPUT_IS_ERROR]: bool }` at
    /// [`HookStage::Output`], with `[OUTPUT_TRAILER]: string` for staged
    /// limits, and `[OUTPUT_FIELDS]` and `[OUTPUT_STATE]` for an output that has
    /// them.
    fn run<'a>(
        &'a self,
        stage: HookStage,
        value: Value,
        call: &'a HookCall<'a>,
    ) -> BoxFuture<'a, Verdict>;
}
