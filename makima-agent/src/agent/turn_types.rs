//! What a run is started with: the agent's parameters, the settings and the
//! prompt inputs admission resolved for the turn.

use std::path::PathBuf;
use std::sync::Arc;

use makima_config::{AgentConfig, ToolOutputLines};
use makima_domain::ModelPolicy;
use makima_domain::Timeouts;
use makima_domain::id::SessionRef;
use makima_providers::provider::Provider;
use makima_providers::{Message, Model, ProviderRegistry, ThinkingConfig};

use super::admission::PromptContext;
use super::instructions::Instructions;
use crate::actor::ActorHistory;
use crate::cancel::CancelMap;
use crate::context::RootContext;
use crate::mcp::McpPromptBinding;
use crate::permissions::PermissionManager;
use crate::prompt::ResolvedSlots;
use crate::tools::offload::OffloadStore;
use crate::tools::{
    FileReadTracker, FileWriteLocks, QuestionMode, RequestTools, ToolAudience, ToolRegistry,
    TurnToolBindings,
};
use crate::{AgentId, CurrentManagedTurn, EventSender, ModeDef, ModeRegistry, SessionMailbox};

#[derive(Clone)]
pub struct TurnAdmissionSnapshot {
    pub mode_def: Option<Arc<ModeDef>>,
    pub bindings: Arc<TurnToolBindings>,
    pub prompt_inputs: Option<Arc<TurnPromptInputs>>,
    pub mcp_startup_notice: Option<usize>,
}

#[derive(Clone)]
pub struct TurnPromptInputs {
    pub cwd: PathBuf,
    pub instructions: Instructions,
    pub mcp_prompt: Option<McpPromptBinding>,
    pub resolved: Option<flume::Receiver<Result<ResolvedPromptInputs, String>>>,
    pub ready: Option<ResolvedPromptInputs>,
    pub context: Option<PromptContext>,
}

#[derive(Clone)]
pub struct ResolvedPromptInputs {
    pub slots: Arc<ResolvedSlots>,
    pub slots_error: Option<String>,
    pub mcp_messages: Option<Vec<Message>>,
}

/// The settings captured at the start of a run.
#[derive(Clone)]
pub struct RunSettings {
    pub provider: Arc<dyn Provider>,
    pub model: Model,
    pub fast: bool,
    pub workflow: bool,
    pub thinking: ThinkingConfig,
}

#[derive(Clone)]
pub struct AgentParams {
    pub agent_id: AgentId,
    pub provider: Arc<dyn Provider>,
    pub model: Model,
    pub config: AgentConfig,
    pub tool_output_lines: ToolOutputLines,
    pub permissions: Arc<PermissionManager>,
    pub session_id: Option<SessionRef>,
    pub mailbox: Option<SessionMailbox>,
    pub timeouts: Timeouts,
    pub file_tracker: Arc<FileReadTracker>,
    pub prompt_slots: Arc<ResolvedSlots>,
    pub root_context: Option<Arc<RootContext>>,
    pub modes: Arc<ModeRegistry>,
    pub subagent_cancels: Arc<CancelMap<String>>,
    pub registry: Arc<ToolRegistry>,
    pub audience: ToolAudience,
    pub question_mode: QuestionMode,
    pub interactive_reauth: bool,
    pub model_policy: Arc<ModelPolicy>,
    pub providers: Arc<ProviderRegistry>,
    /// Same-process per-path mutation locks, cloned from the parent context
    /// for subagents so concurrent same-path mutations stay serialized.
    pub file_write_locks: Arc<FileWriteLocks>,
    /// One store per session, cloned into subagents so they share its lock
    /// and quota.
    pub offload: Option<Arc<OffloadStore>>,
    pub managed_turn: Option<CurrentManagedTurn>,
}

pub struct AgentRunParams<'h> {
    pub history: ActorHistory<'h>,
    pub system: String,
    pub event_tx: EventSender,
    pub tools: RequestTools,
}
