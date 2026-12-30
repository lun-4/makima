use crate::sessions::StoredRule;
use imbl::{OrdMap, OrdSet};
use makima_domain::id::{AgentId, MakimaId, TurnId};
use makima_domain::{ModelId, ModelSelectionPatch, StoredThinking, StoredTokenUsage};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    path::PathBuf,
    sync::Arc,
};
use thiserror::Error;

pub const MAX_STORED_TURN_RESULTS: usize = 128;
pub const MAX_PLUGIN_VALUE_DEPTH: usize = 64;
pub const MAX_PLUGIN_VALUE_BYTES: usize = 256 * 1024;
pub const MAX_INLINE_TURN_RESULT_BYTES: usize = 64 * 1024;
const FNV_OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;
const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StoredStateRecord {
    pub seq: u64,
    pub agent: Option<AgentId>,
    pub generation: u64,
    pub change: StateChange,
}

impl StoredStateRecord {
    /// The policy generation this record shows in use, which `generation` is
    /// only for some changes: history records hold the history epoch there.
    fn policy_generation(&self) -> Option<u64> {
        match &self.change {
            StateChange::TurnInput {
                policy_generation: Some(generation),
                ..
            } => Some(*generation),
            StateChange::Config(_) => Some(self.generation),
            change => change.admitted_turn().map(|_| self.generation),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum StateChange {
    InputHold {
        held: bool,
        /// The hold keeps every origin waiting, not only the user's: after a
        /// stop, or a child's unstarted turns held by a restart with
        /// continuation off.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        every_origin: bool,
    },
    Preamble {
        id: MakimaId,
        message: String,
    },
    Admitted {
        turn: TurnId,
        origin: StoredTurnOrigin,
    },
    TurnInput {
        turn: TurnId,
        input: Option<Value>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        promoted: Option<MakimaId>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        preambles: Vec<MakimaId>,
        /// The last history message before the turn's input, so a message can
        /// be traced back to the turn that produced it.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        after_message: Option<MakimaId>,
        /// The policy generation the turn runs under from this input on. It
        /// can be newer than the one it was admitted at, and changes when a
        /// turn continues after a restart. The record's own `generation` is
        /// the history epoch.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        policy_generation: Option<u64>,
    },
    JoinedInput {
        turn: TurnId,
        id: MakimaId,
        input: Option<StoredJoinedInput>,
    },
    Config(StoredAgentConfig),
    Rules {
        rules: Vec<StoredRule>,
        yolo: Option<bool>,
    },
    #[serde(rename = "context")]
    Context {
        #[serde(rename = "source")]
        source: String,
        #[serde(rename = "hash")]
        hash: String,
        #[serde(rename = "content")]
        content: String,
    },
    Plugin {
        key: String,
        version: u32,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "plugin_value"
        )]
        value: Option<Value>,
    },
    Turn {
        turn: TurnId,
        result: StoredTurnResult,
    },
    Delivery {
        id: (AgentId, TurnId),
        op: StoredDeliveryOp,
    },
    Compaction {
        epoch: u64,
        /// Why the history was replaced; absent on records written before
        /// plugins could replace history, which were all compactions.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
    CompactQueued {
        id: MakimaId,
        instructions: Option<String>,
    },
    CompactSettled {
        id: MakimaId,
    },
    /// A tool call the agent moved to the background.
    BackgroundCall {
        id: MakimaId,
        #[serde(flatten)]
        op: StoredCallOp,
    },
}

impl StateChange {
    /// The turn this record admits. A turn that consumes preambles is admitted
    /// by its input record alone.
    pub fn admitted_turn(&self) -> Option<TurnId> {
        match self {
            Self::Admitted { turn, .. } => Some(*turn),
            Self::TurnInput {
                turn,
                input: Some(_),
                preambles,
                ..
            } if !preambles.is_empty() => Some(*turn),
            _ => None,
        }
    }
}

fn plugin_value<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<Value>, D::Error> {
    Value::deserialize(deserializer).map(Some)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredAgentConfig {
    pub cwd: String,
    pub model: ModelId,
    pub thinking: Option<StoredThinking>,
    pub fast: bool,
    pub workflow: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compaction: Option<String>,
    pub mode: StoredModeSnapshot,
    #[serde(flatten)]
    pub options: StoredOptions,
}

/// Session option values, and the model fast mode waits on: the user asked
/// for fast while that model's support was still unknown.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredOptions {
    #[serde(rename = "options")]
    pub values: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_fast_model: Option<ModelId>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredModeSnapshot {
    pub id: String,
    pub label: String,
    pub system_prompt: Option<String>,
    pub restrict_write_to: Option<PathBuf>,
    pub tools: Option<Vec<String>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StoredAgentLifecycle {
    Open,
    Closed,
    Retired,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StoredAgentRecord {
    pub id: AgentId,
    pub parent: Option<AgentId>,
    pub depth: u32,
    pub transcript_key: String,
    pub lifecycle: StoredAgentLifecycle,
    pub ancestry_unknown: bool,
    pub label: Option<String>,
    pub spawned_by_tool_use_id: Option<String>,
    pub spec: Option<StoredAgentSpec>,
    pub restorable: Result<(), String>,
    pub usage: StoredTokenUsage,
    pub created_seq: u64,
    pub updated_seq: u64,
    pub legacy: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StoredAgentSpec {
    pub model: ModelSelectionPatch,
    pub system: String,
    /// `system` is the whole system prompt rather than an addition to the
    /// mode prompt.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub replace_system: bool,
    pub tools: Vec<Value>,
    pub audience: String,
    pub mcp: bool,
    pub output_schema: Option<Value>,
    pub name: Option<String>,
    pub silent: bool,
    pub auto_deliver: bool,
    pub inherit_provider: bool,
    pub mode_ceiling: StoredModeCeiling,
    pub plugin: Option<String>,
    /// A fork's frozen request inputs: `system` is the exact system prompt and
    /// each schema keeps the descriptor reactivation resolves it by.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fork: Option<StoredForkInputs>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StoredForkInputs {
    pub tools: Vec<StoredForkTool>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StoredForkTool {
    pub schema: Value,
    pub descriptor: StoredToolDescriptor,
}

/// Where a published tool schema was routed, enough to find its current
/// registration again. Never a live binding.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredToolDescriptor {
    pub route: StoredToolRoute,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mcp_server: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attachment: Option<MakimaId>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StoredToolRoute {
    Local,
    Native,
    Mcp,
    ToolSearch,
    Attachment,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredModeCeiling {
    pub restrict_write_to: Option<PathBuf>,
    pub tools: Option<Vec<String>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ParentLink {
    pub session: MakimaId,
    pub message: Option<MakimaId>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StoredTurnOrigin {
    Internal,
    User,
    Plugin,
}

impl StoredTurnOrigin {
    /// Whether a restart with continuation off holds an unstarted turn from
    /// this origin. A child gets every turn from outside, so all of them
    /// wait; the root's wait only when the user sent them.
    pub fn waits_on_input_hold(&self, child: bool) -> bool {
        child || *self == Self::User
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredTurnProvenance {
    pub origin: StoredTurnOrigin,
    pub plugin: Option<String>,
    pub plugin_generation: Option<u64>,
    pub source_agent: Option<AgentId>,
    pub source_turn: Option<TurnId>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredOffloadRef {
    pub session: MakimaId,
    pub path: PathBuf,
    pub bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "storage", content = "value", rename_all = "snake_case")]
pub enum StoredPayload<T> {
    Inline(T),
    Offloaded(StoredOffloadRef),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StoredTurnResult {
    pub outcome: StoredTurnOutcome,
    pub text: StoredPayload<String>,
    pub output: StoredPayload<Vec<Value>>,
    pub provenance: StoredTurnProvenance,
    pub duration_ms: u64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub background_calls: Vec<StoredCall>,
}

/// Whether a turn ran, from what its result keeps. A turn that ran has a
/// duration of at least 1 ms. Without one, a cancelled turn had not started,
/// unless a restart interrupted it. A failure counts as a run: a restart also
/// fails turns that did run.
pub fn turn_ran(duration_ms: u64, cancelled: Option<&StoredCancellationReason>) -> bool {
    duration_ms > 0
        || matches!(
            cancelled,
            None | Some(StoredCancellationReason::Interrupted)
        )
}

impl StoredTurnResult {
    fn ran(&self) -> bool {
        let cancelled = match &self.outcome.status {
            StoredTurnStatus::Cancelled { reason } => Some(reason),
            _ => None,
        };
        turn_ran(self.duration_ms, cancelled)
    }
}

fn last_run(results: &VecDeque<(TurnId, StoredTurnResult)>) -> Option<&(TurnId, StoredTurnResult)> {
    results.iter().rfind(|(_, result)| result.ran())
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StoredTurnOutcome {
    pub agent_id: AgentId,
    pub turn_id: TurnId,
    pub usage: StoredTokenUsage,
    pub num_turns: u32,
    pub cost: Option<f64>,
    pub list_cost: Option<f64>,
    pub context_size: u32,
    pub context_window: u32,
    /// Set when `context_size` is the provider's measurement of the request
    /// behind the turn's final reply.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub measured_tip: Option<MeasuredTip>,
    /// The last message of the turn's last request, which a resend sends
    /// again.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_end: Option<MakimaId>,
    #[serde(flatten)]
    pub status: StoredTurnStatus,
}

/// Where a history ended. Process-local epochs do not survive a restart, so
/// the tip is built from the durable message ids: a replacement mints new
/// ids and an edit mints one for each changed message, which changes
/// `digest` even when the count and the last id stay.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct HistoryTip {
    pub len: usize,
    pub message_id: MakimaId,
    pub digest: u64,
}

impl HistoryTip {
    /// The tip of a history whose messages have {ids}; `None` when empty.
    pub fn of(ids: &[MakimaId]) -> Option<Self> {
        let message_id = *ids.last()?;
        Some(Self {
            len: ids.len(),
            message_id,
            digest: stable_digest(ids.iter().flat_map(MakimaId::as_bytes)),
        })
    }
}

/// A digest that stays the same across runs, for what a store keeps.
pub fn stable_digest<'a>(bytes: impl IntoIterator<Item = &'a u8>) -> u64 {
    bytes.into_iter().fold(FNV_OFFSET_BASIS, |hash, &byte| {
        (hash ^ u64::from(byte)).wrapping_mul(FNV_PRIME)
    })
}

/// What a provider measured: the messages its request carried, and a
/// fingerprint of the rest of that request (model, system prompt, tools and
/// options), which a measurement is only reused under.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct MeasuredTip {
    #[serde(flatten)]
    pub tip: HistoryTip,
    #[serde(default)]
    pub request: u64,
}

/// A provider-measured context size: the request ending at `tip` and sent
/// with the inputs `request` fingerprints.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ContextMeasurement {
    pub tip: HistoryTip,
    pub request: u64,
    pub context_size: u32,
}

impl ContextMeasurement {
    pub fn measured(&self) -> MeasuredTip {
        MeasuredTip {
            tip: self.tip,
            request: self.request,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum StoredTurnStatus {
    Completed { reason: StoredDoneReason },
    Failed { failure: StoredTurnFailure },
    Cancelled { reason: StoredCancellationReason },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StoredDoneReason {
    EndTurn,
    MaxTokens,
    MaxTurns,
    Compact,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StoredCancellationReason {
    User,
    Closed,
    Shutdown,
    Interrupted,
    Withdrawn,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StoredTurnFailureKind {
    Provider,
    Authentication,
    Timeout,
    Tool,
    Transport,
    InvalidResponse,
    Internal,
    Compaction,
    ContextOverflow,
    Aborted,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredTurnFailure {
    pub kind: StoredTurnFailureKind,
    pub diagnostic: String,
    pub user_message: String,
    pub retryable: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StoredDelivery {
    pub label: Option<String>,
    pub result: StoredTurnResult,
    #[serde(default)]
    pub held: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preview_bytes: Option<usize>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "op", content = "delivery", rename_all = "snake_case")]
pub enum StoredDeliveryOp {
    Queued(Box<StoredDelivery>),
    Consumed,
    Withdrawn,
    Dropped,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum StoredCallOp {
    Moved {
        call: StoredCall,
    },
    Finished {
        result: StoredCallResult,
    },
    /// The main agent learned that the agent holds the result, which nothing
    /// would wake it for after a restart.
    Noted,
    Delivered,
    Dropped,
}

impl StoredCallOp {
    /// The end of a call that Makima stopped.
    pub fn interrupted() -> Self {
        Self::Finished {
            result: StoredCallResult {
                status: StoredCallStatus::Interrupted,
                text: String::new(),
            },
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredCall {
    /// The provider's id, which can repeat between calls.
    pub tool_use_id: String,
    pub tool: String,
    pub summary: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredCallResult {
    pub status: StoredCallStatus,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub text: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StoredCallStatus {
    Finished,
    Failed,
    /// The call panicked before it could report a result.
    Lost,
    /// Makima stopped while the call ran.
    Interrupted,
}

/// A background call whose agent has not received the result yet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredBackgroundCall {
    pub call: StoredCall,
    /// The result and its sequence, once the call ended.
    pub result: Option<(u64, StoredCallResult)>,
    pub noted: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredContext {
    pub hash: String,
    pub content: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct StoredPluginValue {
    pub revision: u64,
    pub version: u32,
    pub value: Option<Value>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StoredJoinedInput {
    pub input: Value,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct StoredScopeState {
    pub input_held: bool,
    /// The hold keeps every origin waiting, see `StateChange::InputHold`.
    pub hold_every_origin: bool,
    pub preambles: Vec<(MakimaId, String)>,
    /// The highest policy generation any config was recorded at, or any turn
    /// was admitted at or ran under. An unchanged config writes no record, so
    /// turns can run past `config`'s own generation, and a restored agent
    /// must not reuse theirs.
    pub generation: u64,
    pub config: Option<StoredAgentConfig>,
    pub rules: Vec<StoredRule>,
    pub yolo: Option<bool>,
    pub context: BTreeMap<String, StoredContext>,
    pub plugins: BTreeMap<String, StoredPluginValue>,
    pub admitted: BTreeMap<TurnId, StoredTurnOrigin>,
    pub turn_inputs: BTreeMap<TurnId, Value>,
    pub joined_inputs: BTreeMap<TurnId, BTreeMap<MakimaId, StoredJoinedInput>>,
    /// The turns in {turn_inputs} whose first message was removed, with the
    /// joined message that took its place.
    pub promoted_inputs: BTreeMap<TurnId, MakimaId>,
    pub results: VecDeque<(TurnId, StoredTurnResult)>,
    pub deliveries: BTreeMap<(AgentId, TurnId), StoredDeliveryOp>,
    pub compacts: BTreeMap<MakimaId, Option<String>>,
    pub background_calls: BTreeMap<MakimaId, StoredBackgroundCall>,
    /// The agent's last measured context size. Unlike `results` it is never
    /// evicted, so a long-lived agent keeps it.
    pub last_measurement: Option<ContextMeasurement>,
}

impl StoredScopeState {
    /// The last turn that ran, and its result.
    pub fn last_run(&self) -> Option<&(TurnId, StoredTurnResult)> {
        last_run(&self.results)
    }

    /// The turn admitted last of those that others know of: that ran, or that
    /// they sent. A cancelled wait can end before an earlier turn does.
    pub fn last_known_turn(&self) -> Option<TurnId> {
        self.results
            .iter()
            .filter(|(_, result)| {
                result.ran() || result.provenance.origin != StoredTurnOrigin::User
            })
            .map(|(turn, _)| *turn)
            .max()
    }

    pub fn holds_input(&self, origin: &StoredTurnOrigin) -> bool {
        self.input_held && (self.hold_every_origin || *origin == StoredTurnOrigin::User)
    }

    /// Whether the user stopped {turn} while it ran, and its end is not in the
    /// log. A stop holds every turn that waits, and nothing starts under that
    /// hold, so one without waiting input was running before.
    pub fn was_stopped(&self, turn: &TurnId) -> bool {
        self.input_held && self.hold_every_origin && !self.turn_inputs.contains_key(turn)
    }

    pub fn has_stopped_turn(&self) -> bool {
        self.admitted.keys().any(|turn| self.was_stopped(turn))
    }

    /// Admits the messages again that joined {turn}, which ends before it took
    /// them. They become a turn that is held for the user. The log does not
    /// say who sent them, so this is for the main agent only: the parent of a
    /// subagent hears that the turn failed and can send its message again.
    pub fn hold_joined_input(&self, turn: &TurnId) -> Vec<StateChange> {
        let promoted = self.promoted_inputs.get(turn);
        let joined = self.joined_inputs.get(turn).into_iter().flatten();
        let mut messages = promoted
            .zip(self.turn_inputs.get(turn))
            .into_iter()
            .chain(joined.map(|(id, joined)| (id, &joined.input)));
        let Some((&first, input)) = messages.next() else {
            return Vec::new();
        };
        let turn = TurnId::of_message(first);
        let start = [
            StateChange::Admitted {
                turn,
                origin: StoredTurnOrigin::User,
            },
            StateChange::TurnInput {
                turn,
                input: Some(input.clone()),
                promoted: None,
                preambles: Vec::new(),
                after_message: None,
                policy_generation: None,
            },
        ];
        let joined = messages.map(|(&id, input)| StateChange::JoinedInput {
            turn,
            id,
            input: Some(StoredJoinedInput {
                input: input.clone(),
            }),
        });
        // A stop held more than this, and that stays so.
        let hold = StateChange::InputHold {
            held: true,
            every_origin: self.hold_every_origin,
        };
        start.into_iter().chain(joined).chain([hold]).collect()
    }

    /// Whether a restored agent has any queued work, including input held
    /// for the user, which a live actor must own so it can be cancelled.
    pub fn has_restorable_work(&self) -> bool {
        !self.compacts.is_empty() || !self.admitted.is_empty()
    }

    /// Whether restoring this scope has work to run without waiting for the user.
    pub fn has_pending_continuation(&self) -> bool {
        !self.compacts.is_empty()
            || self
                .admitted
                .values()
                .any(|origin| !self.holds_input(origin))
    }
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct SessionStateView {
    pub agents: BTreeMap<AgentId, StoredAgentRecord>,
    pub scopes: BTreeMap<Option<AgentId>, StoredScopeState>,
    pub compactions: BTreeMap<AgentId, (u64, u64)>,
}

#[derive(Debug, Clone, Default)]
pub struct SessionStateReducer {
    pub agents: OrdMap<AgentId, Arc<StoredAgentRecord>>,
    scopes: OrdMap<Option<AgentId>, ReducedScope>,
    compactions: OrdMap<AgentId, (u64, u64)>,
    state_sequences: OrdSet<u64>,
    agent_sequences: OrdSet<u64>,
}

#[derive(Debug, Clone, Default)]
struct ReducedScope {
    input_held: bool,
    hold_every_origin: bool,
    preambles: Arc<Vec<(MakimaId, String)>>,
    generation: u64,
    config: Option<Arc<StoredAgentConfig>>,
    rules: Arc<Vec<StoredRule>>,
    yolo: Option<bool>,
    context: OrdMap<String, Arc<StoredContext>>,
    plugins: OrdMap<String, Arc<StoredPluginValue>>,
    admitted: OrdMap<TurnId, Arc<StoredTurnOrigin>>,
    turn_inputs: OrdMap<TurnId, Arc<Value>>,
    joined_inputs: OrdMap<TurnId, Arc<BTreeMap<MakimaId, Arc<StoredJoinedInput>>>>,
    promoted_inputs: OrdMap<TurnId, MakimaId>,
    results: Arc<VecDeque<(TurnId, StoredTurnResult)>>,
    deliveries: OrdMap<(AgentId, TurnId), Arc<StoredDeliveryOp>>,
    delivery_sequences: OrdMap<(AgentId, TurnId), u64>,
    compacts: OrdMap<MakimaId, Arc<Option<String>>>,
    background_calls: OrdMap<MakimaId, Arc<StoredBackgroundCall>>,
    last_measurement: Option<ContextMeasurement>,
}

impl ReducedScope {
    fn remove_joined_input(&mut self, turn: &TurnId, id: &MakimaId) {
        if let Some(inputs) = self.joined_inputs.get_mut(turn) {
            Arc::make_mut(inputs).remove(id);
            if inputs.is_empty() {
                self.joined_inputs.remove(turn);
            }
        }
    }

    fn materialize(&self) -> StoredScopeState {
        StoredScopeState {
            input_held: self.input_held,
            hold_every_origin: self.hold_every_origin,
            preambles: self.preambles.as_ref().clone(),
            generation: self.generation,
            config: self.config.as_deref().cloned(),
            rules: self.rules.as_ref().clone(),
            yolo: self.yolo,
            context: self
                .context
                .iter()
                .map(|(key, value)| (key.clone(), value.as_ref().clone()))
                .collect(),
            plugins: self
                .plugins
                .iter()
                .map(|(key, value)| (key.clone(), value.as_ref().clone()))
                .collect(),
            admitted: self
                .admitted
                .iter()
                .map(|(key, value)| (*key, value.as_ref().clone()))
                .collect(),
            turn_inputs: self
                .turn_inputs
                .iter()
                .map(|(turn, input)| (*turn, input.as_ref().clone()))
                .collect(),
            joined_inputs: self
                .joined_inputs
                .iter()
                .map(|(turn, inputs)| {
                    (
                        *turn,
                        inputs
                            .iter()
                            .map(|(id, input)| (*id, input.as_ref().clone()))
                            .collect(),
                    )
                })
                .collect(),
            promoted_inputs: self
                .promoted_inputs
                .iter()
                .map(|(turn, id)| (*turn, *id))
                .collect(),
            results: self.results.as_ref().clone(),
            deliveries: self
                .deliveries
                .iter()
                .map(|(key, value)| (*key, value.as_ref().clone()))
                .collect(),
            compacts: self
                .compacts
                .iter()
                .map(|(id, instructions)| (*id, instructions.as_ref().clone()))
                .collect(),
            background_calls: self
                .background_calls
                .iter()
                .map(|(id, call)| (*id, call.as_ref().clone()))
                .collect(),
            last_measurement: self.last_measurement,
        }
    }
}

impl SessionStateReducer {
    pub fn from_ordered(
        state: &[StoredStateRecord],
        revisions: &[(u64, StoredAgentRecord)],
    ) -> Result<Self, StateFoldError> {
        Self::validate_structure(state, revisions)?;
        let mut reducer = Self::default();
        for (seq, agent) in revisions {
            reducer.apply_agent(*seq, agent)?;
        }
        for record in state {
            reducer.apply_record(record)?;
        }
        Ok(reducer)
    }

    pub fn validate_structure(
        state: &[StoredStateRecord],
        revisions: &[(u64, StoredAgentRecord)],
    ) -> Result<(), StateFoldError> {
        validate_sequence("state", state.iter().map(|record| record.seq))?;
        validate_sequence("agent", revisions.iter().map(|(seq, _)| *seq))?;
        let state_sequences: BTreeSet<_> = state.iter().map(|record| record.seq).collect();
        for (seq, agent) in revisions {
            if state_sequences.contains(seq) {
                return Err(StateFoldError::DuplicateSequence { seq: *seq });
            }
            if agent.updated_seq != *seq || agent.created_seq > agent.updated_seq {
                return Err(StateFoldError::InvalidAgentRevision { seq: *seq });
            }
        }
        Ok(())
    }

    pub fn materialize(&self) -> SessionStateView {
        SessionStateView {
            agents: self
                .agents
                .iter()
                .map(|(key, value)| (*key, value.as_ref().clone()))
                .collect(),
            scopes: self
                .scopes
                .iter()
                .map(|(key, value)| (*key, value.materialize()))
                .collect(),
            compactions: self
                .compactions
                .iter()
                .map(|(key, value)| (*key, *value))
                .collect(),
        }
    }

    pub fn plugin(&self, agent: Option<AgentId>, key: &str) -> Option<&StoredPluginValue> {
        self.scopes.get(&agent)?.plugins.get(key).map(Arc::as_ref)
    }

    pub fn deliveries(
        &self,
        parent: AgentId,
    ) -> impl Iterator<Item = ((AgentId, TurnId), &StoredDeliveryOp, u64)> {
        self.scopes
            .get(&Some(parent))
            .into_iter()
            .flat_map(|scope| {
                scope.deliveries.iter().map(|(id, op)| {
                    (
                        *id,
                        op.as_ref(),
                        scope.delivery_sequences.get(id).copied().unwrap_or(0),
                    )
                })
            })
    }

    pub fn delivery(&self, parent: AgentId, id: (AgentId, TurnId)) -> Option<&StoredDeliveryOp> {
        self.scopes
            .get(&Some(parent))?
            .deliveries
            .get(&id)
            .map(Arc::as_ref)
    }

    pub fn background_calls(
        &self,
        agent: AgentId,
    ) -> impl Iterator<Item = (MakimaId, &StoredBackgroundCall)> {
        self.scopes
            .get(&Some(agent))
            .into_iter()
            .flat_map(|scope| &scope.background_calls)
            .map(|(id, call)| (*id, call.as_ref()))
    }

    pub fn result(&self, agent: AgentId, turn: TurnId) -> Option<&StoredTurnResult> {
        self.scopes
            .get(&Some(agent))?
            .results
            .iter()
            .find(|(id, _)| *id == turn)
            .map(|(_, result)| result)
    }

    pub fn last_run(&self, agent: AgentId) -> Option<&(TurnId, StoredTurnResult)> {
        last_run(&self.scopes.get(&Some(agent))?.results)
    }

    pub fn apply_agent(
        &mut self,
        seq: u64,
        agent: &StoredAgentRecord,
    ) -> Result<(), StateFoldError> {
        if self.state_sequences.contains(&seq) || self.agent_sequences.contains(&seq) {
            return Err(StateFoldError::DuplicateSequence { seq });
        }
        if agent.updated_seq != seq || agent.created_seq > agent.updated_seq {
            return Err(StateFoldError::InvalidAgentRevision { seq });
        }
        self.agent_sequences.insert(seq);
        self.agents.insert(agent.id, Arc::new(agent.clone()));
        Ok(())
    }

    pub fn apply_record(&mut self, record: &StoredStateRecord) -> Result<(), StateFoldError> {
        let seq = record.seq;
        if self.state_sequences.contains(&seq) || self.agent_sequences.contains(&seq) {
            return Err(StateFoldError::DuplicateSequence { seq });
        }
        validate_record(record)?;
        let mut candidate = self.clone();
        candidate.apply_change(record)?;
        candidate.state_sequences.insert(seq);
        *self = candidate;
        Ok(())
    }

    fn apply_change(&mut self, record: &StoredStateRecord) -> Result<(), StateFoldError> {
        let seq = record.seq;
        let mut scope = self.scopes.get(&record.agent).cloned().unwrap_or_default();
        if let Some(generation) = record.policy_generation() {
            scope.generation = scope.generation.max(generation);
        }
        match &record.change {
            StateChange::InputHold { held, every_origin } => {
                scope.input_held = *held;
                scope.hold_every_origin = *held && *every_origin;
            }
            StateChange::Preamble { id, message } => {
                // A removed message returns the preambles it took, which are
                // older than those recorded in the meantime.
                let preambles = Arc::make_mut(&mut scope.preambles);
                let at = preambles.partition_point(|(other, _)| other < id);
                preambles.insert(at, (*id, message.clone()));
            }
            StateChange::Admitted { turn, origin } => {
                if !scope.results.iter().any(|(id, _)| id == turn) {
                    scope.admitted.insert(*turn, Arc::new(origin.clone()));
                }
            }
            StateChange::TurnInput {
                turn,
                input,
                promoted,
                preambles,
                ..
            } => {
                if !preambles.is_empty() {
                    Arc::make_mut(&mut scope.preambles).retain(|(id, _)| !preambles.contains(id));
                    scope.input_held = false;
                    scope.hold_every_origin = false;
                }
                if let Some(id) = promoted {
                    scope.remove_joined_input(turn, id);
                    scope.promoted_inputs.insert(*turn, *id);
                }
                if let Some(input) = input {
                    if !scope.results.iter().any(|(id, _)| id == turn) {
                        if !preambles.is_empty() {
                            scope
                                .admitted
                                .insert(*turn, Arc::new(StoredTurnOrigin::User));
                        }
                        scope.turn_inputs.insert(*turn, Arc::new(input.clone()));
                    }
                } else {
                    scope.turn_inputs.remove(turn);
                    scope.promoted_inputs.remove(turn);
                }
            }
            StateChange::JoinedInput { turn, id, input } => {
                if let Some(input) = input {
                    if scope.admitted.contains_key(turn) {
                        Arc::make_mut(scope.joined_inputs.entry(*turn).or_default())
                            .insert(*id, Arc::new(input.clone()));
                    }
                } else {
                    scope.remove_joined_input(turn, id);
                }
            }
            StateChange::Config(config) => {
                scope.config = Some(Arc::new(config.clone()));
            }
            StateChange::Rules { rules, yolo } => {
                scope.rules = Arc::new(rules.clone());
                scope.yolo = *yolo;
            }
            StateChange::Context {
                source,
                hash,
                content,
            } => {
                scope.context.insert(
                    source.clone(),
                    Arc::new(StoredContext {
                        hash: hash.clone(),
                        content: content.clone(),
                    }),
                );
            }
            StateChange::Plugin {
                key,
                version,
                value,
            } => {
                scope.plugins.insert(
                    key.clone(),
                    Arc::new(StoredPluginValue {
                        revision: seq,
                        version: *version,
                        value: value.clone(),
                    }),
                );
            }
            StateChange::Turn { turn, result } => {
                scope.admitted.remove(turn);
                scope.turn_inputs.remove(turn);
                scope.promoted_inputs.remove(turn);
                scope.joined_inputs.remove(turn);
                let results = Arc::make_mut(&mut scope.results);
                results.retain(|(id, _)| id != turn);
                results.push_back((*turn, result.clone()));
                if results.len() > MAX_STORED_TURN_RESULTS {
                    results.pop_front();
                }
                if let Some(measured) = result.outcome.measured_tip {
                    scope.last_measurement = Some(ContextMeasurement {
                        tip: measured.tip,
                        request: measured.request,
                        context_size: result.outcome.context_size,
                    });
                }
            }
            StateChange::Delivery { id, op } => {
                scope.delivery_sequences.insert(*id, seq);
                if !scope.deliveries.get(id).is_some_and(|previous| {
                    !matches!(previous.as_ref(), StoredDeliveryOp::Queued(_))
                }) {
                    scope.deliveries.insert(*id, Arc::new(op.clone()));
                }
            }
            StateChange::Compaction { epoch, .. } => {
                let agent = record
                    .agent
                    .ok_or(StateFoldError::MissingCompactionAgent { seq })?;
                self.compactions.insert(agent, (seq, *epoch));
            }
            StateChange::CompactQueued { id, instructions } => {
                scope.compacts.insert(*id, Arc::new(instructions.clone()));
            }
            StateChange::CompactSettled { id } => {
                scope.compacts.remove(id);
            }
            StateChange::BackgroundCall { id, op } => match op {
                StoredCallOp::Moved { call } => {
                    scope.background_calls.insert(
                        *id,
                        Arc::new(StoredBackgroundCall {
                            call: call.clone(),
                            result: None,
                            noted: false,
                        }),
                    );
                }
                StoredCallOp::Finished { result } => {
                    if let Some(call) = scope.background_calls.get_mut(id) {
                        Arc::make_mut(call)
                            .result
                            .get_or_insert_with(|| (seq, result.clone()));
                    }
                }
                StoredCallOp::Noted => {
                    if let Some(call) = scope.background_calls.get_mut(id) {
                        Arc::make_mut(call).noted = true;
                    }
                }
                StoredCallOp::Delivered | StoredCallOp::Dropped => {
                    scope.background_calls.remove(id);
                }
            },
        }
        self.scopes.insert(record.agent, scope);
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum StateFoldError {
    #[error("{stream} sequence {seq} does not follow {previous}")]
    UnorderedSequence {
        stream: &'static str,
        previous: u64,
        seq: u64,
    },
    #[error("sequence {seq} is used by both a state and agent record")]
    DuplicateSequence { seq: u64 },
    #[error("agent revision at sequence {seq} has invalid creation/update sequences")]
    InvalidAgentRevision { seq: u64 },
    #[error("preamble at sequence {seq} requires an agent")]
    MissingPreambleAgent { seq: u64 },
    #[error("compaction at sequence {seq} requires an agent")]
    MissingCompactionAgent { seq: u64 },
    #[error("background call at sequence {seq} requires an agent")]
    MissingCallAgent { seq: u64 },
    #[error("turn result at sequence {seq} does not match its agent and turn identity")]
    TurnIdentityMismatch { seq: u64 },
    #[error("delivery at sequence {seq} does not match its result identity")]
    DeliveryIdentityMismatch { seq: u64 },
    #[error("plugin value at sequence {seq} exceeds depth {MAX_PLUGIN_VALUE_DEPTH}")]
    PluginDepth { seq: u64 },
    #[error("plugin value at sequence {seq} exceeds {MAX_PLUGIN_VALUE_BYTES} encoded bytes")]
    PluginSize { seq: u64 },
}

impl SessionStateView {
    pub fn is_child(&self, agent: AgentId) -> bool {
        self.agents
            .get(&agent)
            .is_some_and(|record| record.parent.is_some())
    }

    pub fn fold(
        state: &[StoredStateRecord],
        revisions: &[(u64, StoredAgentRecord)],
    ) -> Result<Self, StateFoldError> {
        Ok(SessionStateReducer::from_ordered(state, revisions)?.materialize())
    }

    /// The background calls that Makima interrupted and whose agents were not
    /// told yet.
    pub fn interrupted_calls(&self) -> usize {
        self.scopes
            .values()
            .flat_map(|scope| scope.background_calls.values())
            .filter_map(|call| call.result.as_ref())
            .filter(|(_, result)| result.status == StoredCallStatus::Interrupted)
            .count()
    }
}

pub fn validate_record(record: &StoredStateRecord) -> Result<(), StateFoldError> {
    let seq = record.seq;
    match &record.change {
        StateChange::Plugin {
            value: Some(value), ..
        } => validate_plugin_value(value, seq),
        StateChange::Turn { turn, result }
            if result.outcome.turn_id != *turn || record.agent != Some(result.outcome.agent_id) =>
        {
            Err(StateFoldError::TurnIdentityMismatch { seq })
        }
        StateChange::Delivery {
            id,
            op: StoredDeliveryOp::Queued(delivery),
        } if (
            delivery.result.outcome.agent_id,
            delivery.result.outcome.turn_id,
        ) != *id =>
        {
            Err(StateFoldError::DeliveryIdentityMismatch { seq })
        }
        StateChange::Preamble { .. } if record.agent.is_none() => {
            Err(StateFoldError::MissingPreambleAgent { seq })
        }
        StateChange::Compaction { .. }
        | StateChange::CompactQueued { .. }
        | StateChange::CompactSettled { .. }
            if record.agent.is_none() =>
        {
            Err(StateFoldError::MissingCompactionAgent { seq })
        }
        StateChange::BackgroundCall { .. } if record.agent.is_none() => {
            Err(StateFoldError::MissingCallAgent { seq })
        }
        _ => Ok(()),
    }
}

fn validate_sequence(
    stream: &'static str,
    seqs: impl Iterator<Item = u64>,
) -> Result<(), StateFoldError> {
    let mut previous = None;
    for seq in seqs {
        if let Some(previous) = previous
            && seq <= previous
        {
            return Err(StateFoldError::UnorderedSequence {
                stream,
                previous,
                seq,
            });
        }
        previous = Some(seq);
    }
    Ok(())
}

pub fn validate_plugin_value(value: &Value, seq: u64) -> Result<(), StateFoldError> {
    let mut pending = vec![(value, 0)];
    while let Some((value, depth)) = pending.pop() {
        if depth > MAX_PLUGIN_VALUE_DEPTH {
            return Err(StateFoldError::PluginDepth { seq });
        }
        match value {
            Value::Array(values) => pending.extend(values.iter().map(|value| (value, depth + 1))),
            Value::Object(values) => {
                pending.extend(values.values().map(|value| (value, depth + 1)))
            }
            _ => {}
        }
    }
    if serde_json::to_vec(value).map_or(true, |encoded| encoded.len() > MAX_PLUGIN_VALUE_BYTES) {
        return Err(StateFoldError::PluginSize { seq });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{
        ContextMeasurement, HistoryTip, MAX_PLUGIN_VALUE_BYTES, MAX_PLUGIN_VALUE_DEPTH,
        MAX_STORED_TURN_RESULTS, MeasuredTip, SessionStateView, StateChange, StateFoldError,
        StoredAgentConfig, StoredAgentRecord, StoredBackgroundCall, StoredCallResult,
        StoredCallStatus, StoredDelivery, StoredDeliveryOp, StoredJoinedInput, StoredScopeState,
        StoredStateRecord, StoredTurnResult,
    };
    use makima_domain::id::{AgentId, MakimaId, TurnId};
    use serde_json::{Value, json};
    use std::collections::BTreeMap;

    use test_case::test_case;

    /// Else opening a stopped thread would have the turns of plugins run.
    #[test_case(true ; "after_a_stop")]
    #[test_case(false ; "after_a_failed_turn")]
    fn a_message_that_joined_does_not_weaken_the_hold(hold_every_origin: bool) {
        let turn = TurnId::generate();
        let input = StoredJoinedInput { input: json!({}) };
        let scope = StoredScopeState {
            hold_every_origin,
            joined_inputs: [(turn, [(MakimaId::generate(), input)].into())].into(),
            ..StoredScopeState::default()
        };
        let hold = scope.hold_joined_input(&turn).pop();
        assert!(matches!(
            hold,
            Some(StateChange::InputHold { held: true, every_origin }) if every_origin == hold_every_origin
        ));
    }

    const SLOT: &str = "test.slot";
    fn config() -> Value {
        json!({"cwd":"/saved", "model":{"provider":"test", "id":"model"}, "thinking":{"kind":"off"},
            "fast":true, "workflow":false, "options":{"key":"value"},
            "mode":{"id":"custom", "label":"Custom", "system_prompt":"saved prompt",
                "restrict_write_to":"plan.md", "tools":[]}})
    }
    fn agent(id: AgentId, seq: u64) -> StoredAgentRecord {
        serde_json::from_value(json!({
            "id":id, "parent":null, "depth":0, "transcript_key":"root", "lifecycle":"open",
            "ancestry_unknown":false, "label":"Root", "spawned_by_tool_use_id":null,
            "restorable":{"Ok":null}, "usage":{}, "created_seq":seq, "updated_seq":seq,
            "legacy":false, "spec":{"model":{}, "system":"prompt", "tools":[{"name":"read"}],
                "audience":"general", "mcp":true, "output_schema":{"type":"string"},
                "name":"worker", "silent":false, "auto_deliver":true, "inherit_provider":false,
                "mode_ceiling":{"restrict_write_to":null,"tools":[]}, "plugin":"test"}
        }))
        .unwrap()
    }
    fn result(agent: AgentId, turn: TurnId) -> Value {
        json!({"outcome":{"agent_id":agent, "turn_id":turn, "usage":{"input":12,"output":3,"cache_creation":0,"cache_read":0},
                "num_turns":1, "cost":0.01, "list_cost":0.02, "context_size":20,
                "context_window":100, "status":"completed", "reason":"end_turn"},
            "text":{"storage":"inline","value":"done"},
            "output":{"storage":"inline","value":[{"ok":true}]},
            "provenance":{"origin":"plugin", "plugin":"test", "plugin_generation":2,
                "source_agent":agent, "source_turn":turn}, "duration_ms":7})
    }
    fn state(seq: u64, agent: Option<AgentId>, change: Value) -> StoredStateRecord {
        let record =
            serde_json::from_value(json!({"seq":seq,"agent":agent,"generation":1,"change":change}))
                .unwrap();
        assert_eq!(
            serde_json::from_slice::<StoredStateRecord>(&serde_json::to_vec(&record).unwrap())
                .unwrap(),
            record
        );
        record
    }
    fn fold(state: &[StoredStateRecord]) -> SessionStateView {
        SessionStateView::fold(state, &[]).unwrap()
    }

    #[test_case(json!({"kind":"admitted", "turn":TurnId::generate(), "origin":"user"}); "admission")]
    #[test_case(json!({"kind":"turn_input", "turn":TurnId::generate(), "input":{}, "preambles":[MakimaId::generate()]}); "admission_with_preambles")]
    fn scope_generation_covers_every_turn_and_never_rolls_back(admission: Value) {
        const CONFIG: u64 = 1;
        const ADMITTED: u64 = 3;
        const RAN: u64 = 4;
        const HISTORY_EPOCH: u64 = 9;
        let agent = AgentId::generate();
        let at = |seq, generation, change| StoredStateRecord {
            generation,
            ..state(seq, Some(agent), change)
        };
        let mut stored_config = config();
        stored_config["kind"] = json!("config");
        let old_anchor = json!({"kind":"turn_input", "turn":TurnId::generate(), "input":null});
        let mut anchor = old_anchor.clone();
        anchor["policy_generation"] = json!(RAN);
        let records = [
            at(1, CONFIG, stored_config.clone()),
            at(2, ADMITTED, admission),
            at(3, HISTORY_EPOCH, old_anchor),
            at(4, HISTORY_EPOCH, anchor),
            at(5, CONFIG, stored_config),
        ];
        let generations: Vec<_> = (1..=records.len())
            .map(|len| fold(&records[..len]).scopes[&Some(agent)].generation)
            .collect();
        assert_eq!(generations, [CONFIG, ADMITTED, ADMITTED, RAN, RAN]);
    }

    #[test_case(false; "consumed")]
    #[test_case(true; "terminal")]
    fn admitted_input_survives_roundtrip_until_consumed_or_terminal(terminal: bool) {
        let agent = AgentId::generate();
        let turn = TurnId::generate();
        let input = json!({"message":"queued input", "images":[], "preamble":[{"saved":"preamble"}],
            "prompt":{"qualified_name":"server.prompt", "arguments":{"key":"value"}}});
        let mut records = vec![
            state(
                1,
                Some(agent),
                json!({"kind":"admitted", "turn":turn, "origin":"user"}),
            ),
            state(
                2,
                Some(agent),
                json!({"kind":"turn_input", "turn":turn, "input":input}),
            ),
        ];
        assert_eq!(
            fold(&records).scopes[&Some(agent)].turn_inputs[&turn],
            input
        );
        records.push(state(
            3,
            Some(agent),
            if terminal {
                json!({"kind":"turn", "turn":turn, "result":result(agent, turn)})
            } else {
                json!({"kind":"turn_input", "turn":turn, "input":null})
            },
        ));
        let restored = fold(&records);
        let scope = &restored.scopes[&Some(agent)];
        assert!(scope.turn_inputs.is_empty());
        assert_eq!(scope.admitted.contains_key(&turn), !terminal);
    }

    #[test_case(Some(MakimaId::generate()) ; "anchored")]
    #[test_case(None ; "unanchored")]
    fn turn_input_anchor_round_trips_and_stays_off_the_wire_when_absent(
        after_message: Option<MakimaId>,
    ) {
        const RAN: u64 = 1;
        let policy_generation = after_message.map(|_| RAN);
        let change = StateChange::TurnInput {
            turn: TurnId::generate(),
            input: None,
            promoted: None,
            preambles: Vec::new(),
            after_message,
            policy_generation,
        };
        let encoded = serde_json::to_value(&change).unwrap();
        for field in ["after_message", "policy_generation"] {
            assert_eq!(encoded.get(field).is_some(), after_message.is_some());
        }
        assert_eq!(
            serde_json::from_value::<StateChange>(encoded).unwrap(),
            change
        );
    }

    #[test_case(false, Some("keep the API notes"); "pending_with_instructions")]
    #[test_case(false, None; "pending_without_instructions")]
    #[test_case(true, None; "settled")]
    fn queued_compact_survives_roundtrip_until_settled(settled: bool, instructions: Option<&str>) {
        let agent = AgentId::generate();
        let id = MakimaId::generate();
        let mut records = vec![state(
            1,
            Some(agent),
            json!({"kind":"compact_queued", "id":id, "instructions":instructions}),
        )];
        if settled {
            records.push(state(
                2,
                Some(agent),
                json!({"kind":"compact_settled", "id":id}),
            ));
        }
        let compacts = &fold(&records).scopes[&Some(agent)].compacts;
        if settled {
            assert!(compacts.is_empty());
        } else {
            assert_eq!(compacts[&id].as_deref(), instructions);
        }
    }

    #[test]
    fn queued_compact_requires_an_agent() {
        let record = state(
            1,
            None,
            json!({"kind":"compact_queued", "id":MakimaId::generate(), "instructions":null}),
        );
        assert_eq!(
            SessionStateView::fold(&[record], &[]),
            Err(StateFoldError::MissingCompactionAgent { seq: 1 })
        );
    }

    #[test_case("delivered")]
    #[test_case("dropped")]
    fn background_call_keeps_its_first_result_until_its_end(end: &str) {
        let agent = AgentId::generate();
        let [id, unknown] = [(); 2].map(|()| MakimaId::generate());
        let call = |seq, id: MakimaId, op: Value| {
            let mut change = json!({"kind":"background_call", "id":id});
            change
                .as_object_mut()
                .unwrap()
                .extend(op.as_object().unwrap().clone());
            state(seq, Some(agent), change)
        };
        let moved = json!({"tool_use_id":"call_1", "tool":"bash", "summary":"cargo test"});
        let mut records = vec![
            call(
                1,
                unknown,
                json!({"op":"finished", "result":{"status":"finished", "text":"early"}}),
            ),
            call(2, id, json!({"op":"moved", "call":moved})),
        ];
        let calls = |records: &[_]| fold(records).scopes[&Some(agent)].background_calls.clone();
        assert_eq!(calls(&records)[&id].result, None);

        records.push(call(
            3,
            id,
            json!({"op":"finished", "result":{"status":"failed", "text":"first"}}),
        ));
        records.push(call(
            4,
            id,
            json!({"op":"finished", "result":{"status":"interrupted"}}),
        ));
        let first = StoredCallResult {
            status: StoredCallStatus::Failed,
            text: "first".into(),
        };
        let mut expected = StoredBackgroundCall {
            call: serde_json::from_value(moved).unwrap(),
            result: Some((3, first)),
            noted: false,
        };
        assert_eq!(calls(&records), BTreeMap::from([(id, expected.clone())]));

        records.push(call(5, id, json!({"op":"noted"})));
        expected.noted = true;
        assert_eq!(calls(&records), BTreeMap::from([(id, expected)]));

        records.push(call(6, id, json!({"op":end})));
        assert!(calls(&records).is_empty());
    }

    #[test_case(false ; "released")]
    #[test_case(true ; "held_until_user_turn")]
    fn delivery_hold_survives_serde_and_fold(held: bool) {
        let agent = AgentId::generate();
        let turn = TurnId::generate();
        let mut delivery: StoredDelivery =
            serde_json::from_value(json!({"label":null,"result":result(agent, turn)})).unwrap();
        assert!(!delivery.held);
        delivery.held = held;
        let record = state(
            1,
            Some(agent),
            json!({"kind":"delivery", "id":[agent, turn],
            "op":{"op":"queued", "delivery":delivery}}),
        );
        let view = fold(&[record]);
        let StoredDeliveryOp::Queued(restored) =
            &view.scopes[&Some(agent)].deliveries[&(agent, turn)]
        else {
            panic!("queued delivery missing")
        };
        assert_eq!(restored.held, held);
    }

    #[test_case("consumed" ; "consumed")]
    #[test_case("withdrawn" ; "withdrawn")]
    #[test_case("dropped" ; "dropped")]
    fn compaction_preserves_other_scopes_and_tombstones(terminal: &str) {
        let root = AgentId::generate();
        let child = AgentId::generate();
        let turn = TurnId::generate();
        let queued = json!({"kind":"delivery","id":[child,turn],"op":{"op":"queued","delivery":{"label":null,"result":result(child,turn)}}});
        let records = [
            (
                None,
                json!({"kind":"rules","rules":[{"tool":"write","effect":"deny"}],"yolo":false}),
            ),
            (
                Some(child),
                json!({"kind":"context","source":"instructions","hash":"old","content":"old"}),
            ),
            (Some(root), queued.clone()),
            (
                Some(root),
                json!({"kind":"delivery","id":[child,turn],"op":{"op":terminal}}),
            ),
            (Some(root), json!({"kind":"compaction","epoch":2})),
            (Some(root), queued),
            (
                Some(child),
                json!({"kind":"context","source":"instructions","hash":"new","content":"new"}),
            ),
        ]
        .into_iter()
        .enumerate()
        .map(|(index, (agent, change))| state(index as u64 + 1, agent, change))
        .collect::<Vec<_>>();
        let view = fold(&records);
        assert_eq!(view.scopes[&None].rules.len(), 1);
        assert_eq!(view.scopes[&None].yolo, Some(false));
        assert_eq!(
            view.scopes[&Some(child)].context["instructions"].hash,
            "new"
        );
        assert_eq!(
            serde_json::to_value(&view.scopes[&Some(root)].deliveries[&(child, turn)]).unwrap(),
            json!({"op":terminal})
        );
        assert_eq!(view.compactions[&root], (5, 2));
    }

    #[test_case(None ; "deletion")]
    #[test_case(Some(Value::Null) ; "explicit_null")]
    #[test_case(Some(json!({"items":[1,true]})) ; "object")]
    fn plugin_null_deletion_and_scope(value: Option<Value>) {
        let root = AgentId::generate();
        let mut last = json!({"kind":"plugin","key":SLOT,"version":2});
        if let Some(value) = &value {
            last["value"] = value.clone();
        }
        let records = [
            state(
                1,
                None,
                json!({"kind":"plugin","key":SLOT,"version":1,"value":"session"}),
            ),
            state(
                2,
                Some(root),
                json!({"kind":"plugin","key":SLOT,"version":1,"value":"old"}),
            ),
            state(3, Some(root), last),
        ];
        let view = fold(&records);
        assert_eq!(
            view.scopes[&None].plugins[SLOT].value,
            Some(json!("session"))
        );
        let stored = &view.scopes[&Some(root)].plugins[SLOT];
        assert_eq!(stored.value, value);
        assert_eq!((stored.revision, stored.version), (3, 2));
    }

    #[test]
    fn turn_results_evict_by_commit_order_per_agent() {
        let root = AgentId::generate();
        let child = AgentId::generate();
        let child_turn = TurnId::generate();
        let mut records = vec![state(
            0,
            Some(child),
            json!({"kind":"turn","turn":child_turn,"result":result(child,child_turn)}),
        )];
        let turns: Vec<_> = (0..=MAX_STORED_TURN_RESULTS)
            .map(|_| TurnId::generate())
            .collect();
        for (index, turn) in turns.iter().enumerate() {
            records.push(state(
                index as u64 + 1,
                Some(root),
                json!({"kind":"turn","turn":turn,"result":result(root,*turn)}),
            ));
        }
        let view = fold(&records);
        let results = &view.scopes[&Some(root)].results;
        assert_eq!(results.len(), MAX_STORED_TURN_RESULTS);
        assert_eq!(results.front().unwrap().0, turns[1]);
        assert_eq!(
            view.scopes[&Some(child)].results.front().unwrap().0,
            child_turn
        );
    }

    /// Outcomes without a measurement leave it alone, and evicting the
    /// result that carried it does not drop it.
    #[test]
    fn last_measurement_survives_result_eviction() {
        const MEASURED: u32 = 170_000;
        const REQUEST: u64 = 7;
        let agent = AgentId::generate();
        let tip = HistoryTip::of(&[MakimaId::generate()]).unwrap();
        let measured_turn = TurnId::generate();
        let mut measured = result(agent, measured_turn);
        measured["outcome"]["measured_tip"] = json!(MeasuredTip {
            tip,
            request: REQUEST
        });
        measured["outcome"]["context_size"] = json!(MEASURED);
        let mut records = vec![state(
            0,
            Some(agent),
            json!({"kind":"turn","turn":measured_turn,"result":measured}),
        )];
        for seq in 1..=MAX_STORED_TURN_RESULTS as u64 {
            let turn = TurnId::generate();
            records.push(state(
                seq,
                Some(agent),
                json!({"kind":"turn","turn":turn,"result":result(agent, turn)}),
            ));
        }
        let scope = &fold(&records).scopes[&Some(agent)];
        assert!(scope.results.iter().all(|(turn, _)| *turn != measured_turn));
        assert_eq!(
            scope.last_measurement,
            Some(ContextMeasurement {
                tip,
                request: REQUEST,
                context_size: MEASURED
            })
        );
    }

    #[test_case(vec![2, 1] ; "decreasing")]
    #[test_case(vec![1, 1] ; "duplicate")]
    fn invalid_sequence_order_rejected(seqs: Vec<u64>) {
        let root = AgentId::generate();
        let records: Vec<_> = seqs
            .iter()
            .map(|seq| state(*seq, Some(root), json!({"kind":"compaction","epoch":2})))
            .collect();
        let revisions: Vec<_> = seqs.iter().map(|seq| (*seq, agent(root, *seq))).collect();
        for (stream, folded) in [
            ("state", SessionStateView::fold(&records, &[])),
            ("agent", SessionStateView::fold(&[], &revisions)),
        ] {
            let expected = StateFoldError::UnorderedSequence {
                stream,
                previous: seqs[0],
                seq: seqs[1],
            };
            assert_eq!(folded, Err(expected));
        }
    }

    #[test]
    fn invalid_records_return_typed_errors() {
        let root = AgentId::generate();
        let child = AgentId::generate();
        let turn = TurnId::generate();
        let cases = [
            (
                None,
                json!({"kind":"compaction","epoch":2}),
                StateFoldError::MissingCompactionAgent { seq: 1 },
            ),
            (
                None,
                json!({"kind":"background_call","id":MakimaId::generate(),"op":"delivered"}),
                StateFoldError::MissingCallAgent { seq: 1 },
            ),
            (
                Some(root),
                json!({"kind":"turn","turn":turn,"result":result(child,turn)}),
                StateFoldError::TurnIdentityMismatch { seq: 1 },
            ),
            (
                Some(root),
                json!({"kind":"delivery","id":[child,turn],"op":{"op":"queued","delivery":{"label":null,"result":result(root,turn)}}}),
                StateFoldError::DeliveryIdentityMismatch { seq: 1 },
            ),
        ];
        for (agent, change, error) in cases {
            let record = state(1, agent, change);
            assert_eq!(super::validate_record(&record), Err(error.clone()));
            assert_eq!(SessionStateView::fold(&[record], &[]), Err(error));
        }
        let records = [state(1, Some(root), json!({"kind":"compaction","epoch":2}))];
        assert_eq!(
            SessionStateView::fold(&records, &[(1, agent(root, 1))]),
            Err(StateFoldError::DuplicateSequence { seq: 1 })
        );
        let mut revision = agent(root, 2);
        revision.updated_seq = 1;
        for seq in [1, 2] {
            let expected = StateFoldError::InvalidAgentRevision { seq };
            assert_eq!(
                SessionStateView::fold(&[], &[(seq, revision.clone())]),
                Err(expected)
            );
        }
    }

    #[test_case(MAX_PLUGIN_VALUE_DEPTH, true, true ; "depth_limit")]
    #[test_case(MAX_PLUGIN_VALUE_DEPTH + 1, true, false ; "depth_over_limit")]
    #[test_case(MAX_PLUGIN_VALUE_BYTES - 2, false, true ; "encoded_byte_limit")]
    #[test_case(MAX_PLUGIN_VALUE_BYTES - 1, false, false ; "encoded_byte_over_limit")]
    fn plugin_limits(size: usize, depth: bool, accepted: bool) {
        let mut value = if depth {
            Value::Null
        } else {
            json!("x".repeat(size))
        };
        if depth {
            for _ in 0..size {
                value = Value::Array(vec![value]);
            }
        }
        let record = StoredStateRecord {
            seq: 1,
            agent: None,
            generation: 1,
            change: StateChange::Plugin {
                key: SLOT.into(),
                version: 1,
                value: Some(value),
            },
        };
        let validation = super::validate_record(&record);
        let folded = SessionStateView::fold(&[record], &[]);
        if accepted {
            assert!(validation.is_ok());
            assert!(folded.is_ok());
        } else {
            let expected = if depth {
                StateFoldError::PluginDepth { seq: 1 }
            } else {
                StateFoldError::PluginSize { seq: 1 }
            };
            assert_eq!(validation, Err(expected.clone()));
            assert_eq!(folded, Err(expected));
        }
    }

    #[test_case(None ; "unrestricted")]
    #[test_case(Some(vec![]) ; "no_tools")]
    #[test_case(Some(vec!["read".into()]) ; "selected_tools")]
    fn required_mode_snapshot_preserves_optional_tools(tools: Option<Vec<String>>) {
        let mut encoded = config();
        encoded["mode"]["tools"] = json!(tools);
        let config: StoredAgentConfig = serde_json::from_value(encoded.clone()).unwrap();
        assert_eq!(config.mode.tools, tools);
        assert_eq!(serde_json::to_value(config).unwrap(), encoded);
        encoded.as_object_mut().unwrap().remove("mode");
        assert!(serde_json::from_value::<StoredAgentConfig>(encoded).is_err());
    }

    #[test_case(json!({"status":"completed","reason":"max_turns"}) ; "completed")]
    #[test_case(json!({"status":"cancelled","reason":"interrupted"}) ; "interrupted")]
    #[test_case(json!({"status":"failed","failure":{"kind":"provider","diagnostic":"failed","user_message":"failed","retryable":true}}) ; "failed")]
    fn typed_results_and_offload_round_trip(status: Value) {
        let root = AgentId::generate();
        let mut encoded = result(root, TurnId::generate());
        encoded["outcome"].as_object_mut().unwrap().remove("reason");
        encoded["outcome"]
            .as_object_mut()
            .unwrap()
            .extend(status.as_object().unwrap().clone());
        let offload = json!({"storage":"offloaded","value":{"session":MakimaId::generate(),"path":"result.json","bytes":100000}});
        encoded["text"] = offload.clone();
        encoded["output"] = offload;
        let result: StoredTurnResult = serde_json::from_value(encoded.clone()).unwrap();
        assert_eq!(serde_json::to_value(result).unwrap(), encoded);
    }
}
