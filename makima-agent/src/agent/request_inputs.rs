//! What one model request is made of besides its messages, assembled in one
//! place for every request, and what a fork starts from.

use std::collections::HashMap;
use std::sync::Arc;

use makima_domain::conversation::{ConversationLink, ConversationRelation};
use makima_providers::provider::{BoxFuture, Provider};
use makima_providers::{
    ImageLimits, Message, Model, ModelId, ModelSettings, estimate_overhead_tokens,
};
use makima_storage::session_state::{
    StoredForkTool, StoredToolDescriptor, StoredToolRoute, stable_digest,
};
use serde::Serialize;
use serde_json::Value;

use super::history::{HistorySnapshot, close_dangling_tool_calls};
use super::prefix::PrefixSlot;
use super::streaming::provider_messages;
use super::{TurnAdmissionSnapshot, UNAVAILABLE_RESULT};
use crate::actor::EffectiveAgentConfig;
use crate::mcp::{McpSession, wire_tool_name};
use crate::tools::{
    LocalTools, TOOL_NAME_FIELD, ToolActivation, ToolFilter, TurnToolBindings, TurnToolRoute,
};
use crate::{AgentError, AgentId, AgentManagerHandle, CurrentManagedTurn};

/// The live binding dispatch checks a call against: the route a name had
/// when the schema was published, or the attachment that advertised it.
#[derive(Clone)]
pub(crate) enum ToolPin {
    Route(TurnToolRoute),
    Attachment(ToolActivation),
}

impl ToolPin {
    fn same(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Route(TurnToolRoute::Local(left)), Self::Route(TurnToolRoute::Local(right))) => {
                Arc::ptr_eq(&left.handler, &right.handler)
            }
            (
                Self::Route(TurnToolRoute::Native(left)),
                Self::Route(TurnToolRoute::Native(right)),
            ) => Arc::ptr_eq(&left.tool, &right.tool),
            (Self::Route(TurnToolRoute::Mcp(left)), Self::Route(TurnToolRoute::Mcp(right))) => {
                left.same_binding(right)
            }
            (Self::Route(TurnToolRoute::ToolSearch), Self::Route(TurnToolRoute::ToolSearch)) => {
                true
            }
            (Self::Attachment(left), Self::Attachment(right)) => {
                left.id == right.id && Arc::ptr_eq(&left.entry.tool, &right.entry.tool)
            }
            _ => false,
        }
    }

    fn descriptor(&self, name: &str) -> StoredToolDescriptor {
        let (route, mcp_server, attachment) = match self {
            Self::Route(TurnToolRoute::Local(_)) => (StoredToolRoute::Local, None, None),
            Self::Route(TurnToolRoute::Native(_)) => (StoredToolRoute::Native, None, None),
            Self::Route(TurnToolRoute::Mcp(binding)) => (
                StoredToolRoute::Mcp,
                Some(binding.server().to_owned()),
                None,
            ),
            Self::Route(TurnToolRoute::ToolSearch) => (StoredToolRoute::ToolSearch, None, None),
            Self::Attachment(activation) => {
                (StoredToolRoute::Attachment, None, Some(activation.id))
            }
        };
        StoredToolDescriptor {
            route,
            name: name.to_owned(),
            mcp_server,
            attachment,
        }
    }
}

/// One published schema with the pin its calls must still match and the
/// durable descriptor reactivation resolves it by.
#[derive(Clone)]
pub struct RequestTool {
    pub(crate) pin: Option<ToolPin>,
    pub descriptor: StoredToolDescriptor,
}

impl RequestTool {
    /// A tool that joins a request whenever it is there, after the tools an
    /// agent recorded: one a plugin attached, or one of MCP, whose servers
    /// connect and whose deferred tools load while a session runs.
    pub(crate) fn joins_live(&self) -> bool {
        matches!(
            &self.pin,
            Some(
                ToolPin::Attachment(_)
                    | ToolPin::Route(TurnToolRoute::Mcp(_) | TurnToolRoute::ToolSearch)
            )
        )
    }
}

/// The system prompt, tools, provider, model and options of one request.
/// `schemas` and `tools` are aligned by index.
#[derive(Clone)]
pub struct RequestInputs {
    pub system: String,
    pub schemas: Value,
    pub tools: Vec<RequestTool>,
    pub provider: Arc<dyn Provider>,
    pub model: Arc<Model>,
    pub options: ModelSettings,
    pub(crate) bindings: Arc<TurnToolBindings>,
    pub(crate) attachments: Option<Arc<HashMap<String, ToolActivation>>>,
    /// The agent whose activations `attachments` are.
    pub(crate) attachment_owner: Option<AgentId>,
    pub local_tools: LocalTools,
    pub mcp: Option<McpSession>,
}

/// The model and options as they reach the provider: images become notes
/// without vision and are held to the model's limits with it, and options are
/// clamped to what the model supports.
#[derive(PartialEq, Serialize)]
struct ProviderView {
    model: ModelId,
    context_window: u32,
    max_output_tokens: Option<u32>,
    vision: bool,
    image_limits: ImageLimits,
    options: ModelSettings,
}

fn schema_name(schema: &Value) -> &str {
    schema[TOOL_NAME_FIELD].as_str().unwrap_or_default()
}

pub(super) struct ModelRequestTools {
    pub(super) definitions: Value,
    pub(super) attachments: Option<Arc<HashMap<String, ToolActivation>>>,
}

impl RequestInputs {
    /// Records each advertised attachment's exposure and drops the ones whose
    /// activation was revoked meanwhile.
    pub(super) fn publish(&mut self, turn: Option<&CurrentManagedTurn>) -> &Value {
        if let (Some(turn), Some(attachments)) = (turn, self.attachments.clone()) {
            let owner = self.attachment_owner.unwrap_or_else(|| turn.agent_id());
            self.retain_tools(|name| {
                attachments.get(name).is_none_or(|activation| {
                    turn.manager()
                        .record_tool_exposure(owner, turn, name, activation)
                })
            });
        }
        &self.schemas
    }
}

/// Keep only the tool definitions in `all` whose `name` is in `allowed`, where an
/// MCP tool can be written as `server.tool` too. Used for mode-scoped toolsets
/// (`ModeDef.tools`). Whose tool a name is decides `authorize_advertised`.
pub(super) fn filter_tools(all: &Value, allowed: &[String]) -> Value {
    let Some(arr) = all.as_array() else {
        return all.clone();
    };
    Value::Array(
        arr.iter()
            .filter(|def| {
                let name = schema_name(def);
                allowed.iter().any(|listed| wire_tool_name(listed) == name)
            })
            .cloned()
            .collect(),
    )
}

impl RequestInputs {
    #[expect(clippy::too_many_arguments)]
    pub(crate) fn new(
        system: String,
        schemas: Value,
        bindings: Arc<TurnToolBindings>,
        attachments: Option<Arc<HashMap<String, ToolActivation>>>,
        local_tools: LocalTools,
        mcp: Option<McpSession>,
        provider: Arc<dyn Provider>,
        model: Arc<Model>,
        options: ModelSettings,
    ) -> Self {
        let tools = schemas
            .as_array()
            .into_iter()
            .flatten()
            .map(|schema| {
                let name = schema_name(schema);
                let pin = attachments
                    .as_ref()
                    .and_then(|attachments| attachments.get(name))
                    .cloned()
                    .map(ToolPin::Attachment)
                    .or_else(|| bindings.get(name).cloned().map(ToolPin::Route));
                RequestTool {
                    descriptor: pin.as_ref().map_or_else(
                        || StoredToolDescriptor {
                            route: StoredToolRoute::Native,
                            name: name.to_owned(),
                            mcp_server: None,
                            attachment: None,
                        },
                        |pin| pin.descriptor(name),
                    ),
                    pin,
                }
            })
            .collect();
        Self {
            system,
            schemas,
            tools,
            provider,
            model,
            options,
            bindings,
            attachments,
            attachment_owner: None,
            local_tools,
            mcp,
        }
    }

    /// Frozen inputs rebuilt from saved schemas: each descriptor is resolved
    /// against the current {bindings}, and a schema that no longer resolves
    /// is dropped, as is the schema of a tool that is now off. Attachments never
    /// resolve outside the live agent that owned them.
    ///
    /// The saved `tool_search` lists the deferred tools by name, so when {filter}
    /// excludes anything of MCP, the deferred tools are offered anew, as they
    /// are to a new agent: in a fresh catalog, or as schemas.
    #[expect(clippy::too_many_arguments)]
    pub fn restored(
        system: String,
        saved: &[StoredForkTool],
        filter: &ToolFilter,
        bindings: Arc<TurnToolBindings>,
        local_tools: LocalTools,
        mcp: Option<McpSession>,
        provider: Arc<dyn Provider>,
        model: Arc<Model>,
        options: ModelSettings,
    ) -> Self {
        let renew_deferred = filter.excludes_mcp()
            && saved
                .iter()
                .any(|tool| tool.descriptor.route == StoredToolRoute::ToolSearch);
        let schemas = saved
            .iter()
            .filter(|tool| {
                let route = bindings.get(&tool.descriptor.name);
                match (tool.descriptor.route, route) {
                    (StoredToolRoute::Local, Some(TurnToolRoute::Local(_))) => true,
                    (StoredToolRoute::ToolSearch, Some(TurnToolRoute::ToolSearch)) => {
                        !renew_deferred
                    }
                    (StoredToolRoute::Native, Some(TurnToolRoute::Native(entry))) => {
                        entry.tool.enabled_by_default()
                    }
                    (StoredToolRoute::Mcp, Some(TurnToolRoute::Mcp(binding))) => {
                        tool.descriptor.mcp_server.as_deref() == Some(binding.server())
                    }
                    _ => false,
                }
            })
            .map(|tool| tool.schema.clone())
            .collect();
        let mut schemas = Value::Array(schemas);
        if renew_deferred && let Some(mcp) = &mcp {
            bindings.extend_mcp_tools(mcp, filter, &mut schemas);
        }
        Self::new(
            system,
            schemas,
            bindings,
            None,
            local_tools,
            mcp,
            provider,
            model,
            options,
        )
    }

    /// What a durable fork saves of these inputs.
    pub fn stored_tools(&self) -> Vec<StoredForkTool> {
        self.schemas
            .as_array()
            .into_iter()
            .flatten()
            .zip(&self.tools)
            .map(|(schema, tool)| StoredForkTool {
                schema: schema.clone(),
                descriptor: tool.descriptor.clone(),
            })
            .collect()
    }

    /// What of the model and options the provider receives.
    fn provider_view(&self) -> ProviderView {
        ProviderView {
            model: self.model.id.clone(),
            context_window: self.model.context_window,
            max_output_tokens: self.model.max_output_tokens,
            vision: self.model.supports_vision(),
            image_limits: self.model.image_limits.clone(),
            options: self.model.clamp(self.options),
        }
    }

    /// The estimated tokens the system prompt and tool schemas add to every
    /// request.
    pub fn overhead_tokens(&self) -> u32 {
        estimate_overhead_tokens(&self.system, &self.schemas)
    }

    /// A digest of what a provider measures besides the messages: the model
    /// as the provider sees it, the system prompt, the tool schemas and the
    /// effective options. It stays the same across runs.
    pub fn fingerprint(&self) -> u64 {
        let view = serde_json::to_vec(&self.provider_view()).unwrap_or_default();
        let schemas = self.schemas.to_string();
        let parts: [&[u8]; 3] = [&view, self.system.as_bytes(), schemas.as_bytes()];
        stable_digest(parts.iter().flat_map(|part| part.iter().chain(&[0])))
    }

    /// Same provider client, system, schemas, model and options as the
    /// provider receives them, and every schema still pinned to the same
    /// binding.
    pub fn same_request(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.provider, &other.provider)
            && self.system == other.system
            && self.provider_view() == other.provider_view()
            && self.schemas == other.schemas
            && self.tools.len() == other.tools.len()
            && self.tools.iter().zip(&other.tools).all(|(left, right)| {
                match (&left.pin, &right.pin) {
                    (Some(left), Some(right)) => left.same(right),
                    (None, None) => true,
                    _ => false,
                }
            })
    }

    /// Drops the schemas {keep} rejects, with their pins and attachments.
    pub(crate) fn retain_tools(&mut self, mut keep: impl FnMut(&str) -> bool) {
        let Some(schemas) = self.schemas.as_array_mut() else {
            return;
        };
        let mut kept = Vec::with_capacity(schemas.len());
        let mut tools = Vec::with_capacity(self.tools.len());
        for (schema, tool) in schemas.drain(..).zip(self.tools.drain(..)) {
            let name = schema_name(&schema);
            if keep(name) {
                kept.push(schema);
                tools.push(tool);
            } else if let Some(attachments) = &mut self.attachments {
                Arc::make_mut(attachments).remove(name);
            }
        }
        *schemas = kept;
        self.tools = tools;
    }
}

/// The parent's last request as the provider received it.
pub struct RequestBaseline {
    pub inputs: RequestInputs,
    pub messages: Arc<Vec<Message>>,
}

/// Builds the next request of an idle agent under its committed policy,
/// exactly as its next turn would. The admission is prepared for that
/// policy and has its prompt inputs resolved.
pub struct RequestAssembly {
    pub agent_id: AgentId,
    pub policy: Arc<EffectiveAgentConfig>,
    pub admission: TurnAdmissionSnapshot,
    /// The lease a standalone compaction assembles under, which brings the
    /// agent's managed attachments as its turns publish them.
    pub managed_turn: Option<crate::CurrentManagedTurn>,
    /// The manager whose tool attachments an assembly without a lease
    /// advertises, as the agent's next turn would.
    pub manager: Option<AgentManagerHandle>,
    /// The system prompt and tools the agent keeps sending.
    pub prefix: PrefixSlot,
}

pub type RequestAssembler = Arc<
    dyn Fn(RequestAssembly) -> BoxFuture<'static, Result<RequestInputs, AgentError>> + Send + Sync,
>;

/// What a fork starts from: a copy of the source history, closed and linked
/// to the source conversation, and the request inputs it sends verbatim.
pub struct ForkSeed {
    pub messages: Vec<Message>,
    pub lineage: Option<ConversationLink>,
    pub inputs: Arc<RequestInputs>,
    /// The inputs and provider-visible prefix of the source's last request
    /// both held, so the fork's first request extends it.
    pub exact: bool,
}

impl ForkSeed {
    /// The baseline is reused only when {current} equals its inputs and its
    /// provider-visible messages prefix the copy the fork sends, dangling
    /// calls closed; otherwise the fork sends what the source's next request
    /// would.
    pub async fn new(
        history: &HistorySnapshot,
        current: RequestInputs,
        baseline: Option<&RequestBaseline>,
    ) -> Self {
        let kept = history.messages.len();
        let mut messages = history.messages.as_ref().clone();
        close_dangling_tool_calls(&mut messages, UNAVAILABLE_RESULT);
        let exact = match baseline {
            Some(baseline) if baseline.inputs.same_request(&current) => {
                provider_prefix(&current.model, &baseline.messages, &messages).await
            }
            _ => false,
        };
        let inputs = match baseline {
            Some(baseline) if exact => baseline.inputs.clone(),
            _ => current,
        };
        Self {
            lineage: history
                .conversation
                .as_ref()
                .and_then(|conversation| conversation.link(ConversationRelation::Branches, kept)),
            messages,
            inputs: Arc::new(inputs),
            exact,
        }
    }
}

/// Whether {baseline} is a prefix of {messages} as the provider sees both,
/// after tool-result coalescing and image adaptation for {model}.
async fn provider_prefix(model: &Model, baseline: &[Message], messages: &[Message]) -> bool {
    let baseline = provider_messages(model, baseline, None).await;
    provider_messages(model, messages, None)
        .await
        .starts_with(&baseline)
}

#[cfg(test)]
mod tests {
    use test_case::test_case;

    use super::*;
    use crate::agent::test_support::{MockProvider, dyn_provider};
    use makima_providers::{
        ContentBlock, Effort, ImageMediaType, ImageSource, Role, ThinkingConfig, ThinkingSupport,
    };

    const SPEC: &str = "anthropic/claude-sonnet-4-20250514";
    const OUTPUT_LIMIT: u32 = 8_192;
    const IMAGE_DATA: &str = "dGVzdA==";
    const QUESTION: &str = "question";
    const TOOL: &str = "probe";
    const ANSWERED_CALL: &str = "answered";
    const DANGLING_CALL: &str = "dangling";

    fn inputs(model: Model, provider: &Arc<dyn Provider>) -> RequestInputs {
        RequestInputs::restored(
            "system".into(),
            &[],
            &ToolFilter::All,
            Arc::default(),
            Arc::default(),
            None,
            Arc::clone(provider),
            Arc::new(model),
            ModelSettings {
                thinking: ThinkingConfig::Effort(Effort::High),
                fast: false,
            },
        )
    }

    fn keep(_: &mut Model) {}

    fn widen_window(model: &mut Model) {
        model.context_window += 1;
    }

    fn raise_output_limit(model: &mut Model) {
        model.max_output_tokens = Some(OUTPUT_LIMIT + 1);
    }

    fn drop_vision(model: &mut Model) {
        model.vision = Some(false);
    }

    fn lower_image_limits(model: &mut Model) {
        model.image_limits.max_images = 1;
    }

    fn drop_thinking(model: &mut Model) {
        model.thinking_support = Some(ThinkingSupport::No);
    }

    fn reprice(model: &mut Model) {
        model.pricing.input += 1.0;
    }

    /// A fork reuses its source's last request, and a measurement its tip,
    /// only while the request reaches the provider unchanged; a refresh that
    /// keeps the spec but changes what the provider receives (limits, images
    /// as pixels or notes, clamped options) makes both use the current one.
    #[test_case(keep, true ; "unchanged_model_reuses_baseline")]
    #[test_case(reprice, true ; "refreshed_pricing_reuses_baseline")]
    #[test_case(widen_window, false ; "refreshed_context_window_uses_current")]
    #[test_case(raise_output_limit, false ; "refreshed_output_limit_uses_current")]
    #[test_case(drop_vision, false ; "refreshed_vision_uses_current")]
    #[test_case(lower_image_limits, false ; "refreshed_image_limits_use_current")]
    #[test_case(drop_thinking, false ; "refreshed_thinking_support_uses_current")]
    fn fork_reuses_baseline_only_for_same_model(refresh: fn(&mut Model), exact: bool) {
        smol::block_on(async {
            let mut model = Model::from_id(ModelId::parse(SPEC).unwrap());
            model.max_output_tokens = Some(OUTPUT_LIMIT);
            model.vision = Some(true);
            model.thinking_support = Some(ThinkingSupport::Yes);
            let mut refreshed = model.clone();
            refresh(&mut refreshed);
            let history = HistorySnapshot::new(vec![Message::user_with_images(
                QUESTION.into(),
                vec![ImageSource::new(ImageMediaType::Png, Arc::from(IMAGE_DATA))],
            )]);
            let provider = dyn_provider(&MockProvider::new(Vec::new()));
            let baseline = RequestBaseline {
                inputs: inputs(model, &provider),
                messages: Arc::clone(&history.messages),
            };
            let current = inputs(refreshed.clone(), &provider);
            assert_eq!(
                baseline.inputs.fingerprint() == current.fingerprint(),
                exact
            );
            let seed = ForkSeed::new(&history, current, Some(&baseline)).await;
            assert_eq!(seed.exact, exact);
            assert_eq!(seed.inputs.model.context_window, refreshed.context_window);
            assert_eq!(
                seed.inputs.model.max_output_tokens,
                refreshed.max_output_tokens
            );
            assert_eq!(seed.inputs.model.vision, refreshed.vision);
            assert_eq!(
                seed.inputs.model.thinking_support,
                refreshed.thinking_support
            );
        });
    }

    fn model() -> Model {
        let mut model = Model::from_id(ModelId::parse(SPEC).unwrap());
        model.max_output_tokens = Some(OUTPUT_LIMIT);
        model
    }

    /// A provider prepared again for the same model is a different client,
    /// so the fork sends with the current one.
    #[test]
    fn fork_uses_current_provider_after_it_is_prepared_again() {
        smol::block_on(async {
            let history = HistorySnapshot::new(vec![Message::user(QUESTION.into())]);
            let baseline = RequestBaseline {
                inputs: inputs(model(), &dyn_provider(&MockProvider::new(Vec::new()))),
                messages: Arc::clone(&history.messages),
            };
            let prepared = dyn_provider(&MockProvider::new(Vec::new()));
            let seed = ForkSeed::new(&history, inputs(model(), &prepared), Some(&baseline)).await;
            assert!(!seed.exact);
            assert!(Arc::ptr_eq(&seed.inputs.provider, &prepared));
        });
    }

    /// The prefix check runs on the copy the fork sends: a closure result
    /// for a dangling call merges into the baseline's trailing tool results,
    /// so the baseline no longer begins the fork's request.
    #[test]
    fn fork_checks_prefix_after_closing_dangling_calls() {
        smol::block_on(async {
            let calls = Message {
                role: Role::Assistant,
                content: vec![
                    ContentBlock::tool_use(ANSWERED_CALL, TOOL, Value::Null),
                    ContentBlock::tool_use(DANGLING_CALL, TOOL, Value::Null),
                ],
                ..Default::default()
            };
            let answered = Message {
                role: Role::User,
                content: vec![ContentBlock::ToolResult {
                    tool_use_id: ANSWERED_CALL.into(),
                    content: QUESTION.into(),
                    is_error: false,
                }],
                ..Default::default()
            };
            let history =
                HistorySnapshot::new(vec![Message::user(QUESTION.into()), calls, answered]);
            let provider = dyn_provider(&MockProvider::new(Vec::new()));
            let baseline = RequestBaseline {
                inputs: inputs(model(), &provider),
                messages: Arc::clone(&history.messages),
            };
            let seed = ForkSeed::new(&history, inputs(model(), &provider), Some(&baseline)).await;
            assert!(!seed.exact);
            assert_eq!(seed.messages.len(), history.messages.len() + 1);
        });
    }

    #[test]
    fn filter_tools_keeps_only_allowed_names() {
        let all = serde_json::json!([
            {"name": "read", "description": "r"},
            {"name": "write", "description": "w"},
            {"name": "grep", "description": "g"},
        ]);
        let filtered = filter_tools(&all, &["read".to_owned(), "grep".to_owned()]);
        let names: Vec<&str> = filtered
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|d| d["name"].as_str())
            .collect();
        assert_eq!(names, ["read", "grep"]);
    }

    /// The request offers an MCP tool under the name without a dot.
    #[test_case("srv__probe" ; "as_offered")]
    #[test_case("srv.probe"  ; "with_a_dot")]
    fn filter_tools_reads_either_spelling_of_an_mcp_tool(listed: &str) {
        let all = serde_json::json!([{"name": "srv__probe"}, {"name": "srv__other"}]);
        assert_eq!(
            filter_tools(&all, &[listed.to_owned()]),
            serde_json::json!([{"name": "srv__probe"}])
        );
    }

    #[test]
    fn filter_tools_non_array_passes_through() {
        let all = serde_json::json!({"name": "read"});
        assert_eq!(filter_tools(&all, &["write".to_owned()]), all);
    }
}
