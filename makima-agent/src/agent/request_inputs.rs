//! What one model request is made of besides its messages, assembled in one
//! place for every request, and what a fork starts from.

use std::collections::HashMap;
use std::sync::Arc;

use makima_providers::provider::{BoxFuture, Provider};
use makima_providers::{Message, Model, RequestOptions, adapt_images_for_model};
use makima_storage::conversation::{ConversationLink, ConversationRelation};
use makima_storage::session_state::{
    StoredForkTool, StoredToolDescriptor, StoredToolRoute, stable_digest,
};
use serde_json::Value;

use super::history::{HistorySnapshot, close_dangling_tool_calls};
use super::streaming::coalesce_tool_results;
use super::{TurnAdmissionSnapshot, UNAVAILABLE_RESULT};
use crate::actor::EffectiveAgentConfig;
use crate::mcp::McpSession;
use crate::tools::{LocalTools, TOOL_NAME_FIELD, ToolActivation, TurnToolBindings, TurnToolRoute};
use crate::{AgentError, AgentId};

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

/// The system prompt, tools, provider, model and options of one request.
/// `schemas` and `tools` are aligned by index.
#[derive(Clone)]
pub struct RequestInputs {
    pub system: String,
    pub schemas: Value,
    pub tools: Vec<RequestTool>,
    pub provider: Arc<dyn Provider>,
    pub model: Arc<Model>,
    pub options: RequestOptions,
    pub(crate) bindings: Arc<TurnToolBindings>,
    pub(crate) attachments: Option<Arc<HashMap<String, ToolActivation>>>,
    /// The agent whose activations `attachments` are.
    pub(crate) attachment_owner: Option<AgentId>,
    pub local_tools: LocalTools,
    pub mcp: Option<McpSession>,
}

fn schema_name(schema: &Value) -> &str {
    schema[TOOL_NAME_FIELD].as_str().unwrap_or_default()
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
        options: RequestOptions,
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
    /// is dropped. Attachments never resolve outside the live agent that
    /// owned them.
    #[expect(clippy::too_many_arguments)]
    pub fn restored(
        system: String,
        saved: &[StoredForkTool],
        bindings: Arc<TurnToolBindings>,
        local_tools: LocalTools,
        mcp: Option<McpSession>,
        provider: Arc<dyn Provider>,
        model: Arc<Model>,
        options: RequestOptions,
    ) -> Self {
        let schemas = saved
            .iter()
            .filter(|tool| {
                let route = bindings.get(&tool.descriptor.name);
                match (tool.descriptor.route, route) {
                    (StoredToolRoute::Local, Some(TurnToolRoute::Local(_)))
                    | (StoredToolRoute::Native, Some(TurnToolRoute::Native(_)))
                    | (StoredToolRoute::ToolSearch, Some(TurnToolRoute::ToolSearch)) => true,
                    (StoredToolRoute::Mcp, Some(TurnToolRoute::Mcp(binding))) => {
                        tool.descriptor.mcp_server.as_deref() == Some(binding.server())
                    }
                    _ => false,
                }
            })
            .map(|tool| tool.schema.clone())
            .collect();
        Self::new(
            system,
            Value::Array(schemas),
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

    /// A digest of what a provider measures besides the messages: the model
    /// with its window and output limit, the system prompt, the tool schemas
    /// and the options. It stays the same across runs.
    pub fn fingerprint(&self) -> u64 {
        let spec = self.model.spec();
        let window = self.model.context_window.to_le_bytes();
        let output = self
            .model
            .max_output_tokens
            .unwrap_or_default()
            .to_le_bytes();
        let schemas = self.schemas.to_string();
        let options = serde_json::to_vec(&self.options).unwrap_or_default();
        let parts: [&[u8]; 6] = [
            spec.as_bytes(),
            &window,
            &output,
            self.system.as_bytes(),
            schemas.as_bytes(),
            &options,
        ];
        stable_digest(parts.iter().flat_map(|part| part.iter().chain(&[0])))
    }

    /// Same system, schemas, model as the provider receives it, and options,
    /// and every schema still pinned to the same binding.
    pub fn same_request(&self, other: &Self) -> bool {
        self.system == other.system
            && self.options == other.options
            && self.model.spec() == other.model.spec()
            && self.model.context_window == other.model.context_window
            && self.model.max_output_tokens == other.model.max_output_tokens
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
    /// provider-visible messages prefix {history}; otherwise the fork sends
    /// what the source's next request would.
    pub async fn new(
        history: &HistorySnapshot,
        current: RequestInputs,
        baseline: Option<&RequestBaseline>,
    ) -> Self {
        let exact = match baseline {
            Some(baseline) if baseline.inputs.same_request(&current) => {
                provider_prefix(&current.model, &baseline.messages, &history.messages).await
            }
            _ => false,
        };
        let inputs = match baseline {
            Some(baseline) if exact => baseline.inputs.clone(),
            _ => current,
        };
        let kept = history.messages.len();
        let mut messages = history.messages.as_ref().clone();
        close_dangling_tool_calls(&mut messages, UNAVAILABLE_RESULT);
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
    let baseline = coalesce_tool_results(baseline, None);
    let baseline = adapt_images_for_model(model, &baseline).await;
    let messages = coalesce_tool_results(messages, None);
    let messages = adapt_images_for_model(model, &messages).await;
    messages.starts_with(&baseline)
}

#[cfg(test)]
mod tests {
    use test_case::test_case;

    use super::*;
    use crate::agent::test_support::{MockProvider, dyn_provider};

    const SPEC: &str = "anthropic/claude-sonnet-4-20250514";
    const OUTPUT_LIMIT: u32 = 8_192;

    fn inputs(model: Model) -> RequestInputs {
        RequestInputs::restored(
            "system".into(),
            &[],
            Arc::default(),
            Arc::default(),
            None,
            dyn_provider(&MockProvider::new(Vec::new())),
            Arc::new(model),
            RequestOptions::default(),
        )
    }

    /// A fork reuses its source's last request only while the model reaches
    /// the provider unchanged; a refresh that keeps the spec but changes the
    /// window or the output limit makes it send the current request.
    #[test_case(0, 0, true ; "unchanged_model_reuses_baseline")]
    #[test_case(1, 0, false ; "refreshed_context_window_uses_current")]
    #[test_case(0, 1, false ; "refreshed_output_limit_uses_current")]
    fn fork_reuses_baseline_only_for_same_model(window_delta: u32, output_delta: u32, exact: bool) {
        smol::block_on(async {
            let mut model = Model::from_spec(SPEC).unwrap();
            model.max_output_tokens = Some(OUTPUT_LIMIT);
            let mut refreshed = model.clone();
            refreshed.context_window += window_delta;
            refreshed.max_output_tokens = Some(OUTPUT_LIMIT + output_delta);
            let history = HistorySnapshot::new(vec![Message::user("question".into())]);
            let baseline = RequestBaseline {
                inputs: inputs(model),
                messages: Arc::clone(&history.messages),
            };
            let seed = ForkSeed::new(&history, inputs(refreshed.clone()), Some(&baseline)).await;
            assert_eq!(seed.exact, exact);
            assert_eq!(seed.inputs.model.context_window, refreshed.context_window);
            assert_eq!(
                seed.inputs.model.max_output_tokens,
                refreshed.max_output_tokens
            );
        });
    }
}
