//! What the client knows of models.

use makima_protocol::model as wire;
use makima_providers::{ModelCapabilities, ModelTier, ThinkingSupport};

use crate::orchestration::{ListedModel, ModelListing};

pub(in crate::wire) fn wire_tier(tier: ModelTier) -> wire::ModelTier {
    match tier {
        ModelTier::Weak => wire::ModelTier::Weak,
        ModelTier::Medium => wire::ModelTier::Medium,
        ModelTier::Strong => wire::ModelTier::Strong,
        ModelTier::Compaction => wire::ModelTier::Compaction,
    }
}

pub(in crate::wire) fn model_tier(tier: wire::ModelTier) -> ModelTier {
    match tier {
        wire::ModelTier::Weak => ModelTier::Weak,
        wire::ModelTier::Medium => ModelTier::Medium,
        wire::ModelTier::Strong => ModelTier::Strong,
        wire::ModelTier::Compaction => ModelTier::Compaction,
    }
}

pub(in crate::wire) fn wire_thinking(thinking: ThinkingSupport) -> wire::ThinkingSupport {
    match thinking {
        ThinkingSupport::No => wire::ThinkingSupport::No,
        ThinkingSupport::Yes => wire::ThinkingSupport::Yes,
        ThinkingSupport::Required => wire::ThinkingSupport::Required,
    }
}

pub(in crate::wire) fn thinking_support(thinking: wire::ThinkingSupport) -> ThinkingSupport {
    match thinking {
        wire::ThinkingSupport::No => ThinkingSupport::No,
        wire::ThinkingSupport::Yes => ThinkingSupport::Yes,
        wire::ThinkingSupport::Required => ThinkingSupport::Required,
    }
}

pub(in crate::wire) fn wire_models(session_id: String, listing: ModelListing) -> wire::ModelList {
    let ModelListing {
        models,
        limits,
        assigned,
    } = listing;
    wire::ModelList {
        session_id,
        models: models
            .into_iter()
            .map(|listed| {
                let ListedModel {
                    id,
                    provider_name,
                    tier,
                    free,
                    vision,
                    recent,
                } = listed;
                wire::ModelEntry {
                    model: id,
                    provider_name: provider_name.to_string(),
                    tier: tier.map(wire_tier),
                    free,
                    vision,
                    recent,
                }
            })
            .collect(),
        limits: limits
            .into_iter()
            .map(|(agent, models)| wire::AgentModels { agent, models })
            .collect(),
        assigned: assigned
            .into_iter()
            .map(|(tier, model)| wire::TierAssignment {
                tier: wire_tier(tier),
                model,
            })
            .collect(),
    }
}

/// Of a [`wire::ModelList`].
pub fn read_models(json: &str) -> serde_json::Result<ModelListing> {
    serde_json::from_str(json).map(model_listing)
}

pub(in crate::wire) fn model_listing(list: wire::ModelList) -> ModelListing {
    let wire::ModelList {
        session_id: _,
        models,
        limits,
        assigned,
    } = list;
    ModelListing {
        models: models
            .into_iter()
            .map(|entry| {
                let wire::ModelEntry {
                    model,
                    provider_name,
                    tier,
                    free,
                    vision,
                    recent,
                } = entry;
                ListedModel {
                    id: model,
                    provider_name: provider_name.into(),
                    tier: tier.map(model_tier),
                    free,
                    vision,
                    recent,
                }
            })
            .collect(),
        limits: limits
            .into_iter()
            .map(|limit| (limit.agent, limit.models))
            .collect(),
        assigned: assigned
            .into_iter()
            .map(|assignment| (model_tier(assignment.tier), assignment.model))
            .collect(),
    }
}

pub(in crate::wire) fn wire_capabilities(
    capabilities: ModelCapabilities,
) -> wire::ModelCapabilities {
    let ModelCapabilities {
        thinking,
        thinking_levels,
        fast,
    } = capabilities;
    wire::ModelCapabilities {
        thinking: wire_thinking(thinking),
        thinking_levels,
        fast,
    }
}

pub(in crate::wire) fn model_capabilities(
    capabilities: wire::ModelCapabilities,
) -> ModelCapabilities {
    let wire::ModelCapabilities {
        thinking,
        thinking_levels,
        fast,
    } = capabilities;
    ModelCapabilities {
        thinking: thinking_support(thinking),
        thinking_levels,
        fast,
    }
}
