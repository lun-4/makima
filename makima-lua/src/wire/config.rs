//! The configuration an agent runs with, as a frontend shows it.

use std::path::{Path, PathBuf};

use makima_agent::{AgentMode, EffectiveAgentConfig, ModeId};
use makima_domain::ThinkingLevels;
use makima_protocol::config;
use makima_protocol::model::{FastSupport as WireFast, ThinkingSupport as WireThinking};
use makima_providers::model::FastSupport;
use makima_providers::{
    ImageLimits, Model, ModelCapabilities, ModelId, ModelSelection, ModelSettings, ThinkingSupport,
};

/// Everything a frontend reads of an agent's configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShownConfig {
    /// Grows with every change the user or a plugin made.
    pub generation: u64,
    pub model: ShownModel,
    pub settings: ModelSettings,
    pub workflow: bool,
    pub mode: AgentMode,
    pub mode_label: Option<String>,
    /// `None` when the mode does not narrow the tools down.
    pub mode_tools: Option<Vec<String>>,
    pub cwd: PathBuf,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShownModel {
    pub id: ModelId,
    pub context_window: u32,
    pub thinking: Option<ThinkingSupport>,
    pub thinking_levels: Option<ThinkingLevels>,
    pub fast: Option<FastSupport>,
    pub vision: bool,
    pub image_limits: ImageLimits,
}

impl ShownModel {
    pub fn supports_thinking(&self) -> Option<bool> {
        self.thinking
            .map(|thinking| thinking != ThinkingSupport::No)
    }

    pub fn supports_fast(&self) -> bool {
        self.fast == Some(FastSupport::Supported)
    }

    /// Discovery has not answered yet, so the `false` from
    /// [`Self::supports_fast`] is provisional.
    pub fn fast_pending(&self) -> bool {
        self.fast == Some(FastSupport::Pending)
    }

    pub fn capabilities(&self) -> ModelCapabilities {
        ModelCapabilities {
            thinking: self.thinking.unwrap_or(ThinkingSupport::No),
            thinking_levels: self.thinking_levels.clone(),
            fast: self.supports_fast(),
        }
    }
}

impl ShownConfig {
    pub fn new(generation: u64, config: &EffectiveAgentConfig) -> Self {
        let mode = config.mode_def.as_ref();
        Self {
            generation,
            model: ShownModel::from(&config.settings.model),
            settings: ModelSettings {
                thinking: config.settings.thinking,
                fast: config.settings.fast,
            },
            workflow: config.settings.workflow,
            mode: config.mode.clone(),
            mode_label: mode.map(|mode| mode.label.to_string()),
            mode_tools: mode.and_then(|mode| mode.tools.clone()),
            cwd: config.context.cwd().to_path_buf(),
        }
    }

    pub fn model_selection(&self) -> ModelSelection {
        ModelSelection::new(self.model.id.clone(), self.settings)
    }

    pub fn plan_path(&self) -> Option<&Path> {
        self.mode.plan_path()
    }
}

impl From<&Model> for ShownModel {
    fn from(model: &Model) -> Self {
        Self {
            id: model.id.clone(),
            context_window: model.context_window,
            thinking: model.thinking_support,
            thinking_levels: model.thinking_levels.clone(),
            fast: model.fast_support,
            vision: model.supports_vision(),
            image_limits: model.image_limits.clone(),
        }
    }
}

fn wire_limits(limits: ImageLimits) -> config::ImageLimits {
    let ImageLimits {
        max_image_edge,
        max_image_bytes,
        max_images,
        max_request_image_bytes,
    } = limits;
    config::ImageLimits {
        max_image_edge,
        max_image_bytes,
        max_images,
        max_request_image_bytes,
    }
}

fn shown_limits(limits: config::ImageLimits) -> ImageLimits {
    let config::ImageLimits {
        max_image_edge,
        max_image_bytes,
        max_images,
        max_request_image_bytes,
    } = limits;
    ImageLimits {
        max_image_edge,
        max_image_bytes,
        max_images,
        max_request_image_bytes,
    }
}

/// Of a [`config::AgentConfig`].
pub fn read_config(json: &str) -> serde_json::Result<ShownConfig> {
    serde_json::from_str::<config::AgentConfig>(json).map(Into::into)
}

impl From<ShownConfig> for config::AgentConfig {
    fn from(shown: ShownConfig) -> Self {
        let ShownConfig {
            generation,
            model:
                ShownModel {
                    id,
                    context_window,
                    thinking,
                    thinking_levels,
                    fast,
                    vision,
                    image_limits,
                },
            settings,
            workflow,
            mode,
            mode_label,
            mode_tools,
            cwd,
        } = shown;
        Self {
            generation,
            model: config::ConfiguredModel {
                id,
                context_window,
                thinking: thinking.map(|thinking| match thinking {
                    ThinkingSupport::No => WireThinking::No,
                    ThinkingSupport::Yes => WireThinking::Yes,
                    ThinkingSupport::Required => WireThinking::Required,
                }),
                thinking_levels,
                fast: fast.map(|fast| match fast {
                    FastSupport::Pending => WireFast::Pending,
                    FastSupport::Supported => WireFast::Supported,
                    FastSupport::Unsupported => WireFast::Unsupported,
                }),
                vision,
                image_limits: (image_limits != ImageLimits::default())
                    .then(|| wire_limits(image_limits)),
            },
            settings,
            workflow,
            mode: config::Mode {
                id: mode.id().key().to_owned(),
                label: mode_label,
                plan_path: mode
                    .plan_path()
                    .map(|path| path.to_string_lossy().into_owned()),
                tools: mode_tools,
            },
            cwd: cwd.to_string_lossy().into_owned(),
        }
    }
}

impl From<config::AgentConfig> for ShownConfig {
    fn from(wire: config::AgentConfig) -> Self {
        let config::AgentConfig {
            generation,
            model:
                config::ConfiguredModel {
                    id,
                    context_window,
                    thinking,
                    thinking_levels,
                    fast,
                    vision,
                    image_limits,
                },
            settings,
            workflow,
            mode:
                config::Mode {
                    id: mode,
                    label,
                    plan_path,
                    tools,
                },
            cwd,
        } = wire;
        Self {
            generation,
            model: ShownModel {
                id,
                context_window,
                thinking: thinking.map(|thinking| match thinking {
                    WireThinking::No => ThinkingSupport::No,
                    WireThinking::Yes => ThinkingSupport::Yes,
                    WireThinking::Required => ThinkingSupport::Required,
                }),
                thinking_levels,
                fast: fast.map(|fast| match fast {
                    WireFast::Pending => FastSupport::Pending,
                    WireFast::Supported => FastSupport::Supported,
                    WireFast::Unsupported => FastSupport::Unsupported,
                }),
                vision,
                image_limits: image_limits.map_or_else(Default::default, shown_limits),
            },
            settings,
            workflow,
            mode: match (ModeId::parse(&mode), plan_path) {
                (_, Some(path)) => AgentMode::Plan(path.into()),
                (ModeId::Build, None) => AgentMode::Build,
                (id @ (ModeId::Plan | ModeId::Custom(_)), None) => AgentMode::Custom(id),
            },
            mode_label: label,
            mode_tools: tools,
            cwd: cwd.into(),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::sync::Arc;

    use makima_agent::{AgentMode, ModeId};
    use makima_domain::ThinkingLevels;
    use makima_protocol::config::AgentConfig;
    use makima_providers::model::FastSupport;
    use makima_providers::{
        Effort, ImageLimits, ModelId, ModelSettings, ThinkingConfig, ThinkingSupport,
    };
    use serde_json::{from_value, to_value};
    use test_case::test_case;

    use super::{ShownConfig, ShownModel};

    const PLAN: &str = "/plans/next.md";
    const REVIEW: &str = "review";

    #[test_case(AgentMode::Build; "build")]
    #[test_case(AgentMode::Plan(PLAN.into()); "plan")]
    #[test_case(AgentMode::Custom(ModeId::Custom(Arc::from(REVIEW))); "custom")]
    fn a_config_survives_the_wire(mode: AgentMode) {
        let shown = ShownConfig {
            generation: 3,
            model: ShownModel {
                id: ModelId::new("test", "model"),
                context_window: 1000,
                thinking: Some(ThinkingSupport::Required),
                thinking_levels: Some(ThinkingLevels {
                    high: ThinkingConfig::Budget(6_400),
                    max_budget: Some(32_000),
                    ..ThinkingLevels::default()
                }),
                fast: Some(FastSupport::Pending),
                vision: true,
                image_limits: ImageLimits {
                    max_images: 7,
                    max_request_image_bytes: Some(9),
                    ..ImageLimits::default()
                },
            },
            settings: ModelSettings {
                thinking: ThinkingConfig::Effort(Effort::High),
                fast: true,
            },
            workflow: true,
            mode,
            mode_label: Some(REVIEW.into()),
            mode_tools: Some(vec!["read".into()]),
            cwd: PathBuf::from("/work"),
        };
        let line = to_value(AgentConfig::from(shown.clone())).unwrap();
        let back: AgentConfig = from_value(line).unwrap();
        assert_eq!(ShownConfig::from(back), shown);
    }
}
