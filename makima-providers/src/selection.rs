use crate::{Model, ThinkingSupport};
use makima_domain::{ThinkingLevels, ThinkingRow};

pub use makima_domain::{
    FAST_VALUES, MODEL_FAST_KEY, MODEL_THINKING_KEY, ModelId, ModelIdError, ModelIdPatch,
    ModelOption, ModelSelection, ModelSelectionError, ModelSelectionPatch, ModelSettings,
    ModelSettingsPatch, parse_fast, parse_thinking,
};

const THINKING_REQUIRED_NOTE: &str = "off uses minimal effort";

/// The [`ModelOption`]s a provider-adjusted model accepts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelCapabilities {
    pub thinking: ThinkingSupport,
    pub thinking_levels: Option<ThinkingLevels>,
    pub fast: bool,
}

impl ModelCapabilities {
    pub const NONE: Self = Self {
        thinking: ThinkingSupport::No,
        thinking_levels: None,
        fast: false,
    };

    pub fn supports(&self, option: ModelOption) -> bool {
        match option {
            ModelOption::Thinking => self.thinking != ThinkingSupport::No,
            ModelOption::Fast => self.fast,
        }
    }

    /// The [`ModelOption::presets`] this model has.
    pub fn presets(&self, option: ModelOption) -> Vec<&'static str> {
        match option {
            ModelOption::Thinking => ThinkingRow::offered(self.thinking_levels.as_ref())
                .into_iter()
                .map(|row| row.name)
                .collect(),
            ModelOption::Fast => option.presets().to_vec(),
        }
    }

    /// A caveat worth showing beside a supported option.
    pub fn note(&self, option: ModelOption) -> Option<&'static str> {
        match option {
            ModelOption::Thinking => {
                (self.thinking == ThinkingSupport::Required).then_some(THINKING_REQUIRED_NOTE)
            }
            ModelOption::Fast => None,
        }
    }
}

impl From<&Model> for ModelCapabilities {
    fn from(model: &Model) -> Self {
        Self {
            thinking: if model.requires_thinking() {
                ThinkingSupport::Required
            } else if model.supports_thinking() == Some(true) {
                ThinkingSupport::Yes
            } else {
                ThinkingSupport::No
            },
            thinking_levels: model.thinking_levels.clone(),
            fast: model.supports_fast(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        FAST_VALUES, ModelCapabilities, ModelId, ModelOption, ModelSelection, ModelSelectionPatch,
        ModelSettings, ThinkingLevels,
    };
    use crate::model::FastSupport;
    use crate::{Effort, Model, ModelReport, ModelResolved, ThinkingConfig, ThinkingSupport};
    use serde_json::json;
    use test_case::test_case;

    const PROVIDER: &str = "anthropic";
    const MODEL: &str = "claude-opus-4-6";

    #[test]
    fn resolved_selection_is_flat_and_reports_like_plain() {
        let model = Model::from_id(ModelId::new(PROVIDER, MODEL));
        let settings = ModelSettings {
            thinking: ThinkingConfig::Effort(Effort::High),
            fast: true,
        };
        let resolved = serde_json::to_value(ModelReport::Resolved(Box::new(
            model.clone().resolve(settings),
        )))
        .unwrap();
        let plain = serde_json::to_value(ModelReport::Unresolved(model.select(settings))).unwrap();
        assert_eq!(
            plain,
            json!({"provider": PROVIDER, "id": MODEL, "thinking": "high", "fast": true})
        );
        for key in ["provider", "id", "thinking", "fast"] {
            assert_eq!(resolved[key], plain[key], "{key}");
        }
        assert!(resolved["context_window"].is_number());
        assert_eq!(
            serde_json::from_value::<ModelSelectionPatch>(resolved).unwrap(),
            ModelSelectionPatch::from(model.select(settings))
        );
    }

    #[test]
    fn model_defaults_clamp_to_capabilities() {
        let mut model = Model::from_id(ModelId::new(PROVIDER, MODEL));
        model.thinking_support = Some(ThinkingSupport::Required);
        let selection = ModelSelection::from(&model);
        assert_eq!(selection.model, model.id);
        assert_eq!(
            selection.settings.thinking,
            ThinkingConfig::Effort(Effort::Minimal)
        );
        assert_eq!(ModelResolved::from(model).map(ModelId::from), selection);
    }

    #[test_case(ThinkingSupport::No, FastSupport::Supported, false, true, None; "fast_only")]
    #[test_case(ThinkingSupport::Required, FastSupport::Pending, true, false, Some("off uses minimal effort"); "required_thinking_pending_fast")]
    fn capabilities_follow_provider_adjusted_model(
        thinking: ThinkingSupport,
        fast: FastSupport,
        supports_thinking: bool,
        supports_fast: bool,
        thinking_note: Option<&str>,
    ) {
        let mut model = Model::from_id(ModelId::new(PROVIDER, MODEL));
        model.thinking_support = Some(thinking);
        model.fast_support = Some(fast);
        let capabilities = ModelCapabilities::from(&model);
        assert_eq!(
            capabilities.supports(ModelOption::Thinking),
            supports_thinking
        );
        assert_eq!(capabilities.supports(ModelOption::Fast), supports_fast);
        assert_eq!(capabilities.note(ModelOption::Thinking), thinking_note);
    }

    #[test]
    fn capabilities_offer_only_the_levels_of_the_model() {
        let high = ThinkingConfig::Effort(Effort::High);
        let mut model = Model::from_id(ModelId::new(PROVIDER, MODEL));
        let undeclared = ModelCapabilities::from(&model);
        assert_eq!(
            undeclared.presets(ModelOption::Thinking),
            ModelOption::Thinking.presets()
        );
        model.thinking_levels = Some(ThinkingLevels {
            adaptive: high,
            high,
            max: high,
            ..ThinkingLevels::default()
        });
        let declared = ModelCapabilities::from(&model);
        assert_eq!(declared.presets(ModelOption::Thinking), ["off", "high"]);
        assert_eq!(declared.presets(ModelOption::Fast), FAST_VALUES);
    }
}
