use crate::model_id::{ModelId, ModelIdError, ModelIdPatch};
use crate::{THINKING_OPTIONS, ThinkingConfig};
use serde::{Deserialize, Deserializer, Serialize, Serializer, de};
use thiserror::Error;

pub const MODEL_THINKING_KEY: &str = "thinking";
pub const MODEL_FAST_KEY: &str = "fast";
pub const FAST_VALUES: [&str; 2] = ["true", "false"];

/// The per-request options a selection carries besides the model itself.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelSettings {
    #[serde(with = "thinking")]
    pub thinking: ThinkingConfig,
    pub fast: bool,
}

/// Partial [`ModelSettings`]. Deserialising goes through the same parsing as
/// `/model` arguments: thinking aliases, a budget as a number, and fast as a
/// flag or its text.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelSettingsPatch {
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "optional_thinking"
    )]
    pub thinking: Option<ThinkingConfig>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "optional_fast"
    )]
    pub fast: Option<bool>,
}

impl ModelSettingsPatch {
    pub fn is_empty(&self) -> bool {
        self.thinking.is_none() && self.fast.is_none()
    }

    pub fn apply(self, settings: ModelSettings) -> ModelSettings {
        ModelSettings {
            thinking: self.thinking.unwrap_or(settings.thinking),
            fast: self.fast.unwrap_or(settings.fast),
        }
    }

    pub fn set_option(&mut self, key: &str, value: &str) -> Result<(), ModelSelectionError> {
        let option =
            ModelOption::from_key(key).ok_or_else(|| ModelSelectionError::Unknown(key.into()))?;
        if option.get(self).is_some() {
            return Err(ModelSelectionError::Duplicate(key.into()));
        }
        option.set(self, Some(value))
    }
}

impl From<ModelSettings> for ModelSettingsPatch {
    fn from(settings: ModelSettings) -> Self {
        Self {
            thinking: Some(settings.thinking),
            fast: Some(settings.fast),
        }
    }
}

/// A partial selection: any of the address and the settings may be absent.
/// Unknown keys are ignored, so a model or a reported selection passes through.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelSelectionPatch {
    #[serde(flatten)]
    pub model: ModelIdPatch,
    #[serde(flatten)]
    pub settings: ModelSettingsPatch,
}

impl ModelSelectionPatch {
    pub fn set_model(&mut self, model: ModelId) -> Result<(), ModelSelectionError> {
        if !self.model.is_empty() {
            return Err(ModelSelectionError::MultipleModels);
        }
        self.model = model.into();
        Ok(())
    }

    pub fn model_id(&self) -> Option<ModelId> {
        self.model.model_id()
    }

    pub fn set_option(&mut self, key: &str, value: &str) -> Result<(), ModelSelectionError> {
        self.settings.set_option(key, value)
    }

    pub fn has_option_overrides(&self) -> bool {
        !self.settings.is_empty()
    }

    pub fn is_empty(&self) -> bool {
        self.model.is_empty() && self.settings.is_empty()
    }
}

impl From<ModelId> for ModelSelectionPatch {
    fn from(model: ModelId) -> Self {
        Self {
            model: model.into(),
            settings: ModelSettingsPatch::default(),
        }
    }
}

impl From<ModelSelection> for ModelSelectionPatch {
    fn from(selection: ModelSelection) -> Self {
        Self {
            model: selection.model.into(),
            settings: selection.settings.into(),
        }
    }
}

/// A complete selection: the model, addressed by `M`, and the settings it
/// runs under. The plain form addresses it by [`ModelId`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelSelection<M = ModelId> {
    #[serde(flatten)]
    pub model: M,
    #[serde(flatten)]
    pub settings: ModelSettings,
}

impl<M> ModelSelection<M> {
    pub fn new(model: M, settings: ModelSettings) -> Self {
        Self { model, settings }
    }

    pub fn map<N>(self, f: impl FnOnce(M) -> N) -> ModelSelection<N> {
        ModelSelection {
            model: f(self.model),
            settings: self.settings,
        }
    }
}

/// The options a selection can override besides the model itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ModelOption {
    Thinking,
    Fast,
}

impl ModelOption {
    pub const ALL: [Self; 2] = [Self::Thinking, Self::Fast];

    pub fn from_key(key: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|option| option.key() == key)
    }

    pub fn key(self) -> &'static str {
        match self {
            Self::Thinking => MODEL_THINKING_KEY,
            Self::Fast => MODEL_FAST_KEY,
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            Self::Thinking => "Thinking",
            Self::Fast => "Fast",
        }
    }

    pub fn description(self) -> &'static str {
        match self {
            Self::Thinking => "Reasoning effort used for future requests",
            Self::Fast => "Use the model's fast service tier",
        }
    }

    pub fn presets(self) -> &'static [&'static str] {
        match self {
            Self::Thinking => &THINKING_OPTIONS,
            Self::Fast => &FAST_VALUES,
        }
    }

    /// Whether values outside [`Self::presets`] are accepted, such as token budgets.
    pub fn accepts_free_input(self) -> bool {
        match self {
            Self::Thinking => true,
            Self::Fast => false,
        }
    }

    pub fn get(self, selection: &ModelSettingsPatch) -> Option<String> {
        match self {
            Self::Thinking => selection.thinking.map(|value| value.to_string()),
            Self::Fast => selection.fast.map(|value| value.to_string()),
        }
    }

    /// Parses `value` into `selection`; `None` clears the override.
    pub fn set(
        self,
        selection: &mut ModelSettingsPatch,
        value: Option<&str>,
    ) -> Result<(), ModelSelectionError> {
        match self {
            Self::Thinking => selection.thinking = value.map(parse_thinking).transpose()?,
            Self::Fast => selection.fast = value.map(parse_fast).transpose()?,
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Error, PartialEq, Eq)]
pub enum ModelSelectionError {
    #[error("duplicate model option: {0}")]
    Duplicate(String),
    #[error("unknown model option: {0}")]
    Unknown(String),
    #[error(transparent)]
    InvalidModel(#[from] ModelIdError),
    #[error("expected at most one model")]
    MultipleModels,
    #[error("fast must be true or false")]
    InvalidFast,
    #[error("{0}")]
    InvalidThinking(String),
}

pub fn parse_thinking(value: &str) -> Result<ThinkingConfig, ModelSelectionError> {
    ThinkingConfig::parse_setting(value)
        .map_err(|error| ModelSelectionError::InvalidThinking(error.to_string()))
}

pub fn parse_fast(value: &str) -> Result<bool, ModelSelectionError> {
    match value {
        "true" => Ok(true),
        "false" => Ok(false),
        _ => Err(ModelSelectionError::InvalidFast),
    }
}

pub mod thinking {
    use super::{Deserialize, Deserializer, Serializer, ThinkingConfig, de, parse_thinking};

    /// A setting as text, a token budget, or a flag.
    #[derive(Deserialize)]
    #[serde(untagged)]
    pub(super) enum Value {
        Setting(String),
        Budget(u32),
        Flag(bool),
    }

    impl Value {
        pub(super) fn parse<E: de::Error>(self) -> Result<ThinkingConfig, E> {
            let setting = match self {
                Self::Setting(value) => value,
                Self::Budget(tokens) => tokens.to_string(),
                Self::Flag(flag) => flag.to_string(),
            };
            parse_thinking(&setting).map_err(E::custom)
        }
    }

    pub fn serialize<S: Serializer>(
        value: &ThinkingConfig,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        match value {
            ThinkingConfig::Budget(tokens) => serializer.serialize_u32(*tokens),
            value => serializer.serialize_str(&value.to_string()),
        }
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<ThinkingConfig, D::Error> {
        Value::deserialize(deserializer)?.parse()
    }
}

pub mod optional_thinking {
    use super::{Deserialize, Deserializer, Serializer, ThinkingConfig, thinking};

    pub fn serialize<S: Serializer>(
        value: &Option<ThinkingConfig>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        match value {
            Some(value) => thinking::serialize(value, serializer),
            None => serializer.serialize_none(),
        }
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<ThinkingConfig>, D::Error> {
        Option::<thinking::Value>::deserialize(deserializer)?
            .map(thinking::Value::parse)
            .transpose()
    }
}

fn optional_fast<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<bool>, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Fast {
        Flag(bool),
        Text(String),
    }

    Option::<Fast>::deserialize(deserializer)?
        .map(|fast| match fast {
            Fast::Flag(flag) => Ok(flag),
            Fast::Text(text) => parse_fast(&text).map_err(de::Error::custom),
        })
        .transpose()
}

#[cfg(test)]
mod tests {
    use super::{
        MODEL_FAST_KEY, MODEL_THINKING_KEY, ModelOption, ModelSelection, ModelSelectionError,
        ModelSelectionPatch, ModelSettings, ModelSettingsPatch,
    };
    use crate::model_id::ModelId;
    use crate::{Effort, ThinkingConfig};
    use serde_json::{Value, json};
    use test_case::test_case;

    const PROVIDER: &str = "openai";
    const MODEL: &str = "gpt-5";

    fn built(
        model: Option<ModelId>,
        options: &[(&str, &str)],
    ) -> Result<ModelSelectionPatch, ModelSelectionError> {
        let mut selection = ModelSelectionPatch::default();
        if let Some(model) = model {
            selection.set_model(model)?;
        }
        for (key, value) in options {
            selection.set_option(key, value)?;
        }
        Ok(selection)
    }

    /// Structured input and `/model` arguments agree on every value.
    #[test_case(json!({"provider": PROVIDER, "id": MODEL}), true, &[]; "model_only")]
    #[test_case(json!({"thinking": "high"}), false, &[(MODEL_THINKING_KEY, "high")]; "thinking_text")]
    #[test_case(json!({"thinking": 2048}), false, &[(MODEL_THINKING_KEY, "2048")]; "thinking_budget")]
    #[test_case(json!({"thinking": 0}), false, &[(MODEL_THINKING_KEY, "0")]; "thinking_zero_budget")]
    #[test_case(json!({"thinking": true}), false, &[(MODEL_THINKING_KEY, "true")]; "thinking_flag")]
    #[test_case(json!({"thinking": "nope"}), false, &[(MODEL_THINKING_KEY, "nope")]; "thinking_invalid")]
    #[test_case(json!({"fast": true}), false, &[(MODEL_FAST_KEY, "true")]; "fast_flag")]
    #[test_case(json!({"fast": "false"}), false, &[(MODEL_FAST_KEY, "false")]; "fast_text")]
    #[test_case(json!({"fast": "yes"}), false, &[(MODEL_FAST_KEY, "yes")]; "fast_invalid")]
    fn structured_input_matches_command_options(
        input: Value,
        names_model: bool,
        options: &[(&str, &str)],
    ) {
        let structured = serde_json::from_value::<ModelSelectionPatch>(input).map_err(|_| ());
        let command =
            built(names_model.then(|| ModelId::new(PROVIDER, MODEL)), options).map_err(|_| ());
        assert_eq!(structured, command);
    }

    #[test]
    fn structured_input_ignores_model_fields() {
        let input = json!({
            "provider": PROVIDER,
            "id": MODEL,
            "context_window": 400_000,
            "thinking_support": "yes",
            "thinking": "high",
        });
        let selection = serde_json::from_value::<ModelSelectionPatch>(input).unwrap();
        assert_eq!(selection.model_id(), Some(ModelId::new(PROVIDER, MODEL)));
        assert_eq!(
            selection.settings.thinking,
            Some(ThinkingConfig::Effort(Effort::High))
        );
    }

    #[test]
    fn structured_input_rejects_partial_model() {
        assert!(
            serde_json::from_value::<ModelSelectionPatch>(json!({"provider": PROVIDER})).is_err()
        );
    }

    #[test_case(ThinkingConfig::Off, json!("off"); "disabled")]
    #[test_case(ThinkingConfig::Adaptive, json!("adaptive"); "adaptive")]
    #[test_case(ThinkingConfig::Effort(Effort::High), json!("high"); "effort")]
    #[test_case(ThinkingConfig::Budget(2048), json!(2048); "budget")]
    fn complete_selection_is_flat_and_round_trips_as_patch(
        thinking: ThinkingConfig,
        expected: Value,
    ) {
        let selection = ModelSelection::new(
            ModelId::new(PROVIDER, MODEL),
            ModelSettings {
                thinking,
                fast: false,
            },
        );
        let value = serde_json::to_value(&selection).unwrap();
        assert_eq!(
            value,
            json!({"provider": PROVIDER, "id": MODEL, "thinking": expected, "fast": false})
        );
        assert_eq!(
            serde_json::from_value::<ModelSelection>(value.clone()).unwrap(),
            selection
        );
        assert_eq!(
            serde_json::from_value::<ModelSelectionPatch>(value).unwrap(),
            ModelSelectionPatch::from(selection)
        );
    }

    #[test]
    fn empty_patch_serializes_to_empty_table() {
        assert_eq!(
            serde_json::to_value(ModelSelectionPatch::default()).unwrap(),
            json!({})
        );
    }

    #[test_case(ModelOption::Thinking, "on", "adaptive"; "thinking_alias_is_canonical")]
    #[test_case(ModelOption::Thinking, "2048", "2048"; "thinking_budget")]
    #[test_case(ModelOption::Fast, "false", "false"; "explicit_disabled_fast")]
    fn option_set_get_round_trips_canonically(option: ModelOption, value: &str, expected: &str) {
        let mut settings = ModelSettingsPatch::default();
        option.set(&mut settings, Some(value)).unwrap();
        assert_eq!(option.get(&settings).as_deref(), Some(expected));
        option.set(&mut settings, None).unwrap();
        assert!(settings.is_empty());
    }
}
