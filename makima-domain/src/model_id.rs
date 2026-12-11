use serde::{Deserialize, Serialize};
use std::fmt;
use std::str::FromStr;
use std::sync::Arc;
use thiserror::Error;

const SEPARATOR: char = '/';

#[derive(Debug, Clone, Copy, Error, PartialEq, Eq)]
pub enum ModelIdError {
    #[error("model must be in 'provider/model' format")]
    InvalidFormat,
    #[error("model needs both a provider and an id")]
    Incomplete,
}

/// The address of one model: the provider that serves it and the id the
/// provider knows it by. The id may itself contain `/`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "ModelIdPatch")]
pub struct ModelId {
    pub provider: Arc<str>,
    pub id: Arc<str>,
}

impl ModelId {
    pub fn new(provider: impl Into<Arc<str>>, id: impl Into<Arc<str>>) -> Self {
        Self {
            provider: provider.into(),
            id: id.into(),
        }
    }

    /// Reads the `provider/model-id` text a human types, splitting on the
    /// first `/`.
    pub fn parse(text: &str) -> Result<Self, ModelIdError> {
        let (provider, id) = text
            .split_once(SEPARATOR)
            .ok_or(ModelIdError::InvalidFormat)?;
        if provider.is_empty() || id.is_empty() {
            return Err(ModelIdError::InvalidFormat);
        }
        Ok(Self::new(provider, id))
    }
}

impl fmt::Display for ModelId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}{SEPARATOR}{}", self.provider, self.id)
    }
}

impl FromStr for ModelId {
    type Err = ModelIdError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        Self::parse(text)
    }
}

/// A model address that may be absent; deserialising rejects one half
/// without the other.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "RawModelIdPatch")]
pub struct ModelIdPatch {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<Arc<str>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<Arc<str>>,
}

#[derive(Deserialize)]
struct RawModelIdPatch {
    #[serde(default)]
    provider: Option<Arc<str>>,
    #[serde(default)]
    id: Option<Arc<str>>,
}

impl ModelIdPatch {
    pub fn is_empty(&self) -> bool {
        self.provider.is_none() && self.id.is_none()
    }

    pub fn model_id(&self) -> Option<ModelId> {
        match (&self.provider, &self.id) {
            (Some(provider), Some(id)) => Some(ModelId::new(provider.clone(), id.clone())),
            _ => None,
        }
    }
}

impl TryFrom<RawModelIdPatch> for ModelIdPatch {
    type Error = ModelIdError;

    fn try_from(raw: RawModelIdPatch) -> Result<Self, Self::Error> {
        let empty = |part: &Option<Arc<str>>| part.as_deref().is_some_and(str::is_empty);
        if empty(&raw.provider) || empty(&raw.id) || raw.provider.is_some() != raw.id.is_some() {
            return Err(ModelIdError::Incomplete);
        }
        Ok(Self {
            provider: raw.provider,
            id: raw.id,
        })
    }
}

impl TryFrom<ModelIdPatch> for ModelId {
    type Error = ModelIdError;

    fn try_from(patch: ModelIdPatch) -> Result<Self, Self::Error> {
        patch.model_id().ok_or(ModelIdError::Incomplete)
    }
}

impl From<ModelId> for ModelIdPatch {
    fn from(model: ModelId) -> Self {
        Self {
            provider: Some(model.provider),
            id: Some(model.id),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{ModelId, ModelIdError, ModelIdPatch};
    use serde_json::{Value, json};
    use test_case::test_case;

    #[test_case("openai/gpt-5", "openai", "gpt-5" ; "plain")]
    #[test_case("p/nvidia/openai/gpt-oss-120b", "p", "nvidia/openai/gpt-oss-120b" ; "nested_id_splits_on_first_slash")]
    fn parse_round_trips_through_display(text: &str, provider: &str, id: &str) {
        let model = ModelId::parse(text).unwrap();
        assert_eq!(model, ModelId::new(provider, id));
        assert_eq!(model.to_string(), text);
    }

    #[test_case("no-slash" ; "no_separator")]
    #[test_case("/gpt-4" ; "missing_provider")]
    #[test_case("openai/" ; "missing_id")]
    fn parse_rejects_malformed_text(text: &str) {
        assert_eq!(ModelId::parse(text), Err(ModelIdError::InvalidFormat));
    }

    #[test]
    fn serializes_as_provider_and_id() {
        let value = serde_json::to_value(ModelId::new("openai", "gpt-5")).unwrap();
        assert_eq!(value, json!({"provider": "openai", "id": "gpt-5"}));
        assert_eq!(
            serde_json::from_value::<ModelId>(value).unwrap(),
            ModelId::new("openai", "gpt-5")
        );
    }

    #[test_case(json!({"provider": "openai"}) ; "provider_only")]
    #[test_case(json!({"id": "gpt-5"}) ; "id_only")]
    #[test_case(json!({"provider": "", "id": "gpt-5"}) ; "empty_provider")]
    #[test_case(json!({"provider": "openai", "id": ""}) ; "empty_id")]
    fn deserialize_rejects_partial_address(input: Value) {
        assert!(serde_json::from_value::<ModelIdPatch>(input.clone()).is_err());
        assert!(serde_json::from_value::<ModelId>(input).is_err());
    }

    #[test]
    fn empty_patch_names_no_model() {
        let patch = serde_json::from_value::<ModelIdPatch>(json!({})).unwrap();
        assert!(patch.is_empty());
        assert_eq!(patch.model_id(), None);
    }
}
