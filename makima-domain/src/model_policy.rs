use crate::model_id::ModelId;
use globset::{GlobBuilder, GlobSet, GlobSetBuilder};
use thiserror::Error;

/// A glob pattern in `allowed_models` or `excluded_models` that does not compile.
#[derive(Debug, Error)]
#[error("{field} contains invalid glob pattern `{pattern}`: {source}")]
pub struct ModelPatternError {
    pub field: &'static str,
    pub pattern: String,
    #[source]
    pub source: globset::Error,
}

#[derive(Debug, Clone)]
pub struct ModelPolicy {
    allowed: GlobSet,
    excluded: GlobSet,
    has_allowed_models: bool,
}

impl Default for ModelPolicy {
    fn default() -> Self {
        Self::allow_all()
    }
}

impl ModelPolicy {
    fn allow_all() -> Self {
        Self::new(&[], &[]).expect("empty model policy is valid")
    }

    pub fn new(
        allowed_models: &[String],
        excluded_models: &[String],
    ) -> Result<Self, ModelPatternError> {
        Ok(Self {
            allowed: Self::compile("allowed_models", allowed_models)?,
            excluded: Self::compile("excluded_models", excluded_models)?,
            has_allowed_models: !allowed_models.is_empty(),
        })
    }

    fn compile(field: &'static str, patterns: &[String]) -> Result<GlobSet, ModelPatternError> {
        let mut globset = GlobSetBuilder::new();
        for pattern in patterns {
            let glob = GlobBuilder::new(pattern)
                .literal_separator(false)
                .build()
                .map_err(|source| ModelPatternError {
                    field,
                    pattern: pattern.clone(),
                    source,
                })?;
            globset.add(glob);
        }
        globset.build().map_err(|source| ModelPatternError {
            field,
            pattern: String::new(),
            source,
        })
    }

    pub fn is_restrictive(&self) -> bool {
        self.has_allowed_models || !self.excluded.is_empty()
    }

    /// Patterns are written against the `provider/model-id` text.
    pub fn allows(&self, model: &ModelId) -> bool {
        (!self.has_allowed_models || self.allowed.is_match(model.to_string()))
            && !self.excludes(model)
    }

    /// Whether `excluded_models` names {model}, as opposed to `allowed_models`
    /// leaving it out.
    pub fn excludes(&self, model: &ModelId) -> bool {
        self.excluded.is_match(model.to_string())
    }
}
