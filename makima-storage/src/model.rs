//! The default model and the recent-model list. Both were plain
//! `provider/model-id` text before models became structured; the state-file
//! import still reads that text, and the store only holds the structured form.

use std::collections::BTreeMap;

use makima_domain::ModelId;
use serde::Deserialize;
use tracing::warn;

use crate::store::{Store, settings};
use crate::{StateDir, StorageError};

pub(crate) const MODEL_FILE: &str = "model";
pub(crate) const RECENT_FILE: &str = "recent-models";
const MAX_RECENTS: usize = 4;

/// A stored model: the structured form, or the text earlier versions wrote.
#[derive(Deserialize)]
#[serde(untagged)]
enum StoredModel {
    Id(ModelId),
    Legacy(String),
}

impl StoredModel {
    fn into_id(self) -> Option<ModelId> {
        match self {
            Self::Id(model) => Some(model),
            Self::Legacy(text) => ModelId::parse(&text).ok(),
        }
    }
}

/// The legacy `model` file: JSON, or the bare text earlier versions wrote.
pub(crate) fn parse_model(raw: &str) -> Option<ModelId> {
    let raw = raw.trim();
    serde_json::from_str::<StoredModel>(raw)
        .unwrap_or_else(|_| StoredModel::Legacy(raw.to_owned()))
        .into_id()
}

/// The legacy `recent-models` file, newest first, unparseable entries dropped.
pub(crate) fn parse_recents(raw: &str) -> Result<Vec<ModelId>, serde_json::Error> {
    let raw = raw.trim();
    if raw.is_empty() {
        return Ok(Vec::new());
    }
    Ok(serde_json::from_str::<Vec<StoredModel>>(raw)?
        .into_iter()
        .filter_map(StoredModel::into_id)
        .collect())
}

/// The legacy `model-tiers` file, keyed by tier name; an entry that does not
/// name a model is dropped.
pub(crate) fn parse_tier_overrides(
    raw: &str,
) -> Result<BTreeMap<String, ModelId>, serde_json::Error> {
    Ok(serde_json::from_str::<BTreeMap<String, StoredModel>>(raw)?
        .into_iter()
        .filter_map(|(tier, model)| Some((tier, model.into_id()?)))
        .collect())
}

pub fn persist_model(dir: &StateDir, model: &ModelId) -> Result<(), StorageError> {
    Ok(settings::write_json(
        dir.store()?.as_ref(),
        settings::MODEL,
        model,
    )?)
}

pub fn read_model(dir: &StateDir) -> Option<ModelId> {
    dir.store()
        .and_then(|store| settings::read_json(store.as_ref(), settings::MODEL))
        .unwrap_or_else(|error| {
            warn!(%error, "default model unreadable, ignoring it");
            None
        })
}

/// The recent-model rows the store keeps, decoded; a row that no longer
/// decodes is skipped.
fn decode_recents(rows: Vec<String>) -> Vec<ModelId> {
    rows.iter()
        .filter_map(|row| serde_json::from_str(row).ok())
        .collect()
}

pub fn push_recent(dir: &StateDir, model: &ModelId) -> Vec<ModelId> {
    let pushed = dir
        .store()
        .map_err(StorageError::from)
        .and_then(|store| push_recent_row(store.as_ref(), model));
    match pushed {
        Ok(rows) => decode_recents(rows),
        Err(error) => {
            warn!(%error, "recent models not saved");
            vec![model.clone()]
        }
    }
}

pub(crate) fn push_recent_row(
    store: &dyn Store,
    model: &ModelId,
) -> Result<Vec<String>, StorageError> {
    Ok(store.push_recent_model(&serde_json::to_string(model)?, MAX_RECENTS)?)
}

pub fn read_recents(dir: &StateDir) -> Vec<ModelId> {
    match dir
        .store()
        .and_then(|store| store.recent_models(MAX_RECENTS))
    {
        Ok(rows) => decode_recents(rows),
        Err(error) => {
            warn!(%error, "recent models unreadable, starting over");
            Vec::new()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;
    use test_case::test_case;

    const LEGACY_TEXT: &str = "openrouter/openai/gpt-oss-120b";

    fn sonnet() -> ModelId {
        ModelId::new("anthropic", "claude-sonnet-4")
    }

    fn nano() -> ModelId {
        ModelId::new("openai", "gpt-5.4-nano")
    }

    fn legacy() -> ModelId {
        ModelId::new("openrouter", "openai/gpt-oss-120b")
    }

    fn state_dir(tmp: &TempDir) -> StateDir {
        StateDir::from_path(tmp.path().to_path_buf())
    }

    #[test]
    fn round_trip() {
        let tmp = TempDir::new().unwrap();
        let dir = state_dir(&tmp);

        assert!(read_model(&dir).is_none());

        persist_model(&dir, &sonnet()).unwrap();
        assert_eq!(read_model(&dir), Some(sonnet()));

        persist_model(&dir, &nano()).unwrap();
        assert_eq!(read_model(&dir), Some(nano()));
    }

    #[test_case("  \n" ; "whitespace")]
    #[test_case("" ; "empty")]
    #[test_case("no-slash" ; "unparseable_text")]
    fn unusable_legacy_default_parses_as_none(content: &str) {
        assert!(parse_model(content).is_none());
    }

    #[test_case(&format!("{LEGACY_TEXT}\n") ; "bare_text")]
    #[test_case(&format!("\"{LEGACY_TEXT}\"") ; "json_text")]
    #[test_case(&serde_json::to_string(&legacy()).unwrap() ; "structured")]
    fn legacy_default_parses(content: &str) {
        assert_eq!(parse_model(content), Some(legacy()));
    }

    #[test]
    fn previous_version_text_recents_parse() {
        let raw = serde_json::to_string(&[LEGACY_TEXT, "anthropic/claude-sonnet-4"]).unwrap();
        assert_eq!(parse_recents(&raw).unwrap(), [legacy(), sonnet()]);
    }

    #[test_case("  \n" ; "blank")]
    #[test_case("" ; "empty")]
    fn blank_recents_parse_empty(content: &str) {
        assert!(parse_recents(content).unwrap().is_empty());
    }

    #[test]
    fn push_recent_dedupes_and_orders_most_recent_first() {
        let tmp = TempDir::new().unwrap();
        let dir = state_dir(&tmp);

        push_recent(&dir, &sonnet());
        push_recent(&dir, &nano());
        assert_eq!(read_recents(&dir), [nano(), sonnet()]);

        push_recent(&dir, &sonnet());
        assert_eq!(read_recents(&dir), [sonnet(), nano()]);
    }

    #[test]
    fn push_recent_caps_at_max() {
        let tmp = TempDir::new().unwrap();
        let dir = state_dir(&tmp);

        for i in 0..(MAX_RECENTS + 3) {
            push_recent(&dir, &ModelId::new("p", format!("model-{i}")));
        }
        let recents = read_recents(&dir);
        assert_eq!(recents.len(), MAX_RECENTS);
        assert_eq!(
            recents[0],
            ModelId::new("p", format!("model-{}", MAX_RECENTS + 2))
        );
    }

    #[test]
    fn push_recent_returns_final_list() {
        let tmp = TempDir::new().unwrap();
        let dir = state_dir(&tmp);

        let recents = push_recent(&dir, &sonnet());
        assert_eq!(recents, vec![sonnet()]);
        assert_eq!(recents, read_recents(&dir));
    }

    #[test]
    fn read_recents_starts_empty() {
        let tmp = TempDir::new().unwrap();
        assert!(read_recents(&state_dir(&tmp)).is_empty());
    }
}
