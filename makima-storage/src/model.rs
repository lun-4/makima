//! The default model and the recent-model list. Both were plain
//! `provider/model-id` text before models became structured; that text still
//! reads, and every write uses the structured form.

use std::fs;

use makima_domain::ModelId;
use serde::{Deserialize, Serialize};
use tracing::warn;

use crate::{StateDir, StorageError, atomic_write, read_trimmed};

pub const MODEL_FILE: &str = "model";
const RECENT_FILE: &str = "recent-models";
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

pub fn persist_model(dir: &StateDir, model: &ModelId) -> Result<(), StorageError> {
    atomic_write(&dir.path().join(MODEL_FILE), &serde_json::to_vec(model)?)
}

pub fn read_model(dir: &StateDir) -> Option<ModelId> {
    let path = dir.path().join(MODEL_FILE);
    let raw = read_trimmed(&path)?;
    let model = serde_json::from_str::<StoredModel>(&raw)
        .unwrap_or(StoredModel::Legacy(raw))
        .into_id();
    if model.is_none() {
        warn!(path = %path.display(), "default model unreadable, ignoring it");
    }
    model
}

#[derive(Serialize)]
struct RecentList<'a>(&'a [ModelId]);

pub fn push_recent(dir: &StateDir, model: &ModelId) -> Vec<ModelId> {
    let mut recents = read_recents(dir);
    recents.retain(|recent| recent != model);
    recents.insert(0, model.clone());
    recents.truncate(MAX_RECENTS);
    write_recents(dir, &recents);
    recents
}

pub fn read_recents(dir: &StateDir) -> Vec<ModelId> {
    let path = dir.path().join(RECENT_FILE);
    let Ok(raw) = fs::read_to_string(&path) else {
        return Vec::new();
    };
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Vec::new();
    }
    serde_json::from_str::<Vec<StoredModel>>(trimmed)
        .map(|list| list.into_iter().filter_map(StoredModel::into_id).collect())
        .unwrap_or_else(|error| {
            warn!(path = %path.display(), %error, "recent models unreadable, starting over");
            Vec::new()
        })
}

fn write_recents(dir: &StateDir, recents: &[ModelId]) {
    let path = dir.path().join(RECENT_FILE);
    let written = serde_json::to_vec_pretty(&RecentList(recents))
        .map_err(StorageError::from)
        .and_then(|json| atomic_write(&path, &json));
    if let Err(error) = written {
        warn!(path = %path.display(), %error, "recent models not saved");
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
    fn unusable_default_reads_as_none(content: &str) {
        let tmp = TempDir::new().unwrap();
        let dir = state_dir(&tmp);
        fs::write(dir.path().join(MODEL_FILE), content).unwrap();
        assert!(read_model(&dir).is_none());
    }

    #[test]
    fn previous_version_text_default_still_reads() {
        let tmp = TempDir::new().unwrap();
        let dir = state_dir(&tmp);
        fs::write(dir.path().join(MODEL_FILE), format!("{LEGACY_TEXT}\n")).unwrap();
        assert_eq!(read_model(&dir), Some(legacy()));
    }

    #[test]
    fn previous_version_text_recents_read_and_rewrite_structured() {
        let tmp = TempDir::new().unwrap();
        let dir = state_dir(&tmp);
        fs::write(
            dir.path().join(RECENT_FILE),
            serde_json::to_string(&[LEGACY_TEXT, "anthropic/claude-sonnet-4"]).unwrap(),
        )
        .unwrap();
        assert_eq!(read_recents(&dir), [legacy(), sonnet()]);

        push_recent(&dir, &nano());
        let written = fs::read_to_string(dir.path().join(RECENT_FILE)).unwrap();
        assert!(!written.contains(LEGACY_TEXT));
        assert_eq!(read_recents(&dir), [nano(), legacy(), sonnet()]);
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
    fn read_recents_handles_missing_or_invalid() {
        let tmp = TempDir::new().unwrap();
        let dir = state_dir(&tmp);

        assert!(read_recents(&dir).is_empty());

        fs::write(dir.path().join(RECENT_FILE), "not json").unwrap();
        assert!(read_recents(&dir).is_empty());

        fs::write(dir.path().join(RECENT_FILE), "  \n").unwrap();
        assert!(read_recents(&dir).is_empty());
    }
}
