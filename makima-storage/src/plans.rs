use std::{collections::BTreeMap, path::PathBuf, sync::LazyLock};

use crate::{StateDir, StorageError};
use makima_domain::ModelSelectionPatch;
use makima_domain::id::AgentId;
use serde::{Deserialize, Serialize};

pub const PLANS_DIR: &str = "plans";
pub const PLAN_STATE_KEY: &str = "plan/state";
pub const PLAN_STATE_VERSION: u32 = 1;

pub type PlanSlot = BTreeMap<AgentId, PlanEntry>;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlanEntry {
    pub path: PathBuf,
    pub written: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approved: Option<ApprovedPlan>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub staged_model: Option<ModelSelectionPatch>,
    /// The user picked the staged model, also when `staged_model` names none
    /// because it is the current one.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub model_picked: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApprovedPlan {
    pub content: String,
    pub sha256: String,
}
const SLUG_RETRIES: usize = 10;

static ADJECTIVES: LazyLock<Vec<&str>> =
    LazyLock::new(|| load_words(include_str!("words/adjectives.txt")));
static NOUNS: LazyLock<Vec<&str>> = LazyLock::new(|| load_words(include_str!("words/nouns.txt")));

fn load_words(text: &'static str) -> Vec<&'static str> {
    let words: Vec<&str> = text.lines().filter(|l| !l.is_empty()).collect();
    assert!(!words.is_empty(), "word list must not be empty");
    words
}

pub fn new_plan_path(dir: &StateDir) -> Result<PathBuf, StorageError> {
    let plans_dir = dir.ensure_subdir(PLANS_DIR)?;
    for _ in 0..SLUG_RETRIES {
        let path = plans_dir.join(format!("{}.md", generate_slug()));
        if !path.exists() {
            return Ok(path);
        }
    }
    Err(StorageError::SlugCollision)
}

fn generate_slug() -> String {
    let mut buf = [0u8; 12];
    getrandom::fill(&mut buf).expect("rng failed");
    let adj1_idx = u32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]) as usize % ADJECTIVES.len();
    let mut adj2_idx =
        u32::from_le_bytes([buf[4], buf[5], buf[6], buf[7]]) as usize % ADJECTIVES.len();
    let noun_idx = u32::from_le_bytes([buf[8], buf[9], buf[10], buf[11]]) as usize % NOUNS.len();
    if adj1_idx == adj2_idx {
        adj2_idx = (adj2_idx + 1) % ADJECTIVES.len();
    }
    format!(
        "{}-{}-{}",
        ADJECTIVES[adj1_idx], ADJECTIVES[adj2_idx], NOUNS[noun_idx]
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::StateDir;
    use test_case::test_case;

    #[test]
    fn slug_format_invariants() {
        let slug = generate_slug();
        let parts: Vec<&str> = slug.split('-').collect();
        assert_eq!(parts.len(), 3, "expected 3 parts: {slug}");
        assert!(
            parts
                .iter()
                .all(|p| !p.is_empty() && p.chars().all(|c| c.is_ascii_lowercase())),
            "invalid part in slug: {slug}",
        );
        assert_ne!(parts[0], parts[1], "duplicate adjective in slug: {slug}");
    }

    #[test]
    fn new_plan_path_under_plans_dir() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = StateDir::from_path(tmp.path().to_path_buf());
        let path = new_plan_path(&dir).unwrap();
        assert!(path.starts_with(dir.path().join("plans")));
        assert_eq!(path.extension().and_then(|e| e.to_str()), Some("md"));
    }

    #[test_case(false; "unpicked_omits_field_and_reads_back_without_it")]
    #[test_case(true; "picked_round_trips")]
    fn plan_entry_model_picked_serde(model_picked: bool) {
        let entry = PlanEntry {
            path: "plan.md".into(),
            written: true,
            approved: None,
            staged_model: None,
            model_picked,
        };
        let value = serde_json::to_value(&entry).unwrap();
        assert_eq!(value.get("model_picked").is_some(), model_picked);
        assert_eq!(serde_json::from_value::<PlanEntry>(value).unwrap(), entry);
    }
}
