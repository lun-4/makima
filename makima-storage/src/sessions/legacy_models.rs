//! Logs before v4 name a model by its `provider/model-id` text. Their records
//! are rewritten here into the structured form before they are decoded, so
//! the current record types never see the text.

use crate::plans::PLAN_STATE_KEY;
use makima_domain::ModelId;
use serde::Deserialize;
use serde::de::Error as _;
use serde_json::{Map, Value};
use std::collections::HashMap;
use std::sync::Arc;

pub(super) const PENDING_FAST_MODEL_OPTION: &str = "fast_pending_model";
const SPEC_KEY: &str = "spec";
const MODEL_KEY: &str = "model";
const PROVIDER_KEY: &str = "provider";
const ID_KEY: &str = "id";
const PENDING_FAST_MODEL_KEY: &str = "pending_fast_model";
const USAGE_BY_MODEL_KEY: &str = "usage_by_model";
const CONFIG_KIND: &str = "config";
const PLUGIN_KIND: &str = "plugin";
const STAGED_MODEL_KEY: &str = "staged_model";
const PLUGIN_VALUE_KEY: &str = "value";
const STATE_CHANGE_POINTER: &str = "/d/change";
const SPAWN_SELECTION_POINTER: &str = "/d/spec/model";

pub(super) fn parse(text: &str) -> Result<ModelId, serde_json::Error> {
    ModelId::parse(text)
        .map_err(|error| serde_json::Error::custom(format!("legacy model `{text}`: {error}")))
}

fn write_id(object: &mut Map<String, Value>, model: &ModelId) {
    object.insert(PROVIDER_KEY.into(), Value::from(&*model.provider));
    object.insert(ID_KEY.into(), Value::from(&*model.id));
}

fn id_value(model: &ModelId) -> Value {
    let mut object = Map::new();
    write_id(&mut object, model);
    Value::Object(object)
}

/// Rewrites the header's model in place and returns the resolver for the
/// records that follow. A header already holding the structured form keeps it.
pub(crate) fn upgrade_header(header: &mut Value) -> Result<LegacyModels, serde_json::Error> {
    let model = match &header[MODEL_KEY] {
        Value::String(text) => parse(text)?,
        structured => ModelId::deserialize(structured)?,
    };
    header[MODEL_KEY] = id_value(&model);
    Ok(LegacyModels::new(model))
}

/// Usage was keyed by bare model id, and the provider was never stored with
/// it. Each id takes the provider of the most recent `provider/model` text the
/// log recorded for it (header, config, spawn or plan selection), so a session
/// that switched provider keeps its usage apart. An id that appears nowhere
/// else takes the header's provider.
pub(crate) struct LegacyModels {
    header: ModelId,
    provider_by_id: HashMap<Arc<str>, Arc<str>>,
}

impl LegacyModels {
    fn new(header: ModelId) -> Self {
        let mut models = Self {
            header: header.clone(),
            provider_by_id: HashMap::new(),
        };
        models.remember(&header);
        models
    }

    /// The model that usage under the bare {id} belongs to.
    pub(crate) fn resolve(&self, id: &str) -> ModelId {
        let provider = self.provider_by_id.get(id).unwrap_or(&self.header.provider);
        ModelId::new(Arc::clone(provider), id)
    }

    /// Whether the encoded {record} may name a model, without decoding it. A
    /// quote inside a JSON string is escaped, so text never looks like a key.
    pub(crate) fn may_name_model(record: &str) -> bool {
        [
            MODEL_KEY,
            SPEC_KEY,
            STAGED_MODEL_KEY,
            PENDING_FAST_MODEL_OPTION,
        ]
        .iter()
        .any(|key| record.contains(&format!("\"{key}\":")))
    }

    fn remember(&mut self, model: &ModelId) {
        self.provider_by_id
            .insert(model.id.clone(), model.provider.clone());
    }

    fn parse_remembered(&mut self, text: &str) -> Result<ModelId, serde_json::Error> {
        let model = parse(text)?;
        self.remember(&model);
        Ok(model)
    }

    pub(crate) fn upgrade_record(&mut self, record: &mut Value) -> Result<(), serde_json::Error> {
        match record["t"].as_str() {
            Some("state" | "input") => record
                .pointer_mut(STATE_CHANGE_POINTER)
                .map_or(Ok(()), |change| self.upgrade_change(change)),
            Some("agent") => record
                .pointer_mut(SPAWN_SELECTION_POINTER)
                .map_or(Ok(()), |selection| self.upgrade_selection(selection)),
            Some("usage" | "meta") => {
                self.upgrade_usage(record);
                Ok(())
            }
            _ => Ok(()),
        }
    }

    fn upgrade_change(&mut self, change: &mut Value) -> Result<(), serde_json::Error> {
        if change["kind"] == PLUGIN_KIND && change["key"] == PLAN_STATE_KEY {
            return change
                .get_mut(PLUGIN_VALUE_KEY)
                .map_or(Ok(()), |plans| self.upgrade_plans(plans));
        }
        if change["kind"] != CONFIG_KIND {
            return Ok(());
        }
        let Some(config) = change.as_object_mut() else {
            return Ok(());
        };
        if let Some(Value::String(text)) = config.get(MODEL_KEY) {
            let model = self.parse_remembered(text)?;
            config.insert(MODEL_KEY.into(), id_value(&model));
        }
        let pending = config
            .get_mut("options")
            .and_then(Value::as_object_mut)
            .and_then(|options| options.remove(PENDING_FAST_MODEL_OPTION));
        if let Some(Value::String(text)) = pending
            && !text.is_empty()
        {
            let model = self.parse_remembered(&text)?;
            config.insert(PENDING_FAST_MODEL_KEY.into(), id_value(&model));
        }
        Ok(())
    }

    /// Plans staged the model to switch to on approval.
    fn upgrade_plans(&mut self, plans: &mut Value) -> Result<(), serde_json::Error> {
        let Some(plans) = plans.as_object_mut() else {
            return Ok(());
        };
        plans
            .values_mut()
            .filter_map(|plan| plan.get_mut(STAGED_MODEL_KEY))
            .try_for_each(|selection| self.upgrade_selection(selection))
    }

    fn upgrade_selection(&mut self, selection: &mut Value) -> Result<(), serde_json::Error> {
        let Some(selection) = selection.as_object_mut() else {
            return Ok(());
        };
        if let Some(Value::String(text)) = selection.remove(SPEC_KEY) {
            write_id(selection, &self.parse_remembered(&text)?);
        }
        Ok(())
    }

    fn upgrade_usage(&self, record: &mut Value) {
        let Some(Value::Object(by_model)) = record
            .get_mut(USAGE_BY_MODEL_KEY)
            .filter(|by_model| by_model.is_object())
            .map(Value::take)
        else {
            return;
        };
        let entries = by_model
            .into_iter()
            .map(|(id, mut usage)| {
                if let Some(usage) = usage.as_object_mut() {
                    write_id(usage, &self.resolve(&id));
                }
                usage
            })
            .collect();
        record[USAGE_BY_MODEL_KEY] = Value::Array(entries);
    }
}

#[cfg(test)]
mod tests {
    use super::{LegacyModels, PENDING_FAST_MODEL_OPTION, PLAN_STATE_KEY, upgrade_header};
    use makima_domain::ModelId;
    use serde_json::json;
    use test_case::test_case;

    const PROVIDER: &str = "openrouter";
    const MODEL: &str = "openai/gpt-oss-120b";
    const SPEC: &str = "openrouter/openai/gpt-oss-120b";

    fn header_model() -> ModelId {
        ModelId::new(PROVIDER, MODEL)
    }

    fn models() -> LegacyModels {
        LegacyModels::new(header_model())
    }

    #[test]
    fn header_text_splits_on_the_first_slash() {
        let mut header = json!({"t": "header", "v": 3, "model": SPEC});
        upgrade_header(&mut header).unwrap();
        assert_eq!(header["model"], json!({"provider": PROVIDER, "id": MODEL}));
    }

    #[test]
    fn config_model_and_pending_fast_option_become_ids() {
        let mut record = json!({"t": "state", "d": {"change": {
            "kind": "config",
            "model": SPEC,
            "options": {PENDING_FAST_MODEL_OPTION: SPEC, "other": "kept"},
        }}});
        models().upgrade_record(&mut record).unwrap();
        let change = &record["d"]["change"];
        assert_eq!(change["model"], json!({"provider": PROVIDER, "id": MODEL}));
        assert_eq!(
            change["pending_fast_model"],
            json!({"provider": PROVIDER, "id": MODEL})
        );
        assert_eq!(change["options"], json!({"other": "kept"}));
    }

    #[test]
    fn spawn_spec_selection_drops_the_spec_key() {
        let mut record =
            json!({"t": "agent", "d": {"spec": {"model": {"spec": SPEC, "thinking": "high"}}}});
        models().upgrade_record(&mut record).unwrap();
        assert_eq!(
            record["d"]["spec"]["model"],
            json!({"provider": PROVIDER, "id": MODEL, "thinking": "high"})
        );
    }

    #[test]
    fn staged_plan_selection_drops_the_spec_key() {
        let mut record = json!({"t": "state", "d": {"change": {
            "kind": "plugin",
            "key": PLAN_STATE_KEY,
            "value": {"agent": {"path": "p.md", "staged_model": {"spec": SPEC, "fast": true}}},
        }}});
        models().upgrade_record(&mut record).unwrap();
        assert_eq!(
            record["d"]["change"]["value"]["agent"]["staged_model"],
            json!({"provider": PROVIDER, "id": MODEL, "fast": true})
        );
    }

    #[test]
    fn usage_ids_seen_nowhere_else_take_the_header_provider() {
        let mut record = json!({"t": "usage", "usage_by_model": {MODEL: {"input": 3}}});
        models().upgrade_record(&mut record).unwrap();
        assert_eq!(
            record["usage_by_model"],
            json!([{"provider": PROVIDER, "id": MODEL, "input": 3}])
        );
    }

    #[test]
    fn records_without_model_fields_stay_untouched() {
        let mut agent = json!({"t": "agent", "d": {"spec": null}});
        let mut tombstone =
            json!({"t": "state", "d": {"change": {"kind": "plugin", "key": PLAN_STATE_KEY}}});
        let expected = (agent.clone(), tombstone.clone());
        models().upgrade_record(&mut agent).unwrap();
        models().upgrade_record(&mut tombstone).unwrap();
        assert_eq!((agent, tombstone), expected);
    }

    #[test]
    fn structured_header_is_kept() {
        let mut header =
            json!({"t": "header", "v": 2, "model": {"provider": PROVIDER, "id": MODEL}});
        let models = upgrade_header(&mut header).unwrap();
        assert_eq!(models.header, header_model());
    }

    #[test]
    fn malformed_text_is_an_error() {
        let mut record =
            json!({"t": "state", "d": {"change": {"kind": "config", "model": "no-slash"}}});
        assert!(models().upgrade_record(&mut record).is_err());
    }

    #[test_case(&["a/one", "b/two"], &[("one", "a"), ("two", "b")]; "distinct_ids_keep_their_providers")]
    #[test_case(&["a/shared", "b/shared"], &[("shared", "b")]; "latest_provider_wins_for_a_shared_id")]
    fn usage_ids_resolve_to_the_providers_the_log_recorded(
        configs: &[&str],
        expected: &[(&str, &str)],
    ) {
        let mut models = LegacyModels::new(ModelId::new(PROVIDER, "unrelated"));
        for spec in configs {
            let mut config =
                json!({"t": "state", "d": {"change": {"kind": "config", "model": spec}}});
            models.upgrade_record(&mut config).unwrap();
        }
        let ids: Vec<_> = expected
            .iter()
            .map(|(id, _)| ((*id).to_owned(), json!({"input": 1})))
            .collect();
        let mut usage = json!({"t": "usage", "usage_by_model": ids.into_iter().collect::<serde_json::Map<_, _>>()});
        models.upgrade_record(&mut usage).unwrap();
        let mut resolved: Vec<_> = usage["usage_by_model"]
            .as_array()
            .unwrap()
            .iter()
            .map(|entry| {
                (
                    entry["id"].as_str().unwrap().to_owned(),
                    entry["provider"].as_str().unwrap().to_owned(),
                )
            })
            .collect();
        resolved.sort();
        let expected: Vec<_> = expected
            .iter()
            .map(|(id, provider)| ((*id).to_owned(), (*provider).to_owned()))
            .collect();
        assert_eq!(resolved, expected);
    }
}
