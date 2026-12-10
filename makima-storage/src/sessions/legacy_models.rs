//! Logs before v4 name a model by its `provider/model-id` text. Their records
//! are rewritten here into the structured form before they are decoded, so
//! the current record types never see the text.

use crate::plans::PLAN_STATE_KEY;
use makima_domain::ModelId;
use serde::Deserialize;
use serde::de::Error as _;
use serde_json::{Map, Value};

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

/// Rewrites the header's model in place and returns it, for the records
/// that follow. A header already holding the structured form keeps it.
pub(super) fn upgrade_header(header: &mut Value) -> Result<ModelId, serde_json::Error> {
    let model = match &header[MODEL_KEY] {
        Value::String(text) => parse(text)?,
        structured => ModelId::deserialize(structured)?,
    };
    header[MODEL_KEY] = id_value(&model);
    Ok(model)
}

/// Usage was keyed by bare model id, which always belonged to the session's
/// own provider.
pub(super) fn upgrade_record(
    record: &mut Value,
    header: &ModelId,
) -> Result<(), serde_json::Error> {
    match record["t"].as_str() {
        Some("state" | "input") => record
            .pointer_mut(STATE_CHANGE_POINTER)
            .map_or(Ok(()), upgrade_change),
        Some("agent") => record
            .pointer_mut(SPAWN_SELECTION_POINTER)
            .map_or(Ok(()), upgrade_selection),
        Some("usage" | "meta") => {
            upgrade_usage(record, header);
            Ok(())
        }
        _ => Ok(()),
    }
}

fn upgrade_change(change: &mut Value) -> Result<(), serde_json::Error> {
    if change["kind"] == PLUGIN_KIND && change["key"] == PLAN_STATE_KEY {
        return change
            .get_mut(PLUGIN_VALUE_KEY)
            .map_or(Ok(()), upgrade_plans);
    }
    if change["kind"] != CONFIG_KIND {
        return Ok(());
    }
    let Some(config) = change.as_object_mut() else {
        return Ok(());
    };
    if let Some(Value::String(text)) = config.get(MODEL_KEY) {
        let model = parse(text)?;
        config.insert(MODEL_KEY.into(), id_value(&model));
    }
    let pending = config
        .get_mut("options")
        .and_then(Value::as_object_mut)
        .and_then(|options| options.remove(PENDING_FAST_MODEL_OPTION));
    if let Some(Value::String(text)) = pending
        && !text.is_empty()
    {
        config.insert(PENDING_FAST_MODEL_KEY.into(), id_value(&parse(&text)?));
    }
    Ok(())
}

/// Plans staged the model to switch to on approval.
fn upgrade_plans(plans: &mut Value) -> Result<(), serde_json::Error> {
    let Some(plans) = plans.as_object_mut() else {
        return Ok(());
    };
    plans
        .values_mut()
        .filter_map(|plan| plan.get_mut(STAGED_MODEL_KEY))
        .try_for_each(upgrade_selection)
}

fn upgrade_selection(selection: &mut Value) -> Result<(), serde_json::Error> {
    let Some(selection) = selection.as_object_mut() else {
        return Ok(());
    };
    if let Some(Value::String(text)) = selection.remove(SPEC_KEY) {
        write_id(selection, &parse(&text)?);
    }
    Ok(())
}

fn upgrade_usage(record: &mut Value, header: &ModelId) {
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
                write_id(usage, &ModelId::new(header.provider.clone(), id));
            }
            usage
        })
        .collect();
    record[USAGE_BY_MODEL_KEY] = Value::Array(entries);
}

#[cfg(test)]
mod tests {
    use super::{PENDING_FAST_MODEL_OPTION, PLAN_STATE_KEY, upgrade_header, upgrade_record};
    use makima_domain::ModelId;
    use serde_json::json;

    const PROVIDER: &str = "openrouter";
    const MODEL: &str = "openai/gpt-oss-120b";
    const SPEC: &str = "openrouter/openai/gpt-oss-120b";

    fn header_model() -> ModelId {
        ModelId::new(PROVIDER, MODEL)
    }

    #[test]
    fn header_text_splits_on_the_first_slash() {
        let mut header = json!({"t": "header", "v": 3, "model": SPEC});
        assert_eq!(upgrade_header(&mut header).unwrap(), header_model());
        assert_eq!(header["model"], json!({"provider": PROVIDER, "id": MODEL}));
    }

    #[test]
    fn config_model_and_pending_fast_option_become_ids() {
        let mut record = json!({"t": "state", "d": {"change": {
            "kind": "config",
            "model": SPEC,
            "options": {PENDING_FAST_MODEL_OPTION: SPEC, "other": "kept"},
        }}});
        upgrade_record(&mut record, &header_model()).unwrap();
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
        upgrade_record(&mut record, &header_model()).unwrap();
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
        upgrade_record(&mut record, &header_model()).unwrap();
        assert_eq!(
            record["d"]["change"]["value"]["agent"]["staged_model"],
            json!({"provider": PROVIDER, "id": MODEL, "fast": true})
        );
    }

    #[test]
    fn usage_keys_take_the_session_provider() {
        let mut record = json!({"t": "usage", "usage_by_model": {MODEL: {"input": 3}}});
        upgrade_record(&mut record, &header_model()).unwrap();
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
        upgrade_record(&mut agent, &header_model()).unwrap();
        upgrade_record(&mut tombstone, &header_model()).unwrap();
        assert_eq!((agent, tombstone), expected);
    }

    #[test]
    fn structured_header_is_kept() {
        let mut header =
            json!({"t": "header", "v": 2, "model": {"provider": PROVIDER, "id": MODEL}});
        assert_eq!(upgrade_header(&mut header).unwrap(), header_model());
    }

    #[test]
    fn malformed_text_is_an_error() {
        let mut record =
            json!({"t": "state", "d": {"change": {"kind": "config", "model": "no-slash"}}});
        assert!(upgrade_record(&mut record, &header_model()).is_err());
    }
}
