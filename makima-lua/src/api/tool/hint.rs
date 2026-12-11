use super::MAX_HINT_CONTENT_SIZE;
use crate::api::util::lua_serde::{OneOrMany, from_lua_data, table_expected};
use crate::runtime::{HintContent, PromptHintRegistration};
use makima_agent::prompt::{PromptId, Slot, SlotKind};
use makima_domain::LockExt;
use makima_lua_macro::lua_fn;
use mlua::{FromLua, Function, Lua, Result as LuaResult, Value as LuaValue};
use serde::Deserialize;
use std::sync::Arc;

const SPEC_TYPE: &str = "prompt hint spec";
const CONTENT_KEY: &str = "content";
const CONTENT_REQUIRED: &str = "'content' is required";
const CONTENT_EMPTY: &str = "'content' must not be empty";
const CONTENT_TYPE: &str = "'content' must be a string or function";
const PROMPT_EMPTY: &str = "'prompt' table is empty or has no sequence entries; expected a list like {\"system\", \"general\"}";
const NAME_INVALID: &str = "'name' must be non-empty and must not start with '#'";
const ORDINAL_PREFIX: char = '#';

/// The data fields of a prompt hint spec; `content` may be a function, so
/// [`PromptHintSpec`] reads it by hand.
#[derive(Deserialize)]
struct PromptHintFields {
    slot: Slot,
    name: Option<String>,
    prompt: Option<OneOrMany<PromptId>>,
}

enum SpecContent {
    Static(String),
    Callback(Function),
}

pub(super) struct PromptHintSpec {
    slot: Slot,
    name: Option<Arc<str>>,
    prompts: Option<Vec<PromptId>>,
    content: SpecContent,
}

impl FromLua for PromptHintSpec {
    fn from_lua(value: LuaValue, _: &Lua) -> LuaResult<Self> {
        let LuaValue::Table(spec) = &value else {
            return Err(table_expected(&value, SPEC_TYPE));
        };
        let content = match spec.get::<LuaValue>(CONTENT_KEY)? {
            LuaValue::Nil => return Err(mlua::Error::runtime(CONTENT_REQUIRED)),
            LuaValue::String(text) => {
                let text = text.to_string_lossy();
                if text.is_empty() {
                    return Err(mlua::Error::runtime(CONTENT_EMPTY));
                }
                if text.len() > MAX_HINT_CONTENT_SIZE {
                    return Err(mlua::Error::runtime(format!(
                        "content exceeds the {MAX_HINT_CONTENT_SIZE} byte limit"
                    )));
                }
                SpecContent::Static(text)
            }
            LuaValue::Function(callback) => SpecContent::Callback(callback),
            _ => return Err(mlua::Error::runtime(CONTENT_TYPE)),
        };
        let fields: PromptHintFields = from_lua_data(value)?;
        let name = match fields.name {
            Some(name) if name.is_empty() || name.starts_with(ORDINAL_PREFIX) => {
                return Err(mlua::Error::runtime(NAME_INVALID));
            }
            name => name.map(Arc::from),
        };
        let prompts = match fields.prompt {
            Some(OneOrMany(prompts)) if prompts.is_empty() => {
                return Err(mlua::Error::runtime(PROMPT_EMPTY));
            }
            prompts => prompts.map(|OneOrMany(prompts)| prompts),
        };
        validate_slot_prompt_compatibility(fields.slot, &prompts)?;
        Ok(Self {
            slot: fields.slot,
            name,
            prompts,
            content,
        })
    }
}

impl SpecContent {
    fn register(self, lua: &Lua) -> LuaResult<HintContent> {
        Ok(match self {
            Self::Static(text) => HintContent::Static(text),
            Self::Callback(callback) => HintContent::Callback(lua.create_registry_value(callback)?),
        })
    }
}

fn validate_slot_prompt_compatibility(
    slot: Slot,
    prompts: &Option<Vec<PromptId>>,
) -> LuaResult<()> {
    if let Some(prompts) = prompts {
        for &pid in prompts {
            if !pid.has_slot(slot) {
                return Err(mlua::Error::runtime(format!(
                    "slot '{}' is not available for prompt '{}'",
                    slot, pid
                )));
            }
        }
    }
    Ok(())
}

/// Add a piece of text to an aggregate prompt slot. Multiple plugins can each
/// contribute to the same slot, and all contributions are concatenated.
///
/// Good for things like tool usage guidelines or extra context that should
/// appear alongside other plugins' hints. If you need to own the whole slot
/// (e.g. identity or tone), use `set_prompt` instead.
///
/// Throws for singleton slots or duplicate names within the same plugin and slot.
///
/// @param spec table Hint specification:
///   slot    (string)         Required. Aggregate slot name (e.g. "tool_usage").
///   name    (string)         Optional. Stable name for recorded context. Omit it to use an ordinal. Names must not begin with `#`.
///   content (string|function) Required. Static text, or a `function()` that returns a string. Max 1 MiB.
///   prompt  (string|string[]) Optional. Restrict to specific prompt ids (e.g. "system").
/// @return
/// @example
/// makima.api.register_prompt_hint({
///   slot = "tool_usage",
///   content = "- Prefer **grep** over reading entire files.",
/// })
#[lua_fn]
pub(super) fn register_prompt_hint(
    lua: &Lua,
    #[ctx] pending: crate::runtime::PendingPromptHintCallbacks,
    #[ctx] plugin: Arc<str>,
    spec: PromptHintSpec,
) -> LuaResult<()> {
    crate::runtime::require_plugin_load(lua, &plugin, "register_prompt_hint")?;
    let slot = spec.slot;
    if slot.kind() == SlotKind::Singleton {
        return Err(mlua::Error::runtime(format!(
            "register_prompt_hint is for aggregate slots ({}); \
             use set_prompt for singleton slots ({})",
            Slot::names_for_kind(SlotKind::Aggregate),
            Slot::names_for_kind(SlotKind::Singleton),
        )));
    }
    let mut pending = pending.lock_unpoisoned();
    let registrations = pending.entry(plugin).or_default();
    let name = spec.name.unwrap_or_else(|| {
        let ordinal = registrations
            .iter()
            .filter(|registration| {
                registration.slot == slot && registration.name.starts_with(ORDINAL_PREFIX)
            })
            .count();
        format!("{ORDINAL_PREFIX}{ordinal}").into()
    });
    if registrations
        .iter()
        .any(|r| r.slot == slot && r.name == name)
    {
        return Err(mlua::Error::runtime(format!(
            "duplicate prompt hint name '{name}' in slot '{slot}'"
        )));
    }
    registrations.push(PromptHintRegistration {
        prompts: spec.prompts,
        slot,
        name,
        content: spec.content.register(lua)?,
    });
    Ok(())
}

/// Set a singleton prompt slot. Only one plugin owns each singleton slot at a
/// time, so calling this replaces any previous value from your plugin.
///
/// Use this for slots like "identity" or "tone" where a single coherent value
/// makes more sense than combining fragments. For aggregate slots like
/// "tool_usage", use `register_prompt_hint` instead.
///
/// Throws if you pass an aggregate slot name.
///
/// @param spec table Singleton prompt specification:
///   slot    (string)         Required. Singleton slot name (e.g. "identity", "tone").
///   content (string|function) Required. Static text or a `function()` returning a string. Max 1 MiB.
///   prompt  (string|string[]) Optional. Restrict to specific prompt ids.
/// @return
/// @example
/// makima.api.set_prompt({
///   slot = "tone",
///   content = "Be concise. No filler words.",
/// })
#[lua_fn]
pub(super) fn set_prompt(
    lua: &Lua,
    #[ctx] pending: crate::runtime::PendingPromptHintCallbacks,
    #[ctx] plugin: Arc<str>,
    spec: PromptHintSpec,
) -> LuaResult<()> {
    crate::runtime::require_plugin_load(lua, &plugin, "set_prompt")?;
    let slot = spec.slot;
    if slot.kind() == SlotKind::Aggregate {
        return Err(mlua::Error::runtime(format!(
            "set_prompt is for singleton slots ({}); \
             use register_prompt_hint for aggregate slots ({})",
            Slot::names_for_kind(SlotKind::Singleton),
            Slot::names_for_kind(SlotKind::Aggregate),
        )));
    }
    let reg = PromptHintRegistration {
        prompts: spec.prompts,
        slot,
        name: "default".into(),
        content: spec.content.register(lua)?,
    };
    let mut pending = pending.lock_unpoisoned();
    let registrations = pending.entry(plugin).or_default();
    if let Some(previous) = registrations.iter_mut().find(|r| r.slot == slot) {
        let previous = std::mem::replace(previous, reg);
        if let HintContent::Callback(key) = previous.content {
            lua.remove_registry_value(key)?;
        }
    } else {
        registrations.push(reg);
    }
    Ok(())
}
