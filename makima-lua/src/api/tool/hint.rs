use super::MAX_HINT_CONTENT_SIZE;
use crate::runtime::{HintContent, PromptHintRegistration};
use makima_agent::prompt::{PromptId, Slot, SlotKind, ValidNames};
use makima_domain::LockExt;
use makima_lua_macro::lua_fn;
use mlua::{Lua, Result as LuaResult, Table, Value as LuaValue};
use std::sync::Arc;

pub(super) fn parse_slot(spec: &Table) -> LuaResult<Slot> {
    spec.get::<String>("slot")
        .map_err(|_| mlua::Error::runtime("'slot' is required"))?
        .parse()
        .map_err(|_| {
            mlua::Error::runtime(format!("unknown 'slot'. Valid: {}", Slot::valid_names()))
        })
}

pub(super) fn parse_prompt_field(spec: &Table) -> LuaResult<Option<Vec<PromptId>>> {
    let parse_one = |s: &str| -> mlua::Result<PromptId> {
        s.parse().map_err(|_| {
            mlua::Error::runtime(format!(
                "unknown 'prompt'. Valid: {}",
                PromptId::valid_names()
            ))
        })
    };
    match spec.get::<LuaValue>("prompt") {
        Ok(LuaValue::String(s)) => Ok(Some(vec![parse_one(&s.to_str()?)?])),
        Ok(LuaValue::Table(t)) => {
            let mut ids = Vec::new();
            for pair in t.sequence_values::<mlua::String>() {
                ids.push(parse_one(&pair?.to_str()?)?);
            }
            if ids.is_empty() {
                return Err(mlua::Error::runtime(
                    "'prompt' table is empty or has no sequence entries; expected a list like {\"system\", \"general\"}",
                ));
            }
            Ok(Some(ids))
        }
        Ok(LuaValue::Nil) | Err(_) => Ok(None),
        Ok(_) => Err(mlua::Error::runtime(
            "'prompt' must be a string or list of strings",
        )),
    }
}

pub(super) fn validate_slot_prompt_compatibility(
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

pub(super) fn parse_hint_content(lua: &Lua, spec: &Table) -> LuaResult<HintContent> {
    let has_content = spec.contains_key("content")?;
    if !has_content {
        return Err(mlua::Error::runtime("'content' is required"));
    }

    match spec.get("content")? {
        LuaValue::String(s) => {
            let text = s.to_string_lossy();
            if text.is_empty() {
                return Err(mlua::Error::runtime("'content' must not be empty"));
            }
            if text.len() > MAX_HINT_CONTENT_SIZE {
                return Err(mlua::Error::runtime(format!(
                    "content exceeds the {} byte limit",
                    MAX_HINT_CONTENT_SIZE
                )));
            }
            Ok(HintContent::Static(text))
        }
        LuaValue::Function(f) => Ok(HintContent::Callback(lua.create_registry_value(f)?)),
        _ => Err(mlua::Error::runtime(
            "'content' must be a string or function",
        )),
    }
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
    spec: Table,
) -> LuaResult<()> {
    crate::runtime::require_plugin_load(lua, &plugin, "register_prompt_hint")?;
    let slot = parse_slot(&spec)?;
    if slot.kind() == SlotKind::Singleton {
        return Err(mlua::Error::runtime(format!(
            "register_prompt_hint is for aggregate slots ({}); \
             use set_prompt for singleton slots ({})",
            Slot::names_for_kind(SlotKind::Aggregate),
            Slot::names_for_kind(SlotKind::Singleton),
        )));
    }
    let prompts = parse_prompt_field(&spec)?;
    validate_slot_prompt_compatibility(slot, &prompts)?;

    let name = match spec.get::<LuaValue>("name")? {
        LuaValue::Nil => None,
        LuaValue::String(name) => {
            let name = name.to_str()?;
            if name.is_empty() || name.starts_with('#') {
                return Err(mlua::Error::runtime(
                    "'name' must be non-empty and must not start with '#'",
                ));
            }
            Some(Arc::<str>::from(&*name))
        }
        _ => return Err(mlua::Error::runtime("'name' must be a UTF-8 string")),
    };
    let content = parse_hint_content(lua, &spec)?;
    let mut pending = pending.lock_unpoisoned();
    let registrations = pending.entry(plugin).or_default();
    let name = name.unwrap_or_else(|| {
        let ordinal = registrations
            .iter()
            .filter(|registration| registration.slot == slot && registration.name.starts_with('#'))
            .count();
        format!("#{ordinal}").into()
    });
    if registrations
        .iter()
        .any(|r| r.slot == slot && r.name == name)
    {
        if let HintContent::Callback(key) = content {
            lua.remove_registry_value(key)?;
        }
        return Err(mlua::Error::runtime(format!(
            "duplicate prompt hint name '{name}' in slot '{slot}'"
        )));
    }
    registrations.push(PromptHintRegistration {
        prompts,
        slot,
        name,
        content,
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
    spec: Table,
) -> LuaResult<()> {
    crate::runtime::require_plugin_load(lua, &plugin, "set_prompt")?;
    let slot: Slot = parse_slot(&spec)?;
    if slot.kind() == SlotKind::Aggregate {
        return Err(mlua::Error::runtime(format!(
            "set_prompt is for singleton slots ({}); \
             use register_prompt_hint for aggregate slots ({})",
            Slot::names_for_kind(SlotKind::Singleton),
            Slot::names_for_kind(SlotKind::Aggregate),
        )));
    }
    let prompts = parse_prompt_field(&spec)?;
    validate_slot_prompt_compatibility(slot, &prompts)?;
    let content = parse_hint_content(lua, &spec)?;
    let reg = PromptHintRegistration {
        prompts,
        slot,
        name: "default".into(),
        content,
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
