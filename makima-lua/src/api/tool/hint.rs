use super::MAX_HINT_CONTENT_SIZE;
use crate::api::util::lua_serde::{OneOrMany, from_lua_data, table_expected};
use crate::runtime::{HintContent, PromptHintRegistration};
use makima_agent::prompt::{INSTRUCTIONS_SLOT, SlotKind};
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
const SLOT_EMPTY: &str = "'slot' must not be empty";
const SLOT_RESERVED: &str =
    "'instructions' is where the project instructions go; it takes no contributions";
const ORDINAL_PREFIX: char = '#';
const SINGLE_NAME: &str = "default";

/// The data fields of a prompt hint spec; `content` may be a function, so
/// [`PromptHintSpec`] reads it by hand.
#[derive(Deserialize)]
struct PromptHintFields {
    slot: String,
    name: Option<String>,
    prompt: Option<OneOrMany<String>>,
}

enum SpecContent {
    Static(String),
    Callback(Function),
}

pub(super) struct PromptHintSpec {
    slot: Arc<str>,
    name: Option<Arc<str>>,
    prompts: Option<Vec<Arc<str>>>,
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
            prompts => {
                prompts.map(|OneOrMany(prompts)| prompts.into_iter().map(Arc::from).collect())
            }
        };
        if fields.slot.is_empty() {
            return Err(mlua::Error::runtime(SLOT_EMPTY));
        }
        if fields.slot == INSTRUCTIONS_SLOT {
            return Err(mlua::Error::runtime(SLOT_RESERVED));
        }
        Ok(Self {
            slot: Arc::from(fields.slot),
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

/// Add a piece of text to a `many` slot of a prompt template. Multiple
/// plugins can each contribute to the same slot, and all contributions are
/// joined.
///
/// Good for things like tool usage guidelines or extra context that should
/// appear alongside other plugins' hints. If you need to own the whole slot
/// (e.g. identity or tone), use `set_prompt` instead.
///
/// The templates may register before or after the hint. When a prompt is
/// assembled, the hint goes into every template that declares its slot as
/// `many`; one that names a template without such a slot is logged.
///
/// Throws for duplicate names within the same plugin and slot.
///
/// @param spec table Hint specification:
///   slot    (string)         Required. Slot name (e.g. "tool_usage").
///   name    (string)         Optional. Stable name for recorded context. Omit it to use an ordinal. Names must not begin with `#`.
///   content (string|function) Required. Static text, or a `function()` that returns a string. Max 1 MiB.
///   prompt  (string|string[]) Optional. Restrict to these template names (e.g. "system").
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
        kind: SlotKind::Many,
        name,
        content: spec.content.register(lua)?,
    });
    Ok(())
}

/// Set a `single` slot of a prompt template, such as "identity" or "tone".
/// The last plugin to set a slot wins, so calling this again replaces your
/// plugin's previous value.
///
/// Use this for slots where a single coherent value makes more sense than
/// combining fragments. For `many` slots like "tool_usage", use
/// `register_prompt_hint` instead. As with hints, the templates may register
/// later, and the value goes into every template that declares its slot as
/// `single`.
///
/// @param spec table Singleton prompt specification:
///   slot    (string)         Required. Slot name (e.g. "identity", "tone").
///   content (string|function) Required. Static text or a `function()` returning a string. Max 1 MiB.
///   prompt  (string|string[]) Optional. Restrict to these template names.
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
    let mut pending = pending.lock_unpoisoned();
    let registrations = pending.entry(plugin).or_default();
    if registrations
        .iter()
        .any(|r| r.slot == slot && r.kind == SlotKind::Many && *r.name == *SINGLE_NAME)
    {
        return Err(mlua::Error::runtime(format!(
            "duplicate prompt hint name '{SINGLE_NAME}' in slot '{slot}'"
        )));
    }
    let reg = PromptHintRegistration {
        prompts: spec.prompts,
        slot: Arc::clone(&slot),
        kind: SlotKind::Single,
        name: SINGLE_NAME.into(),
        content: spec.content.register(lua)?,
    };
    if let Some(previous) = registrations
        .iter_mut()
        .find(|r| r.slot == slot && r.kind == SlotKind::Single)
    {
        let previous = std::mem::replace(previous, reg);
        if let HintContent::Callback(key) = previous.content {
            lua.remove_registry_value(key)?;
        }
    } else {
        registrations.push(reg);
    }
    Ok(())
}
