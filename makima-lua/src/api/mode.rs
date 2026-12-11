//! `makima.api.mode`: define and override agent modes. Definitions land in the
//! shared `ModeRegistry` (built-ins `build`/`plan` included), so every
//! frontend sees the same modes. `Agent:set_mode` switches an agent's mode.

use std::path::PathBuf;
use std::sync::Arc;

use makima_agent::{ModeDefSpec, ModeId, ModeRegistry};
use makima_lua_macro::{lua_fn, lua_table};
use mlua::{FromLua, Function, Lua, Result as LuaResult, Value};
use serde::{Deserialize, Serialize};

use crate::agent_errors::AgentApiError;
use crate::api::util::lua_serde::{from_lua_data, into_lua_serde, table_expected, to_lua};
use crate::api::util::pair::{Pair, err_pair, try_pair};

const NO_REGISTRY_ERR: &str = "mode registry not available";
const MODE_SPEC_TYPE: &str = "mode spec";
const SYSTEM_PROMPT_KEY: &str = "system_prompt";

fn registry(lua: &Lua) -> Result<Arc<ModeRegistry>, mlua::Error> {
    lua.app_data_ref::<Arc<ModeRegistry>>()
        .map(|r| Arc::clone(&r))
        .ok_or_else(|| mlua::Error::runtime(NO_REGISTRY_ERR))
}

#[derive(Deserialize)]
struct ModeFields {
    name: String,
    label: Option<Arc<str>>,
    restrict_write_to: Option<PathBuf>,
    tools: Option<Vec<String>>,
}

enum SystemPrompt {
    Text(String),
    Callback(Function),
}

/// `makima.api.mode.define`'s argument; `system_prompt` may be a function, so
/// it is read by hand.
struct ModeSpec {
    fields: ModeFields,
    system_prompt: Option<SystemPrompt>,
}

impl FromLua for ModeSpec {
    fn from_lua(value: Value, _: &Lua) -> LuaResult<Self> {
        let Value::Table(spec) = &value else {
            return Err(table_expected(&value, MODE_SPEC_TYPE));
        };
        let system_prompt = match spec.get::<Value>(SYSTEM_PROMPT_KEY)? {
            Value::Nil => None,
            Value::String(text) => Some(SystemPrompt::Text(text.to_str()?.to_owned())),
            Value::Function(callback) => Some(SystemPrompt::Callback(callback)),
            other => {
                return Err(mlua::Error::runtime(format!(
                    "system_prompt must be a string, function, or nil, got {:?}",
                    other.type_name()
                )));
            }
        };
        Ok(Self {
            fields: from_lua_data(value)?,
            system_prompt,
        })
    }
}

/// What a `system_prompt` function is called with.
#[derive(Serialize)]
struct PromptContext {
    cwd: String,
}

impl ModeSpec {
    fn into_def_spec(self, lua: &Lua) -> LuaResult<ModeDefSpec> {
        let system_prompt = match self.system_prompt {
            None => None,
            Some(SystemPrompt::Text(text)) => Some(text),
            Some(SystemPrompt::Callback(callback)) => {
                let context = PromptContext {
                    cwd: std::env::current_dir()
                        .map(|p| p.to_string_lossy().into_owned())
                        .unwrap_or_default(),
                };
                match callback.call::<Value>(to_lua(lua, &context)?)? {
                    Value::Nil => None,
                    Value::String(s) => Some(s.to_str()?.to_owned()),
                    other => {
                        return Err(mlua::Error::runtime(format!(
                            "system_prompt function must return a string or nil, got {:?}",
                            other.type_name()
                        )));
                    }
                }
            }
        };
        let ModeFields {
            name,
            label,
            restrict_write_to,
            tools,
        } = self.fields;
        Ok(ModeDefSpec {
            name,
            label,
            system_prompt,
            restrict_write_to,
            tools,
        })
    }
}

#[derive(Serialize)]
struct ModeRow {
    name: String,
    label: Arc<str>,
}

into_lua_serde!(ModeRow);

/// Defines a new mode or fully overrides an existing one (built-ins included).
///
/// @param opts table { name = "audit", label = "[AUDIT]", system_prompt = string|fn(ctx)->string, restrict_write_to = string, tools = string[] }
/// @return (boolean, string|nil) `true` on success, or nil and an error.
/// @example
/// makima.api.mode.define({ name = "plan", label = "[PLAN]", tools = { "read", "write" } })
#[lua_fn]
fn define(lua: &Lua, opts: Value) -> LuaResult<Pair<bool>> {
    if crate::runtime::in_delegated_tool(lua) {
        return Ok(err_pair(AgentApiError::DelegatedHostMutation));
    }
    try_pair!(crate::runtime::validate_plugin_effect(lua));
    let spec = ModeSpec::from_lua(opts, lua)?.into_def_spec(lua)?;
    let reg = registry(lua)?;
    match reg.define(spec) {
        Ok(()) => Ok((Some(true), None)),
        Err(e) => Ok(err_pair(e.to_string())),
    }
}

/// Lists all known modes as `{ name, label }` pairs (built-ins first).
///
/// @return (table|nil, string|nil) Array of `{name, label}`, or nil and an error.
/// @example
/// for _, m in ipairs(makima.api.mode.list()) do print(m.name) end
#[lua_fn]
fn list(lua: &Lua) -> LuaResult<Pair<Vec<ModeRow>>> {
    let rows = registry(lua)?
        .list()
        .iter()
        .map(|def| ModeRow {
            name: def.id.key().to_owned(),
            label: Arc::clone(&def.label),
        })
        .collect();
    Ok((Some(rows), None))
}

/// Restores a built-in's default definition, dropping any plugin override.
/// With no argument, resets every built-in.
///
/// @param name string|nil Mode id to reset ("build" or "plan").
/// @return (boolean, string|nil) `true` on success, or nil and an error.
/// @example
/// makima.api.mode.reset("plan")
#[lua_fn]
fn reset(lua: &Lua, name: Option<String>) -> LuaResult<Pair<bool>> {
    if crate::runtime::in_delegated_tool(lua) {
        return Ok(err_pair(AgentApiError::DelegatedHostMutation));
    }
    try_pair!(crate::runtime::validate_plugin_effect(lua));
    let reg = registry(lua)?;
    let result = match name {
        Some(name) => reg.reset(&ModeId::parse(&name)),
        None => reg.reset(&ModeId::Build).and(reg.reset(&ModeId::Plan)),
    };
    match result {
        Ok(()) => Ok((Some(true), None)),
        Err(e) => Ok(err_pair(e.to_string())),
    }
}

lua_table! {
    /// `makima.api.mode`: define, override and list agent modes. Built-in
    /// `build` and `plan` are pre-registered, so overrides use the same call
    /// as defining a custom mode. Switch an agent with `Agent:set_mode`.
    "makima.api.mode" => pub(crate) fn create_mode_table(),
    DOCS [define, list, reset]
}

#[cfg(test)]
mod tests {
    use super::*;

    fn prep(reg: Option<Arc<ModeRegistry>>) -> Lua {
        let lua = Lua::new();
        let reg = reg.unwrap_or_else(|| Arc::new(ModeRegistry::builtin()));
        lua.set_app_data(reg);
        let t = create_mode_table(&lua).unwrap();
        lua.globals().set("mode", t).unwrap();
        lua
    }

    #[test]
    fn define_custom_mode_lands_in_registry() {
        let lua = prep(None);
        smol::block_on(
            lua.load(r#"
                local ok, err = mode.define({ name = "audit", label = "[AUDIT]", system_prompt = "Audit directive", tools = { "read", "grep" } })
                assert(ok, err)
            "#)
            .exec_async(),
        )
        .unwrap();
        let reg = lua.app_data_ref::<Arc<ModeRegistry>>().unwrap();
        let def = reg.get(&ModeId::Custom("audit".into())).unwrap();
        assert_eq!(def.label.as_ref(), "[AUDIT]");
        assert_eq!(def.system_prompt.as_deref(), Some("Audit directive"));
        assert_eq!(
            def.tools.as_deref(),
            Some(&["read".into(), "grep".into()][..])
        );
    }

    #[test]
    fn function_system_prompt_is_evaluated() {
        let lua = prep(None);
        smol::block_on(
            lua.load(r#"
                local ok, err = mode.define({ name = "plan", system_prompt = function(ctx) return "FUNC_" .. tostring(ctx.cwd ~= nil) end })
                assert(ok, err)
            "#)
            .exec_async(),
        )
        .unwrap();
        let reg = lua.app_data_ref::<Arc<ModeRegistry>>().unwrap();
        let def = reg.get(&ModeId::Plan).unwrap();
        let prompt = def.system_prompt.unwrap();
        assert!(prompt.starts_with("FUNC_true"), "got: {prompt}");
    }

    #[test]
    fn define_overrides_builtin_and_list_reports() {
        let lua = prep(None);
        smol::block_on(
            lua.load(
                r#"
                local ok, err = mode.define({ name = "plan", label = "[CUSTOM_PLAN]" })
                assert(ok, err)
                local list = mode.list()
                assert(#list == 2, "expected two modes")
                local named = {}
                for _, m in ipairs(list) do named[m.name] = m end
                assert(named.plan.label == "[CUSTOM_PLAN]")
            "#,
            )
            .exec_async(),
        )
        .unwrap();
    }

    #[test]
    fn reset_restores_builtin_plan() {
        let lua = prep(None);
        smol::block_on(
            lua.load(
                r#"
                mode.define({ name = "plan", system_prompt = "Override" })
                assert(mode.reset("plan"), "reset failed")
                local d = mode.define({ name = "plan", system_prompt = "Again" })
                assert(d, "define failed")
                mode.reset()
            "#,
            )
            .exec_async(),
        )
        .unwrap();
    }

    #[test]
    fn mode_id_parse_roundtrips() {
        assert_eq!(ModeId::parse("build"), ModeId::Build);
        assert_eq!(ModeId::parse("plan"), ModeId::Plan);
        assert_eq!(
            ModeId::parse("audit"),
            ModeId::Custom(Arc::from("audit" as &str))
        );
        assert_eq!(ModeId::parse("audit").key(), "audit");
        assert_eq!(ModeId::parse("audit").to_string(), "audit");
    }

    #[test]
    fn mode_spec_parses_all_fields() {
        let lua = Lua::new();
        lua.set_app_data(Arc::new(ModeRegistry::builtin()));
        let t = lua
            .load(r#"{ name = "x", label = "[X]", system_prompt = "p", restrict_write_to = "out.md", tools = {"a"} }"#)
            .eval::<Value>()
            .unwrap();
        let spec = ModeSpec::from_lua(t, &lua)
            .and_then(|spec| spec.into_def_spec(&lua))
            .unwrap();
        assert_eq!(spec.name, "x");
        assert_eq!(spec.label.as_deref(), Some("[X]"));
        assert_eq!(spec.system_prompt.as_deref(), Some("p"));
        assert_eq!(
            spec.restrict_write_to
                .as_deref()
                .map(|p| p.to_string_lossy().into_owned()),
            Some("out.md".into())
        );
        assert_eq!(spec.tools.as_deref(), Some(&["a".to_owned()][..]));
    }

    #[test]
    fn define_rejects_empty_name() {
        let lua = prep(None);
        let (val, err): (Option<bool>, Option<String>) =
            smol::block_on(lua.load("return mode.define({ name = '' })").eval_async()).unwrap();
        assert!(val.is_none());
        assert_eq!(err.as_deref(), Some("mode name must be non-empty"));
    }
}
