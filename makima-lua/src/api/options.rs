use makima_domain::LockExt;
use std::collections::BTreeMap;
use std::fmt;
use std::sync::{Arc, Mutex};

use makima_lua_macro::lua_fn;
use mlua::{Lua, Result as LuaResult, Value as LuaValue};
use serde::Deserialize;
use serde_json::{Map as JsonMap, Value as JsonValue};

use crate::api::registry::PluginRegistry;
use crate::api::util::lua_serde::{LuaJson, error_text, from_lua};

/// The user's `plugins.<name>` table from `makima.setup`, passed through opaquely.
pub(crate) type PluginOpts = Arc<JsonMap<String, JsonValue>>;

/// Option specs declared via `register_options`, keyed by plugin name. Read
/// by docgen and by the loader to reject `plugins.<name>` keys no plugin ever
/// declared.
pub type PluginOptionSpecs = BTreeMap<Arc<str>, Vec<OptionSpec>>;
pub(crate) type PendingPluginOptionSpecs = Arc<Mutex<Option<Vec<OptionSpec>>>>;

impl PluginRegistry for PluginOptionSpecs {
    type Released = ();

    fn clear_plugin(&mut self, plugin: &str) {
        self.remove(plugin);
    }
}

/// `plugins.<name>.enabled` is consumed by the config layer and never reaches
/// the plugin, so declaring it would be dead.
const RESERVED_NAMES: &[&str] = &["enabled"];
const INVALID_SPEC_PREFIX: &str = "register_options: invalid spec: ";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum OptionType {
    Boolean,
    Integer,
    Number,
    String,
}

impl OptionType {
    fn as_str(self) -> &'static str {
        match self {
            Self::Boolean => "boolean",
            Self::Integer => "integer",
            Self::Number => "number",
            Self::String => "string",
        }
    }

    fn of_json(value: &JsonValue) -> Option<Self> {
        match value {
            JsonValue::Bool(_) => Some(Self::Boolean),
            JsonValue::Number(n) if n.is_i64() || n.is_u64() => Some(Self::Integer),
            JsonValue::Number(_) => Some(Self::Number),
            JsonValue::String(_) => Some(Self::String),
            _ => None,
        }
    }

    fn matches(self, value: &JsonValue) -> bool {
        match self {
            Self::Number => value.is_number(),
            _ => Self::of_json(value) == Some(self),
        }
    }

    fn is_numeric(self) -> bool {
        matches!(self, Self::Integer | Self::Number)
    }
}

impl fmt::Display for OptionType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Single source for user-value validation and the generated config docs.
#[derive(Debug, Clone)]
pub struct OptionSpec {
    pub name: String,
    pub ty: OptionType,
    pub default: Option<JsonValue>,
    pub min: Option<f64>,
    pub desc: String,
}

pub(crate) fn collect_plugin_options(lua: &Lua) -> PluginOptionSpecs {
    lua.app_data_ref::<PluginOptionSpecs>()
        .map(|store| store.clone())
        .unwrap_or_default()
}

fn spec_error(name: &str, msg: &str) -> mlua::Error {
    mlua::Error::runtime(format!("register_options: option \"{name}\": {msg}"))
}

/// One entry of the `register_options` spec, as the plugin wrote it.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct OptionSpecFields {
    default: Option<LuaJson>,
    #[serde(rename = "type")]
    ty: Option<OptionType>,
    min: Option<f64>,
    desc: Option<String>,
}

fn parse_spec(name: &str, spec: OptionSpecFields) -> LuaResult<OptionSpec> {
    if RESERVED_NAMES.contains(&name) {
        return Err(spec_error(
            name,
            "reserved name (`enabled` is handled by the config layer)",
        ));
    }
    let default = spec.default.map(|LuaJson(default)| default);
    let default_type = default.as_ref().map(OptionType::of_json);
    if default_type == Some(None) {
        return Err(spec_error(
            name,
            "default must be a boolean, number, or string",
        ));
    }
    let ty = match spec.ty.or(default_type.flatten()) {
        Some(ty) => ty,
        None => {
            return Err(spec_error(
                name,
                "type is required when there is no default",
            ));
        }
    };
    if let Some(d) = &default
        && !ty.matches(d)
    {
        return Err(spec_error(
            name,
            &format!("default {d} does not match type {ty}"),
        ));
    }

    let min = spec.min;
    if let Some(min) = min {
        if !ty.is_numeric() {
            return Err(spec_error(
                name,
                &format!("min is not allowed for type {ty}"),
            ));
        }
        if let Some(d) = &default
            && d.as_f64().is_some_and(|v| v < min)
        {
            return Err(spec_error(
                name,
                &format!("default {d} is below min ({min})"),
            ));
        }
    }

    let desc = spec
        .desc
        .filter(|d| !d.is_empty())
        .ok_or_else(|| spec_error(name, "desc is required"))?;

    Ok(OptionSpec {
        name: name.to_owned(),
        ty,
        default,
        min,
        desc,
    })
}

fn validate_user_opts(
    plugin: &str,
    opts: &JsonMap<String, JsonValue>,
    specs: &[OptionSpec],
) -> LuaResult<()> {
    for (key, value) in opts {
        let Some(spec) = specs.iter().find(|s| &s.name == key) else {
            let valid: Vec<&str> = specs.iter().map(|s| s.name.as_str()).collect();
            return Err(mlua::Error::runtime(format!(
                "unknown option \"{key}\" for plugins.{plugin} (valid options: {})",
                valid.join(", ")
            )));
        };
        if !spec.ty.matches(value) {
            return Err(mlua::Error::runtime(format!(
                "invalid value for plugins.{plugin}.{key}: expected {}, got {value}",
                spec.ty
            )));
        }
        if let Some(min) = spec.min
            && value.as_f64().is_some_and(|v| v < min)
        {
            return Err(mlua::Error::runtime(format!(
                "invalid value for plugins.{plugin}.{key}: {value} is below minimum ({min})"
            )));
        }
    }
    Ok(())
}

/// Declare the options your plugin accepts under `plugins.<name>` in
/// `makima.setup`, and get back what the user set merged with your defaults.
/// Call it once, at the top level of your plugin file.
///
/// An unknown key, a wrong type, or a value below `min` fails the plugin
/// load with a clear message, so users catch typos right away. Bad specs
/// fail the load too. The specs also feed the generated configuration docs.
///
/// @param spec table Map of option name to a spec table:
///   default (boolean|number|string) Optional. Used when the user sets nothing. Its Lua type becomes the option type.
///   type    (string) Required when there is no default: "boolean", "integer", "number", or "string".
///   min     (number) Optional. Minimum accepted value, numeric options only.
///   desc    (string) Required. One line shown in the configuration docs.
/// @return (table) Merged options: the user's value where set, otherwise the default, or nil when neither exists.
/// @example
/// local opts = makima.api.register_options({
///   timeout_secs = { default = 120, min = 5, desc = "Kill the command after this many seconds." },
///   max_output_lines = { type = "integer", desc = "Override agent.max_output_lines for this tool." },
/// })
#[lua_fn]
fn register_options(
    lua: &Lua,
    #[ctx] pending: PendingPluginOptionSpecs,
    #[ctx] plugin: Arc<str>,
    #[ctx] opts: PluginOpts,
    spec: LuaValue,
) -> LuaResult<LuaJson> {
    crate::runtime::require_plugin_load(lua, &plugin, "register_options")?;
    let entries: BTreeMap<String, OptionSpecFields> = from_lua(spec)
        .map_err(|e| mlua::Error::runtime(format!("{INVALID_SPEC_PREFIX}{}", error_text(&e))))?;

    let specs: Vec<OptionSpec> = entries
        .into_iter()
        .map(|(name, spec)| parse_spec(&name, spec))
        .collect::<LuaResult<_>>()?;

    validate_user_opts(&plugin, &opts, &specs)?;

    let merged: JsonMap<String, JsonValue> = specs
        .iter()
        .filter_map(|spec| {
            let value = opts.get(&spec.name).or(spec.default.as_ref())?;
            Some((spec.name.clone(), value.clone()))
        })
        .collect();

    let mut pending = pending.lock_unpoisoned();
    if pending.is_some() {
        return Err(mlua::Error::runtime(
            "register_options: called more than once; call it once at the top level of the plugin",
        ));
    }
    *pending = Some(specs);
    drop(pending);
    Ok(LuaJson(JsonValue::Object(merged)))
}
