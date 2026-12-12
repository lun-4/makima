use super::{PendingRule, PendingRules};
use crate::api::util::lua_serde::from_lua_serde;
use crate::plugin_permissions::PluginPermissions;
use makima_agent::tools::registry::ToolRegistry;
use makima_config::{Effect, PermissionRule, ToolKey};
use makima_domain::LockExt;
use makima_lua_macro::lua_fn;
use mlua::{Lua, Result as LuaResult};
use serde::Deserialize;

const SCOPE_EMPTY_ERR: &str = "register_permission_rule: 'scope' must be non-empty";
const NOT_NATIVE_ERR: &str =
    "register_permission_rule: only native tools are allowed (no wildcard or MCP)";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PermissionRuleSpec {
    tool: String,
    scope: String,
    effect: Option<Effect>,
}

from_lua_serde!(PermissionRuleSpec);

/// Declare an agent permission rule for a native tool. Use it to pre-allow
/// (or pre-deny) tool calls on paths your plugin owns, like a storage
/// directory outside the working dir, so the user is not prompted for them.
///
/// Rules live as long as the plugin is loaded: a reload replaces them, and a
/// reload that registers none clears the old ones. User config and session
/// deny rules always win over a plugin allow.
///
/// @param spec table Rule specification:
///   tool   (string) Required. Native tool name (e.g. "edit", "write").
///                   MCP tools and the "*" wildcard are not allowed.
///   scope  (string) Required. Scope pattern the rule applies to, e.g.
///                   "/abs/dir/**" for a directory subtree.
///   effect (string) Optional. "allow" (default) or "deny".
/// @return
/// @example
/// makima.api.register_permission_rule({
///   tool = "write",
///   scope = notes_dir .. "/**",
/// })
#[lua_fn]
pub(super) fn register_permission_rule(
    _lua: &Lua,
    #[ctx] pending_rules: PendingRules,
    spec: PermissionRuleSpec,
) -> LuaResult<()> {
    let tool = match ToolKey::parse(&spec.tool) {
        Ok(ToolKey::Native(name)) => name,
        Ok(_) => return Err(mlua::Error::runtime(NOT_NATIVE_ERR)),
        Err(e) => {
            return Err(mlua::Error::runtime(format!(
                "register_permission_rule: {e}"
            )));
        }
    };
    let scope = spec.scope;
    if scope.is_empty() {
        return Err(mlua::Error::runtime(SCOPE_EMPTY_ERR));
    }
    let effect = spec.effect.unwrap_or(Effect::Allow);

    // A deny that covers everything is the safest rule a plugin can write, so
    // only an allow is refused.
    if effect == Effect::Allow && makima_agent::permissions::is_universal_scope(&scope) {
        return Err(mlua::Error::runtime(format!(
            "register_permission_rule: '{scope}' matches every scope; name the paths or commands the rule covers"
        )));
    }

    pending_rules.lock_unpoisoned().push(PendingRule {
        tool,
        scope,
        effect,
    });
    Ok(())
}

/// Turns the rules a load declared into the rules that take effect. Runs once,
/// at the commit point of that load, so the answer never depends on which
/// plugin happened to run first and the plugin's own tools already exist.
///
/// A rule that does not survive is dropped with a warning rather than failing
/// the load: losing an allow only puts the call back in front of the user,
/// which is no reason to take the plugin's tools and commands down with it.
pub(crate) fn resolve_rules(
    registry: &ToolRegistry,
    plugin: &str,
    permissions: &PluginPermissions,
    rules: Vec<PendingRule>,
) -> Vec<PermissionRule> {
    rules
        .into_iter()
        .filter(|rule| {
            rule.effect != Effect::Allow || allow_is_delegated(registry, plugin, permissions, rule)
        })
        .map(|rule| PermissionRule {
            tool: ToolKey::Native(rule.tool),
            scope: Some(rule.scope),
            effect: rule.effect,
        })
        .collect()
}

/// An allow has to name a tool that exists, is permission checked at all, and
/// exposes no more than the plugin already holds.
pub(super) fn allow_is_delegated(
    registry: &ToolRegistry,
    plugin: &str,
    permissions: &PluginPermissions,
    rule: &PendingRule,
) -> bool {
    let dropped = |reason: &str| {
        tracing::warn!(plugin, tool = %rule.tool, reason, "permission rule dropped");
        false
    };
    let Some(registered) = registry.get(&rule.tool) else {
        // Disabled by config, or owned by a plugin nobody loaded.
        return dropped("no such tool is registered");
    };
    let Some(required) = registered.tool.required_permission() else {
        return dropped(
            "the tool declares no permission_scopes, so it is never permission checked",
        );
    };
    permissions.is_allowed(required)
        || dropped(&format!(
            "allowing it exposes '{required}', which this plugin was not granted"
        ))
}
