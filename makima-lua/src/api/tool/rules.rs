use super::{PERMISSION_RULE_KEYS, PendingRule, PendingRules};
use crate::plugin_permissions::PluginPermissions;
use makima_agent::tools::registry::ToolRegistry;
use makima_config::{Effect, PermissionRule, ToolKey};
use makima_domain::LockExt;
use makima_lua_macro::lua_fn;
use mlua::{Lua, Result as LuaResult, Table, Value as LuaValue};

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
    spec: Table,
) -> LuaResult<()> {
    for entry in spec.pairs::<String, LuaValue>() {
        let (key, _) = entry.map_err(|_| {
            mlua::Error::runtime("register_permission_rule: spec keys must be strings")
        })?;
        if !PERMISSION_RULE_KEYS.contains(&key.as_str()) {
            return Err(mlua::Error::runtime(format!(
                "register_permission_rule: unknown key '{key}' (valid: tool, scope, effect)"
            )));
        }
    }

    let tool: String = spec.get("tool").map_err(|_| {
        mlua::Error::runtime("register_permission_rule: 'tool' must be a native tool name string")
    })?;
    let tool = match ToolKey::parse(&tool) {
        Ok(ToolKey::Native(name)) => name,
        Ok(_) => {
            return Err(mlua::Error::runtime(
                "register_permission_rule: only native tools are allowed (no wildcard or MCP)",
            ));
        }
        Err(e) => {
            return Err(mlua::Error::runtime(format!(
                "register_permission_rule: {e}"
            )));
        }
    };

    let scope: String = spec
        .get("scope")
        .map_err(|_| mlua::Error::runtime("register_permission_rule: 'scope' must be a string"))?;
    if scope.is_empty() {
        return Err(mlua::Error::runtime(
            "register_permission_rule: 'scope' must be non-empty",
        ));
    }

    let effect = spec
        .get::<Option<String>>("effect")
        .map_err(|_| mlua::Error::runtime("register_permission_rule: 'effect' must be a string"))?;
    let effect = match effect.as_deref() {
        None | Some("allow") => Effect::Allow,
        Some("deny") => Effect::Deny,
        Some(other) => {
            return Err(mlua::Error::runtime(format!(
                "register_permission_rule: invalid effect '{other}' (expected \"allow\" or \"deny\")"
            )));
        }
    };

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
