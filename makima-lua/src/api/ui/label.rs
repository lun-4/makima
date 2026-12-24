//! Plugin policies for the transcript labels: the assistant's `makima>` and
//! the thinking block's `thinking>`. One global function per label, the last
//! registration winning; the UI asks for a label per (agent, config) and
//! caches the answer until the label's policy changes.

use std::collections::HashMap;
use std::sync::Arc;

use makima_agent::AgentId;
use makima_providers::{ModelReport, ProviderRegistry};
use mlua::{Function, Lua, RegistryKey, Result as LuaResult, Value as LuaValue};
use serde::Serialize;

use crate::api::registry::{PluginRegistry, release_keys};
use crate::api::util::command::{UiAction, ui_send};
use crate::api::util::lua_serde::into_lua_serde;
use crate::docs::{FnDoc, ParamDoc};

const LABEL_PARAMS: &[ParamDoc] = &[ParamDoc {
    name: "fn",
    ty: "fun(ctx: nil, m: MessageLabelContext): string?|nil",
    desc: "Called once for each config an agent ran under, with `m = { agent = { id, name?, parent? }, model, mode, generation }`. `generation` is the policy generation that config was recorded at. `model` is its model: a resolved model, or a plain selection (`provider`, `id`, `thinking`, `fast`) when the catalog no longer lists it. `ctx` is nil. Return the label text; nil or an error keeps the default and logs a warning. Pass nil to withdraw your policy.",
}];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum MessageLabel {
    Assistant,
    Thinking,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct MessageLabelAgent {
    pub id: AgentId,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parent: Option<AgentId>,
}

/// What a label policy sees: the agent and one config it ran under. It
/// carries no message content, so a label is a function of (agent, config).
#[derive(Debug, Clone, Serialize)]
pub struct MessageLabelContext {
    pub agent: MessageLabelAgent,
    /// The UI sends the stored selection unresolved; the host resolves it
    /// against the registry before the policy runs.
    pub model: ModelReport,
    pub mode: String,
    pub generation: u64,
}

into_lua_serde!(MessageLabelContext);

impl MessageLabelContext {
    fn resolved(self, registry: Option<&ProviderRegistry>) -> Self {
        match (self.model, registry) {
            (ModelReport::Unresolved(selection), Some(registry)) => Self {
                model: registry.report(selection),
                ..self
            },
            (model, _) => Self { model, ..self },
        }
    }
}

#[derive(Default)]
pub(crate) struct LabelPolicies(HashMap<MessageLabel, (Arc<str>, RegistryKey)>);

impl LabelPolicies {
    pub(crate) fn function(&self, lua: &Lua, label: MessageLabel) -> Option<Function> {
        lua.registry_value(&self.0.get(&label)?.1).ok()
    }
}

impl PluginRegistry for LabelPolicies {
    type Released = Vec<(MessageLabel, RegistryKey)>;

    fn clear_plugin(&mut self, plugin: &str) -> Self::Released {
        let labels: Vec<_> = self
            .0
            .iter()
            .filter(|(_, (owner, _))| owner.as_ref() == plugin)
            .map(|(label, _)| *label)
            .collect();
        labels
            .into_iter()
            .filter_map(|label| Some((label, self.0.remove(&label)?.1)))
            .collect()
    }

    fn settle(lua: &Lua, released: Self::Released) {
        let (labels, keys): (Vec<_>, Vec<_>) = released.into_iter().unzip();
        release_keys(lua, keys);
        labels.into_iter().for_each(|label| notify(lua, label));
    }
}

fn notify(lua: &Lua, label: MessageLabel) {
    let tx = lua
        .app_data_ref::<flume::Sender<UiAction>>()
        .map(|tx| tx.clone());
    let _ = ui_send(tx.as_ref(), UiAction::MessageLabelChanged(label));
}

/// Installs {plugin}'s policy for {label}, replacing any other plugin's; a
/// nil {func} withdraws {plugin}'s own policy.
pub(crate) fn set_policy(
    lua: &Lua,
    label: MessageLabel,
    plugin: &Arc<str>,
    func: Option<Function>,
) -> LuaResult<()> {
    let key = func
        .map(|func| lua.create_registry_value(func))
        .transpose()?;
    let replaced = {
        let mut policies = lua
            .app_data_mut::<LabelPolicies>()
            .ok_or_else(|| mlua::Error::runtime("label policies unavailable"))?;
        match key {
            Some(key) => policies.0.insert(label, (Arc::clone(plugin), key)),
            None if policies
                .0
                .get(&label)
                .is_some_and(|(owner, _)| owner == plugin) =>
            {
                policies.0.remove(&label)
            }
            None => return Ok(()),
        }
    };
    release_keys(lua, replaced.map(|(_, key)| key));
    notify(lua, label);
    Ok(())
}

/// Runs {label}'s policy for {ctx}. `None` when no plugin set one, or when the
/// policy errors or returns nil; both of those log a warning.
pub(crate) async fn run_policy(
    lua: &Lua,
    func: Function,
    label: MessageLabel,
    ctx: MessageLabelContext,
) -> Option<String> {
    let registry = lua
        .app_data_ref::<Arc<ProviderRegistry>>()
        .map(|r| Arc::clone(&r));
    let ctx = ctx.resolved(registry.as_deref());
    let (agent, generation) = (ctx.agent.id, ctx.generation);
    match func
        .call_async::<Option<String>>((LuaValue::Nil, ctx))
        .await
    {
        Ok(Some(text)) => Some(text),
        Ok(None) => {
            tracing::warn!(?label, %agent, generation, "label policy returned nil; using the default");
            None
        }
        Err(error) => {
            tracing::warn!(?label, %agent, generation, %error, "label policy failed; using the default");
            None
        }
    }
}

#[allow(non_upper_case_globals)]
pub(crate) const set_assistant_label__doc: FnDoc = FnDoc {
    name: "set_assistant_label",
    args: "{fn}",
    desc: "Sets the label before assistant messages (`makima>` by default, from `[agent] identity_name`). Global: the last registration wins. Each message keeps the label of the model that wrote it, so a model switch relabels only later messages. The bundled `model_labels` plugin loads after `init.lua` and sets both labels, so to override it from `init.lua` either register inside a `PluginsLoaded` autocmd or turn the plugin off with `plugins.model_labels.enabled = false`.",
    params: LABEL_PARAMS,
    returns: "",
    guard: None,
    example: "makima.ui.set_assistant_label(function(_, m)\n  return m.model.id\nend)",
};

#[allow(non_upper_case_globals)]
pub(crate) const set_thinking_label__doc: FnDoc = FnDoc {
    name: "set_thinking_label",
    args: "{fn}",
    desc: "Sets the label before thinking blocks and on the collapsed thinking indicator (`thinking>` by default). Global and separate from the assistant label: the last registration of each wins. The bundled `model_labels` plugin loads after `init.lua` and sets both labels, so to override it from `init.lua` either register inside a `PluginsLoaded` autocmd or turn the plugin off with `plugins.model_labels.enabled = false`.",
    params: LABEL_PARAMS,
    returns: "",
    guard: None,
    example: "makima.ui.set_thinking_label(function(_, m)\n  return m.model.id .. \"[thinking]\"\nend)",
};
