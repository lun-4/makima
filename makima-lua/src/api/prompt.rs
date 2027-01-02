//! Prompt templates and the host's texts to the model, registered by plugins
//! under names. A name belongs to the plugin that registered it first; its
//! entries go when it reloads or unloads.

use makima_domain::LockExt;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use makima_agent::prompt::{
    FailedLoad, PromptTemplate, ResolvedSlots, SlotKind, TemplateEntry, TemplateSlot, TextId,
};
use makima_lua_macro::{lua_fn, lua_table};
use mlua::{Lua, Result as LuaResult};
use serde::Deserialize;

use crate::api::registry::PluginRegistry;
use crate::api::util::lua_serde::from_lua_serde;
use crate::bundle::Bundle;
use crate::runtime::require_plugin_load;

pub const MAX_PROMPT_TEXT_SIZE: usize = 1024 * 1024;
pub const BLANK_TEMPLATE_NAME: &str = "a prompt template needs a name";
const EMPTY_TEXT: &str = "'text' must not be empty";

struct StoredTemplate {
    owner: Arc<str>,
    template: Arc<PromptTemplate>,
    default: bool,
    bundled: bool,
}

struct StoredText {
    owner: Arc<str>,
    text: Arc<str>,
}

/// The committed templates and texts of every loaded plugin; a load stages
/// its own in one of these too.
#[derive(Default)]
pub(crate) struct PromptStore {
    templates: BTreeMap<Arc<str>, StoredTemplate>,
    texts: BTreeMap<TextId, StoredText>,
}

pub(crate) type PendingPrompts = Arc<Mutex<PromptStore>>;

impl PromptStore {
    fn template_owner(&self, name: &str, plugin: &str) -> Option<Arc<str>> {
        self.templates
            .get(name)
            .filter(|stored| *stored.owner != *plugin)
            .map(|stored| Arc::clone(&stored.owner))
    }

    fn text_owner(&self, id: TextId, plugin: &str) -> Option<Arc<str>> {
        self.texts
            .get(&id)
            .filter(|stored| *stored.owner != *plugin)
            .map(|stored| Arc::clone(&stored.owner))
    }

    /// The default of the other side of {plugin}: bundled plugins share one,
    /// and the rest share another.
    fn default_of(&self, bundled: bool, plugin: &str) -> Option<(&Arc<str>, &Arc<str>)> {
        self.templates
            .iter()
            .find(|(_, stored)| {
                stored.default && stored.bundled == bundled && *stored.owner != *plugin
            })
            .map(|(name, stored)| (name, &stored.owner))
    }

    /// A default that a plugin of the user marks wins over a bundled one.
    fn default_template(&self) -> Option<&Arc<str>> {
        let marked = |bundled: bool| {
            self.templates
                .iter()
                .find(|(_, stored)| stored.default && stored.bundled == bundled)
                .map(|(name, _)| name)
        };
        marked(false).or_else(|| marked(true))
    }

    pub(crate) fn fill(&self, slots: &mut ResolvedSlots) {
        let default = self.default_template();
        for (name, stored) in &self.templates {
            slots.add_template(
                Arc::clone(name),
                TemplateEntry {
                    plugin: Arc::clone(&stored.owner),
                    template: Arc::clone(&stored.template),
                },
                default == Some(name),
            );
        }
        for (id, stored) in &self.texts {
            slots.set_text(*id, Arc::clone(&stored.text));
        }
    }
}

impl PluginRegistry for PromptStore {
    type Released = ();

    fn clear_plugin(&mut self, plugin: &str) {
        self.templates.retain(|_, stored| *stored.owner != *plugin);
        self.texts.retain(|_, stored| *stored.owner != *plugin);
    }
}

/// Replaces {plugin}'s committed templates and texts with the ones its load
/// registered.
pub(crate) fn commit_pending(lua: &Lua, plugin: &str, pending: &PendingPrompts) {
    let registered = std::mem::take(&mut *pending.lock_unpoisoned());
    if let Some(mut store) = lua.app_data_mut::<PromptStore>() {
        store.clear_plugin(plugin);
        store.templates.extend(registered.templates);
        store.texts.extend(registered.texts);
    }
}

/// The plugins whose last load failed. Without a default template, one of
/// them may be why the system prompt is empty.
#[derive(Default)]
pub(crate) struct FailedLoads(BTreeMap<Arc<str>, String>);

impl FailedLoads {
    pub(crate) fn record(&mut self, plugin: &Arc<str>, error: String) {
        self.0.insert(Arc::clone(plugin), error);
    }

    pub(crate) fn forget(&mut self, plugin: &str) {
        self.0.remove(plugin);
    }

    pub(crate) fn list(&self) -> Vec<FailedLoad> {
        self.0
            .iter()
            .map(|(plugin, error)| FailedLoad {
                plugin: Arc::clone(plugin),
                error: error.clone(),
            })
            .collect()
    }
}

impl PluginRegistry for FailedLoads {
    type Released = ();

    fn clear_plugin(&mut self, plugin: &str) {
        self.forget(plugin);
    }
}

fn default_slot_kind() -> SlotKind {
    SlotKind::Many
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SlotSpec {
    name: String,
    #[serde(default = "default_slot_kind")]
    kind: SlotKind,
    default: Option<String>,
    separator: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct TemplateSpec {
    name: String,
    text: String,
    #[serde(default)]
    slots: Vec<SlotSpec>,
    #[serde(default)]
    default: bool,
}

from_lua_serde!(TemplateSpec);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct TextSpec {
    name: String,
    text: String,
}

from_lua_serde!(TextSpec);

fn check_text(text: &str) -> LuaResult<()> {
    if text.is_empty() {
        return Err(mlua::Error::runtime(EMPTY_TEXT));
    }
    if text.len() > MAX_PROMPT_TEXT_SIZE {
        return Err(mlua::Error::runtime(format!(
            "text exceeds the {MAX_PROMPT_TEXT_SIZE} byte limit"
        )));
    }
    Ok(())
}

/// Register a prompt template: the text an agent's system prompt is built
/// from. Each `{{slot}}` marker in `text` takes the contributions of
/// `register_prompt_hint` (a `many` slot) or `set_prompt` (a `single`
/// slot), and `{{instructions}}` takes the project instructions. The text
/// outside the markers takes the prompt variables (`{cwd}`, `{platform}`,
/// `{date}`, `{identity_name}`); what plugins contribute stays as given. Hints may
/// name a template that registers later; the host matches them when it
/// assembles a prompt.
///
/// `default = true` makes it the template of the root agent. A default of a
/// user's plugin wins over the bundled one; two defaults on the same side
/// are an error. Another plugin that registers the same name gets an error.
/// A plugin's templates are replaced when it reloads and removed when it
/// unloads. A saved session keeps the text it was started with until
/// `/reload-context`. Only available while the calling plugin is loading.
///
/// @param spec table Template specification:
///   name    (string)  Required. Template name (e.g. "system", "research").
///   text    (string)  Required. Template text with `{{slot}}` markers. Max 1 MiB.
///   slots   (table[]) Optional. `{ name, kind?, default?, separator? }` for each marker:
///                     `kind` is "single" (the last contribution wins, else `default`)
///                     or "many" (default: `default`, then every contribution,
///                     joined with `separator`, a newline unless given).
///                     `{identity_name}` in a `default` takes the configured name.
///   default (boolean) Optional. The root agent's template.
/// @return
/// @example
/// makima.api.register_prompt_template({
///   name = "reviewer",
///   text = "You review code.\n\n{{tool_usage}}\n{{instructions}}",
///   slots = { { name = "tool_usage", kind = "many" } },
/// })
#[lua_fn]
pub(super) fn register_prompt_template(
    lua: &Lua,
    #[ctx] pending: PendingPrompts,
    #[ctx] plugin: Arc<str>,
    spec: TemplateSpec,
) -> LuaResult<()> {
    require_plugin_load(lua, &plugin, "register_prompt_template")?;
    if spec.name.trim().is_empty() {
        return Err(mlua::Error::runtime(BLANK_TEMPLATE_NAME));
    }
    check_text(&spec.text)?;
    let template = PromptTemplate {
        text: spec.text,
        slots: spec
            .slots
            .into_iter()
            .map(|slot| TemplateSlot {
                name: slot.name,
                kind: slot.kind,
                default: slot.default,
                separator: slot.separator,
            })
            .collect(),
    };
    template.validate().map_err(|error| {
        mlua::Error::runtime(format!("prompt template {:?}: {error}", spec.name))
    })?;
    let bundled = lua
        .app_data_ref::<Bundle>()
        .is_some_and(|bundle| bundle.contains(&plugin));
    let mut pending = pending.lock_unpoisoned();
    let live = lua.app_data_ref::<PromptStore>();
    let owner = live
        .as_ref()
        .and_then(|store| store.template_owner(&spec.name, &plugin))
        .or_else(|| {
            pending
                .templates
                .contains_key(spec.name.as_str())
                .then(|| Arc::clone(&plugin))
        });
    if let Some(owner) = owner {
        return Err(mlua::Error::runtime(format!(
            "prompt template {:?} is already registered by plugin {owner:?}",
            spec.name
        )));
    }
    if spec.default {
        let holder = live
            .as_ref()
            .and_then(|store| store.default_of(bundled, &plugin))
            .map(|(name, owner)| (Arc::clone(name), Arc::clone(owner)))
            .or_else(|| {
                pending
                    .templates
                    .iter()
                    .find(|(_, stored)| stored.default)
                    .map(|(name, stored)| (Arc::clone(name), Arc::clone(&stored.owner)))
            });
        if let Some((name, owner)) = holder {
            return Err(mlua::Error::runtime(format!(
                "the default prompt template is already {name:?} of plugin {owner:?}"
            )));
        }
    }
    drop(live);
    pending.templates.insert(
        Arc::from(spec.name),
        StoredTemplate {
            owner: plugin,
            template: Arc::new(template),
            default: spec.default,
            bundled,
        },
    );
    Ok(())
}

/// Register a text that the host sends to the model at a moment it decides
/// itself, such as the environment section before the project instructions.
/// The host sends nothing where a text is missing. Another plugin that
/// registers the same name gets an error; a plugin's texts are replaced when
/// it reloads and removed when it unloads. Only available while the calling
/// plugin is loading.
///
/// @param spec table Text specification:
///   name (string) Required. One of the host's text names (`environment`, `model_identity`, `empty_response`, `output_limit`, `interrupt`, `late_reports`, `saved_output`, `compaction_continue`, `changed_values`, `retired_tool`, `outside_mode_tool`, `away_tool`).
///   text (string) Required. The text, with the variables its name documents. Max 1 MiB.
/// @return
/// @example
/// makima.api.register_prompt_text({
///   name = "model_identity",
///   text = "# Model identity\n- Model: {model}\n- Provider: {provider}",
/// })
#[lua_fn]
pub(super) fn register_prompt_text(
    lua: &Lua,
    #[ctx] pending: PendingPrompts,
    #[ctx] plugin: Arc<str>,
    spec: TextSpec,
) -> LuaResult<()> {
    require_plugin_load(lua, &plugin, "register_prompt_text")?;
    let id: TextId = spec.name.parse().map_err(|_| {
        mlua::Error::runtime(format!(
            "unknown prompt text {:?}; expected one of: {}",
            spec.name,
            TextId::valid_names()
        ))
    })?;
    check_text(&spec.text)?;
    let mut pending = pending.lock_unpoisoned();
    let owner = lua
        .app_data_ref::<PromptStore>()
        .and_then(|store| store.text_owner(id, &plugin))
        .or_else(|| pending.texts.contains_key(&id).then(|| Arc::clone(&plugin)));
    if let Some(owner) = owner {
        return Err(mlua::Error::runtime(format!(
            "prompt text {:?} is already registered by plugin {owner:?}",
            spec.name
        )));
    }
    pending.texts.insert(
        id,
        StoredText {
            owner: plugin,
            text: Arc::from(spec.text),
        },
    );
    Ok(())
}

lua_table! {
    /// Prompt templates and the host's texts to the model. The bundled
    /// `prompts` plugin registers the defaults; a plugin can add its own or
    /// replace the default template.
    extend "makima.api" => pub(crate) fn add_prompt_fns(pending: PendingPrompts, plugin: Arc<str>), DOCS [
        register_prompt_template(pending, plugin), register_prompt_text(pending, plugin),
    ]
}
