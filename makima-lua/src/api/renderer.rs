//! `makima.api.register_reference_renderer`: how plugins draw the intent tokens, such as
//! `<skill:rev>`, that expanders leave in messages. One renderer per prefix, the last
//! registration winning. Clients ask for the tokens they show, cache the answer, and ask again
//! once a renderer changes.

use std::collections::HashMap;
use std::sync::Arc;

use makima_agent::SnapshotLine;
use makima_lua_macro::{lua_fn, lua_table};
use makima_protocol::reference::IntentToken;
use mlua::{Function, Lua, RegistryKey, Result as LuaResult};
use serde::{Deserialize, Serialize};

use crate::agent_errors::AgentApiError;
use crate::api::registry::{PluginRegistry, release_keys};
use crate::api::ui::buf::LuaLine;
use crate::api::util::command::{UiAction, ui_send};
use crate::api::util::lua_serde::{from_lua, to_lua};
use crate::api::util::pair::{Pair, err_pair, try_pair};

/// A token as the renderer sees it.
#[derive(Serialize)]
struct RendererRef<'a> {
    prefix: &'a str,
    value: &'a str,
}

/// What a renderer returns.
#[derive(Deserialize)]
struct RendererOutput {
    text: String,
    spans: Option<LuaLine>,
    #[serde(default)]
    chip: bool,
}

/// How one token is drawn: the plain text, the spans, and whether they are parts of a chip.
#[derive(Debug, Clone, PartialEq)]
pub struct RenderedToken {
    pub text: String,
    pub spans: SnapshotLine,
    pub chip: bool,
}

#[derive(Default)]
pub(crate) struct Renderers(HashMap<String, (Arc<str>, RegistryKey)>);

impl Renderers {
    fn function(&self, lua: &Lua, prefix: &str) -> Option<Function> {
        lua.registry_value(&self.0.get(prefix)?.1).ok()
    }
}

impl PluginRegistry for Renderers {
    type Released = Vec<RegistryKey>;

    fn clear_plugin(&mut self, plugin: &str) -> Self::Released {
        let owned: Vec<String> = self
            .0
            .iter()
            .filter(|(_, (owner, _))| owner.as_ref() == plugin)
            .map(|(prefix, _)| prefix.clone())
            .collect();
        owned
            .iter()
            .filter_map(|prefix| Some(self.0.remove(prefix)?.1))
            .collect()
    }

    fn settle(lua: &Lua, released: Self::Released) {
        if !released.is_empty() {
            release_keys(lua, released);
            notify(lua);
        }
    }
}

fn notify(lua: &Lua) {
    let tx = lua
        .app_data_ref::<flume::Sender<UiAction>>()
        .map(|tx| tx.clone());
    let _ = ui_send(tx.as_ref(), UiAction::RenderersChanged);
}

/// Register how tokens of `prefix` are drawn in messages. An expander that returns the canonical
/// form `<prefix:value>` gets them. `f` is called with `{ prefix, value }` for each token a client
/// shows, and returns `{ text = string, spans = line?, chip = boolean? }`: `text` stands in for the
/// token where there is only text (the session title, the search, the queue), and `spans` is a line
/// as `buf:line` takes it. With `chip = true` each span is a part of a chip, filled with the color of
/// its style, as the chips before messages are. Without `spans` the token shows as `text`. A token
/// without a renderer, or whose renderer fails or runs too long, shows as it is. The last
/// registration for a prefix wins; pass nil to withdraw your own.
///
/// @param prefix string The prefix of the tokens (e.g. "skill").
/// @param f function|nil `{ prefix = string, value = string } -> { text = string, spans = table?, chip = boolean? }`.
/// @return (boolean|nil, string|nil) true, or nil and an error. Returns nil and an error when called from a delegated tool handler.
/// @example
/// makima.api.register_reference_renderer("skill", function(ref)
///   return {
///     text = "skill " .. ref.value,
///     spans = { { "skill", "keyword" }, { ref.value, "path" } },
///     chip = true,
///   }
/// end)
#[lua_fn]
fn register_reference_renderer(
    lua: &Lua,
    #[ctx] plugin: Arc<str>,
    prefix: String,
    f: Option<Function>,
) -> LuaResult<Pair<bool>> {
    if crate::runtime::in_delegated_tool(lua) {
        return Ok(err_pair(AgentApiError::DelegatedRegistration));
    }
    try_pair!(crate::runtime::validate_plugin_effect(lua));
    let key = f.map(|f| lua.create_registry_value(f)).transpose()?;
    let replaced = {
        let mut renderers = lua
            .app_data_mut::<Renderers>()
            .ok_or_else(|| mlua::Error::runtime("reference renderers not available"))?;
        match key {
            Some(key) => renderers.0.insert(prefix, (plugin, key)),
            None if renderers
                .0
                .get(&prefix)
                .is_some_and(|(owner, _)| *owner == plugin) =>
            {
                renderers.0.remove(&prefix)
            }
            None => return Ok((Some(true), None)),
        }
    };
    release_keys(lua, replaced.map(|(_, key)| key));
    notify(lua);
    Ok((Some(true), None))
}

lua_table! {
    /// How intent tokens such as `<skill:rev>` are drawn in messages. The built-in `skill`,
    /// `task`, and `model` plugins draw theirs as chips.
    extend "makima.api" => pub(crate) fn add_renderer_fns(plugin: Arc<str>), DOCS [
        register_reference_renderer(plugin),
    ]
}

/// The renderer of {token}'s prefix, if a plugin registered one.
pub(crate) fn renderer_for(lua: &Lua, token: &IntentToken) -> Option<Function> {
    lua.app_data_ref::<Renderers>()?
        .function(lua, &token.prefix)
}

/// Runs {f} for {token}. `None` when it fails or returns something else; both log a warning.
pub(crate) async fn render(lua: &Lua, f: Function, token: &IntentToken) -> Option<RenderedToken> {
    let (prefix, value) = (&token.prefix, &token.value);
    let rendered = async {
        let arg = to_lua(lua, &RendererRef { prefix, value })?;
        from_lua::<RendererOutput>(f.call_async(arg).await?)
    };
    match rendered.await {
        Ok(RendererOutput { text, spans, chip }) => Some(RenderedToken {
            spans: spans.map_or_else(|| SnapshotLine::plain(text.clone()), |LuaLine(line)| line),
            text,
            chip,
        }),
        Err(error) => {
            tracing::warn!(%prefix, %value, %error, "reference renderer failed; the token shows as it is");
            None
        }
    }
}
