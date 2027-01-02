//! `makima.api.register_reference_renderer`: how plugins draw the intent tokens, such as
//! `<skill:rev>`, that expanders leave in messages. Of the renderers for one prefix the last one
//! registered draws; when its plugin unloads, the one before it draws again. What a plugin
//! registers while it loads counts once the load succeeds. Clients ask for the tokens they show,
//! cache the answer, and ask again once the renderers change.

use std::collections::HashMap;
use std::iter;
use std::mem;
use std::sync::{Arc, Mutex};

use makima_domain::LockExt;

use makima_agent::SnapshotLine;
use makima_lua_macro::{lua_fn, lua_table};
use makima_protocol::reference::IntentToken;
use mlua::{Function, Lua, Result as LuaResult};
use serde::{Deserialize, Serialize};

use crate::agent_errors::AgentApiError;
use crate::api::registry::PluginRegistry;
use crate::api::ui::buf::LuaLine;
use crate::api::util::command::{UiAction, ui_send};
use crate::api::util::lua_serde::{from_lua, to_lua};
use crate::api::util::pair::{Pair, err_pair, try_pair};

/// A token stays on its line, and the text for it goes where there is one line only.
const LINE_BREAKS: [char; 2] = ['\n', '\r'];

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

/// A renderer, and when it was registered.
pub(crate) struct Registered {
    order: u64,
    f: Function,
}

/// What one plugin registered, by prefix.
pub(crate) type PluginRenderers = HashMap<String, Registered>;
/// What a plugin that loads registered, until the load succeeds.
pub(crate) type PendingRenderers = Arc<Mutex<PluginRenderers>>;

#[derive(Default)]
pub(crate) struct Renderers {
    by_plugin: HashMap<Arc<str>, PluginRenderers>,
    registered: u64,
}

impl Renderers {
    fn function(&self, prefix: &str) -> Option<Function> {
        let owned = self.by_plugin.values().filter_map(|it| it.get(prefix));
        owned.max_by_key(|it| it.order).map(|it| it.f.clone())
    }

    fn next(&mut self, f: Function) -> Registered {
        self.registered += 1;
        Registered {
            order: self.registered,
            f,
        }
    }
}

impl PluginRegistry for Renderers {
    type Released = Option<PluginRenderers>;

    fn clear_plugin(&mut self, plugin: &str) -> Self::Released {
        self.by_plugin.remove(plugin)
    }

    fn settle(lua: &Lua, released: Self::Released) {
        if released.is_some_and(|it| !it.is_empty()) {
            notify(lua);
        }
    }
}

/// What {plugin} registered while it loaded takes the place of what it had.
pub(crate) fn commit_pending(lua: &Lua, plugin: &Arc<str>, pending: &PendingRenderers) {
    let registered = mem::take(&mut *pending.lock_unpoisoned());
    let has_any = !registered.is_empty();
    let replaced = lua
        .app_data_mut::<Renderers>()
        .and_then(|mut store| store.by_plugin.insert(Arc::clone(plugin), registered));
    if has_any || replaced.is_some_and(|it| !it.is_empty()) {
        notify(lua);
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
    #[ctx] pending: PendingRenderers,
    prefix: String,
    f: Option<Function>,
) -> LuaResult<Pair<bool>> {
    if crate::runtime::in_delegated_tool(lua) {
        return Ok(err_pair(AgentApiError::DelegatedRegistration));
    }
    try_pair!(crate::runtime::validate_plugin_effect(lua));
    let mut store = lua
        .app_data_mut::<Renderers>()
        .ok_or_else(|| mlua::Error::runtime("reference renderers not available"))?;
    let registered = f.map(|f| store.next(f));
    if crate::runtime::loading_plugin_is(lua, &plugin) {
        let mut pending = pending.lock_unpoisoned();
        match registered {
            Some(registered) => pending.insert(prefix, registered),
            None => pending.remove(&prefix),
        };
        return Ok((Some(true), None));
    }
    let own = store.by_plugin.entry(plugin).or_default();
    let changed = match registered {
        Some(registered) => {
            own.insert(prefix, registered);
            true
        }
        None => own.remove(&prefix).is_some(),
    };
    drop(store);
    if changed {
        notify(lua);
    }
    Ok((Some(true), None))
}

lua_table! {
    /// How intent tokens such as `<skill:rev>` are drawn in messages. The built-in `skill`,
    /// `task`, and `model` plugins draw theirs as chips.
    extend "makima.api" => pub(crate) fn add_renderer_fns(plugin: Arc<str>, pending: PendingRenderers), DOCS [
        register_reference_renderer(plugin, pending),
    ]
}

/// The renderer of {token}'s prefix, if a plugin registered one.
pub(crate) fn renderer_for(lua: &Lua, token: &IntentToken) -> Option<Function> {
    lua.app_data_ref::<Renderers>()?.function(&token.prefix)
}

/// Runs {f} for {token}. `None` when it fails or returns something else; both log a warning.
pub(crate) async fn render(lua: &Lua, f: Function, token: &IntentToken) -> Option<RenderedToken> {
    let (prefix, value) = (&token.prefix, &token.value);
    let rendered = async {
        let arg = to_lua(lua, &RendererRef { prefix, value })?;
        from_lua::<RendererOutput>(f.call_async(arg).await?)
    };
    let drawn = match rendered.await {
        Ok(RendererOutput { text, spans, chip }) => RenderedToken {
            spans: spans.map_or_else(|| SnapshotLine::plain(text.clone()), |LuaLine(line)| line),
            text,
            chip,
        },
        Err(error) => {
            tracing::warn!(%prefix, %value, %error, "reference renderer failed; the token shows as it is");
            return None;
        }
    };
    let texts = iter::once(&drawn.text).chain(drawn.spans.spans.iter().map(|span| &span.text));
    if texts.into_iter().any(|text| text.contains(LINE_BREAKS)) {
        tracing::warn!(%prefix, %value, "reference renderer broke the line; the token shows as it is");
        return None;
    }
    Some(drawn)
}
