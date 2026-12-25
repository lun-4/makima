//! Frontend views: what the interactive frontend shows for each agent and
//! session, published for plugins to read and to react to as it changes.

use std::sync::{Arc, Weak};

use arc_swap::ArcSwapOption;
use makima_agent::{AgentRef, RetryInfo};
use makima_domain::id::MakimaId;
use makima_lua_macro::lua_fn;
use makima_providers::ThinkingConfig;
use mlua::{IntoLua, Lua, Result as LuaResult, UserDataRef, Value as LuaValue};
use serde::Serialize;

use crate::api::agent::LuaAgentRef;
use crate::api::util::command::NO_UI_ERR;
use crate::api::util::lua_serde::{into_lua_serde, to_lua};
use crate::api::util::pair::{Pair, err_pair};
use crate::orchestration::CommandClient;
use crate::runtime::command_invocation;

/// Fires with the new view of an agent.
pub const AGENT_VIEW_CHANGED: &str = "AgentViewChanged";
/// Fires with the new view of a session.
pub const SESSION_VIEW_CHANGED: &str = "SessionViewChanged";
const NO_AGENT_VIEW: &str = "no view for agent";
const NO_SESSION_VIEW: &str = "no view for session";
const VIEW_KEY: &str = "view";
const AGENT_KEY: &str = "agent";

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum AgentStatus {
    #[default]
    Idle,
    Streaming,
}

/// The model a chat shows, and whether a change waits for the running turn.
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
pub struct ModelView {
    pub id: String,
    pub switch_queued: bool,
}

/// The agent's mode as the frontend names it.
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
pub struct ModeView {
    pub id: String,
    pub label: String,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize)]
pub struct ContextView {
    pub size: u32,
    pub window: u32,
}

/// A request that failed and is retried at `deadline_ms` (unix time).
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
pub struct RetryView {
    pub message: String,
    pub attempt: u32,
    pub deadline_ms: u64,
}

into_lua_serde!(RetryView);

impl From<RetryInfo> for RetryView {
    fn from(retry: RetryInfo) -> Self {
        Self {
            message: retry.message,
            attempt: retry.attempt,
            deadline_ms: retry.deadline_ms,
        }
    }
}

/// One chat as the frontend shows it.
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
pub struct AgentView {
    pub session_id: String,
    pub agent: String,
    pub name: String,
    pub subagent: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parent: Option<String>,
    pub finished: bool,
    pub status: AgentStatus,
    pub model: ModelView,
    pub thinking: ThinkingConfig,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub thinking_supported: Option<bool>,
    pub fast: bool,
    pub workflow: bool,
    pub mode: ModeView,
    pub context: ContextView,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cost: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retry: Option<RetryView>,
    pub auto_scroll: bool,
    pub closed: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize)]
pub struct StorageView {
    pub connected: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub since_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub refusal: Option<String>,
}

/// Whether a daemon runs the session, or is about to.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum DaemonStatus {
    Pending,
    Attached,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct DaemonView {
    pub status: DaemonStatus,
    /// What still runs before the daemon can take over.
    pub waiting_for: Vec<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum InputPrefix {
    Bash,
}

/// One session as the frontend shows it.
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
pub struct SessionView {
    pub session_id: String,
    pub focused: bool,
    pub title: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub displayed_agent: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub active_agent: Option<String>,
    pub yolo: bool,
    pub restricted: bool,
    pub storage: StorageView,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub daemon: Option<DaemonView>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub save_error: Option<String>,
    pub cwd: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total_cost: Option<f64>,
    pub chat_count: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input_prefix: Option<InputPrefix>,
    pub restoring: bool,
    pub closed: bool,
}

/// An agent's view next to the reference Lua gets for it. The reference
/// keeps the agent's node snapshot alive, so the frontend drops the entry
/// once the chat closes.
#[derive(Clone)]
pub struct AgentViewEntry {
    pub view: Arc<AgentView>,
    pub agent: AgentRef,
}

impl IntoLua for AgentViewEntry {
    fn into_lua(self, lua: &Lua) -> LuaResult<LuaValue> {
        let entry = lua.create_table()?;
        entry.set(VIEW_KEY, to_lua(lua, &*self.view)?)?;
        entry.set(AGENT_KEY, LuaAgentRef::held(self.agent))?;
        Ok(LuaValue::Table(entry))
    }
}

/// Every view the frontend published, sessions in tab order.
#[derive(Clone, Default)]
pub struct ViewSnapshot {
    pub sessions: Vec<Arc<SessionView>>,
    pub agents: Vec<AgentViewEntry>,
}

/// The frontend writes the views, Lua reads them synchronously. Empty until
/// a frontend publishes, so a host without one answers the no-UI error. Only
/// the host and its Lua thread own the store, so the views end with them.
#[derive(Clone, Default)]
pub(crate) struct FrontendViewStore(Arc<ArcSwapOption<ViewSnapshot>>);

/// Writes the views of a host without keeping them. The views hold agents
/// and agents hold event handles, so a handle that owned the views would
/// keep a session alive after its host is gone.
#[derive(Clone, Default)]
pub(crate) struct ViewPublisher(Weak<ArcSwapOption<ViewSnapshot>>);

impl ViewPublisher {
    pub(crate) fn publish(&self, snapshot: ViewSnapshot) {
        if let Some(views) = self.0.upgrade() {
            views.store(Some(Arc::new(snapshot)));
        }
    }
}

impl FrontendViewStore {
    pub(crate) fn publisher(&self) -> ViewPublisher {
        ViewPublisher(Arc::downgrade(&self.0))
    }

    fn load(lua: &Lua) -> Option<Arc<ViewSnapshot>> {
        lua.app_data_ref::<Self>()?.0.load_full()
    }

    /// As the running task may see them. A command answers whoever ran it, so
    /// for a client without windows there is no UI, whatever others show.
    fn for_task(lua: &Lua) -> Option<Arc<ViewSnapshot>> {
        let command = command_invocation(lua);
        let client = command.and_then(|command| CommandClient::of(&command.invocation));
        if client.is_some_and(|client| client.text_only) {
            return None;
        }
        Self::load(lua)
    }

    /// Whether the frontend has {session} open, in whichever worker.
    pub(crate) fn shows_session(lua: &Lua, session: MakimaId) -> bool {
        let session = session.to_string();
        Self::load(lua).is_some_and(|views| {
            let mut sessions = views.sessions.iter();
            sessions.any(|view| view.session_id == session)
        })
    }
}

/// The view of {agent}'s chat: its model, mode, settings, context, cost and
/// retry, as the interactive frontend shows them. Returns nil and an error
/// without an interactive UI (for example `makima --print`, or a command run
/// in a client that shows no plugin windows) or when the agent has no chat.
///
/// @param agent AgentRef The agent, from `agent:ref()`, `makima.agent.root` or an entry of `agent_views`.
/// @return (table|nil, string|nil) A `{view, agent}` entry, where `agent` is the agent's `AgentRef`, or nil and an error. `view` has `session_id`, `agent` (the agent id), `name`, `subagent`, `parent?` (the id of the agent that spawned it), `finished`, `status` ("idle" or "streaming"), `model` (`{ id, switch_queued }`), `thinking`, `thinking_supported?`, `fast`, `workflow`, `mode` (`{ id, label }`), `context` (`{ size, window }`), `cost?`, `retry?` (`{ message, attempt, deadline_ms }`, the deadline in unix milliseconds), `auto_scroll` and `closed`.
/// @example
/// local entry = makima.ui.agent_view(agent:ref())
/// if entry then
///   makima.log.info(entry.view.model.id)
/// end
#[lua_fn]
fn agent_view(lua: &Lua, agent: UserDataRef<LuaAgentRef>) -> LuaResult<Pair<AgentViewEntry>> {
    let Some(views) = FrontendViewStore::for_task(lua) else {
        return Ok(err_pair(NO_UI_ERR));
    };
    let id = agent.agent_id().to_string();
    Ok(
        match views.agents.iter().find(|entry| entry.view.agent == id) {
            Some(entry) => (Some(entry.clone()), None),
            None => err_pair(format!("{NO_AGENT_VIEW} {id}")),
        },
    )
}

/// Every chat's view, as `makima.ui.agent_view` returns it. In the TUI each
/// session runs plugins of its own, which see the chats of that session. A plugin that
/// loads after the views were published seeds itself from this instead of
/// waiting for `AgentViewChanged`.
///
/// @param session_id string? Only that session's chats. Omit for every session.
/// @return (table|nil, string|nil) A list of `{view, agent}` entries, or nil and an error without an interactive UI.
/// @example
/// for _, entry in ipairs(makima.ui.agent_views() or {}) do
///   makima.log.info(entry.view.name)
/// end
#[lua_fn]
fn agent_views(lua: &Lua, session_id: Option<String>) -> LuaResult<Pair<Vec<AgentViewEntry>>> {
    let Some(views) = FrontendViewStore::for_task(lua) else {
        return Ok(err_pair(NO_UI_ERR));
    };
    let entries = views
        .agents
        .iter()
        .filter(|entry| {
            session_id
                .as_ref()
                .is_none_or(|session| entry.view.session_id == *session)
        })
        .cloned()
        .collect();
    Ok((Some(entries), None))
}

/// The view of a session: its title, focus, permissions, storage state,
/// working directory, branch and cost, as the interactive frontend shows
/// them.
///
/// @param session_id string? The session. Omit for the focused one.
/// @return (table|nil, string|nil) The view, or nil and an error without an interactive UI or for an unknown session. It has `session_id`, `focused`, `title`, `displayed_agent?` (the agent whose chat is on screen, including a task picker preview), `active_agent?`, `yolo`, `restricted`, `storage` (`{ connected, since_ms?, refusal? }`), `daemon?` (`{ status, waiting_for }` once `/rc` was used: `status` is "pending" while the ukai daemon waits to take the session over, with the calls it waits for in `waiting_for`, and "attached" once it runs the session), `save_error?`, `cwd`, `branch?`, `total_cost?`, `chat_count`, `input_prefix?` ("bash" while the input starts with `!`), `restoring` and `closed`.
/// @example
/// local session = makima.ui.session_view()
/// if session and session.branch then
///   makima.log.info(session.cwd .. ":" .. session.branch)
/// end
#[lua_fn]
fn session_view(lua: &Lua, session_id: Option<String>) -> LuaResult<Pair<LuaValue>> {
    let Some(views) = FrontendViewStore::for_task(lua) else {
        return Ok(err_pair(NO_UI_ERR));
    };
    let found = views.sessions.iter().find(|view| match &session_id {
        Some(session) => view.session_id == *session,
        None => view.focused,
    });
    Ok(match found {
        Some(view) => (Some(to_lua(lua, &**view)?), None),
        None => err_pair(format!(
            "{NO_SESSION_VIEW} {}",
            session_id.as_deref().unwrap_or_default()
        )),
    })
}

/// Every session's view, as `makima.ui.session_view` returns it, in tab
/// order.
///
/// @return (table|nil, string|nil) A list of session views, or nil and an error without an interactive UI.
/// @example
/// for _, session in ipairs(makima.ui.session_views() or {}) do
///   makima.log.info(session.title)
/// end
#[lua_fn]
fn session_views(lua: &Lua) -> LuaResult<Pair<Vec<LuaValue>>> {
    let Some(views) = FrontendViewStore::for_task(lua) else {
        return Ok(err_pair(NO_UI_ERR));
    };
    let sessions = views
        .sessions
        .iter()
        .map(|view| to_lua(lua, &**view))
        .collect::<LuaResult<_>>()?;
    Ok((Some(sessions), None))
}
