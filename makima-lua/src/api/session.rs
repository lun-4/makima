//! `makima.session`: host session primitives. Session management round-trips to
//! the UI event loop, which owns live runtimes and storage. `notify` posts
//! directly to the agent mailbox so synchronous callbacks can use it, and goes
//! through the UI only for a session that another worker has open.

use std::sync::Arc;
use std::time::Duration;

use makima_agent::SessionMailbox;
use makima_agent::session::writer::{StoredSession, store_new};
use makima_domain::id::{MakimaId, RANDOM_BYTES};
use makima_lua_macro::{lua_fn, lua_table};
use makima_protocol::session::SessionNotify;
use makima_providers::{Message, ModelId, ModelSettingsPatch, ThinkingConfig};
use makima_storage::StateDir;
use makima_storage::defaults::DefaultsStore;
use makima_storage::sessions::SessionError;
use mlua::{Lua, Result as LuaResult, Value};
use serde::Deserialize;
use sha2::{Digest, Sha256};

use crate::agent_errors::AgentApiError;
use crate::api::env::host_state_dir;
use crate::api::ui::view::FrontendViewStore;
use crate::api::util::command::{SessionRequest, UiAction, ui_json_roundtrip};
use crate::api::util::convert::{json_to_lua, messages_from_lua};
use crate::api::util::lua_serde::{error_text, from_lua, from_lua_serde, to_lua};
use crate::api::util::pair::{Pair, err_pair, try_pair};
use crate::orchestration;
use crate::session_snapshot::messages_json;

/// Answers `makima.session.read` for a driver that has no UI to ask. Takes the
/// session id from Lua and returns a serialized
/// [`crate::session_snapshot::SessionSnapshot`].
pub type SessionSnapshotFn =
    Box<dyn Fn(MakimaId) -> Result<serde_json::Value, String> + Send + Sync + 'static>;

/// Answers `makima.session.messages` for a driver that has no UI to ask, from
/// the session's own history mirror.
pub type SessionMessagesFn =
    Box<dyn Fn(MakimaId) -> Result<Arc<Vec<Message>>, String> + Send + Sync + 'static>;

/// The session reads a headless driver answers itself, since it owns its one
/// session and has no event loop to round-trip through.
pub struct HeadlessSession {
    pub snapshot: SessionSnapshotFn,
    pub messages: SessionMessagesFn,
}

/// Present in print, which saves nothing.
pub(crate) struct NoPreferences;

const BLANK_NOTIFY_ERR: &str = "text must not be blank";
/// How long an import waits for the stored recent models, whose latest it
/// stamps on the session.
const IMPORT_RECENTS_BOUND: Duration = Duration::from_secs(5);
const NO_PREFERENCES_ERR: &str = "print saves no preferences";
const MISSING_THINKING: &str = "settings must name a thinking setting";
const NO_MESSAGES_ERR: &str = "no messages to import";
const ALREADY_IMPORTED_ERR: &str = "already imported";
/// Resolves to nothing, so the session opens on the model of the moment.
const UNKNOWN_MODEL: (&str, &str) = ("unknown", "unknown");

pub(super) async fn roundtrip(
    lua: Lua,
    tx: Option<flume::Sender<UiAction>>,
    req: SessionRequest,
) -> LuaResult<Pair<Value>> {
    try_pair!(crate::runtime::validate_plugin_effect(&lua));
    ui_json_roundtrip(&lua, tx.as_ref(), |reply_tx| UiAction::Session {
        req,
        reply_tx,
    })
    .await
}

#[derive(Deserialize)]
struct ReadOpts {
    session: Option<String>,
}

#[derive(Deserialize)]
struct MessagesOpts {
    session: Option<String>,
    last: Option<usize>,
}

#[derive(Deserialize)]
struct NewSessionOpts {
    prompt: Option<String>,
    #[serde(default)]
    focus: bool,
}

#[derive(Deserialize)]
struct NotifyOpts {
    session: Option<String>,
    #[serde(default)]
    wake: bool,
}

#[derive(Deserialize)]
struct SetTitleOpts {
    id: String,
    title: String,
}

#[derive(Deserialize)]
struct ImportOpts {
    key: String,
    cwd: String,
    title: String,
    updated_at: u64,
    #[serde(default)]
    created_at: Option<u64>,
}

from_lua_serde!(ReadOpts, MessagesOpts, SetTitleOpts, ImportOpts);

/// The session id an options table must name: missing or malformed is an error.
fn required_session(raw: Option<String>) -> Result<MakimaId, String> {
    raw.ok_or_else(|| AgentApiError::SessionRequired.message().to_owned())?
        .parse::<MakimaId>()
        .map_err(|error| error.to_string())
}

/// Lists sessions stored for the current project. Answered from a
/// background scan, so a slow disk never blocks the UI. `open_elsewhere` is
/// true while another makima instance has the session open. `message_count`
/// counts main transcript messages only and excludes subagent histories.
///
/// In ukai it lists the threads of this project on this machine. A row says in
/// `place` where the thread is, and has no `message_count`.
///
/// @return (table|nil, string|nil) Array of `{id, title, updated_at, cwd, message_count, open_elsewhere}`, or nil and an error.
/// @example
/// local stored, err = makima.session.list()
#[lua_fn]
async fn list(lua: Lua, #[ctx] tx: Option<flume::Sender<UiAction>>) -> LuaResult<Pair<Value>> {
    roundtrip(lua, tx, SessionRequest::List).await
}

/// Lists stored sessions across every project directory, most recently
/// updated first. Answered from a background scan, so a slow disk never
/// blocks the UI. `open_elsewhere` is true while another makima instance has
/// the session open. `message_count` counts main transcript messages only
/// and excludes subagent histories.
///
/// In ukai it lists the threads of all your machines, in rows as those of
/// `list`.
///
/// @return (table|nil, string|nil) Array of `{id, title, updated_at, cwd, message_count, open_elsewhere}`, or nil and an error.
/// @example
/// local stored, err = makima.session.list_all()
#[lua_fn]
async fn list_all(lua: Lua, #[ctx] tx: Option<flume::Sender<UiAction>>) -> LuaResult<Pair<Value>> {
    roundtrip(lua, tx, SessionRequest::ListAll).await
}

/// Lists the sessions currently running in this UI. Status is "working",
/// "needs_input", or "idle". A mailbox follow-up stays "working" without an
/// intermediate "idle" status.
///
/// `message_count` counts main transcript messages only and excludes subagent histories.
///
/// In ukai these are the threads of this project on this machine that have a
/// worker, and so none of another machine. `focused` is the one that the plugin
/// runs in. A row says in `place` where the thread is, and has no
/// `message_count`.
///
/// @return (table|nil, string|nil) Array of `{id, title, status, updated_at, message_count, focused}`, or nil and an error.
/// @example
/// local live, err = makima.session.live()
#[lua_fn]
async fn live(lua: Lua, #[ctx] tx: Option<flume::Sender<UiAction>>) -> LuaResult<Pair<Value>> {
    roundtrip(lua, tx, SessionRequest::Live).await
}

/// Switches the UI to the session with {id}. The session must belong to
/// the current directory and must not be open in another terminal. One that
/// the ukai daemon of this machine runs opens there.
///
/// @param id string Session id, as returned by `list()` or `live()`.
/// @return (boolean|nil, string|nil) true on success, or nil and an error.
/// @example
/// local _, err = makima.session.focus(id)
#[lua_fn]
async fn focus(
    lua: Lua,
    #[ctx] tx: Option<flume::Sender<UiAction>>,
    id: String,
) -> LuaResult<Pair<Value>> {
    if crate::runtime::in_delegated_tool(&lua) {
        return Ok(err_pair(AgentApiError::DelegatedSessionLifecycle));
    }
    roundtrip(lua, tx, SessionRequest::Focus { id }).await
}

/// Deletes a session and its stored history, cancelling it first if it
/// is running. The only session of a TUI is replaced by a new one, and a ukai
/// thread cannot delete itself.
///
/// @param id string Session id to delete.
/// @return (boolean|nil, string|nil) true on success, or nil and an error.
/// @example
/// local _, err = makima.session.delete(id)
#[lua_fn]
async fn delete(
    lua: Lua,
    #[ctx] tx: Option<flume::Sender<UiAction>>,
    id: String,
) -> LuaResult<Pair<Value>> {
    if crate::runtime::in_delegated_tool(&lua) {
        return Ok(err_pair(AgentApiError::DelegatedSessionLifecycle));
    }
    roundtrip(lua, tx, SessionRequest::Delete { id }).await
}

/// Snapshot of the session you name in `session`.
///
/// The returned table:
/// ```lua
/// {
///   id,
///   title,
///   status = "idle" | "working" | "needs_input",
///   updated_at,        -- unix seconds
///   usage = {
///     total = { input, output, cache_creation, cache_read, cost },
///     models = { { model, input, output, cache_creation, cache_read, cost }, ... },
///   },
/// }
/// ```
///
/// `usage` includes subagent spend. Costs are the values recorded when each
/// turn was billed and stay nil when unpriced. `models` is sorted by total
/// tokens, descending, then provider and id. Model, mode and options are on the agent:
/// `Agent:config(ctx)`; per-turn context size and list price are on the
/// `TurnEnd` autocmd.
///
/// @param opts table Required `session` (string) id.
/// @return (table|nil, string|nil) Snapshot table, or nil and an error.
/// @example
/// local s = makima.session.read({ session = ctx:session_id() })
/// makima.ui.notify("spent " .. tostring(s.usage.total.cost))
#[lua_fn]
async fn read(
    lua: Lua,
    #[ctx] tx: Option<flume::Sender<UiAction>>,
    opts: ReadOpts,
) -> LuaResult<Pair<Value>> {
    let id = try_pair!(required_session(opts.session));
    if let Some(session) = lua.app_data_ref::<HeadlessSession>() {
        return match (session.snapshot)(id) {
            Ok(value) => Ok((Some(json_to_lua(&lua, &value)?), None)),
            Err(msg) => Ok(err_pair(msg)),
        };
    }
    ui_json_roundtrip(&lua, tx.as_ref(), |reply_tx| UiAction::Session {
        req: SessionRequest::Read { id },
        reply_tx,
    })
    .await
}

/// Reads a live session's main transcript, oldest first, as it stands now:
/// tool calls, results and the messages of a running turn included. Read only.
/// After a compaction it starts from the history the compaction installed.
/// Subagent transcripts are not in it; `Agent:history` reads one agent, its
/// own or a subagent's.
///
/// Use it where no `ctx` or agent is at hand, like a `"TurnEnd"` under
/// `makima -p`, or to read another open session. A tool handler can read only
/// the session its own turn belongs to.
///
/// Works in the TUI and in the drivers that keep a live session: `makima -p`,
/// SDK and ACP. `ctx:session_id()` and the `session_id` in agent events name
/// the session to pass.
///
/// @param opts table Options:
///   `session` (string) required id of a live session.
///   `last` (integer?) only the newest `last` messages. The cut can separate a
///   tool result from its call.
/// @return (table|nil, string|nil) Array of messages in the shape `Agent:history` returns, or nil and an error.
/// @example
/// local msgs = makima.session.messages({ session = ev.data.session_id, last = 1 })
/// for _, block in ipairs(msgs and msgs[1] and msgs[1].content or {}) do
///   if block.type == "text" then
///     makima.ui.notify(block.text)
///   end
/// end
#[lua_fn]
async fn messages(
    lua: Lua,
    #[ctx] tx: Option<flume::Sender<UiAction>>,
    opts: MessagesOpts,
) -> LuaResult<Pair<Value>> {
    let id = try_pair!(required_session(opts.session));
    if let Some(denial) = delegated_tool_denial(&lua, id) {
        return Ok(err_pair(denial));
    }
    let last = opts.last;
    if let Some(session) = lua.app_data_ref::<HeadlessSession>() {
        return match (session.messages)(id) {
            Ok(history) => Ok((
                Some(json_to_lua(&lua, &messages_json(&history, last))?),
                None,
            )),
            Err(msg) => Ok(err_pair(msg)),
        };
    }
    ui_json_roundtrip(&lua, tx.as_ref(), |reply_tx| UiAction::Session {
        req: SessionRequest::Messages { id, last },
        reply_tx,
    })
    .await
}

/// Starts a new session in the current project.
///
/// @param opts table? Optional fields: prompt (string) first user message
///   to submit right away; focus (boolean) switch the UI to the new session.
/// @return (string|nil, string|nil) New session id, or nil and an error.
/// @example
/// local id, err = makima.session.new({ prompt = "fix the tests", focus = true })
#[lua_fn]
async fn new(
    lua: Lua,
    #[ctx] tx: Option<flume::Sender<UiAction>>,
    opts: Option<Value>,
) -> LuaResult<Pair<Value>> {
    if crate::runtime::in_delegated_tool(&lua) {
        return Ok(err_pair(AgentApiError::DelegatedSessionLifecycle));
    }
    let (prompt, focus) = opts
        .map(from_lua::<NewSessionOpts>)
        .transpose()?
        .map_or((None, false), |opts| (opts.prompt, opts.focus));
    roundtrip(lua, tx, SessionRequest::New { prompt, focus }).await
}

/// Reports {text} to a live session without creating a user turn. The
/// observation waits for the session's next agent run.
///
/// @param text string What to report. Must not be blank.
/// @param opts table Options:
///   `session` (string) id of a live session.
///   `wake` (boolean) start a TUI turn when it next becomes idle (default false).
/// @return (boolean|nil, string|nil) true, or nil and an error.
/// @example
/// makima.session.notify("[monitor] deploy failed", { session = id, wake = true })
#[lua_fn]
fn notify(
    lua: &Lua,
    #[ctx] tx: Option<flume::Sender<UiAction>>,
    text: String,
    opts: Value,
) -> LuaResult<Pair<bool>> {
    if text.trim().is_empty() {
        return Ok(err_pair(BLANK_NOTIFY_ERR));
    }
    let opts: NotifyOpts = from_lua(opts)?;
    let session_id = try_pair!(required_session(opts.session));
    let error = match SessionMailbox::open(session_id) {
        Ok(mailbox) => {
            mailbox.push(text, opts.wake);
            return Ok((Some(true), None));
        }
        Err(error) => error,
    };
    // Another worker has it, which the client reaches. Nobody waits for that,
    // as a synchronous callback may be asking.
    if FrontendViewStore::shows_session(lua, session_id)
        && let Some(tx) = tx
    {
        let req = SessionRequest::Notify(SessionNotify {
            id: session_id,
            text,
            wake: opts.wake,
        });
        let (reply_tx, _) = flume::bounded(1);
        if tx.send(UiAction::Session { req, reply_tx }).is_ok() {
            return Ok((Some(true), None));
        }
    }
    Ok(err_pair(error))
}

/// Renames a session, live or stored.
///
/// @param opts table Required fields: id (string) session to rename;
///   title (string) the new title.
/// @return (boolean|nil, string|nil) true on success, or nil and an error.
/// @example
/// local _, err = makima.session.set_title({ id = id, title = "refactor" })
#[lua_fn]
async fn set_title(
    lua: Lua,
    #[ctx] tx: Option<flume::Sender<UiAction>>,
    opts: SetTitleOpts,
) -> LuaResult<Pair<Value>> {
    let SetTitleOpts { id, title } = opts;
    let parsed = try_pair!(id.parse::<MakimaId>());
    if let Some(denial) = delegated_tool_denial(&lua, parsed) {
        return Ok(err_pair(denial));
    }
    let req = SessionRequest::SetTitle { id, title };
    roundtrip(lua, tx, req).await
}

/// Saves a conversation that another program recorded as a stored session of
/// makima. The session is not opened; `list` and the session picker show it.
///
/// The session's id comes from `key`, so importing the same `key` again
/// changes nothing and returns nil and `"already imported"`. A session the user
/// deleted can be imported again, so remember what you imported if it should
/// stay deleted.
///
/// The session begins on the model the user switched to last. In print
/// (`makima -p`), which keeps no recent models, and before any session runs,
/// it begins on the placeholder model `unknown/unknown`.
///
/// @param messages table Array of messages in the shape `Agent:history` returns, oldest first.
/// @param opts table Required fields:
///   `key` (string) names the conversation where it came from, such as its path.
///   `cwd` (string) directory it belongs to.
///   `title` (string) name in the session list.
///   `updated_at` (integer) unix seconds of its last activity.
///   Optional: `created_at` (integer) unix seconds of its first activity, `updated_at` if left out.
/// @return (string|nil, string|nil) Id of the new session, or nil and an error.
/// @example
/// local id, err = makima.session.import({
///   { role = "user", content = { { type = "text", text = "hi" } } },
/// }, { key = path, cwd = cwd, title = "hi", updated_at = makima.time.now().secs })
#[lua_fn]
async fn import(lua: Lua, messages: Value, opts: ImportOpts) -> LuaResult<Pair<String>> {
    if crate::runtime::in_delegated_tool(&lua) {
        return Ok(err_pair(AgentApiError::DelegatedSessionLifecycle));
    }
    try_pair!(crate::runtime::validate_plugin_effect(&lua));
    let messages = try_pair!(messages_from_lua(&lua, &messages)?);
    if messages.is_empty() {
        return Ok(err_pair(NO_MESSAGES_ERR));
    }
    let state_dir = try_pair!(host_state_dir(&lua));
    let catalog =
        orchestration::services(&lua).and_then(|services| services.model_catalog().cloned());
    let model = match catalog {
        Some(catalog) => {
            catalog.recents_loaded(IMPORT_RECENTS_BOUND).await;
            catalog.latest_recent()
        }
        None => None,
    }
    .unwrap_or_else(|| ModelId::new(UNKNOWN_MODEL.0, UNKNOWN_MODEL.1));
    let imported = smol::unblock(move || save_imported(&state_dir, model, messages, opts)).await;
    match try_pair!(imported) {
        Some(id) => Ok((Some(id.to_string()), None)),
        None => Ok(err_pair(ALREADY_IMPORTED_ERR)),
    }
}

/// `None` when the session is there already. Blocks on the store.
fn save_imported(
    state_dir: &StateDir,
    model: ModelId,
    messages: Vec<Message>,
    opts: ImportOpts,
) -> Result<Option<MakimaId>, SessionError> {
    let id = imported_id(&opts.key);
    let mut session = StoredSession::new(model, &opts.cwd);
    session.id = id;
    session.replace_messages(messages);
    session.set_title(opts.title);
    session.created_at = opts.created_at.unwrap_or(opts.updated_at);
    session.updated_at = opts.updated_at;
    Ok(store_new(state_dir, &session)?.then_some(id))
}

/// Carries no time: the conversation may grow, and its id must not follow.
fn imported_id(key: &str) -> MakimaId {
    let digest = Sha256::digest(key.as_bytes());
    let mut random = [0; RANDOM_BYTES];
    random.copy_from_slice(&digest[..RANDOM_BYTES]);
    MakimaId::from_parts(0, &random)
}

/// Writes the default thinking setting for new sessions directly, without
/// changing any live session or the saved model. Every frontend starts a
/// blank session on it, ahead of `always_thinking`. It is ordered as a choice
/// made when it is called, so a later choice replaces it. To save a level the
/// user just picked for the main agent, pass `{ save_default = true }` to
/// `Agent:set_model` instead, which orders the choice where it commits and
/// saves the model with it while none is saved. `settings.thinking` is a
/// thinking setting as `Agent:set_model` accepts it. It returns once the value is on disk, with the write error
/// when it is not, or an error when a newer choice replaced it. Print saves nothing, so there it returns an error and
/// leaves the saved default alone.
///
/// @param settings table Model settings `{thinking}`; a selection or a reported model passes too.
/// @return (table|nil, string|nil) `{thinking}` with the normalized setting, or nil and an error.
/// @example
/// makima.session.set_default_thinking({ thinking = "medium" })
#[lua_fn]
async fn set_default_thinking(lua: Lua, settings: Value) -> LuaResult<Pair<Value>> {
    if crate::runtime::in_delegated_tool(&lua) {
        return Ok(err_pair(AgentApiError::DelegatedHostMutation));
    }
    try_pair!(crate::runtime::validate_plugin_effect(&lua));
    if lua.app_data_ref::<NoPreferences>().is_some() {
        return Ok(err_pair(NO_PREFERENCES_ERR));
    }
    let thinking = try_pair!(thinking_setting(settings));
    let state_dir = try_pair!(host_state_dir(&lua));
    let store = DefaultsStore::shared(&state_dir);
    let sequence = store.next_sequence();
    try_pair!(smol::unblock(move || store.save_thinking(sequence, thinking.into())).await);
    Ok((Some(settings_value(&lua, thinking)?), None))
}

/// Waits for the default thinking recorded so far to be written and answers
/// whether the files hold `settings.thinking`. `Agent:set_model` with
/// `{ save_default = true }` records the main agent's level as the default;
/// this reports that save's outcome without recording again, so it cannot
/// overwrite a newer choice another agent or process made since. It errors
/// when that choice replaced that setting, or when the write failed. Print saves nothing, so there it returns an error.
///
/// @param settings table Model settings `{thinking}` that were just applied; the selection `Agent:set_model` returns passes as is.
/// @return (table|nil, string|nil) `{thinking}` with the normalized setting, or nil and an error.
/// @example
/// local _, err = makima.session.confirm_default_thinking({ thinking = "medium" })
#[lua_fn]
async fn confirm_default_thinking(lua: Lua, settings: Value) -> LuaResult<Pair<Value>> {
    if crate::runtime::in_delegated_tool(&lua) {
        return Ok(err_pair(AgentApiError::DelegatedHostMutation));
    }
    try_pair!(crate::runtime::validate_plugin_effect(&lua));
    if lua.app_data_ref::<NoPreferences>().is_some() {
        return Ok(err_pair(NO_PREFERENCES_ERR));
    }
    let thinking = try_pair!(thinking_setting(settings));
    let state_dir = try_pair!(host_state_dir(&lua));
    let store = DefaultsStore::shared(&state_dir);
    try_pair!(smol::unblock(move || store.confirm_thinking(thinking.into())).await);
    Ok((Some(settings_value(&lua, thinking)?), None))
}

fn thinking_setting(settings: Value) -> Result<ThinkingConfig, String> {
    from_lua::<ModelSettingsPatch>(settings)
        .map_err(|error| error_text(&error))?
        .thinking
        .ok_or_else(|| MISSING_THINKING.to_owned())
}

fn settings_value(lua: &Lua, thinking: ThinkingConfig) -> LuaResult<Value> {
    let settings = ModelSettingsPatch {
        thinking: Some(thinking),
        fast: None,
    };
    to_lua(lua, &settings)
}

/// Whether this frontend saves preferences. Print does not, so a caller can
/// skip announcing a save that will never happen.
///
/// @return boolean True when defaults for new sessions are saved.
/// @example
/// if makima.session.saves_defaults() then makima.notify("saving...") end
#[lua_fn]
fn saves_defaults(lua: &Lua) -> LuaResult<bool> {
    Ok(lua.app_data_ref::<NoPreferences>().is_none())
}

/// Delegated tools may change, or read the transcript of, only the session
/// their turn belongs to.
fn delegated_tool_denial(lua: &Lua, session: MakimaId) -> Option<&'static str> {
    let tool = crate::runtime::delegated_tool(lua)?;
    (tool.session != Some(session)).then_some(AgentApiError::DelegatedForeignSession.message())
}

lua_table! {
    /// Host session primitives. The interactive UI can run several sessions
    /// at once; these functions let plugins list, create, focus, rename, and
    /// delete them. Session management returns `nil, "no interactive UI
    /// attached"` without a UI. `notify` instead targets a live agent mailbox
    /// directly, so it also works under ACP and SDK frontends. A tool handler
    /// cannot create, focus, delete or hand over sessions, and `set_title` and `messages`
    /// accept only the session its own turn belongs to. Every function that reads or
    /// changes one session takes it explicitly; `ctx:session_id()` names the
    /// invocation's session.
    "makima.session" => pub(crate) fn create_session_table(tx: Option<flume::Sender<UiAction>>),
    DOCS [list(tx), list_all(tx), live(tx), read(tx), messages(tx), focus(tx), delete(tx), new(tx), notify(tx), set_title(tx), import, set_default_thinking, confirm_default_thinking, saves_defaults]
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::env::StateDirOverride;
    use crate::api::util::command::NO_UI_ERR;

    use crate::api::ui::view::{SessionView, ViewSnapshot};
    use crate::session_snapshot::not_live;
    use makima_providers::{ContentBlock, Role};

    use makima_agent::session::coordinator::{
        SessionCheckpoint, SessionCoordinatorHandle, SessionCoordinatorParams,
        builtin_option_definitions,
    };
    use makima_providers::parse_thinking;
    use makima_storage::StateDir;
    use makima_storage::checkpoint::{CheckpointWriter, accept_all};
    use makima_storage::defaults::SUPERSEDED;
    use makima_storage::sessions::{Prefs, read_prefs, write_prefs};
    use makima_storage::store::fault::FaultStore;
    use makima_storage::store::{SqliteStore, Store, StoreError, install};
    use mlua::{LuaSerdeExt, Table, Value};
    use serde_json::json;
    use test_case::test_case;

    const STORE_FAILURE: &str = "broken";
    const WRONG_TYPE_ERR: &str = "invalid type: string, expected table";
    const INVALID_ID_ERR: &str = "invalid base58";

    fn lua_with_session(tx: Option<flume::Sender<UiAction>>) -> Lua {
        let lua = Lua::new();
        let t = create_session_table(&lua, tx).unwrap();
        lua.globals().set("session", t).unwrap();
        lua
    }

    fn live_mailbox(id: MakimaId) -> (SessionMailbox, SessionCoordinatorHandle) {
        let mailbox = SessionMailbox::new(id);
        let checkpoint: Arc<dyn CheckpointWriter<SessionCheckpoint>> = accept_all();
        let coordinator = SessionCoordinatorHandle::register(SessionCoordinatorParams {
            session_id: id,
            catalog: Default::default(),
            definitions: builtin_option_definitions(
                &makima_providers::ModelId::new("test", "model"),
                [makima_providers::ModelId::new("test", "model")],
                false,
                false,
                false,
                makima_agent::ThinkingConfig::Off,
            ),
            persisted_options: Default::default(),
            model_policy: Arc::default(),
            checkpoint,
            mailbox: mailbox.clone(),
        })
        .unwrap();
        (mailbox, coordinator)
    }

    #[test_case(false ; "saved")]
    #[test_case(true ; "write_failure")]
    fn set_default_thinking_returns_once_the_write_settled(blocked: bool) {
        let directory = tempfile::TempDir::new().unwrap();
        let fault = Arc::new(FaultStore::new(Arc::new(
            SqliteStore::open(directory.path()).unwrap(),
        )));
        install(
            &StateDir::from_path(directory.path().to_path_buf()),
            Arc::clone(&fault) as Arc<dyn Store>,
        );
        if blocked {
            fault.fail_writes(Some(StoreError::Io(STORE_FAILURE.to_owned())));
        }
        let lua = lua_with_session(None);
        lua.set_app_data(StateDirOverride(directory.path().to_path_buf()));
        let (reply, error): (Option<Table>, Option<String>) = smol::block_on(
            lua.load("return session.set_default_thinking({ thinking = 'high' })")
                .eval_async(),
        )
        .unwrap();
        assert_eq!(reply.is_none(), blocked);
        assert_eq!(error.is_some(), blocked);
        let on_disk = read_prefs(&StateDir::from_path(directory.path().to_path_buf()));
        assert_eq!(on_disk.default_thinking.is_some(), !blocked);
    }

    #[test]
    fn set_default_thinking_outranks_a_choice_ordered_before_it() {
        let directory = tempfile::TempDir::new().unwrap();
        let store = DefaultsStore::shared(&StateDir::from_path(directory.path().to_path_buf()));
        let lua = lua_with_session(None);
        lua.set_app_data(StateDirOverride(directory.path().to_path_buf()));
        let earlier = store.next_sequence();
        let (_, error): (Option<Table>, Option<String>) = smol::block_on(
            lua.load("return session.set_default_thinking({ thinking = 'high' })")
                .eval_async(),
        )
        .unwrap();
        assert_eq!(error, None);
        let low = parse_thinking("low").unwrap().into();
        assert!(!store.record_ordered(earlier, || true, None, Some(low)));
        assert_eq!(
            store.current().thinking,
            Some(parse_thinking("high").unwrap().into())
        );
    }

    #[test]
    fn confirm_default_thinking_reports_a_level_another_process_replaced() {
        let directory = tempfile::TempDir::new().unwrap();
        let dir = StateDir::from_path(directory.path().to_path_buf());
        let lua = lua_with_session(None);
        lua.set_app_data(StateDirOverride(directory.path().to_path_buf()));
        let confirm = |lua: &Lua| -> Option<String> {
            let (_, error): (Option<Table>, Option<String>) = smol::block_on(
                lua.load("return session.confirm_default_thinking({ thinking = 'high' })")
                    .eval_async(),
            )
            .unwrap();
            error
        };
        DefaultsStore::shared(&dir)
            .save(None, Some(parse_thinking("high").unwrap().into()))
            .unwrap();
        assert_eq!(confirm(&lua), None);
        write_prefs(
            &dir,
            &Prefs {
                default_thinking: Some(parse_thinking("low").unwrap().into()),
            },
        )
        .unwrap();
        assert_eq!(confirm(&lua).as_deref(), Some(SUPERSEDED));
    }

    #[test]
    fn live_without_ui_returns_error_pair() {
        let lua = lua_with_session(None);
        let (val, err): (Value, Option<String>) =
            smol::block_on(lua.load("return session.live()").eval_async()).unwrap();
        assert!(val.is_nil());
        assert_eq!(err.as_deref(), Some(NO_UI_ERR));
    }

    #[test]
    fn focus_roundtrips_through_ui_channel() {
        let (tx, rx) = flume::unbounded::<UiAction>();
        let lua = lua_with_session(Some(tx));
        std::thread::spawn(move || {
            let Ok(UiAction::Session {
                req: SessionRequest::Focus { id },
                reply_tx,
            }) = rx.recv()
            else {
                panic!("expected focus request");
            };
            reply_tx.send(Ok(json!({ "focused": id }))).unwrap();
        });
        let (val, err): (Table, Option<String>) =
            smol::block_on(lua.load("return session.focus('abc')").eval_async()).unwrap();
        assert_eq!(err, None);
        assert_eq!(val.get::<String>("focused").unwrap(), "abc");
    }

    #[test_case("return session.read({})" ; "read")]
    fn session_target_is_required(code: &str) {
        let (tx, rx) = flume::unbounded::<UiAction>();
        let lua = lua_with_session(Some(tx));
        let (value, error): (Value, Option<String>) =
            smol::block_on(lua.load(code).eval_async()).unwrap();
        assert!(value.is_nil());
        assert_eq!(
            error.as_deref(),
            Some(AgentApiError::SessionRequired.message())
        );
        assert!(rx.is_empty());
    }

    #[test]
    fn notify_is_synchronous_and_queues_an_observation() {
        let id = MakimaId::generate();
        let (mailbox, coordinator) = live_mailbox(id);
        let (tx, rx) = flume::unbounded::<UiAction>();
        let lua = lua_with_session(Some(tx));
        lua.globals().set("session_id", id.to_string()).unwrap();

        let (value, error): (bool, Option<String>) = lua
            .load("return session.notify('built', { session = session_id })")
            .eval()
            .unwrap();

        assert!(value);
        assert_eq!(error, None);
        let messages = mailbox.drain();
        assert_eq!(messages.len(), 1);
        assert!(messages[0].is_observation());
        assert_eq!(messages[0].user_text(), Some("built"));
        assert!(rx.try_recv().is_err());
        smol::block_on(coordinator.close()).unwrap();
    }

    #[test]
    fn waking_notify_sets_the_mailbox_wake_flag() {
        let id = MakimaId::generate();
        let (mailbox, coordinator) = live_mailbox(id);
        let lua = lua_with_session(None);
        lua.globals().set("session_id", id.to_string()).unwrap();

        let (value, error): (bool, Option<String>) = lua
            .load("return session.notify('failed', { session = session_id, wake = true })")
            .eval()
            .unwrap();

        assert!(value);
        assert_eq!(error, None);
        assert_eq!(mailbox.claim_wake().len(), 1);
        smol::block_on(coordinator.close()).unwrap();
    }

    #[test]
    fn notify_rejects_missing_and_non_live_sessions() {
        let lua = lua_with_session(None);
        let (_, missing): (Value, Option<String>) = lua
            .load("return session.notify('built', {})")
            .eval()
            .unwrap();
        assert_eq!(
            missing.as_deref(),
            Some(AgentApiError::SessionRequired.message())
        );

        let id = MakimaId::generate();
        lua.globals().set("session_id", id.to_string()).unwrap();
        let (_, not_live): (Value, Option<String>) = lua
            .load("return session.notify('built', { session = session_id })")
            .eval()
            .unwrap();
        assert_eq!(not_live, Some(format!("session not live: {id}")));
    }

    /// The session is open in another tab, whose worker the UI reaches.
    #[test]
    fn notify_goes_through_the_ui_to_a_session_of_another_worker() {
        let id = MakimaId::generate();
        let (tx, rx) = flume::unbounded::<UiAction>();
        let lua = lua_with_session(Some(tx));
        lua.globals().set("session_id", id.to_string()).unwrap();
        let views = FrontendViewStore::default();
        views.publisher().publish(ViewSnapshot {
            sessions: vec![Arc::new(SessionView {
                session_id: id.to_string(),
                ..SessionView::default()
            })],
            agents: Vec::new(),
        });
        lua.set_app_data(views);

        let (value, error): (bool, Option<String>) = lua
            .load("return session.notify('built', { session = session_id, wake = true })")
            .eval()
            .unwrap();

        assert!(value);
        assert_eq!(error, None);
        let Ok(UiAction::Session {
            req: SessionRequest::Notify(notify),
            ..
        }) = rx.try_recv()
        else {
            panic!("expected a notify request");
        };
        let expected = SessionNotify {
            id,
            text: "built".into(),
            wake: true,
        };
        assert_eq!(notify, expected);
    }

    #[test]
    fn notify_rejects_blank_text_and_invalid_session_ids() {
        let lua = lua_with_session(None);
        let (_, blank): (Value, Option<String>) = lua
            .load("return session.notify(' ', { session = 'invalid' })")
            .eval()
            .unwrap();
        assert_eq!(blank.as_deref(), Some(BLANK_NOTIFY_ERR));

        let (_, invalid): (Value, Option<String>) = lua
            .load("return session.notify('built', { session = 'invalid' })")
            .eval()
            .unwrap();
        assert!(invalid.is_some_and(|error| error.contains(INVALID_ID_ERR)));
    }

    #[test]
    fn set_title_with_wrong_type_throws() {
        let lua = lua_with_session(None);
        let result: LuaResult<Value> =
            smol::block_on(lua.load("return session.set_title('oops')").eval_async());
        let error = result.unwrap_err().to_string();
        assert!(error.contains(WRONG_TYPE_ERR), "{error}");
    }

    const OTHER_TEXT: &str = "other";
    const FIRST: &str = "first";

    /// A Lua runtime the way a headless driver sets it up: {id} is the one
    /// live session, and its transcript is {messages}.
    fn lua_with_headless(id: MakimaId, messages: Vec<Message>) -> Lua {
        let lua = lua_with_session(None);
        let messages = Arc::new(messages);
        lua.set_app_data(HeadlessSession {
            snapshot: Box::new(|want| Err(not_live(want))),
            messages: Box::new(move |want| {
                if want == id {
                    Ok(Arc::clone(&messages))
                } else {
                    Err(not_live(want))
                }
            }),
        });
        lua
    }

    fn first_text(messages: &Table) -> String {
        messages
            .get::<Table>(1)
            .unwrap()
            .get::<Table>("content")
            .unwrap()
            .get::<Table>(1)
            .unwrap()
            .get::<String>("text")
            .unwrap()
    }

    #[test]
    fn messages_takes_an_explicit_session_and_keeps_the_newest() {
        let id = MakimaId::generate();
        let lua = lua_with_headless(
            id,
            vec![
                Message::user(FIRST.into()),
                Message::user(OTHER_TEXT.into()),
            ],
        );

        let code = format!("return session.messages({{ session = '{id}', last = 1 }})");
        let (messages, error): (Table, Option<String>) =
            smol::block_on(lua.load(&code).eval_async()).unwrap();
        assert_eq!(error, None);
        assert_eq!(messages.raw_len(), 1);
        assert_eq!(first_text(&messages), OTHER_TEXT);
    }

    /// One transcript shape for plugins: what `messages` returns is the
    /// provider message `Agent:history` returns, `display_text` included.
    #[test]
    fn messages_have_the_provider_shape() {
        let id = MakimaId::generate();
        let mut interrupt = Message::user(FIRST.into());
        interrupt.display_text = Some(OTHER_TEXT.into());
        let history = vec![
            interrupt,
            Message {
                role: Role::Assistant,
                content: vec![
                    ContentBlock::Thinking {
                        thinking: OTHER_TEXT.into(),
                        signature: None,
                    },
                    ContentBlock::Text { text: FIRST.into() },
                ],
                ..Default::default()
            },
            Message::observation(OTHER_TEXT.into()),
        ];
        let lua = lua_with_headless(id, history.clone());
        let code = format!("return session.messages({{ session = '{id}' }})");
        let messages: Value = smol::block_on(lua.load(&code).eval_async()).unwrap();
        assert_eq!(lua.from_value::<Vec<Message>>(messages).unwrap(), history);
    }

    #[test]
    fn messages_of_a_session_that_is_not_live_is_an_error_pair() {
        let id = MakimaId::generate();
        let lua = lua_with_headless(MakimaId::generate(), Vec::new());
        let code = format!("return session.messages({{ session = '{id}' }})");
        let (value, error): (Value, Option<String>) =
            smol::block_on(lua.load(&code).eval_async()).unwrap();
        assert!(value.is_nil());
        assert_eq!(error, Some(not_live(id)));
    }

    /// Without a headless provider the UI owns the session, so the request
    /// carries the id and `last` and the reply comes back as the result.
    #[test]
    fn messages_asks_the_ui_with_the_id_and_last() {
        const LAST: usize = 2;
        let id = MakimaId::generate();
        let (tx, rx) = flume::unbounded::<UiAction>();
        let lua = lua_with_session(Some(tx));
        let ui = std::thread::spawn(move || {
            let Ok(UiAction::Session {
                req: SessionRequest::Messages { id: asked, last },
                reply_tx,
            }) = rx.recv()
            else {
                panic!("expected a messages request");
            };
            assert_eq!((asked, last), (id, Some(LAST)));
            reply_tx
                .send(Ok(messages_json(&[Message::user(FIRST.into())], last)))
                .unwrap();
        });
        let code = format!("return session.messages({{ session = '{id}', last = {LAST} }})");
        let (messages, error): (Table, Option<String>) =
            smol::block_on(lua.load(&code).eval_async()).unwrap();
        ui.join().unwrap();
        assert_eq!(error, None);
        assert_eq!(first_text(&messages), FIRST);
    }

    #[test]
    fn messages_without_a_session_is_an_error_pair() {
        let lua = lua_with_session(None);
        let (value, error): (Value, Option<String>) = smol::block_on(
            lua.load("return session.messages({ last = 1 })")
                .eval_async(),
        )
        .unwrap();
        assert!(value.is_nil());
        assert_eq!(
            error.as_deref(),
            Some(AgentApiError::SessionRequired.message())
        );
    }
}
