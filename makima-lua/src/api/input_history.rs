//! `makima.input_history`: the prompts the user sent. The UI event loop owns
//! the input and orders the writes, so every call round-trips to it.

use std::time::Duration;

use makima_lua_macro::{lua_fn, lua_table};
use makima_storage::store::HistoryEntry;
use mlua::{Lua, Result as LuaResult, UserDataRef, Value};
use serde::Serialize;

use crate::agent_errors::AgentApiError;
use crate::api::time::Timestamp;
use crate::api::util::command::{UiAction, ui_roundtrip};
use crate::api::util::ctx::LuaCtx;
use crate::api::util::lua_serde::to_lua;
use crate::api::util::pair::{Pair, try_pair};
use crate::runtime::{in_delegated_tool, validate_plugin_effect};

#[derive(Serialize)]
struct ListedPrompt<'a> {
    id: u64,
    text: &'a str,
    time: Option<Timestamp>,
}

impl<'a> From<&'a HistoryEntry> for ListedPrompt<'a> {
    fn from(entry: &'a HistoryEntry) -> Self {
        Self {
            id: entry.id,
            text: &entry.text,
            time: entry
                .sent_at_ms
                .map(|ms| Timestamp::from_epoch(Duration::from_millis(ms))),
        }
    }
}

/// The history holds the prompts of every session and project, more than the
/// one session a tool the model called may read or change.
fn check_caller(lua: &Lua) -> Result<(), String> {
    if in_delegated_tool(lua) {
        return Err(AgentApiError::DelegatedInputHistory.into());
    }
    validate_plugin_effect(lua)
}

/// Lists the stored prompts of every session and project, newest first. Read
/// in the background, so a slow disk never blocks the UI.
///
/// `time` is when the prompt was sent, a timestamp for `makima.time.ago`. It
/// is nil for a prompt from an older makima, which kept no times.
///
/// @return (table?, string?) Array of `{id, text, time}`, or nil and an error.
/// @example
/// local prompts = assert(makima.input_history.list())
/// makima.notify(#prompts .. " prompts in the history")
#[lua_fn]
async fn list(lua: Lua, #[ctx] tx: Option<flume::Sender<UiAction>>) -> LuaResult<Pair<Value>> {
    try_pair!(check_caller(&lua));
    let listed = try_pair!(
        ui_roundtrip(tx.as_ref(), |reply_tx| UiAction::ListInputHistory {
            reply_tx
        })
        .await
    );
    let listed = try_pair!(listed);
    let prompts: Vec<_> = listed.iter().rev().map(ListedPrompt::from).collect();
    Ok((Some(to_lua(&lua, &prompts)?), None))
}

/// Puts the prompt with {id} in the input without sending it, as if the user
/// had reached it with the up arrow: the arrow keys go on from it, and the
/// text it replaces comes back after the newest prompt, or with undo.
///
/// Every chat has an input of its own. When the chat of {ctx} is not in front,
/// the user sees a notice that names it. It is an error when that chat has a
/// message waiting for its agent to wake, or when it is behind another chat and
/// its subagent has closed.
///
/// @param ctx LuaCtx? Trusted context. The prompt goes to the input of the chat of its agent. A command or keymap gets nil while the chat in front has no running agent; pass that on and the prompt goes to the chat in front.
/// @param id integer Prompt id from the latest `list()`.
/// @return (boolean?, string?) True once the prompt is in the input, or nil and an error.
/// @example
/// makima.keymap.set("n", "<C-y>", function(_, ctx)
///   local prompts = assert(makima.input_history.list())
///   for _, prompt in ipairs(prompts) do
///     if prompt.text:find("deploy", 1, true) then
///       assert(makima.input_history.recall(ctx, prompt.id))
///       break
///     end
///   end
/// end)
#[lua_fn]
async fn recall(
    lua: Lua,
    #[ctx] tx: Option<flume::Sender<UiAction>>,
    ctx: Option<UserDataRef<LuaCtx>>,
    id: u64,
) -> LuaResult<Pair<bool>> {
    try_pair!(check_caller(&lua));
    let target = match &ctx {
        Some(ctx) => Some(try_pair!(ctx.trusted(&lua)).target.clone()),
        None => None,
    };
    drop(ctx);
    let recalled = try_pair!(
        ui_roundtrip(tx.as_ref(), |reply_tx| UiAction::RecallInputHistory {
            target,
            id,
            reply_tx,
        })
        .await
    );
    try_pair!(recalled);
    Ok((Some(true), None))
}

/// Deletes the prompt with {id} from the history, in every session of this
/// makima. The text itself can live on in other places, see
/// [Prompt history](/docs/commands/#prompt-history).
///
/// @param id integer Prompt id from `list()`.
/// @return (boolean?, string?) Whether there was such a prompt, or nil and an error.
/// @example
/// local prompts = assert(makima.input_history.list())
/// assert(makima.input_history.remove(prompts[1].id))
#[lua_fn]
async fn remove(
    lua: Lua,
    #[ctx] tx: Option<flume::Sender<UiAction>>,
    id: u64,
) -> LuaResult<Pair<bool>> {
    try_pair!(check_caller(&lua));
    let removed = try_pair!(
        ui_roundtrip(tx.as_ref(), |reply_tx| UiAction::RemoveInputHistory {
            id,
            reply_tx
        })
        .await
    );
    Ok((Some(try_pair!(removed)), None))
}

lua_table! {
    /// The prompts and slash commands the user sent.
    ///
    /// The up arrow in the input goes through the same ones.
    /// [`storage.input_history_size`](/docs/configuration/#storage) sets how
    /// many are kept.
    ///
    /// Every function returns `nil, "no interactive UI attached"` without a
    /// UI. Tool handlers cannot use them, since the history holds prompts from
    /// every session and project.
    ///
    /// The bundled `history` plugin builds `/history` on it.
    "makima.input_history" => pub(crate) fn create_input_history_table(tx: Option<flume::Sender<UiAction>>),
    DOCS [list(tx), recall(tx), remove(tx)]
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::thread::{self, JoinHandle};

    use mlua::{FromLuaMulti, Table};
    use test_case::test_case;

    use super::*;
    use crate::api::util::command::NO_UI_ERR;

    const ID: u64 = 7;
    const REFUSED: &str = "refused";

    fn lua_with(tx: Option<flume::Sender<UiAction>>) -> Lua {
        let lua = Lua::new();
        let table = create_input_history_table(&lua, tx).unwrap();
        lua.globals().set("input_history", table).unwrap();
        lua
    }

    /// A Lua runtime whose UI answers one action with {answer}.
    fn lua_with_ui(answer: fn(UiAction)) -> (Lua, JoinHandle<()>) {
        let (tx, rx) = flume::unbounded();
        let ui = thread::spawn(move || answer(rx.recv().unwrap()));
        (lua_with(Some(tx)), ui)
    }

    fn call<R: FromLuaMulti>(lua: &Lua, code: &str) -> R {
        smol::block_on(
            lua.load(format!("return input_history.{code}"))
                .eval_async(),
        )
        .unwrap()
    }

    #[test]
    fn list_is_newest_first_and_knows_when_a_prompt_has_no_time() {
        let (lua, ui) = lua_with_ui(|action| {
            let UiAction::ListInputHistory { reply_tx } = action else {
                panic!("expected a list");
            };
            let entry = |id, text: &str, sent_at_ms| HistoryEntry {
                id,
                text: text.into(),
                sent_at_ms,
            };
            let stored = vec![entry(1, "old", None), entry(ID, "new", Some(2_500))];
            reply_tx.send(Ok(Arc::new(stored))).unwrap();
        });

        let (prompts, error): (Vec<Table>, Option<String>) = call(&lua, "list()");

        ui.join().unwrap();
        assert_eq!(error, None);
        let seen = |prompt: &Table| {
            let time = prompt.get::<Option<Table>>("time").unwrap();
            (
                prompt.get::<u64>("id").unwrap(),
                prompt.get::<String>("text").unwrap(),
                time.map(|time| {
                    (
                        time.get::<u64>("secs").unwrap(),
                        time.get::<u32>("nanosecs").unwrap(),
                    )
                }),
            )
        };
        assert_eq!(
            prompts.iter().map(seen).collect::<Vec<_>>(),
            [
                (ID, "new".to_owned(), Some((2, 500_000_000))),
                (1, "old".to_owned(), None)
            ]
        );
    }

    #[test]
    fn recall_without_a_context_leaves_the_session_to_the_ui() {
        let (lua, ui) = lua_with_ui(|action| {
            let UiAction::RecallInputHistory {
                target: None,
                id: ID,
                reply_tx,
            } = action
            else {
                panic!("expected a recall without a target");
            };
            reply_tx.send(Ok(())).unwrap();
        });

        let reply: (Option<bool>, Option<String>) = call(&lua, &format!("recall(nil, {ID})"));

        ui.join().unwrap();
        assert_eq!(reply, (Some(true), None));
    }

    #[test_case(true ; "removed")]
    #[test_case(false ; "unknown")]
    fn remove_tells_whether_there_was_such_a_prompt(existed: bool) {
        let (tx, rx) = flume::unbounded();
        let ui = thread::spawn(move || {
            let Ok(UiAction::RemoveInputHistory { id: ID, reply_tx }) = rx.recv() else {
                panic!("expected a removal");
            };
            reply_tx.send(Ok(existed)).unwrap();
        });

        let reply: (Option<bool>, Option<String>) =
            call(&lua_with(Some(tx)), &format!("remove({ID})"));

        ui.join().unwrap();
        assert_eq!(reply, (Some(existed), None));
    }

    #[test_case("list()" ; "list")]
    #[test_case("recall(nil, 7)" ; "recall")]
    #[test_case("remove(7)" ; "remove")]
    fn a_failure_is_an_error_pair(code: &str) {
        let (lua, ui) = lua_with_ui(|action| match action {
            UiAction::ListInputHistory { reply_tx } => {
                reply_tx.send(Err(REFUSED.into())).unwrap();
            }
            UiAction::RecallInputHistory { reply_tx, .. } => {
                reply_tx.send(Err(REFUSED.into())).unwrap();
            }
            UiAction::RemoveInputHistory { reply_tx, .. } => {
                reply_tx.send(Err(REFUSED.into())).unwrap();
            }
            _ => panic!("expected an input history action"),
        });

        let (value, error): (Value, Option<String>) = call(&lua, code);

        ui.join().unwrap();
        assert!(value.is_nil());
        assert_eq!(error.as_deref(), Some(REFUSED));
        let (value, error): (Value, Option<String>) = call(&lua_with(None), code);
        assert!(value.is_nil());
        assert_eq!(error.as_deref(), Some(NO_UI_ERR));
    }
}
