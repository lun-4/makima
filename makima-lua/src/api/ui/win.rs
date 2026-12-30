use std::cell::Cell;
use std::time::Duration;

use makima_lua_macro::{lua_class, lua_fn};
use mlua::{AnyUserData, IntoLua, Lua, Result as LuaResult};
use serde::Serialize;

use super::WinOpts;
use crate::api::util::command::{WinCommand, WinEvent};
use crate::api::util::lua_serde::into_lua_serde;
use crate::docs::{FnDoc, ParamDoc};
use crate::runtime::act_for;

/// All mutable state is in `Cell`s so every Lua method takes a shared
/// borrow and `recv` never needs to re-borrow mutably after waking.
/// mlua's userdata lock is exclusive even for shared borrows, so `recv`
/// additionally must not hold any borrow across its await; see below.
pub(crate) struct WinHandle {
    event_rx: flume::Receiver<WinEvent>,
    cmd_tx: flume::Sender<WinCommand>,
    closed: Cell<bool>,
    visible: Cell<bool>,
    width: Cell<u16>,
    height: Cell<u16>,
}

impl WinHandle {
    pub fn new(
        event_rx: flume::Receiver<WinEvent>,
        cmd_tx: flume::Sender<WinCommand>,
        width: u16,
        height: u16,
        visible: bool,
    ) -> Self {
        Self {
            event_rx,
            cmd_tx,
            closed: Cell::new(false),
            visible: Cell::new(visible),
            width: Cell::new(width),
            height: Cell::new(height),
        }
    }

    fn close(&self) {
        if self.closed.replace(true) {
            return;
        }
        let _ = self.cmd_tx.try_send(WinCommand::Close);
    }

    fn send(&self, cmd: WinCommand) {
        if let Err(flume::TrySendError::Disconnected(_)) = self.cmd_tx.try_send(cmd) {
            self.closed.set(true);
        }
    }
}

impl Drop for WinHandle {
    fn drop(&mut self) {
        self.close();
    }
}

/// What `win:recv()` answers: a [`WinEvent`], or a timeout when the caller
/// passed `timeout_ms`.
#[derive(Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum RecvEvent {
    Key {
        key: String,
    },
    Resize {
        width: u16,
        height: u16,
    },
    Paste {
        text: String,
    },
    /// `row` is 1-based; 0 means the border, title or footer, or an empty row
    /// below the content.
    Click {
        row: u32,
        col: u16,
    },
    Scroll {
        top: u32,
    },
    Close,
    Timeout,
}

impl From<WinEvent> for RecvEvent {
    fn from(event: WinEvent) -> Self {
        match event {
            WinEvent::Key { key } => Self::Key { key },
            WinEvent::Resize { width, height } => Self::Resize { width, height },
            WinEvent::Paste { text } => Self::Paste { text },
            WinEvent::Click { row, col } => Self::Click { row, col },
            WinEvent::Scroll { top } => Self::Scroll { top },
            WinEvent::Close => Self::Close,
            WinEvent::By { event, .. } => Self::from(*event),
        }
    }
}

into_lua_serde!(RecvEvent);

#[allow(non_upper_case_globals)]
const recv__doc: FnDoc = FnDoc {
    name: "recv",
    args: "{timeout_ms?}",
    desc: "Waits for the next event from this window. Call this in a loop to \
        build an interactive UI. Returns nil once the window is closed or the \
        channel disconnects. Pass {timeout_ms} to also get `{type=\"timeout\"}` \
        events so your plugin can animate while idle.\n\n\
        Event tables by type:\n\
        - `{type=\"key\", key}` -- keypress. Key is a string like \"q\", \"j\", or \"esc\".\n\
        - `{type=\"resize\", width, height}` -- the content area has a new size, because the window was drawn for the first time, the terminal was resized, or the window grew or shrank. `win.width` and `win.height` have the new size from then on.\n\
        - `{type=\"paste\", text}` -- bracketed paste.\n\
        - `{type=\"click\", row, col}` -- mouse click in the content; row is 1-based, 0 means the border/title/footer or an empty row below the content.\n\
        - `{type=\"scroll\", top}` -- the user scrolled the view with the mouse; top is its first row, counted as in a click. A later `set_cursor` to a row out of view scrolls again, so a window that redraws should keep this place.\n\
        - `{type=\"close\"}` -- window was closed externally.\n\
        - `{type=\"timeout\"}` -- no event arrived within {timeout_ms}.",
    params: &[ParamDoc {
        name: "{timeout_ms?}",
        ty: "integer",
        desc: "Max milliseconds to wait before a timeout event is returned.",
    }],
    returns: "(table|nil) Event table, or nil if the window has closed.",
    guard: None,
    example: "while true do\n  local ev = win:recv()\n  if not ev or ev.key == \"q\" then break end\n  if ev.type == \"key\" and ev.key == \"j\" then\n    -- move cursor down\n  end\nend\nwin:close()",
};

// recv() blocks until the next event; recv(timeout_ms) additionally
// resolves to `{ type = "timeout" }` so plugins can animate.
//
// Registered by hand, not as a `#[lua_fn]` async method: an async method's
// userdata borrow is held across the await, and mlua's lock rejects ALL
// other borrows meanwhile (shared ones included), so any win call from
// another coroutine would fail while a recv is parked, which is
// virtually always for an event-loop plugin. Only the cloned receiver is
// kept across the suspension.
fn win_extra<M: mlua::UserDataMethods<WinHandle>>(methods: &mut M) {
    methods.add_async_function(
        "recv",
        |lua, (ud, timeout_ms): (AnyUserData, Option<u64>)| async move {
            let rx = {
                let this = ud.borrow::<WinHandle>()?;
                if this.closed.get() {
                    return Ok(mlua::Value::Nil);
                }
                this.event_rx.clone()
            };
            let event = match timeout_ms {
                Some(ms) => {
                    let recv = async { Some(rx.recv_async().await) };
                    let timeout = async {
                        smol::Timer::after(Duration::from_millis(ms)).await;
                        None
                    };
                    match smol::future::or(recv, timeout).await {
                        Some(res) => res,
                        None => return RecvEvent::Timeout.into_lua(&lua),
                    }
                }
                None => rx.recv_async().await,
            };
            match event {
                Ok(event) => {
                    let (client, event) = match event {
                        WinEvent::By { client, event } => {
                            act_for(&lua, client);
                            (Some(client), *event)
                        }
                        event => (None, event),
                    };
                    match event {
                        WinEvent::Scroll { .. } => {
                            let this = ud.borrow::<WinHandle>()?;
                            this.send(WinCommand::ScrollHeard(client));
                        }
                        WinEvent::Close => ud.borrow::<WinHandle>()?.closed.set(true),
                        WinEvent::Resize { width, height } => {
                            let this = ud.borrow::<WinHandle>()?;
                            this.width.set(width);
                            this.height.set(height);
                        }
                        _ => {}
                    }
                    RecvEvent::from(event).into_lua(&lua)
                }
                Err(_) => {
                    ud.borrow::<WinHandle>()?.closed.set(true);
                    Ok(mlua::Value::Nil)
                }
            }
        },
    );
}

/// Updates the window layout on the fly. Only the fields you include in
/// {opts} are changed, everything else stays the same.
///
/// `kind`, `row`, `col`, `focus` and `visible` have no effect here, since only
/// `makima.ui.open_win` reads them. To hide a window and bring it back, use
/// `hide()` and `show()`.
///
/// @param opts table Partial float config. Accepted fields:
///   - title (string): border title text.
///   - title_pos (string): title alignment, "left", "center", or "right".
///   - footer (table): key-hint pairs `{{key, label}, ...}` shown in the bottom border.
///   - border (string): "rounded", "single", "double", or "none".
///   - anchor (string): corner origin, "NW", "NE", "SW", or "SE".
///   - content_rows (integer): with a `kind`, rows to make room for while the buffer has fewer.
///   - width (integer|string): new width; integer or "N%".
///   - height (integer|string): new height; integer or "N%".
///   - zindex (integer): stacking order.
///   - cursor_line (boolean): highlight the focused row.
///   - reserved_top (integer): how many of the first rows stay at the top while the others scroll.
///   - reserved_bottom (integer): how many of the last rows stay at the bottom while the others scroll.
///   - split (string): edge docking, "above", "below", "left", "right", "panel", or "".
///   - order (integer): paint order among split windows.
///   - needs_input (boolean): whether the window means the session needs user input.
/// @return
/// @example
/// win:set_config({ title = "Updated!", width = "80%" })
#[lua_fn]
fn set_config(_lua: &Lua, this: &WinHandle, opts: WinOpts) -> LuaResult<()> {
    if this.closed.get() {
        return Ok(());
    }
    this.send(WinCommand::SetConfig(opts.into_patch()));
    Ok(())
}

/// Moves the highlighted cursor line to {row} (1-indexed). Only has a
/// visible effect when the window was opened with `cursor_line = true`.
///
/// @param row integer Target row, 1-indexed.
/// @return
/// @example
/// win:set_cursor(3) -- highlight the third line
#[lua_fn]
fn set_cursor(_lua: &Lua, this: &WinHandle, row: usize) -> LuaResult<()> {
    if this.closed.get() {
        return Ok(());
    }
    this.send(WinCommand::SetCursor(row.saturating_sub(1)));
    Ok(())
}

/// Closes the window and frees its resources. Safe to call more than
/// once. The window also closes automatically when the handle is
/// garbage collected.
///
/// @return
/// @example
/// win:close()
#[lua_fn]
fn close(_lua: &Lua, this: &WinHandle) -> LuaResult<()> {
    this.close();
    Ok(())
}

/// Returns true if the window is still alive (not closed). Useful for
/// checking before sending commands.
///
/// @return (boolean) true if open.
/// @example
/// if win:is_open() then
///   win:set_config({ title = "still here" })
/// end
#[lua_fn]
fn is_open(_lua: &Lua, this: &WinHandle) -> LuaResult<bool> {
    if !this.closed.get() && this.cmd_tx.is_disconnected() {
        this.closed.set(true);
    }
    Ok(!this.closed.get())
}

/// Makes the window visible again after it was hidden with `hide()`.
///
/// @return
/// @example
/// win:show()
#[lua_fn]
fn show(_lua: &Lua, this: &WinHandle) -> LuaResult<()> {
    if this.closed.get() {
        return Ok(());
    }
    this.visible.set(true);
    this.send(WinCommand::SetVisible(true));
    Ok(())
}

/// Hides the window without closing it. The window keeps its state
/// and buffer contents. Call `show()` to bring it back.
///
/// @return
/// @example
/// win:hide()
/// -- do some work...
/// win:show()
#[lua_fn]
fn hide(_lua: &Lua, this: &WinHandle) -> LuaResult<()> {
    if this.closed.get() {
        return Ok(());
    }
    this.visible.set(false);
    this.send(WinCommand::SetVisible(false));
    Ok(())
}

/// Returns true if the window is both open and visible (not hidden).
///
/// @return (boolean) true if visible.
#[lua_fn]
fn is_visible(_lua: &Lua, this: &WinHandle) -> LuaResult<bool> {
    if !this.closed.get() && this.cmd_tx.is_disconnected() {
        this.closed.set(true);
    }
    Ok(this.visible.get() && !this.closed.get())
}

fn win_fields<F: mlua::UserDataFields<WinHandle>>(fields: &mut F) {
    fields.add_field_method_get("width", |_, this| Ok(this.width.get()));
    fields.add_field_method_get("height", |_, this| Ok(this.height.get()));
    fields.add_field_method_get("visible", |_, this| Ok(this.visible.get()));
}

lua_class! {
    /// Handle to a floating or split window. You get one from
    /// `makima.ui.open_win()`. Use `recv()` in a loop to handle keyboard
    /// input, and call `close()` when done.
    ///
    /// Fields: `width`, `height` (content dimensions in columns/rows, as of the
    /// last event you received, so they follow every resize), `visible` (current
    /// visibility).
    ///
    /// ```lua
    /// local win = makima.ui.open_win(buf, { title = "Demo" })
    /// while true do
    ///   local ev = win:recv()
    ///   if not ev or ev.key == "q" then break end
    /// end
    /// win:close()
    /// ```
    "makima.ui.Win" => WinHandle, DOCS [manual recv, set_config, set_cursor, close, is_open, show, hide, is_visible] fields win_fields, extra win_extra
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::util::command::FloatConfig;

    use crate::test_support::HANG_GUARD;

    const HANG_GUARD_MS: u128 = HANG_GUARD.as_millis();

    fn make_channels() -> (
        flume::Sender<WinEvent>,
        flume::Receiver<WinCommand>,
        WinHandle,
    ) {
        let (event_tx, event_rx) = flume::bounded::<WinEvent>(8);
        let (cmd_tx, cmd_rx) = flume::bounded::<WinCommand>(8);
        let handle = WinHandle::new(event_rx, cmd_tx, 80, 24, true);
        (event_tx, cmd_rx, handle)
    }

    #[test]
    fn close_is_idempotent_including_drop() {
        let (_event_tx, cmd_rx, handle) = make_channels();
        handle.close();
        assert!(handle.closed.get());
        handle.close();
        drop(handle);
        assert!(matches!(cmd_rx.try_recv(), Ok(WinCommand::Close)));
        assert!(cmd_rx.try_recv().is_err());
    }

    #[test]
    fn drop_auto_closes() {
        let (_event_tx, cmd_rx, handle) = make_channels();
        drop(handle);
        assert!(matches!(cmd_rx.try_recv(), Ok(WinCommand::Close)));
    }

    #[test]
    fn drop_after_close_does_not_resend() {
        let (_event_tx, cmd_rx, handle) = make_channels();
        handle.close();
        assert!(matches!(cmd_rx.try_recv(), Ok(WinCommand::Close)));
        drop(handle);
        assert!(cmd_rx.try_recv().is_err());
    }

    #[test]
    fn close_does_not_panic_when_receiver_dropped() {
        let (event_tx, event_rx) = flume::bounded::<WinEvent>(8);
        let (cmd_tx, cmd_rx) = flume::bounded::<WinCommand>(8);
        let handle = WinHandle::new(event_rx, cmd_tx, 80, 24, true);
        drop(cmd_rx);
        handle.close();
        assert!(handle.closed.get());
        drop(event_tx);
    }

    #[test]
    fn send_detects_disconnect() {
        let (_event_tx, cmd_rx, handle) = make_channels();
        drop(cmd_rx);
        assert!(!handle.closed.get());
        handle.send(WinCommand::SetVisible(true));
        assert!(handle.closed.get());
    }

    #[test]
    fn recv_timeout_returns_timeout_event() {
        let lua = mlua::Lua::new();
        let (_event_tx, _cmd_rx, handle) = make_channels();
        lua.globals().set("win", handle).unwrap();
        let ty: String = smol::block_on(lua.load("return win:recv(5).type").eval_async()).unwrap();
        assert_eq!(ty, "timeout");
    }

    #[test]
    fn recv_timeout_delivers_pending_event() {
        let lua = mlua::Lua::new();
        let (event_tx, _cmd_rx, handle) = make_channels();
        event_tx
            .try_send(WinEvent::Key {
                key: "enter".into(),
            })
            .unwrap();
        lua.globals().set("win", handle).unwrap();
        let got: String = smol::block_on(
            lua.load(format!(
                "local ev = win:recv({HANG_GUARD_MS}) return ev.type .. ':' .. ev.key"
            ))
            .eval_async(),
        )
        .unwrap();
        assert_eq!(got, "key:enter");
    }

    #[test]
    fn win_methods_work_while_recv_is_parked() {
        let lua = mlua::Lua::new();
        let (event_tx, cmd_rx, handle) = make_channels();
        lua.globals().set("win", handle).unwrap();
        let ex = smol::LocalExecutor::new();
        let recv_task = ex.spawn(
            lua.load(format!("return win:recv({HANG_GUARD_MS}).type"))
                .eval_async::<String>(),
        );
        smol::block_on(ex.run(async {
            for _ in 0..10 {
                smol::future::yield_now().await;
            }
            lua.load("win:set_cursor(3)").exec_async().await.unwrap();
            event_tx
                .send_async(WinEvent::Key { key: "x".into() })
                .await
                .unwrap();
            assert_eq!(recv_task.await.unwrap(), "key");
        }));
        assert!(matches!(cmd_rx.try_recv(), Ok(WinCommand::SetCursor(2))));
    }

    #[test]
    fn set_config_without_needs_input_keeps_flag() {
        let lua = mlua::Lua::new();
        let (_event_tx, cmd_rx, handle) = make_channels();
        lua.globals().set("win", handle).unwrap();
        lua.load("win:set_config({ title = \"t\" })")
            .exec()
            .unwrap();
        let Ok(WinCommand::SetConfig(patch)) = cmd_rx.try_recv() else {
            panic!("expected SetConfig command");
        };
        assert_eq!(
            patch.needs_input, None,
            "absent key must not touch the flag"
        );
        let mut cfg = FloatConfig {
            needs_input: true,
            ..FloatConfig::default()
        };
        cfg.apply_patch(patch);
        assert!(cfg.needs_input, "patch without the key must keep the flag");
    }

    #[test]
    fn set_config_with_needs_input_false_clears_flag() {
        let lua = mlua::Lua::new();
        let (_event_tx, cmd_rx, handle) = make_channels();
        lua.globals().set("win", handle).unwrap();
        lua.load("win:set_config({ needs_input = false })")
            .exec()
            .unwrap();
        let Ok(WinCommand::SetConfig(patch)) = cmd_rx.try_recv() else {
            panic!("expected SetConfig command");
        };
        assert_eq!(patch.needs_input, Some(false));
    }

    #[test]
    fn disconnect_reads_as_closed() {
        let lua = mlua::Lua::new();
        let (_event_tx, cmd_rx, handle) = make_channels();
        lua.globals().set("win", handle).unwrap();
        assert!(lua.load("return win:is_open()").eval::<bool>().unwrap());
        drop(cmd_rx);
        let (open, visible): (bool, bool) = lua
            .load("return win:is_open(), win:is_visible()")
            .eval()
            .unwrap();
        assert!(!open && !visible);
    }

    #[test]
    fn click_event_table_maps_row_and_col() {
        let lua = mlua::Lua::new();
        let table: mlua::Table = lua
            .unpack(
                RecvEvent::from(WinEvent::Click { row: 3, col: 4 })
                    .into_lua(&lua)
                    .unwrap(),
            )
            .unwrap();
        assert_eq!(table.get::<String>("type").unwrap(), "click");
        assert_eq!(table.get::<u16>("row").unwrap(), 3);
        assert_eq!(table.get::<u16>("col").unwrap(), 4);
    }

    #[test]
    fn scroll_event_table_has_the_top_row() {
        let lua = mlua::Lua::new();
        let table: mlua::Table = lua
            .unpack(
                RecvEvent::from(WinEvent::Scroll { top: 7 })
                    .into_lua(&lua)
                    .unwrap(),
            )
            .unwrap();
        assert_eq!(table.get::<String>("type").unwrap(), "scroll");
        assert_eq!(table.get::<u16>("top").unwrap(), 7);
    }
}
