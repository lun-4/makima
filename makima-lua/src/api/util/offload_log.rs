//! `ctx:offload_log()`: a session offload artifact a tool streams output into
//! while it runs. Writes only queue bytes; the disk work happens on the
//! blocking pool, one batch at a time, so a line callback never waits on it.
//! Only `close` waits, so a reply that names the log never names a file
//! still filling.

use std::mem;
use std::sync::{Arc, Mutex};

use event_listener::{Event, Listener};

use makima_agent::tools::offload::{MAX_OFFLOAD_FILE_BYTES, OffloadLog};
use makima_domain::LockExt;
use makima_lua_macro::{lua_class, lua_fn};
use mlua::{Lua, Result as LuaResult, String as LuaString, UserDataFields};

use crate::api::util::pair::{Pair, err_pair};

pub(crate) const LOG_CLOSED_ERR: &str = "offload log is closed";

pub(crate) struct LuaOffloadLog {
    path: String,
    shared: Arc<Shared>,
}

struct Shared {
    state: Mutex<State>,
    log: Mutex<OffloadLog>,
    /// Notified once a closed log has written everything and closed its file.
    finished: Event,
}

#[derive(Default)]
struct State {
    pending: Vec<u8>,
    /// Every byte taken so far. Past the file cap the log writes only its
    /// footer, so more than one byte over it is never held.
    accepted: usize,
    /// How much of it is on disk.
    saved: usize,
    flushing: bool,
    closed: bool,
    finished: bool,
    error: Option<String>,
}

impl LuaOffloadLog {
    pub(crate) fn new(log: OffloadLog) -> Self {
        Self {
            path: log.path().display().to_string(),
            shared: Arc::new(Shared {
                state: Mutex::default(),
                log: Mutex::new(log),
                finished: Event::new(),
            }),
        }
    }

    /// Starts a flush unless one runs: the running one takes whatever is
    /// pending when it looks again.
    fn kick(&self, state: &mut State) {
        if state.flushing || state.finished {
            return;
        }
        state.flushing = true;
        let shared = Arc::clone(&self.shared);
        smol::unblock(move || shared.flush()).detach();
    }
}

impl Shared {
    fn flush(&self) {
        loop {
            let chunk = {
                let mut state = self.state.lock_unpoisoned();
                if state.pending.is_empty() || state.error.is_some() {
                    state.flushing = false;
                    if state.closed {
                        drop(state);
                        self.log.lock_unpoisoned().close();
                        self.state.lock_unpoisoned().finished = true;
                        self.finished.notify(usize::MAX);
                    }
                    return;
                }
                mem::take(&mut state.pending)
            };
            let (appended, saved) = {
                let mut log = self.log.lock_unpoisoned();
                (log.append(&chunk), log.saved_bytes())
            };
            let mut state = self.state.lock_unpoisoned();
            state.saved = saved;
            if let Err(error) = appended {
                tracing::warn!(%error, bytes = chunk.len(), saved, "offload log write failed");
                state.error = Some(error.to_string());
            }
        }
    }
}

/// Queue {text} for the log, verbatim: add the newline yourself. Bytes past
/// the session's per-file limit or quota are dropped, and the log ends with
/// a line that says where it was cut. A failed disk write shows up as the
/// error of a later call.
///
/// @param text string Bytes to append.
/// @return (boolean?, string?) true, or nil and an error after `:close()` or a failed write.
/// @example
/// log:write(line .. "\n")
#[lua_fn]
fn write(_lua: &Lua, this: &LuaOffloadLog, text: LuaString) -> LuaResult<Pair<bool>> {
    let mut state = this.shared.state.lock_unpoisoned();
    if let Some(error) = &state.error {
        return Ok(err_pair(error));
    }
    if state.closed {
        return Ok(err_pair(LOG_CLOSED_ERR));
    }
    let bytes = text.as_bytes();
    let take = bytes
        .len()
        .min((MAX_OFFLOAD_FILE_BYTES + 1).saturating_sub(state.accepted));
    if take > 0 {
        state.pending.extend_from_slice(&bytes[..take]);
        state.accepted += take;
        this.kick(&mut state);
    }
    Ok((Some(true), None))
}

/// Write out what is queued and close the file, waiting until it is on disk,
/// so the path can go into a reply. Later writes fail. Safe to call more
/// than once.
///
/// @return (boolean?, string?) true, or nil and the error that left the log incomplete.
/// @example
/// local ok, err = log:close()
#[lua_fn]
fn close(_lua: &Lua, this: &LuaOffloadLog) -> LuaResult<Pair<bool>> {
    {
        let mut state = this.shared.state.lock_unpoisoned();
        state.closed = true;
        this.kick(&mut state);
    }
    loop {
        // Listen before looking, so a flush that ends in between still wakes us.
        let finished = this.shared.finished.listen();
        let state = this.shared.state.lock_unpoisoned();
        if state.finished {
            return Ok(match &state.error {
                Some(error) => err_pair(error),
                None => (Some(true), None),
            });
        }
        drop(state);
        finished.wait();
    }
}

fn offload_log_fields<F: UserDataFields<LuaOffloadLog>>(fields: &mut F) {
    fields.add_field_method_get("path", |_, this| Ok(this.path.clone()));
    fields.add_field_method_get("saved_bytes", |_, this| {
        Ok(this.shared.state.lock_unpoisoned().saved)
    });
}

lua_class! {
    /// A file in the session's offload store that a tool appends output to
    /// while it runs, from `ctx:offload_log()`. `path` is where the model
    /// can read it. The file appears with the first write. `saved_bytes` is
    /// how much of the output is in it, final once `:close()` returned. It is
    /// less than what was written when a limit or an error cut the log.
    "makima.tool.OffloadLog" => LuaOffloadLog, OFFLOAD_LOG_DOCS [write, close] fields offload_log_fields
}

#[cfg(test)]
mod tests {
    use std::fs;

    use makima_agent::tools::offload::{OFFLOAD_LOG_CUT_PREFIX, OffloadStore};
    use tempfile::TempDir;

    use super::*;

    const LINE: &str = "line\n";

    fn lua_with_log(dir: &TempDir) -> (Lua, String) {
        let store = Arc::new(OffloadStore::on_disk(dir.path().join("offload")));
        let log = LuaOffloadLog::new(store.log().unwrap());
        let path = log.path.clone();
        let lua = Lua::new();
        lua.globals().set("log", log).unwrap();
        lua.globals().set("LINE", LINE).unwrap();
        (lua, path)
    }

    #[test]
    fn close_returns_with_every_write_on_disk() {
        let dir = TempDir::new().unwrap();
        let (lua, path) = lua_with_log(&dir);
        let lua_path: String = lua
            .load("for _ = 1, 3 do assert(log:write(LINE)) end log:close() return log.path")
            .eval()
            .unwrap();
        assert_eq!(lua_path, path);
        assert_eq!(fs::read(&path).unwrap(), LINE.repeat(3).as_bytes());
    }

    #[test]
    fn write_after_close_fails() {
        let dir = TempDir::new().unwrap();
        let (lua, _) = lua_with_log(&dir);
        let (ok, err): (Option<bool>, String) = lua
            .load("log:close() return log:write(LINE)")
            .eval()
            .unwrap();
        assert_eq!(ok, None);
        assert_eq!(err, LOG_CLOSED_ERR);
    }

    #[test]
    fn writes_past_the_file_cap_end_in_the_footer() {
        let dir = TempDir::new().unwrap();
        let (lua, path) = lua_with_log(&dir);
        let chunk = "x".repeat(MAX_OFFLOAD_FILE_BYTES);
        lua.globals().set("CHUNK", chunk).unwrap();
        let saved: usize = lua
            .load("for _ = 1, 2 do assert(log:write(CHUNK)) end log:close() return log.saved_bytes")
            .eval()
            .unwrap();
        assert_eq!(
            saved, MAX_OFFLOAD_FILE_BYTES,
            "the footer is no saved output"
        );
        let file = fs::read(&path).unwrap();
        let footer = String::from_utf8(file[MAX_OFFLOAD_FILE_BYTES..].to_vec()).unwrap();
        assert!(
            footer.starts_with(&format!("\n{OFFLOAD_LOG_CUT_PREFIX}")),
            "{footer}"
        );
    }
}
