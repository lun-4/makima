use makima_domain::LockExt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use arc_swap::ArcSwap;
use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use makima_lua_macro::{lua_fn, lua_table};
use mlua::{Lua, RegistryKey, Result as LuaResult};
use serde::Deserialize;

use crate::agent_errors::AgentApiError;
use crate::api::registry::{PluginRegistry, release_keys};
use crate::api::util::lua_serde::from_lua_serde;
use crate::api::util::pair::{Pair, err_pair, try_pair};

static NEXT_KEYMAP_ID: AtomicU64 = AtomicU64::new(1);

#[derive(Clone, Debug)]
pub struct KeymapEntry {
    pub key: KeyCode,
    pub modifiers: KeyModifiers,
    pub desc: String,
    pub plugin: Arc<str>,
    pub id: u64,
    pub wakes_agent: bool,
}

#[derive(Clone, Default)]
pub struct KeymapSnapshot {
    pub entries: Vec<KeymapEntry>,
    pub generation: u64,
}

#[derive(Clone)]
pub struct KeymapReader(Arc<ArcSwap<KeymapSnapshot>>);

impl KeymapReader {
    pub fn empty() -> Self {
        Self(Arc::new(ArcSwap::from_pointee(KeymapSnapshot::default())))
    }

    pub fn load(&self) -> arc_swap::Guard<Arc<KeymapSnapshot>> {
        self.0.load()
    }
}

pub(crate) struct KeymapWriter {
    store: Arc<ArcSwap<KeymapSnapshot>>,
    generation: AtomicU64,
}

impl KeymapWriter {
    pub fn new() -> (Self, KeymapReader) {
        let inner = Arc::new(ArcSwap::from_pointee(KeymapSnapshot::default()));
        (
            Self {
                store: Arc::clone(&inner),
                generation: AtomicU64::new(0),
            },
            KeymapReader(inner),
        )
    }

    pub fn publish(&self, entries: Vec<KeymapEntry>) {
        let generation = self.generation.fetch_add(1, Ordering::Relaxed) + 1;
        self.store.store(Arc::new(KeymapSnapshot {
            entries,
            generation,
        }));
    }
}

pub(crate) struct StoredKeymap {
    pub id: u64,
    pub key: KeyCode,
    pub modifiers: KeyModifiers,
    pub callback: RegistryKey,
    pub plugin: Arc<str>,
    pub desc: String,
    pub wakes_agent: bool,
}

pub(crate) struct KeymapStore {
    bindings: Vec<StoredKeymap>,
}

pub(crate) type PendingKeymapStore = Arc<Mutex<PendingKeymaps>>;

pub(crate) struct PendingKeymaps {
    store: KeymapStore,
    deletions: Vec<(KeyCode, KeyModifiers)>,
}

impl PendingKeymaps {
    pub(crate) fn new() -> Self {
        Self {
            store: KeymapStore::new(),
            deletions: Vec::new(),
        }
    }

    fn set(
        &mut self,
        key: KeyCode,
        modifiers: KeyModifiers,
        callback: RegistryKey,
        plugin: Arc<str>,
        opts: KeymapOpts,
    ) -> (u64, Option<RegistryKey>) {
        self.deletions
            .retain(|deleted| *deleted != (key, modifiers));
        self.store.set(key, modifiers, callback, plugin, opts)
    }

    fn del(&mut self, key: KeyCode, modifiers: KeyModifiers) -> Option<RegistryKey> {
        if !self.deletions.contains(&(key, modifiers)) {
            self.deletions.push((key, modifiers));
        }
        self.store.del(key, modifiers)
    }

    pub(crate) fn drain(&mut self) -> (Vec<StoredKeymap>, Vec<(KeyCode, KeyModifiers)>) {
        (self.store.drain(), std::mem::take(&mut self.deletions))
    }
}

impl KeymapStore {
    pub fn new() -> Self {
        Self {
            bindings: Vec::new(),
        }
    }

    pub fn set(
        &mut self,
        key: KeyCode,
        modifiers: KeyModifiers,
        callback: RegistryKey,
        plugin: Arc<str>,
        opts: KeymapOpts,
    ) -> (u64, Option<RegistryKey>) {
        let id = NEXT_KEYMAP_ID.fetch_add(1, Ordering::Relaxed);
        let old = self
            .bindings
            .iter()
            .position(|b| b.key == key && b.modifiers == modifiers)
            .map(|pos| self.bindings.remove(pos).callback);
        self.bindings.push(StoredKeymap {
            id,
            key,
            modifiers,
            callback,
            plugin,
            desc: opts.desc,
            wakes_agent: opts.wakes_agent,
        });
        (id, old)
    }

    pub fn del(&mut self, key: KeyCode, modifiers: KeyModifiers) -> Option<RegistryKey> {
        self.bindings
            .iter()
            .position(|b| b.key == key && b.modifiers == modifiers)
            .map(|pos| self.bindings.remove(pos).callback)
    }

    pub fn snapshot_entries(&self) -> Vec<KeymapEntry> {
        self.bindings
            .iter()
            .map(|b| KeymapEntry {
                key: b.key,
                modifiers: b.modifiers,
                desc: b.desc.clone(),
                plugin: Arc::clone(&b.plugin),
                id: b.id,
                wakes_agent: b.wakes_agent,
            })
            .collect()
    }

    pub fn callback_for_id(&self, id: u64) -> Option<&RegistryKey> {
        self.bindings
            .iter()
            .find(|b| b.id == id)
            .map(|b| &b.callback)
    }

    pub(crate) fn drain(&mut self) -> Vec<StoredKeymap> {
        std::mem::take(&mut self.bindings)
    }

    pub(crate) fn insert_stored(&mut self, binding: StoredKeymap) -> Option<RegistryKey> {
        let old = self
            .bindings
            .iter()
            .position(|b| b.key == binding.key && b.modifiers == binding.modifiers)
            .map(|pos| self.bindings.remove(pos).callback);
        self.bindings.push(binding);
        old
    }
}

impl PluginRegistry for KeymapStore {
    type Released = Vec<RegistryKey>;

    fn clear_plugin(&mut self, plugin: &str) -> Vec<RegistryKey> {
        let mut keys = Vec::new();
        let mut i = 0;
        while i < self.bindings.len() {
            if self.bindings[i].plugin.as_ref() == plugin {
                keys.push(self.bindings.remove(i).callback);
            } else {
                i += 1;
            }
        }
        keys
    }

    fn settle(lua: &Lua, keys: Vec<RegistryKey>) {
        publish_keymap_snapshot(lua);
        release_keys(lua, keys);
    }
}

pub fn parse_key_notation(input: &str) -> Result<(KeyCode, KeyModifiers), String> {
    let s = input.trim();
    if s.is_empty() {
        return Err("empty key notation".into());
    }

    if s.starts_with('<') && s.ends_with('>') {
        let inner = &s[1..s.len() - 1];
        return parse_bracketed(inner);
    }

    if s.len() == 1 {
        let c = s.chars().next().unwrap();
        return Ok((KeyCode::Char(c), KeyModifiers::NONE));
    }

    Err(format!("invalid key notation: {s}"))
}

fn parse_bracketed(inner: &str) -> Result<(KeyCode, KeyModifiers), String> {
    if inner.is_empty() {
        return Err("empty angle-bracket key notation".into());
    }

    let mut modifiers = KeyModifiers::NONE;
    let mut rest = inner;

    loop {
        let lower = rest.to_lowercase();
        if lower.starts_with("c-") {
            modifiers |= KeyModifiers::CONTROL;
            rest = &rest[2..];
        } else if lower.starts_with("ctrl-") {
            modifiers |= KeyModifiers::CONTROL;
            rest = &rest[5..];
        } else if lower.starts_with("a-") {
            modifiers |= KeyModifiers::ALT;
            rest = &rest[2..];
        } else if lower.starts_with("alt-") {
            modifiers |= KeyModifiers::ALT;
            rest = &rest[4..];
        } else if lower.starts_with("m-") {
            modifiers |= KeyModifiers::ALT;
            rest = &rest[2..];
        } else if lower.starts_with("s-") {
            modifiers |= KeyModifiers::SHIFT;
            rest = &rest[2..];
        } else if lower.starts_with("shift-") {
            modifiers |= KeyModifiers::SHIFT;
            rest = &rest[6..];
        } else {
            break;
        }
    }

    let key = parse_key_name(rest)?;
    Ok(normalize_key(key, modifiers))
}

/// Folds shift into the char it types, so `<S-a>`, and the `A` plus shift that
/// terminals send, both compare equal to `A`. Control keeps the bit, and so
/// does alt on a char with no single uppercase form, because Alt+Shift+1 can
/// arrive as `1`. `BackTab` becomes Tab plus shift.
pub fn normalize_key(code: KeyCode, mut modifiers: KeyModifiers) -> (KeyCode, KeyModifiers) {
    let code = match code {
        KeyCode::BackTab => {
            modifiers |= KeyModifiers::SHIFT;
            KeyCode::Tab
        }
        KeyCode::Char(c)
            if modifiers.contains(KeyModifiers::SHIFT)
                && !modifiers.contains(KeyModifiers::CONTROL) =>
        {
            let mut upper = c.to_uppercase();
            let typed = match (upper.next(), upper.next()) {
                (Some(single), None) => single,
                _ => c,
            };
            if typed.is_uppercase() || !modifiers.contains(KeyModifiers::ALT) {
                modifiers.remove(KeyModifiers::SHIFT);
            }
            KeyCode::Char(typed)
        }
        _ => code,
    };
    (code, modifiers)
}

fn parse_key_name(name: &str) -> Result<KeyCode, String> {
    let lower = name.to_lowercase();
    match lower.as_str() {
        "cr" | "enter" | "return" => Ok(KeyCode::Enter),
        "space" => Ok(KeyCode::Char(' ')),
        "esc" | "escape" => Ok(KeyCode::Esc),
        "tab" => Ok(KeyCode::Tab),
        "bs" | "backspace" => Ok(KeyCode::Backspace),
        "del" | "delete" => Ok(KeyCode::Delete),
        "up" => Ok(KeyCode::Up),
        "down" => Ok(KeyCode::Down),
        "left" => Ok(KeyCode::Left),
        "right" => Ok(KeyCode::Right),
        "home" => Ok(KeyCode::Home),
        "end" => Ok(KeyCode::End),
        "pageup" => Ok(KeyCode::PageUp),
        "pagedown" => Ok(KeyCode::PageDown),
        "insert" => Ok(KeyCode::Insert),
        s if s.starts_with('f') && s.len() > 1 => {
            let n: u8 = s[1..]
                .parse()
                .map_err(|_| format!("invalid function key: {name}"))?;
            if !(1..=12).contains(&n) {
                return Err(format!("function key out of range: {name}"));
            }
            Ok(KeyCode::F(n))
        }
        _ => {
            if name.len() == 1 {
                Ok(KeyCode::Char(name.chars().next().unwrap()))
            } else {
                Err(format!("unknown key: {name}"))
            }
        }
    }
}

/// Parses a key name in the `key_event_to_string` notation the UI uses to
/// display keys ("ctrl+o", "alt+enter", "shift+tab", "esc", "pageup", a
/// single char) into the event a key handler should match. Each modifier
/// segment may appear at most once.
pub(crate) fn parse_event_key(input: &str) -> Result<KeyEvent, String> {
    let s = input.trim().to_lowercase();
    if s.is_empty() {
        return Err(format!("invalid key name: {input}"));
    }
    let mut modifiers = KeyModifiers::NONE;
    let mut rest = s.as_str();
    loop {
        let (r, bit) = if let Some(r) = rest.strip_prefix("ctrl+") {
            (r, KeyModifiers::CONTROL)
        } else if let Some(r) = rest.strip_prefix("alt+") {
            (r, KeyModifiers::ALT)
        } else if let Some(r) = rest.strip_prefix("shift+") {
            (r, KeyModifiers::SHIFT)
        } else {
            break;
        };
        if modifiers.contains(bit) {
            return Err(format!("invalid key name: {input}"));
        }
        modifiers |= bit;
        rest = r;
    }
    let code = parse_key_name(rest).map_err(|e| format!("{e} (key: {input})"))?;
    Ok(KeyEvent::new(code, modifiers))
}

pub(crate) fn publish_keymap_snapshot(lua: &Lua) {
    if let Some(store) = lua.app_data_ref::<KeymapStore>() {
        let entries = store.snapshot_entries();
        if let Some(writer) = lua.app_data_ref::<KeymapWriter>() {
            writer.publish(entries);
        }
    }
}

#[derive(Default, Deserialize)]
#[serde(default)]
pub struct KeymapOpts {
    desc: String,
    wakes_agent: bool,
}

from_lua_serde!(KeymapOpts);

fn loading(lua: &Lua, plugin: &str) -> bool {
    crate::runtime::loading_plugin_is(lua, plugin)
}

/// Bind a key to a Lua function, just like `vim.keymap.set`. Only
/// normal mode (`"n"`) is supported right now. If {lhs} is already
/// mapped, the old binding is replaced and a warning is logged.
///
/// Without control, shift is part of the character it types: `"<S-a>"` is
/// `"A"`, and `"<S-Space>"` is `"<Space>"`. `"<S-1>"` is `"1"`, so bind
/// `"!"` for Shift+1 on a US layout. With alt, only letters work this way:
/// terminals send Alt+Shift+1 as either `"<M-S-1>"` or `"<M-!>"`.
///
/// @param mode string Mode letter. Currently only `"n"` is accepted.
/// @param lhs string Key in Vim notation, e.g. `"<C-t>"`, `"<Space>"`, `"a"`.
/// @param rhs function Called as `rhs(nil, ctx)` when the key is pressed.
///   `ctx` is a trusted invocation-scoped LuaCtx, or nil if the host has no
///   agent target. A dormant agent on screen is none, see `wakes_agent`. Resolve the callback's agent with `ctx:agent()`.
///   Later focus changes do not retarget an already resolved context. Retaining
///   the context does not extend its authority beyond the callback.
/// @param opts table? Options:
///   `desc` (string) short description shown in the keymap list.
///   `wakes_agent` (boolean) wake a dormant agent on screen before {rhs} runs, so that `ctx` targets it. If waking fails, {rhs} does not run.
/// @return (boolean|nil, string|nil) true, or nil and an error. Returns nil and an error when called from a delegated tool handler.
/// @example
/// makima.keymap.set("n", "<C-t>", function()
///   print("toggle!")
/// end, { desc = "Toggle panel" })
#[lua_fn]
fn set(
    lua: &Lua,
    #[ctx] pending: PendingKeymapStore,
    #[ctx] plugin: Arc<str>,
    mode: String,
    lhs: String,
    rhs: mlua::Function,
    opts: Option<KeymapOpts>,
) -> LuaResult<Pair<bool>> {
    if crate::runtime::in_delegated_tool(lua) {
        return Ok(err_pair(AgentApiError::DelegatedRegistration));
    }
    try_pair!(crate::runtime::validate_plugin_effect(lua));
    let registered = || -> LuaResult<()> {
        if mode != "n" {
            return Err(mlua::Error::runtime(format!(
                "unsupported keymap mode: {mode}"
            )));
        }
        let (key, modifiers) = parse_key_notation(&lhs).map_err(mlua::Error::runtime)?;
        let opts = opts.unwrap_or_default();
        let registry_key = lua.create_registry_value(rhs)?;
        if loading(lua, &plugin) {
            pending
                .lock_unpoisoned()
                .set(key, modifiers, registry_key, Arc::clone(&plugin), opts);
        } else {
            let old = lua
                .app_data_mut::<KeymapStore>()
                .ok_or_else(|| mlua::Error::runtime("keymap store not initialized"))?
                .set(key, modifiers, registry_key, Arc::clone(&plugin), opts)
                .1;
            if let Some(old_key) = old {
                tracing::warn!(key = %lhs, plugin = %plugin, "keymap shadowed by plugin");
                release_keys(lua, [old_key]);
            }
            publish_keymap_snapshot(lua);
        }
        Ok(())
    };
    registered()?;
    Ok((Some(true), None))
}

/// Remove the mapping for {lhs} in {mode}. Does nothing if no mapping
/// exists for that key.
///
/// @param mode string Mode letter (reserved for future modes).
/// @param lhs string Key to unmap, in Vim notation.
/// @return (boolean|nil, string|nil) true, or nil and an error. Returns nil and an error when called from a delegated tool handler.
/// @example
/// makima.keymap.del("n", "<C-t>")
#[lua_fn]
fn del(
    lua: &Lua,
    #[ctx] pending: PendingKeymapStore,
    #[ctx] plugin: Arc<str>,
    mode: String,
    lhs: String,
) -> LuaResult<Pair<bool>> {
    if crate::runtime::in_delegated_tool(lua) {
        return Ok(err_pair(AgentApiError::DelegatedRegistration));
    }
    try_pair!(crate::runtime::validate_plugin_effect(lua));
    let registered = || -> LuaResult<()> {
        let _ = mode;
        let (key, modifiers) = parse_key_notation(&lhs).map_err(mlua::Error::runtime)?;
        let old = if loading(lua, &plugin) {
            pending.lock_unpoisoned().del(key, modifiers)
        } else {
            lua.app_data_mut::<KeymapStore>()
                .and_then(|mut store| store.del(key, modifiers))
        };
        if let Some(old_key) = old {
            release_keys(lua, [old_key]);
        }
        if !loading(lua, &plugin) {
            publish_keymap_snapshot(lua);
        }
        Ok(())
    };
    registered()?;
    Ok((Some(true), None))
}

lua_table! {
    /// Key mappings, modeled after `vim.keymap`. If you have written a
    /// Neovim keymap plugin before, this will feel familiar.
    ///
    /// ```lua
    /// makima.keymap.set("n", "<C-t>", function()
    ///   print("hello")
    /// end, { desc = "Say hello" })
    /// ```
    "makima.keymap" => pub(crate) fn create_keymap_table(pending: PendingKeymapStore, plugin: Arc<str>), DOCS [
        set(pending, plugin), del(pending, plugin),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;
    use crossterm::event::{KeyCode, KeyModifiers};
    use test_case::test_case;

    #[test_case("<C-t>", KeyCode::Char('t'), KeyModifiers::CONTROL ; "ctrl_t")]
    #[test_case("<C-T>", KeyCode::Char('T'), KeyModifiers::CONTROL ; "ctrl_shift_t")]
    #[test_case("<A-x>", KeyCode::Char('x'), KeyModifiers::ALT ; "alt_x")]
    #[test_case("<M-x>", KeyCode::Char('x'), KeyModifiers::ALT ; "meta_x")]
    #[test_case("<S-Tab>", KeyCode::Tab, KeyModifiers::SHIFT ; "shift_tab")]
    #[test_case("<CR>", KeyCode::Enter, KeyModifiers::NONE ; "enter_cr")]
    #[test_case("<Enter>", KeyCode::Enter, KeyModifiers::NONE ; "enter_full")]
    #[test_case("<Space>", KeyCode::Char(' '), KeyModifiers::NONE ; "space")]
    #[test_case("<Esc>", KeyCode::Esc, KeyModifiers::NONE ; "escape")]
    #[test_case("<Tab>", KeyCode::Tab, KeyModifiers::NONE ; "tab")]
    #[test_case("<BS>", KeyCode::Backspace, KeyModifiers::NONE ; "backspace_short")]
    #[test_case("<Backspace>", KeyCode::Backspace, KeyModifiers::NONE ; "backspace_full")]
    #[test_case("<Del>", KeyCode::Delete, KeyModifiers::NONE ; "delete_short")]
    #[test_case("<Delete>", KeyCode::Delete, KeyModifiers::NONE ; "delete_full")]
    #[test_case("<Up>", KeyCode::Up, KeyModifiers::NONE ; "up")]
    #[test_case("<Down>", KeyCode::Down, KeyModifiers::NONE ; "down")]
    #[test_case("<Left>", KeyCode::Left, KeyModifiers::NONE ; "left")]
    #[test_case("<Right>", KeyCode::Right, KeyModifiers::NONE ; "right")]
    #[test_case("<Home>", KeyCode::Home, KeyModifiers::NONE ; "home")]
    #[test_case("<End>", KeyCode::End, KeyModifiers::NONE ; "end_key")]
    #[test_case("<PageUp>", KeyCode::PageUp, KeyModifiers::NONE ; "page_up")]
    #[test_case("<PageDown>", KeyCode::PageDown, KeyModifiers::NONE ; "page_down")]
    #[test_case("<Insert>", KeyCode::Insert, KeyModifiers::NONE ; "insert")]
    #[test_case("<F1>", KeyCode::F(1), KeyModifiers::NONE ; "f1")]
    #[test_case("<F12>", KeyCode::F(12), KeyModifiers::NONE ; "f12")]
    #[test_case("a", KeyCode::Char('a'), KeyModifiers::NONE ; "plain_a")]
    #[test_case("z", KeyCode::Char('z'), KeyModifiers::NONE ; "plain_z")]
    #[test_case("<C-S-a>", KeyCode::Char('a'), KeyModifiers::from_bits_truncate(KeyModifiers::CONTROL.bits() | KeyModifiers::SHIFT.bits()) ; "ctrl_shift_a")]
    #[test_case("<Ctrl-x>", KeyCode::Char('x'), KeyModifiers::CONTROL ; "ctrl_long_x")]
    #[test_case("<Alt-j>", KeyCode::Char('j'), KeyModifiers::ALT ; "alt_long_j")]
    #[test_case("<Shift-Tab>", KeyCode::Tab, KeyModifiers::SHIFT ; "shift_long_tab")]
    #[test_case("<Return>", KeyCode::Enter, KeyModifiers::NONE ; "return_key")]
    #[test_case("<Escape>", KeyCode::Esc, KeyModifiers::NONE ; "escape_full")]
    #[test_case("<S-a>", KeyCode::Char('A'), KeyModifiers::NONE ; "shift_letter")]
    #[test_case("<S-!>", KeyCode::Char('!'), KeyModifiers::NONE ; "shift_symbol")]
    #[test_case("<S-Space>", KeyCode::Char(' '), KeyModifiers::NONE ; "shift_space")]
    #[test_case("<M-S-a>", KeyCode::Char('A'), KeyModifiers::ALT ; "alt_shift_letter")]
    #[test_case("<M-S-1>", KeyCode::Char('1'), KeyModifiers::ALT.union(KeyModifiers::SHIFT) ; "alt_shift_digit")]
    fn parse_key_notation_cases(input: &str, code: KeyCode, mods: KeyModifiers) {
        let (key, modifiers) = parse_key_notation(input).unwrap();
        assert_eq!(key, code);
        assert_eq!(modifiers, mods);
    }

    #[test_case('a', 'A' ; "lowercase_letter")]
    #[test_case('A', 'A' ; "uppercase_letter")]
    #[test_case('é', 'É' ; "non_ascii_letter")]
    fn shift_folds_into_a_letters_case(reported: char, typed: char) {
        let shifted =
            |modifiers| normalize_key(KeyCode::Char(reported), modifiers | KeyModifiers::SHIFT);
        assert_eq!(
            shifted(KeyModifiers::NONE),
            (KeyCode::Char(typed), KeyModifiers::NONE)
        );
        assert_eq!(
            shifted(KeyModifiers::ALT),
            (KeyCode::Char(typed), KeyModifiers::ALT)
        );
        let ctrl_shift = KeyModifiers::CONTROL | KeyModifiers::SHIFT;
        assert_eq!(
            shifted(KeyModifiers::CONTROL),
            (KeyCode::Char(reported), ctrl_shift)
        );
    }

    #[test_case('!' ; "symbol")]
    #[test_case(' ' ; "space")]
    #[test_case('1' ; "digit")]
    #[test_case('ß' ; "letter_without_a_single_char_uppercase")]
    fn shift_drops_from_a_caseless_char_without_ctrl_or_alt(c: char) {
        let code = KeyCode::Char(c);
        assert_eq!(
            normalize_key(code, KeyModifiers::SHIFT),
            (code, KeyModifiers::NONE)
        );
        for held in [KeyModifiers::CONTROL, KeyModifiers::ALT] {
            let modifiers = held | KeyModifiers::SHIFT;
            assert_eq!(normalize_key(code, modifiers), (code, modifiers));
        }
    }

    fn described(desc: &str) -> KeymapOpts {
        KeymapOpts {
            desc: desc.into(),
            ..Default::default()
        }
    }

    #[test]
    fn parse_key_notation_errors() {
        assert!(parse_key_notation("").is_err());
        assert!(parse_key_notation("<>").is_err());
        assert!(parse_key_notation("<F0>").is_err());
        assert!(parse_key_notation("<F13>").is_err());
        assert!(parse_key_notation("abc").is_err());
    }

    #[test_case("ctrl+o", KeyCode::Char('o'), KeyModifiers::CONTROL ; "ctrl_o")]
    #[test_case("ctrl+O", KeyCode::Char('o'), KeyModifiers::CONTROL ; "case_insensitive")]
    #[test_case("alt+enter", KeyCode::Enter, KeyModifiers::ALT ; "alt_enter")]
    #[test_case("shift+tab", KeyCode::Tab, KeyModifiers::SHIFT ; "shift_tab")]
    #[test_case("esc", KeyCode::Esc, KeyModifiers::NONE ; "esc")]
    #[test_case("pageup", KeyCode::PageUp, KeyModifiers::NONE ; "pageup")]
    #[test_case("a", KeyCode::Char('a'), KeyModifiers::NONE ; "plain_a")]
    #[test_case("space", KeyCode::Char(' '), KeyModifiers::NONE ; "space")]
    #[test_case("f11", KeyCode::F(11), KeyModifiers::NONE ; "f11")]
    fn parse_event_key_cases(input: &str, code: KeyCode, mods: KeyModifiers) {
        let key = parse_event_key(input).unwrap();
        assert_eq!(key.code, code);
        assert_eq!(key.modifiers, mods);
    }

    #[test_case("" ; "empty")]
    #[test_case("  " ; "blank")]
    #[test_case("ctrl+" ; "dangling_modifier")]
    #[test_case("bogus" ; "unknown_key")]
    #[test_case("ctrl+ctrl+o" ; "repeated_modifier")]
    fn parse_event_key_errors(input: &str) {
        assert!(parse_event_key(input).is_err(), "{input:?} must not parse");
    }

    #[test]
    fn keymap_store_set_and_shadow() {
        let lua = Lua::new();
        let mut store = KeymapStore::new();

        let f1 = lua.create_function(|_, ()| Ok(())).unwrap();
        let k1 = lua.create_registry_value(f1).unwrap();
        let (id1, old1) = store.set(
            KeyCode::Char('t'),
            KeyModifiers::CONTROL,
            k1,
            Arc::from("plug"),
            described("toggle"),
        );
        assert!(old1.is_none());

        let f2 = lua.create_function(|_, ()| Ok(())).unwrap();
        let k2 = lua.create_registry_value(f2).unwrap();
        let (id2, old2) = store.set(
            KeyCode::Char('t'),
            KeyModifiers::CONTROL,
            k2,
            Arc::from("plug2"),
            described("toggle v2"),
        );
        assert!(old2.is_some());
        assert_ne!(id1, id2);
        assert_eq!(store.bindings.len(), 1);
    }

    #[test]
    fn keymap_store_del() {
        let lua = Lua::new();
        let mut store = KeymapStore::new();

        let f = lua.create_function(|_, ()| Ok(())).unwrap();
        let k = lua.create_registry_value(f).unwrap();
        store.set(
            KeyCode::Char('x'),
            KeyModifiers::ALT,
            k,
            Arc::from("p"),
            KeymapOpts::default(),
        );
        assert_eq!(store.bindings.len(), 1);

        let removed = store.del(KeyCode::Char('x'), KeyModifiers::ALT);
        assert!(removed.is_some());
        assert!(store.bindings.is_empty());

        let missing = store.del(KeyCode::Char('x'), KeyModifiers::ALT);
        assert!(missing.is_none());
    }

    #[test]
    fn keymap_store_clear_plugin() {
        let lua = Lua::new();
        let mut store = KeymapStore::new();

        let f1 = lua.create_function(|_, ()| Ok(())).unwrap();
        let f2 = lua.create_function(|_, ()| Ok(())).unwrap();
        let k1 = lua.create_registry_value(f1).unwrap();
        let k2 = lua.create_registry_value(f2).unwrap();
        store.set(
            KeyCode::Char('t'),
            KeyModifiers::CONTROL,
            k1,
            Arc::from("a"),
            KeymapOpts::default(),
        );
        store.set(
            KeyCode::Char('x'),
            KeyModifiers::CONTROL,
            k2,
            Arc::from("b"),
            KeymapOpts::default(),
        );

        let removed = store.clear_plugin("a");
        assert_eq!(removed.len(), 1);
        assert_eq!(store.bindings.len(), 1);
        assert_eq!(store.bindings[0].plugin.as_ref(), "b");
    }

    #[test]
    fn snapshot_reader_writer() {
        let (writer, reader) = KeymapWriter::new();
        assert!(reader.load().entries.is_empty());

        writer.publish(vec![KeymapEntry {
            key: KeyCode::Char('t'),
            modifiers: KeyModifiers::CONTROL,
            desc: "test".into(),
            plugin: Arc::from("p"),
            id: 1,
            wakes_agent: false,
        }]);

        let snap = reader.load();
        assert_eq!(snap.entries.len(), 1);
        assert_eq!(snap.generation, 1);
    }
}
