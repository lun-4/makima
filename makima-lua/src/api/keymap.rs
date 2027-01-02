use makima_domain::LockExt;
use std::borrow::Borrow;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use makima_lua_macro::{lua_fn, lua_table};
use mlua::{Lua, RegistryKey, Result as LuaResult};
use serde::Deserialize;
use strum::VariantNames;

use crate::agent_errors::AgentApiError;
use crate::api::registry::{PluginRegistry, release_keys};
use crate::api::top::warn_host;
use crate::api::util::command::BuiltinAction;
use crate::api::util::lua_serde::from_lua_serde;
use crate::api::util::pair::{Pair, err_pair, try_pair};
use crate::loader::{GLOBAL_INIT_OWNER, PROJECT_INIT_OWNER};
use crate::published::Published;

static NEXT_KEYMAP_ID: AtomicU64 = AtomicU64::new(1);

const CTRL: KeyModifiers = KeyModifiers::CONTROL;
const ALT: KeyModifiers = KeyModifiers::ALT;
const SHIFT: KeyModifiers = KeyModifiers::SHIFT;
const NO_MODIFIERS: KeyModifiers = KeyModifiers::NONE;
const USER_OWNERS: [&str; 2] = [GLOBAL_INIT_OWNER, PROJECT_INIT_OWNER];
const UNRESOLVED_NAMES_WARNING: &str = "Keys run names that no plugin defined: ";

/// The built-in keys of the chat screen. A plugin keymap on one of these keys
/// replaces it, and one that names the action moves it to another key.
pub const DEFAULT_KEYS: &[DefaultKey] = &[
    DefaultKey::new(BuiltinAction::Help, KeyCode::Char('h'), CTRL),
    DefaultKey::new(BuiltinAction::Search, KeyCode::Char('f'), CTRL),
    DefaultKey::new(BuiltinAction::FilePicker, KeyCode::Char('s'), CTRL),
    DefaultKey::new(BuiltinAction::PlanEditor, KeyCode::Char('o'), CTRL),
    DefaultKey::new(BuiltinAction::PlanToggle, KeyCode::Char('t'), CTRL).claiming_first(),
    DefaultKey::new(BuiltinAction::Tasks, KeyCode::Char('x'), CTRL),
    DefaultKey::new(BuiltinAction::ModelPicker, KeyCode::Char('m'), CTRL),
    DefaultKey::new(BuiltinAction::ShowAllThinking, KeyCode::Char('s'), ALT),
    DefaultKey::new(BuiltinAction::CollapseAllThinking, KeyCode::Char('h'), ALT),
    DefaultKey::new(BuiltinAction::ToggleMode, KeyCode::Tab, SHIFT),
    DefaultKey::new(BuiltinAction::DeleteWord, KeyCode::Char('w'), CTRL),
    DefaultKey::new(BuiltinAction::KillLine, KeyCode::Char('k'), CTRL),
    DefaultKey::new(BuiltinAction::LineStart, KeyCode::Char('a'), CTRL),
    DefaultKey::new(BuiltinAction::LineEnd, KeyCode::Char('e'), CTRL),
    DefaultKey::new(BuiltinAction::ScrollHalfUp, KeyCode::Char('u'), CTRL),
    DefaultKey::new(BuiltinAction::ScrollHalfDown, KeyCode::Char('d'), CTRL),
    DefaultKey::new(BuiltinAction::ScrollTop, KeyCode::Char('g'), CTRL),
    DefaultKey::new(
        BuiltinAction::ResumeAutoScroll,
        KeyCode::Char('g'),
        CTRL.union(ALT),
    ),
    DefaultKey::new(BuiltinAction::MoveToBackground, KeyCode::Char('b'), CTRL),
    DefaultKey::new(BuiltinAction::PopQueue, KeyCode::Char('q'), CTRL),
    DefaultKey::new(BuiltinAction::EditInput, KeyCode::Char('o'), ALT),
    DefaultKey::new(BuiltinAction::Undo, KeyCode::Char('z'), ALT),
    DefaultKey::new(BuiltinAction::DeferInput, KeyCode::Char('m'), ALT),
    DefaultKey::new(BuiltinAction::PasteImage, KeyCode::Char('v'), CTRL),
    DefaultKey::new(BuiltinAction::CopyPrompt, KeyCode::Char('y'), CTRL),
    DefaultKey::new(
        BuiltinAction::CutPrompt,
        KeyCode::Char('y'),
        CTRL.union(SHIFT),
    ),
];

/// A key as it is compared: see [`canonical_key`].
pub type Chord = (KeyCode, KeyModifiers);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DefaultKey {
    pub action: BuiltinAction,
    pub code: KeyCode,
    pub modifiers: KeyModifiers,
    /// Takes its key before plugin keymaps while the screen wants it, so a
    /// plugin function on the key does not take it away.
    pub claims_first: bool,
}

impl DefaultKey {
    const fn new(action: BuiltinAction, code: KeyCode, modifiers: KeyModifiers) -> Self {
        Self {
            action,
            code,
            modifiers,
            claims_first: false,
        }
    }

    const fn claiming_first(self) -> Self {
        Self {
            claims_first: true,
            ..self
        }
    }

    fn chord(&self) -> Chord {
        canonical_key(self.code, self.modifiers)
    }
}

/// What a keymap does when its key is pressed.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum KeymapRhs {
    #[default]
    Callback,
    Action(BuiltinAction),
    /// Frees the key of its built-in default.
    Released,
}

/// What a pressed key runs, once the plugin keymaps lie over the defaults.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Bound {
    Callback(u64),
    Action(BuiltinAction),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeymapEntry {
    pub key: KeyCode,
    pub modifiers: KeyModifiers,
    pub desc: String,
    pub plugin: Arc<str>,
    pub id: u64,
    pub wakes_agent: bool,
    pub rhs: KeymapRhs,
}

impl KeymapEntry {
    fn chord(&self) -> Chord {
        canonical_key(self.key, self.modifiers)
    }
}

#[derive(Clone, Default)]
pub struct KeymapSnapshot {
    pub entries: Vec<KeymapEntry>,
    pub generation: u64,
}

impl KeymapSnapshot {
    /// What {code} with {modifiers} runs on the chat screen.
    pub fn bound(&self, code: KeyCode, modifiers: KeyModifiers) -> Option<Bound> {
        let chord = canonical_key(code, modifiers);
        match self.entry_on(chord) {
            Some(entry) => match entry.rhs {
                KeymapRhs::Callback => Some(Bound::Callback(entry.id)),
                KeymapRhs::Action(action) => Some(Bound::Action(action)),
                KeymapRhs::Released => None,
            },
            None => DEFAULT_KEYS
                .iter()
                .find(|default| default.chord() == chord && !self.moved(default.action))
                .map(|default| Bound::Action(default.action)),
        }
    }

    /// The key of {action}, or none when it has lost it. A default that
    /// [claims its key first](DefaultKey::claims_first) keeps it under a
    /// plugin function.
    pub fn chord(&self, action: BuiltinAction) -> Option<Chord> {
        if let Some(entry) = self
            .entries
            .iter()
            .find(|entry| entry.rhs == KeymapRhs::Action(action))
        {
            return Some(entry.chord());
        }
        let default = DEFAULT_KEYS
            .iter()
            .find(|default| default.action == action)?;
        let chord = default.chord();
        let kept = match self.entry_on(chord) {
            None => true,
            Some(entry) => default.claims_first && entry.rhs == KeymapRhs::Callback,
        };
        kept.then_some(chord)
    }

    /// Whether {code} with {modifiers} is the key of a default that no longer
    /// has it. Such a key does nothing, rather than what a text field would
    /// do with it.
    pub fn is_released_default(&self, code: KeyCode, modifiers: KeyModifiers) -> bool {
        let chord = canonical_key(code, modifiers);
        DEFAULT_KEYS.iter().any(|default| default.chord() == chord)
            && self.bound(code, modifiers).is_none()
    }

    fn entry_on(&self, chord: Chord) -> Option<&KeymapEntry> {
        self.entries.iter().find(|entry| entry.chord() == chord)
    }

    fn moved(&self, action: BuiltinAction) -> bool {
        self.entries
            .iter()
            .any(|entry| entry.rhs == KeymapRhs::Action(action))
    }
}

/// The name a user reads for a key, such as `Ctrl+Shift+Y` or `Shift+Tab`.
pub fn chord_label((code, modifiers): Chord) -> String {
    let mut label = String::new();
    for (bit, name) in [(CTRL, "Ctrl+"), (ALT, "Alt+"), (SHIFT, "Shift+")] {
        if modifiers.contains(bit) {
            label.push_str(name);
        }
    }
    match code {
        KeyCode::Char(' ') => label.push_str("Space"),
        KeyCode::Char(c) if modifiers == NO_MODIFIERS => label.push(c),
        KeyCode::Char(c) => label.extend(c.to_uppercase()),
        KeyCode::F(n) => label.push_str(&format!("F{n}")),
        KeyCode::Enter => label.push_str("Enter"),
        KeyCode::Esc => label.push_str("Esc"),
        KeyCode::Tab | KeyCode::BackTab => label.push_str("Tab"),
        KeyCode::Backspace => label.push_str("Backspace"),
        KeyCode::Delete => label.push_str("Delete"),
        KeyCode::Insert => label.push_str("Insert"),
        KeyCode::Up => label.push_str("Up"),
        KeyCode::Down => label.push_str("Down"),
        KeyCode::Left => label.push_str("Left"),
        KeyCode::Right => label.push_str("Right"),
        KeyCode::Home => label.push_str("Home"),
        KeyCode::End => label.push_str("End"),
        KeyCode::PageUp => label.push_str("PageUp"),
        KeyCode::PageDown => label.push_str("PageDown"),
        other => label.push_str(&format!("{other:?}")),
    }
    label
}

/// [`normalize_key`], and with control a capital letter is the small one with
/// shift: terminals send Ctrl+Shift+Y as either.
pub fn canonical_key(code: KeyCode, modifiers: KeyModifiers) -> Chord {
    match normalize_key(code, modifiers) {
        (KeyCode::Char(c), modifiers) if modifiers.contains(CTRL) && c.is_uppercase() => {
            let mut lower = c.to_lowercase();
            match (lower.next(), lower.next()) {
                (Some(single), None) => (KeyCode::Char(single), modifiers | SHIFT),
                _ => (KeyCode::Char(c), modifiers),
            }
        }
        chord => chord,
    }
}

#[derive(Clone)]
pub struct KeymapReader(pub(crate) Arc<Published<KeymapSnapshot>>);

impl KeymapReader {
    pub fn empty() -> Self {
        Self(Arc::default())
    }

    pub fn load(&self) -> arc_swap::Guard<Arc<KeymapSnapshot>> {
        self.0.load()
    }

    pub fn load_full(&self) -> Arc<KeymapSnapshot> {
        self.0.load_full()
    }
}

pub(crate) struct KeymapWriter {
    store: Arc<Published<KeymapSnapshot>>,
    generation: AtomicU64,
}

impl KeymapWriter {
    pub fn new() -> (Self, KeymapReader) {
        let inner = Arc::<Published<_>>::default();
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
        self.store.store(KeymapSnapshot {
            entries,
            generation,
        });
    }
}

pub(crate) enum StoredRhs {
    Callback(RegistryKey),
    Action(BuiltinAction),
    /// Runs the function that a plugin defined under this name, which then
    /// leaves the key it came with.
    Named(String),
    Released,
}

impl StoredRhs {
    pub(crate) fn into_callback(self) -> Option<RegistryKey> {
        match self {
            Self::Callback(key) => Some(key),
            Self::Action(_) | Self::Named(_) | Self::Released => None,
        }
    }

    /// Whether binding this to a key takes it from every other key.
    fn moves(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Action(one), Self::Action(other)) => one == other,
            (Self::Named(one), Self::Named(other)) => one == other,
            _ => false,
        }
    }
}

pub(crate) struct StoredKeymap {
    pub id: u64,
    pub key: KeyCode,
    pub modifiers: KeyModifiers,
    pub rhs: StoredRhs,
    pub plugin: Arc<str>,
    pub desc: String,
    pub wakes_agent: bool,
}

impl StoredKeymap {
    fn new((key, modifiers): Chord, rhs: StoredRhs, plugin: Arc<str>, opts: &KeymapOpts) -> Self {
        Self {
            id: NEXT_KEYMAP_ID.fetch_add(1, Ordering::Relaxed),
            key,
            modifiers,
            rhs,
            plugin,
            desc: opts.desc.clone(),
            wakes_agent: opts.wakes_agent,
        }
    }

    fn chord(&self) -> Chord {
        (self.key, self.modifiers)
    }
}

/// A function that a plugin named, so the user can move it by the name. It
/// stays whatever happens to the keys.
pub(crate) struct NamedFunction {
    name: String,
    callback: RegistryKey,
    plugin: Arc<str>,
    desc: String,
    wakes_agent: bool,
}

/// What `init.lua` binds wins over what the bundled plugins bind, which load
/// after it.
fn is_user(plugin: &str) -> bool {
    USER_OWNERS.contains(&plugin)
}

#[derive(Default)]
pub(crate) struct KeymapStore {
    bindings: Vec<StoredKeymap>,
    functions: Vec<NamedFunction>,
}

pub(crate) type PendingKeymapStore = Arc<Mutex<PendingKeymaps>>;

pub(crate) struct PendingKeymaps {
    store: KeymapStore,
    deletions: Vec<Chord>,
}

impl PendingKeymaps {
    pub(crate) fn new() -> Self {
        Self {
            store: KeymapStore::new(),
            deletions: Vec::new(),
        }
    }

    /// A key that this load bound is only unbound. Any other is deleted in
    /// the live store once the load commits, as often as it was here.
    fn del(&mut self, chord: Chord) -> Option<RegistryKey> {
        if let Some(index) = self.store.position(chord) {
            return self.store.bindings.remove(index).rhs.into_callback();
        }
        self.deletions.push(chord);
        None
    }

    pub(crate) fn drain(&mut self) -> (KeymapStore, Vec<Chord>) {
        (
            std::mem::take(&mut self.store),
            std::mem::take(&mut self.deletions),
        )
    }
}

impl KeymapStore {
    pub fn new() -> Self {
        Self::default()
    }

    fn position(&self, chord: Chord) -> Option<usize> {
        self.bindings.iter().position(|b| b.chord() == chord)
    }

    /// Binds a key, in place of what was on it (see [`replaced_by`]). Returns
    /// whether it took the key, and the callbacks that no binding holds any
    /// more.
    pub(crate) fn set(&mut self, binding: StoredKeymap) -> (bool, Vec<RegistryKey>) {
        let Some(replaced) = replaced_by(&self.bindings, &binding) else {
            return (false, binding.rhs.into_callback().into_iter().collect());
        };
        let released = replaced
            .into_iter()
            .rev()
            .filter_map(|index| self.bindings.remove(index).rhs.into_callback())
            .collect();
        self.bindings.push(binding);
        (true, released)
    }

    /// Names {function}, in place of one of the same name.
    pub(crate) fn define(&mut self, function: NamedFunction) -> Option<RegistryKey> {
        let old = self
            .functions
            .iter()
            .position(|old| old.name == function.name)
            .map(|index| self.functions.remove(index));
        if let Some(old) = &old
            && old.plugin != function.plugin
        {
            tracing::warn!(
                name = %function.name,
                plugin = %function.plugin,
                before = %old.plugin,
                "keymap name taken over from another plugin"
            );
        }
        self.functions.push(function);
        old.map(|old| old.callback)
    }

    /// Unbinds a key, see [`Deletion`].
    pub(crate) fn del(&mut self, chord: Chord, plugin: &Arc<str>) -> Option<RegistryKey> {
        match deletion(&self.bindings, chord, plugin) {
            Deletion::Removes(index) => self.bindings.remove(index).rhs.into_callback(),
            Deletion::Keeps => None,
            Deletion::Releases => {
                self.bindings.push(released(chord, plugin));
                None
            }
        }
    }

    fn function(&self, name: &str) -> Option<&NamedFunction> {
        self.functions.iter().find(|function| function.name == name)
    }

    pub(crate) fn into_parts(self) -> (Vec<StoredKeymap>, Vec<NamedFunction>) {
        (self.bindings, self.functions)
    }

    /// Every callback it holds, for a load that failed.
    pub(crate) fn into_callbacks(self) -> Vec<RegistryKey> {
        let bindings = self
            .bindings
            .into_iter()
            .filter_map(|b| b.rhs.into_callback());
        bindings
            .chain(self.functions.into_iter().map(|function| function.callback))
            .collect()
    }

    fn view(&self) -> Keymaps<'_> {
        Keymaps {
            bindings: self.bindings.iter().collect(),
            functions: self.functions.iter().collect(),
        }
    }

    pub fn snapshot_entries(&self) -> Vec<KeymapEntry> {
        self.view().entries()
    }

    pub fn callback_for_id(&self, id: u64) -> Option<&RegistryKey> {
        let binding = self.bindings.iter().find(|b| b.id == id)?;
        match &binding.rhs {
            StoredRhs::Callback(key) => Some(key),
            StoredRhs::Named(name) => self.function(name).map(|function| &function.callback),
            StoredRhs::Action(_) | StoredRhs::Released => None,
        }
    }

    /// The names that keys run and that no plugin defined.
    fn unresolved(&self) -> Vec<&str> {
        let names = self
            .bindings
            .iter()
            .filter_map(|binding| match &binding.rhs {
                StoredRhs::Named(name) => Some(name.as_str()),
                _ => None,
            });
        names.filter(|name| self.function(name).is_none()).collect()
    }
}

/// The indexes in {bindings} that {binding} replaces: what is on its key, and
/// for an action or a name, the key it had before, so it moves. None when it
/// gives way, as a bundled plugin does to what `init.lua` bound.
fn replaced_by<B: Borrow<StoredKeymap>>(
    bindings: &[B],
    binding: &StoredKeymap,
) -> Option<Vec<usize>> {
    let chord = binding.chord();
    let replaced: Vec<usize> = bindings
        .iter()
        .enumerate()
        .filter(|(_, old)| {
            let old = (*old).borrow();
            old.chord() == chord || binding.rhs.moves(&old.rhs)
        })
        .map(|(index, _)| index)
        .collect();
    let gives_way = !is_user(&binding.plugin)
        && replaced
            .iter()
            .any(|index| is_user(&bindings[*index].borrow().plugin));
    (!gives_way).then_some(replaced)
}

/// What `del` does to a key.
enum Deletion {
    /// Unbinds what a plugin bound there, so a default comes back.
    Removes(usize),
    /// A released key stays released, and a bundled plugin does not unbind
    /// what `init.lua` bound.
    Keeps,
    /// A key that no plugin bound loses its default, until the plugin that
    /// deleted it loads again.
    Releases,
}

fn deletion<B: Borrow<StoredKeymap>>(bindings: &[B], chord: Chord, plugin: &str) -> Deletion {
    let Some(index) = bindings.iter().position(|b| b.borrow().chord() == chord) else {
        return Deletion::Releases;
    };
    let old = bindings[index].borrow();
    if matches!(old.rhs, StoredRhs::Released) || (is_user(&old.plugin) && !is_user(plugin)) {
        Deletion::Keeps
    } else {
        Deletion::Removes(index)
    }
}

fn released(chord: Chord, plugin: &Arc<str>) -> StoredKeymap {
    StoredKeymap::new(
        chord,
        StoredRhs::Released,
        Arc::clone(plugin),
        &KeymapOpts::default(),
    )
}

/// The bindings and named functions of a keymap, which may lie over each
/// other while a plugin loads.
struct Keymaps<'a> {
    bindings: Vec<&'a StoredKeymap>,
    functions: Vec<&'a NamedFunction>,
}

impl Keymaps<'_> {
    fn function(&self, name: &str) -> Option<&NamedFunction> {
        self.functions
            .iter()
            .copied()
            .find(|function| function.name == name)
    }

    /// The key of the function named {name}, once a plugin defined it.
    fn chord_named(&self, name: &str) -> Option<Chord> {
        self.function(name)?;
        self.bindings
            .iter()
            .find(|binding| matches!(&binding.rhs, StoredRhs::Named(named) if named == name))
            .map(|binding| binding.chord())
    }

    /// What is published: a key that runs a named function shows as that
    /// function, and one whose name no plugin defined is left out.
    fn entries(&self) -> Vec<KeymapEntry> {
        self.bindings
            .iter()
            .filter_map(|binding| {
                let (rhs, desc, plugin, wakes_agent) = match &binding.rhs {
                    StoredRhs::Callback(_) => (
                        KeymapRhs::Callback,
                        &binding.desc,
                        &binding.plugin,
                        binding.wakes_agent,
                    ),
                    StoredRhs::Action(action) => (
                        KeymapRhs::Action(*action),
                        &binding.desc,
                        &binding.plugin,
                        binding.wakes_agent,
                    ),
                    StoredRhs::Released => (
                        KeymapRhs::Released,
                        &binding.desc,
                        &binding.plugin,
                        binding.wakes_agent,
                    ),
                    StoredRhs::Named(name) => {
                        let function = self.function(name)?;
                        (
                            KeymapRhs::Callback,
                            &function.desc,
                            &function.plugin,
                            function.wakes_agent,
                        )
                    }
                };
                Some(KeymapEntry {
                    key: binding.key,
                    modifiers: binding.modifiers,
                    desc: desc.clone(),
                    plugin: Arc::clone(plugin),
                    id: binding.id,
                    wakes_agent,
                    rhs,
                })
            })
            .collect()
    }

    fn snapshot(&self) -> KeymapSnapshot {
        KeymapSnapshot {
            entries: self.entries(),
            generation: 0,
        }
    }
}

impl PluginRegistry for KeymapStore {
    type Released = Vec<RegistryKey>;

    fn clear_plugin(&mut self, plugin: &str) -> Vec<RegistryKey> {
        let (cleared, kept) = std::mem::take(&mut self.bindings)
            .into_iter()
            .partition::<Vec<_>, _>(|binding| binding.plugin.as_ref() == plugin);
        self.bindings = kept;
        let (gone, functions) = std::mem::take(&mut self.functions)
            .into_iter()
            .partition::<Vec<_>, _>(|function| function.plugin.as_ref() == plugin);
        self.functions = functions;
        cleared
            .into_iter()
            .filter_map(|binding| binding.rhs.into_callback())
            .chain(gone.into_iter().map(|function| function.callback))
            .collect()
    }

    fn settle(lua: &Lua, keys: Vec<RegistryKey>) {
        publish_keymap_snapshot(lua);
        release_keys(lua, keys);
    }
}

/// Warns of the names that keys run and that no plugin defined, once every
/// plugin loaded, as such a name is most likely mistyped.
pub(crate) fn warn_unresolved(lua: &Lua) {
    let Some(store) = lua.app_data_ref::<KeymapStore>() else {
        return;
    };
    let unresolved = store.unresolved().join(", ");
    drop(store);
    if !unresolved.is_empty() {
        let warning = format!("{UNRESOLVED_NAMES_WARNING}{unresolved}");
        warn_host(lua, warning);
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
    name: Option<String>,
    wakes_agent: bool,
}

from_lua_serde!(KeymapOpts);

fn loading(lua: &Lua, plugin: &str) -> bool {
    crate::runtime::loading_plugin_is(lua, plugin)
}

fn parse_action(name: &str) -> Result<BuiltinAction, String> {
    name.parse().map_err(|_| {
        format!(
            "unknown action '{name}' (valid: {})",
            BuiltinAction::VARIANTS.join(", ")
        )
    })
}

/// Calls {f} with the keymap as it is for {plugin}: while it loads, with what
/// it bound so far in place of what it bound before.
fn with_keymaps<R>(
    lua: &Lua,
    pending: &PendingKeymapStore,
    plugin: &Arc<str>,
    f: impl FnOnce(&Keymaps<'_>) -> R,
) -> Option<R> {
    let live = lua.app_data_ref::<KeymapStore>()?;
    if !loading(lua, plugin) {
        return Some(f(&live.view()));
    }
    let pending = pending.lock_unpoisoned();
    let others = |owner: &Arc<str>| owner != plugin;
    let markers: Vec<_> = pending
        .deletions
        .iter()
        .map(|chord| released(*chord, plugin))
        .collect();
    let mut bindings: Vec<&StoredKeymap> =
        live.bindings.iter().filter(|b| others(&b.plugin)).collect();
    for marker in &markers {
        match deletion(&bindings, marker.chord(), plugin) {
            Deletion::Removes(index) => _ = bindings.remove(index),
            Deletion::Keeps => {}
            Deletion::Releases => bindings.push(marker),
        }
    }
    for binding in &pending.store.bindings {
        if let Some(replaced) = replaced_by(&bindings, binding) {
            for index in replaced.into_iter().rev() {
                bindings.remove(index);
            }
            bindings.push(binding);
        }
    }
    let pending_names = |name: &str| pending.store.function(name).is_some();
    let functions = live
        .functions
        .iter()
        .filter(|function| others(&function.plugin) && !pending_names(&function.name))
        .chain(&pending.store.functions)
        .collect();
    Some(f(&Keymaps {
        bindings,
        functions,
    }))
}

fn parse_chord(lhs: &str) -> LuaResult<Chord> {
    let (key, modifiers) = parse_key_notation(lhs).map_err(mlua::Error::runtime)?;
    Ok(canonical_key(key, modifiers))
}

/// Bind a key to a Lua function or to a built-in action, just like
/// `vim.keymap.set`. Only normal mode (`"n"`) is supported right now. If
/// {lhs} is already mapped, the old binding is replaced and a warning is
/// logged. A binding on the key of a built-in default replaces that default.
///
/// With the name of an action of [`makima.ui.action`](#makima-ui-action) as
/// {rhs}, the action moves to {lhs}: the key it had before does nothing
/// anymore, and a text field does not get it either. An action has one key,
/// so binding it again moves it again. The `name` that a plugin gave one of
/// its keymaps works the same way: `makima.keymap.set("n", "<M-j>",
/// "todo_toggle")` moves the todo panel to Alt+J, also from `init.lua`, which
/// loads before the plugin that defines the name. What `init.lua` binds wins
/// over what the bundled plugins bind after it.
///
/// Without control, shift is part of the character it types: `"<S-a>"` is
/// `"A"`, and `"<S-Space>"` is `"<Space>"`. `"<S-1>"` is `"1"`, so bind
/// `"!"` for Shift+1 on a US layout. With alt, only letters work this way:
/// terminals send Alt+Shift+1 as either `"<M-S-1>"` or `"<M-!>"`. With
/// control, `"<C-S-y>"` and `"<C-Y>"` are the same key.
///
/// @param mode string Mode letter. Currently only `"n"` is accepted.
/// @param lhs string Key in Vim notation, e.g. `"<C-t>"`, `"<Space>"`, `"a"`.
/// @param rhs function|string A function, called as `rhs(nil, ctx)` when the key is pressed, or the name of a built-in action.
///   `ctx` is a trusted invocation-scoped LuaCtx, or nil if the host has no
///   agent target. A dormant agent on screen is none, see `wakes_agent`. Resolve the callback's agent with `ctx:agent()`.
///   Later focus changes do not retarget an already resolved context. Retaining
///   the context does not extend its authority beyond the callback.
/// @param opts table? Options:
///   `desc` (string) short description, shown in the keybindings window.
///   `name` (string) names the function as an action: the user can move it to another key by this name, and `makima.keymap.chord` finds its key by it. It may not be the name of a built-in action.
///   `wakes_agent` (boolean) wake a dormant agent on screen before {rhs} runs, so that `ctx` targets it. If waking fails, {rhs} does not run.
/// @return (boolean|nil, string|nil) true, or nil and an error. Returns nil and an error when called from a delegated tool handler.
/// @example
/// makima.keymap.set("n", "<C-t>", function()
///   print("toggle!")
/// end, { desc = "Toggle panel" })
/// -- Copy the prompt with Alt+C. Ctrl+Y then does nothing:
/// makima.keymap.set("n", "<M-c>", "copy_prompt")
#[lua_fn]
fn set(
    lua: &Lua,
    #[ctx] pending: PendingKeymapStore,
    #[ctx] plugin: Arc<str>,
    mode: String,
    lhs: String,
    rhs: mlua::Value,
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
        let chord = parse_chord(&lhs)?;
        let opts = opts.unwrap_or_default();
        if let Some(name) = opts
            .name
            .as_deref()
            .filter(|name| parse_action(name).is_ok())
        {
            return Err(mlua::Error::runtime(format!(
                "keymap name '{name}' is the name of a built-in action"
            )));
        }
        let mut function = None;
        let rhs = match rhs {
            mlua::Value::Function(callback) => {
                let callback = lua.create_registry_value(callback)?;
                match &opts.name {
                    Some(name) => {
                        function = Some(NamedFunction {
                            name: name.clone(),
                            callback,
                            plugin: Arc::clone(&plugin),
                            desc: opts.desc.clone(),
                            wakes_agent: opts.wakes_agent,
                        });
                        StoredRhs::Named(name.clone())
                    }
                    None => StoredRhs::Callback(callback),
                }
            }
            mlua::Value::String(name) => {
                let name = name.to_str()?.to_owned();
                parse_action(&name).map_or(StoredRhs::Named(name), StoredRhs::Action)
            }
            other => {
                return Err(mlua::Error::runtime(format!(
                    "keymap rhs must be a function or an action name, not {}",
                    other.type_name()
                )));
            }
        };
        let binding = StoredKeymap::new(chord, rhs, Arc::clone(&plugin), &opts);
        let bind = |store: &mut KeymapStore| -> (bool, Vec<RegistryKey>) {
            let mut released: Vec<_> = function
                .map(|f| store.define(f))
                .into_iter()
                .flatten()
                .collect();
            let (taken, replaced) = store.set(binding);
            released.extend(replaced);
            (taken, released)
        };
        if loading(lua, &plugin) {
            let mut pending = pending.lock_unpoisoned();
            pending.deletions.retain(|deleted| *deleted != chord);
            let (_, released) = bind(&mut pending.store);
            drop(pending);
            release_keys(lua, released);
        } else {
            let mut store = lua
                .app_data_mut::<KeymapStore>()
                .ok_or_else(|| mlua::Error::runtime("keymap store not initialized"))?;
            let (taken, released) = bind(&mut store);
            drop(store);
            if !taken {
                tracing::warn!(key = %lhs, plugin = %plugin, "keymap gives way to what init.lua bound");
            } else if !released.is_empty() {
                tracing::warn!(key = %lhs, plugin = %plugin, "keymap shadowed by plugin");
            }
            release_keys(lua, released);
            publish_keymap_snapshot(lua);
        }
        Ok(())
    };
    registered()?;
    Ok((Some(true), None))
}

/// Remove the mapping for {lhs} in {mode}. A key that a plugin bound gets
/// its built-in default back, if it has one. A key that no plugin bound
/// loses its default, so `del` twice frees a key of both, and more calls
/// change nothing. The default comes back when the plugin that took it
/// loads again.
///
/// `init.lua` loads before the bundled plugins, so there one `del` already
/// frees a key of both: the default, and what a bundled plugin binds to it
/// later. To take a key from a bundled plugin and keep the default on it,
/// bind the action instead, as `makima.keymap.set("n", "<C-t>",
/// "plan_toggle")`.
///
/// @param mode string Mode letter (reserved for future modes).
/// @param lhs string Key to unmap, in Vim notation.
/// @return (boolean|nil, string|nil) true, or nil and an error. Returns nil and an error when called from a delegated tool handler.
/// @example
/// -- Shift+Tab no longer switches the mode:
/// makima.keymap.del("n", "<S-Tab>")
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
        let chord = parse_chord(&lhs)?;
        let old = if loading(lua, &plugin) {
            pending.lock_unpoisoned().del(chord)
        } else {
            lua.app_data_mut::<KeymapStore>()
                .and_then(|mut store| store.del(chord, &plugin))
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

/// The key that runs {action} now, as a user reads it, such as `"Ctrl+X"`.
/// {action} is the name of a built-in action (see
/// [`makima.ui.action`](#makima-ui-action)) or the `name` a plugin gave its
/// keymap. Use it for hints, so they follow what the user bound.
///
/// @param action string Action name, e.g. `"tasks"`.
/// @return string|nil The key, or nil when nothing runs the action.
/// @example
/// local key = makima.keymap.chord("tasks")
/// if key then
///   print(key .. " to see tasks")
/// end
#[lua_fn]
fn chord(
    lua: &Lua,
    #[ctx] pending: PendingKeymapStore,
    #[ctx] plugin: Arc<str>,
    action: String,
) -> LuaResult<Option<String>> {
    let found = with_keymaps(lua, &pending, &plugin, |keymaps| {
        match parse_action(&action) {
            Ok(action) => keymaps.snapshot().chord(action),
            Err(_) => keymaps.chord_named(&action),
        }
    });
    Ok(found.flatten().map(chord_label))
}

lua_table! {
    /// Key mappings, modeled after `vim.keymap`. If you have written a
    /// Neovim keymap plugin before, this will feel familiar.
    ///
    /// The built-in keys of the chat screen are in the same keymap: a
    /// mapping on one of their keys replaces it, and a mapping to the name of
    /// an action moves that action.
    ///
    /// ```lua
    /// makima.keymap.set("n", "<C-t>", function()
    ///   print("hello")
    /// end, { desc = "Say hello" })
    /// ```
    "makima.keymap" => pub(crate) fn create_keymap_table(pending: PendingKeymapStore, plugin: Arc<str>), DOCS [
        set(pending, plugin), del(pending, plugin), chord(pending, plugin),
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

    const PLUGIN: &str = "plug";
    const OTHER_PLUGIN: &str = "other";
    const COPY_KEY: Chord = (KeyCode::Char('y'), KeyModifiers::CONTROL);
    const MOVED_KEY: Chord = (KeyCode::Char('c'), KeyModifiers::ALT);
    const PLAN_KEY: Chord = (KeyCode::Char('t'), KeyModifiers::CONTROL);
    const FREE_KEY: Chord = (KeyCode::F(5), KeyModifiers::NONE);
    const TODO_NAME: &str = "todo_toggle";

    fn callback(lua: &Lua, chord: Chord, plugin: &str) -> StoredKeymap {
        let function = lua.create_function(|_, ()| Ok(())).unwrap();
        let key = lua.create_registry_value(function).unwrap();
        StoredKeymap::new(
            chord,
            StoredRhs::Callback(key),
            Arc::from(plugin),
            &KeymapOpts::default(),
        )
    }

    fn action(chord: Chord, action: BuiltinAction) -> StoredKeymap {
        StoredKeymap::new(
            chord,
            StoredRhs::Action(action),
            Arc::from(PLUGIN),
            &KeymapOpts::default(),
        )
    }

    fn runs_name(chord: Chord, plugin: &str) -> StoredKeymap {
        StoredKeymap::new(
            chord,
            StoredRhs::Named(TODO_NAME.to_owned()),
            Arc::from(plugin),
            &KeymapOpts::default(),
        )
    }

    /// The todo panel of a bundled plugin on Ctrl+T.
    fn define_todo(lua: &Lua, store: &mut KeymapStore) {
        let function = lua.create_function(|_, ()| Ok(())).unwrap();
        store.define(NamedFunction {
            name: TODO_NAME.to_owned(),
            callback: lua.create_registry_value(function).unwrap(),
            plugin: Arc::from(OTHER_PLUGIN),
            desc: String::new(),
            wakes_agent: false,
        });
        store.set(runs_name(PLAN_KEY, OTHER_PLUGIN));
    }

    fn todo_key(store: &KeymapStore) -> Option<Chord> {
        store.view().chord_named(TODO_NAME)
    }

    fn snapshot(store: &KeymapStore) -> KeymapSnapshot {
        KeymapSnapshot {
            entries: store.snapshot_entries(),
            generation: 0,
        }
    }

    fn bound(store: &KeymapStore, (code, modifiers): Chord) -> Option<Bound> {
        snapshot(store).bound(code, modifiers)
    }

    #[test]
    fn every_action_has_at_most_one_default_key() {
        for (index, default) in DEFAULT_KEYS.iter().enumerate() {
            let later = &DEFAULT_KEYS[index + 1..];
            assert!(
                later.iter().all(|other| other.action != default.action),
                "{:?} has two default keys",
                default.action
            );
            assert!(
                later.iter().all(|other| other.chord() != default.chord()),
                "{} is the default of two actions",
                chord_label(default.chord())
            );
        }
    }

    #[test]
    fn defaults_run_without_plugin_keymaps() {
        let store = KeymapStore::new();
        assert_eq!(
            bound(&store, COPY_KEY),
            Some(Bound::Action(BuiltinAction::CopyPrompt))
        );
        assert_eq!(
            snapshot(&store).chord(BuiltinAction::CopyPrompt),
            Some(COPY_KEY)
        );
    }

    #[test]
    fn callback_on_a_default_key_replaces_the_default() {
        let lua = Lua::new();
        let mut store = KeymapStore::new();
        store.set(callback(&lua, COPY_KEY, PLUGIN));
        let id = store.bindings[0].id;
        assert_eq!(bound(&store, COPY_KEY), Some(Bound::Callback(id)));
        assert_eq!(snapshot(&store).chord(BuiltinAction::CopyPrompt), None);
    }

    #[test]
    fn binding_an_action_moves_it_and_releases_its_default_key() {
        let mut store = KeymapStore::new();
        store.set(action(MOVED_KEY, BuiltinAction::CopyPrompt));
        let snapshot = snapshot(&store);
        assert_eq!(
            bound(&store, MOVED_KEY),
            Some(Bound::Action(BuiltinAction::CopyPrompt))
        );
        assert_eq!(bound(&store, COPY_KEY), None);
        assert!(snapshot.is_released_default(COPY_KEY.0, COPY_KEY.1));
        assert_eq!(snapshot.chord(BuiltinAction::CopyPrompt), Some(MOVED_KEY));
    }

    #[test]
    fn binding_an_action_again_moves_it_again() {
        let mut store = KeymapStore::new();
        store.set(action(MOVED_KEY, BuiltinAction::CutPrompt));
        store.set(action(FREE_KEY, BuiltinAction::CutPrompt));
        assert_eq!(bound(&store, MOVED_KEY), None);
        assert_eq!(
            bound(&store, FREE_KEY),
            Some(Bound::Action(BuiltinAction::CutPrompt))
        );
    }

    #[test]
    fn plan_toggle_keeps_its_key_under_a_callback() {
        let lua = Lua::new();
        let mut store = KeymapStore::new();
        store.set(callback(&lua, PLAN_KEY, PLUGIN));
        assert_eq!(
            snapshot(&store).chord(BuiltinAction::PlanToggle),
            Some(PLAN_KEY)
        );
        store.del(PLAN_KEY, &Arc::from(PLUGIN));
        store.del(PLAN_KEY, &Arc::from(PLUGIN));
        assert_eq!(snapshot(&store).chord(BuiltinAction::PlanToggle), None);
    }

    #[test]
    fn del_gives_the_default_back_and_then_releases_it() {
        let lua = Lua::new();
        let plugin = Arc::from(PLUGIN);
        let mut store = KeymapStore::new();
        store.set(callback(&lua, COPY_KEY, PLUGIN));
        assert!(store.del(COPY_KEY, &plugin).is_some());
        assert_eq!(
            bound(&store, COPY_KEY),
            Some(Bound::Action(BuiltinAction::CopyPrompt))
        );
        assert!(store.del(COPY_KEY, &plugin).is_none());
        assert_eq!(bound(&store, COPY_KEY), None);
        assert!(snapshot(&store).is_released_default(COPY_KEY.0, COPY_KEY.1));
    }

    #[test]
    fn del_on_a_released_default_leaves_it_released() {
        let mut store = KeymapStore::new();
        store.del(COPY_KEY, &Arc::from(PLUGIN));
        store.del(COPY_KEY, &Arc::from(OTHER_PLUGIN));
        store.del(COPY_KEY, &Arc::from(PLUGIN));
        assert_eq!(bound(&store, COPY_KEY), None);
    }

    #[test]
    fn a_keymap_to_a_plugin_name_moves_that_function() {
        let lua = Lua::new();
        let mut store = KeymapStore::new();
        define_todo(&lua, &mut store);
        store.set(runs_name(MOVED_KEY, PLUGIN));
        let moved = store.bindings[0].id;
        assert_eq!(bound(&store, MOVED_KEY), Some(Bound::Callback(moved)));
        assert_eq!(
            bound(&store, PLAN_KEY),
            Some(Bound::Action(BuiltinAction::PlanToggle))
        );
        assert!(store.callback_for_id(moved).is_some());
        assert_eq!(todo_key(&store), Some(MOVED_KEY));
        let entries = store.snapshot_entries();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].plugin.as_ref(), OTHER_PLUGIN);
    }

    #[test]
    fn the_old_key_of_a_moved_function_is_free() {
        let lua = Lua::new();
        let plugin = Arc::from(PLUGIN);
        let mut store = KeymapStore::new();
        define_todo(&lua, &mut store);
        store.set(runs_name(MOVED_KEY, PLUGIN));

        store.set(callback(&lua, PLAN_KEY, PLUGIN));
        store.del(PLAN_KEY, &plugin);
        assert_eq!(todo_key(&store), Some(MOVED_KEY));

        store.set(runs_name(PLAN_KEY, PLUGIN));
        assert_eq!(todo_key(&store), Some(PLAN_KEY));
        assert_eq!(bound(&store, MOVED_KEY), None);
    }

    #[test]
    fn init_lua_wins_over_a_bundled_plugin_that_loads_later() {
        let lua = Lua::new();
        let user = Arc::from(GLOBAL_INIT_OWNER);
        let mut store = KeymapStore::new();
        store.set(StoredKeymap::new(
            FREE_KEY,
            StoredRhs::Action(BuiltinAction::CopyPrompt),
            Arc::clone(&user),
            &KeymapOpts::default(),
        ));
        store.set(runs_name(MOVED_KEY, GLOBAL_INIT_OWNER));
        store.del(COPY_KEY, &user);

        define_todo(&lua, &mut store);
        assert!(!store.set(callback(&lua, FREE_KEY, OTHER_PLUGIN)).0);
        store.del(MOVED_KEY, &Arc::from(OTHER_PLUGIN));

        assert_eq!(
            bound(&store, FREE_KEY),
            Some(Bound::Action(BuiltinAction::CopyPrompt))
        );
        assert_eq!(todo_key(&store), Some(MOVED_KEY));
        assert_eq!(
            bound(&store, PLAN_KEY),
            Some(Bound::Action(BuiltinAction::PlanToggle))
        );
        assert_eq!(bound(&store, COPY_KEY), None);
    }

    #[test]
    fn a_released_default_comes_back_with_its_plugin() {
        let mut store = KeymapStore::new();
        store.del(COPY_KEY, &Arc::from(OTHER_PLUGIN));
        store.clear_plugin(OTHER_PLUGIN);
        assert_eq!(
            bound(&store, COPY_KEY),
            Some(Bound::Action(BuiltinAction::CopyPrompt))
        );
    }

    #[test]
    fn keymap_store_set_and_shadow() {
        let lua = Lua::new();
        let mut store = KeymapStore::new();
        assert!(store.set(callback(&lua, PLAN_KEY, PLUGIN)).1.is_empty());
        let first = store.bindings[0].id;
        assert_eq!(store.set(callback(&lua, PLAN_KEY, OTHER_PLUGIN)).1.len(), 1);
        assert_eq!(store.bindings.len(), 1);
        assert_ne!(store.bindings[0].id, first);
    }

    #[test]
    fn keymap_store_clear_plugin() {
        let lua = Lua::new();
        let mut store = KeymapStore::new();
        store.set(callback(&lua, PLAN_KEY, PLUGIN));
        store.set(callback(&lua, FREE_KEY, OTHER_PLUGIN));
        assert_eq!(store.clear_plugin(PLUGIN).len(), 1);
        assert_eq!(store.bindings.len(), 1);
        assert_eq!(store.bindings[0].plugin.as_ref(), OTHER_PLUGIN);
    }

    #[test_case(KeyCode::Char('Y'), KeyModifiers::CONTROL ; "capital_with_ctrl")]
    #[test_case(KeyCode::Char('Y'), KeyModifiers::CONTROL.union(KeyModifiers::SHIFT) ; "capital_with_ctrl_and_shift")]
    #[test_case(KeyCode::Char('y'), KeyModifiers::CONTROL.union(KeyModifiers::SHIFT) ; "small_with_ctrl_and_shift")]
    fn ctrl_shift_letter_is_one_key(code: KeyCode, modifiers: KeyModifiers) {
        assert_eq!(
            canonical_key(code, modifiers),
            (
                KeyCode::Char('y'),
                KeyModifiers::CONTROL | KeyModifiers::SHIFT
            )
        );
    }

    #[test_case((KeyCode::Char('y'), KeyModifiers::CONTROL), "Ctrl+Y" ; "ctrl_letter")]
    #[test_case((KeyCode::Char('y'), KeyModifiers::CONTROL | KeyModifiers::SHIFT), "Ctrl+Shift+Y" ; "ctrl_shift_letter")]
    #[test_case((KeyCode::Tab, KeyModifiers::SHIFT), "Shift+Tab" ; "shift_tab")]
    #[test_case((KeyCode::Char('g'), KeyModifiers::CONTROL | KeyModifiers::ALT), "Ctrl+Alt+G" ; "ctrl_alt")]
    #[test_case((KeyCode::Char(' '), KeyModifiers::NONE), "Space" ; "space")]
    #[test_case((KeyCode::Char('q'), KeyModifiers::NONE), "q" ; "plain_letter")]
    #[test_case((KeyCode::F(5), KeyModifiers::NONE), "F5" ; "function_key")]
    fn chord_label_cases(chord: Chord, label: &str) {
        assert_eq!(chord_label(chord), label);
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
            rhs: KeymapRhs::Callback,
        }]);

        let snap = reader.load();
        assert_eq!(snap.entries.len(), 1);
        assert_eq!(snap.generation, 1);
    }
}
