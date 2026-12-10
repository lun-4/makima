use std::collections::HashMap;
use std::fmt;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU64, Ordering},
};
use std::time::Duration;

use crossterm::event::KeyEvent;
use mlua::{FromLua, Function, IntoLua, Lua, Result as LuaResult, Value};
use serde::de::value::MapAccessDeserializer;
use serde::de::{self, MapAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize};

use crate::api::keymap::parse_event_key;
use crate::api::time::Timestamp;
use crate::api::util::lua_serde::{from_lua, from_lua_data, table_expected, to_lua};

const ITEMS_TYPE: &str = "open_list_picker items";
const OPTS_TYPE: &str = "open_list_picker options";
const ITEM_EXPECTED: &str = "a string or a {label, ...} table";
const ON_CHANGE_KEY: &str = "on_change";
const ON_TIMEOUT_KEY: &str = "on_timeout";
const CURSOR_MUST_BE_POSITIVE: &str = "open_list_picker: cursor must be >= 1";
const TIMEOUT_MUST_BE_NON_NEGATIVE: &str = "open_list_picker: timeout_ms must be >= 0";

static NEXT_PICKER_ID: AtomicU64 = AtomicU64::new(1);

/// One entry of `makima.ui.open_list_picker`, decoded from the Lua items array.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PickerItemSpec {
    pub label: String,
    pub detail: Option<String>,
    pub section: Option<String>,
    pub section_detail: Option<String>,
    /// Unix-epoch instant, despite the user-facing `age` name. The host
    /// formats it against the current time, so it stays live after open.
    pub age: Option<Duration>,
}

/// Decoded `makima.ui.open_list_picker` options. Indices are 0-based; the
/// delete key is fixed by the host dialog (ctrl+d, old-Lua parity).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PickerConfig {
    pub title: Option<String>,
    pub footer: Option<Vec<(String, String)>>,
    pub cursor: Option<usize>,
    pub submit_keys: Vec<KeyEvent>,
    pub notify_initial: bool,
    pub timeout: Option<Duration>,
}

/// The dialog's outcome, as the waiting Lua call receives it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PickerResult {
    /// The selected item, 0-based index into the original items array.
    Choice(usize),
    /// The item the delete key fired on, 0-based original index.
    Delete(usize),
    /// Dismissed without a choice.
    Close,
}

/// [`PickerResult`] as Lua reads it, with a 1-based `index`.
#[derive(Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum PickerAnswer {
    Choice { index: usize },
    Delete { index: usize },
    Close,
}

impl IntoLua for PickerResult {
    fn into_lua(self, lua: &Lua) -> LuaResult<Value> {
        let answer = match self {
            Self::Choice(index) => PickerAnswer::Choice { index: index + 1 },
            Self::Delete(index) => PickerAnswer::Delete { index: index + 1 },
            Self::Close => PickerAnswer::Close,
        };
        to_lua(lua, &answer)
    }
}

/// Dialog events the host reports back to the Lua thread.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PickerEvent {
    /// The selection moved to `index` (0-based original item index).
    Change { index: usize },
    /// The idle window elapsed.
    Timeout,
    /// The dialog closed; the callback store entry for this id may be dropped.
    Done,
}

/// Original Lua item passed to `on_change`, looked up by 0-based original
/// index into the stored items.
#[derive(Debug)]
pub struct PickerCallbackEntry {
    pub items: Vec<Value>,
    pub on_change: Option<Function>,
    pub on_timeout: Option<Function>,
}

/// Lua-side callbacks per open dialog, keyed by dialog id. Lives in Lua
/// app-data because mlua `Function`s never cross `UiAction`: the host dialog
/// talks to this thread by id, and the dispatch loop invokes the stored
/// callbacks via `run_detached` (the job-callback pattern).
#[derive(Default)]
pub struct PickerCallbacks(Arc<Mutex<HashMap<u64, PickerCallbackEntry>>>);

impl PickerCallbacks {
    pub fn new() -> Self {
        Self::default()
    }

    /// Inserts the callbacks for a new dialog; `id` comes from
    /// [`alloc_picker_id`].
    pub fn insert(&self, id: u64, entry: PickerCallbackEntry) {
        self.0.lock().unwrap().insert(id, entry);
    }

    pub fn remove(&self, id: u64) {
        self.0.lock().unwrap().remove(&id);
    }

    /// The `on_change` callback plus the original item the selection moved
    /// to, for dialog `id`; `index` is 0-based into the original items array
    /// and the returned index is the 1-based Lua form.
    pub fn change_payload(&self, id: u64, index: usize) -> Option<(Function, Value, usize)> {
        let mut map = self.0.lock().unwrap();
        let entry = map.get_mut(&id)?;
        let item = entry.items.get(index)?.clone();
        entry.on_change.clone().map(|func| (func, item, index + 1))
    }

    pub fn timeout_callback(&self, id: u64) -> Option<Function> {
        let mut map = self.0.lock().unwrap();
        map.get_mut(&id)?.on_timeout.clone()
    }
}

/// Next dialog id. Starts at 1 so a bare `0` can mean "no dialog".
pub fn alloc_picker_id() -> u64 {
    NEXT_PICKER_ID.fetch_add(1, Ordering::Relaxed)
}

impl<'de> Deserialize<'de> for PickerItemSpec {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(PickerItemVisitor)
    }
}

struct PickerItemVisitor;

impl<'de> Visitor<'de> for PickerItemVisitor {
    type Value = PickerItemSpec;

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str(ITEM_EXPECTED)
    }

    fn visit_str<E>(self, label: &str) -> Result<PickerItemSpec, E> {
        Ok(PickerItemSpec {
            label: label.to_owned(),
            ..PickerItemSpec::default()
        })
    }

    fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<PickerItemSpec, A::Error> {
        let fields = PickerItemFields::deserialize(MapAccessDeserializer::new(map))?;
        Ok(PickerItemSpec {
            label: fields.label,
            detail: fields.detail,
            section: fields.section,
            section_detail: fields.section_detail,
            age: fields
                .age
                .map(|age| age.since_epoch())
                .transpose()
                .map_err(de::Error::custom)?,
        })
    }
}

/// `{label, detail?, section?, section_detail?, age?}`.
#[derive(Deserialize)]
struct PickerItemFields {
    label: String,
    detail: Option<String>,
    section: Option<String>,
    section_detail: Option<String>,
    age: Option<Timestamp>,
}

/// The `items` argument: plain strings or `{label, ...}` tables. The
/// originals are kept so `on_change` receives the caller's own item.
pub(crate) struct PickerItems {
    pub(crate) originals: Vec<Value>,
    pub(crate) specs: Vec<PickerItemSpec>,
}

impl FromLua for PickerItems {
    fn from_lua(value: Value, lua: &Lua) -> LuaResult<Self> {
        if !value.is_table() {
            return Err(table_expected(&value, ITEMS_TYPE));
        }
        Ok(Self {
            specs: from_lua(value.clone())?,
            originals: Vec::from_lua(value, lua)?,
        })
    }
}

/// The `opts` argument: [`PickerConfig`] plus the dialog callbacks. Key
/// names are validated up front via [`parse_event_key`] so a bad config
/// fails the call, not the dialog.
#[derive(Default)]
pub(crate) struct PickerOpts {
    pub(crate) config: PickerConfig,
    pub(crate) on_change: Option<Function>,
    pub(crate) on_timeout: Option<Function>,
}

#[derive(Deserialize)]
struct PickerOptFields {
    title: Option<String>,
    footer: Option<Vec<(String, String)>>,
    cursor: Option<i64>,
    #[serde(default)]
    submit_keys: Vec<String>,
    #[serde(default)]
    notify_initial: bool,
    timeout_ms: Option<i64>,
}

impl FromLua for PickerOpts {
    fn from_lua(value: Value, _: &Lua) -> LuaResult<Self> {
        let Value::Table(opts) = &value else {
            return Err(table_expected(&value, OPTS_TYPE));
        };
        let on_change = opts.get(ON_CHANGE_KEY)?;
        let on_timeout = opts.get(ON_TIMEOUT_KEY)?;
        let fields: PickerOptFields = from_lua_data(value)?;
        let cursor = match fields.cursor {
            Some(cursor) if cursor >= 1 => Some(cursor as usize - 1),
            Some(_) => return Err(mlua::Error::runtime(CURSOR_MUST_BE_POSITIVE)),
            None => None,
        };
        let submit_keys = fields
            .submit_keys
            .iter()
            .map(|key| parse_event_key(key).map_err(mlua::Error::runtime))
            .collect::<LuaResult<_>>()?;
        let timeout = match fields.timeout_ms {
            Some(ms) if ms > 0 => Some(Duration::from_millis(ms as u64)),
            // Zero means no timeout: a zero-length idle window would re-fire
            // on_timeout on every event-loop turn.
            Some(0) | None => None,
            Some(_) => return Err(mlua::Error::runtime(TIMEOUT_MUST_BE_NON_NEGATIVE)),
        };
        Ok(Self {
            config: PickerConfig {
                title: fields.title,
                footer: fields.footer.filter(|footer| !footer.is_empty()),
                cursor,
                submit_keys,
                notify_initial: fields.notify_initial,
                timeout,
            },
            on_change,
            on_timeout,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crossterm::event::{KeyCode, KeyModifiers};
    use mlua::Lua;
    use test_case::test_case;

    fn decode_items(source: &str) -> LuaResult<PickerItems> {
        let lua = Lua::new();
        PickerItems::from_lua(lua.load(source).eval().unwrap(), &lua)
    }

    fn decode_opts(source: &str) -> LuaResult<PickerOpts> {
        let lua = Lua::new();
        PickerOpts::from_lua(lua.load(source).eval().unwrap(), &lua)
    }

    fn decode_config(source: &str) -> LuaResult<PickerConfig> {
        decode_opts(source).map(|opts| opts.config)
    }

    #[test]
    fn decode_picker_items_string_form() {
        let PickerItems { originals, specs } = decode_items(r#"{ "alpha", "beta" }"#).unwrap();
        assert_eq!(originals.len(), 2);
        assert_eq!(
            specs,
            vec![
                PickerItemSpec {
                    label: "alpha".into(),
                    ..Default::default()
                },
                PickerItemSpec {
                    label: "beta".into(),
                    ..Default::default()
                },
            ]
        );
    }

    #[test]
    fn decode_picker_items_table_form() {
        let PickerItems { specs, .. } = decode_items(
            r#"{ { label = "x", detail = "d", section = "s", section_detail = "sd", age = { secs = 1700000000, nanosecs = 400000000 } }, { label = "y" } }"#,
        )
        .unwrap();
        assert_eq!(
            specs,
            vec![
                PickerItemSpec {
                    label: "x".into(),
                    detail: Some("d".into()),
                    section: Some("s".into()),
                    section_detail: Some("sd".into()),
                    age: Some(Duration::new(1_700_000_000, 400_000_000)),
                },
                PickerItemSpec {
                    label: "y".into(),
                    ..Default::default()
                },
            ]
        );
    }

    #[test_case(r#"{ { label = "x", age = "soon" } }"# ; "non_table_age")]
    #[test_case(r#"{ { label = "x", age = { secs = -1, nanosecs = 0 } } }"# ; "negative_secs")]
    #[test_case(r#"{ { label = "x", age = { secs = 1.5, nanosecs = 0 } } }"# ; "fractional_secs")]
    #[test_case(r#"{ { label = "x", age = { secs = 1, nanosecs = 1000000000 } } }"# ; "nanosecs_out_of_range")]
    #[test_case(r#"{ { label = "x", age = { secs = 1 } } }"# ; "missing_nanosecs")]
    fn picker_rejects_malformed_age(source: &str) {
        assert!(decode_items(source).is_err());
    }

    #[test_case(r#"42"# ; "non_table_items")]
    #[test_case(r#"{ { detail = "d" } }"# ; "missing_label")]
    #[test_case(r#"{ 42 }"# ; "non_string_item")]
    #[test_case(r#"{ { label = 42 } }"# ; "non_string_label")]
    #[test_case(r#"{ { label = "x", detail = 42 } }"# ; "non_string_detail")]
    #[test_case(r#"{ { label = "x", section = 42 } }"# ; "non_string_section")]
    #[test_case(r#"{ { label = "x", section_detail = 42 } }"# ; "non_string_section_detail")]
    fn decode_picker_items_bad_shape_errors(source: &str) {
        assert!(decode_items(source).is_err());
    }

    #[test]
    fn decode_picker_opts_footer_key_label_pairs() {
        let config = decode_config(
            r#"{ footer = { { "Enter", "open" }, { "Ctrl+O", "edit" }, { "Ctrl+D", "delete" } } }"#,
        )
        .unwrap();
        assert_eq!(
            config.footer,
            Some(vec![
                ("Enter".into(), "open".into()),
                ("Ctrl+O".into(), "edit".into()),
                ("Ctrl+D".into(), "delete".into()),
            ])
        );

        assert_eq!(decode_config("{}").unwrap().footer, None);
    }

    #[test_case(1usize, 0usize ; "cursor_one_is_zero_based")]
    #[test_case(3usize, 2usize ; "cursor_three_is_two_based")]
    fn decode_picker_opts_cursor(cursor: usize, expected: usize) {
        assert_eq!(
            decode_config(&format!(r#"{{ cursor = {cursor} }}"#))
                .unwrap()
                .cursor,
            Some(expected)
        );
    }

    #[test_case(0i64 ; "zero_rejected")]
    #[test_case(-1i64 ; "negative_rejected")]
    fn decode_picker_opts_bad_cursor(cursor: i64) {
        assert!(decode_config(&format!(r#"{{ cursor = {cursor} }}"#)).is_err());
    }

    #[test]
    fn decode_picker_opts_submit_keys() {
        let config = decode_config(r#"{ submit_keys = { "ctrl+o", "enter" } }"#).unwrap();
        assert_eq!(
            config.submit_keys,
            vec![
                KeyEvent::new(KeyCode::Char('o'), KeyModifiers::CONTROL),
                KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE),
            ]
        );
    }

    #[test]
    fn decode_picker_opts_bad_submit_key_errors() {
        assert!(decode_config(r#"{ submit_keys = { "ctrl+o", "bogus" } }"#).is_err());
    }

    #[test_case(1234i64, 1234u64 ; "timeout_set")]
    #[test_case(0i64, 0 ; "zero_timeout_disables_the_window")]
    fn decode_picker_opts_timeout(ms: i64, expected_ms: u64) {
        let expected = (expected_ms > 0).then(|| Duration::from_millis(expected_ms));
        assert_eq!(
            decode_config(&format!(r#"{{ timeout_ms = {ms} }}"#))
                .unwrap()
                .timeout,
            expected
        );
    }

    #[test]
    fn decode_picker_opts_negative_timeout_errors() {
        assert!(decode_config(r#"{ timeout_ms = -1 }"#).is_err());
    }

    #[test]
    fn decode_picker_opts_notify_initial_and_title() {
        let config = decode_config(r#"{ title = "Pick", notify_initial = true }"#).unwrap();
        assert_eq!(config.title.as_deref(), Some("Pick"));
        assert!(config.notify_initial);
        assert!(!decode_config("{}").unwrap().notify_initial);
    }

    #[test_case(r#"{ title = 42 }"# ; "number_title")]
    #[test_case(r#"{ title = {} }"# ; "table_title")]
    fn decode_picker_opts_bad_title_errors(source: &str) {
        assert!(decode_config(source).is_err(), "{source} must not decode");
    }

    #[test]
    fn decode_picker_callbacks_only_from_opts() {
        let opts = decode_opts(
            r#"{ on_change = function(item, index) end, on_timeout = function() end }"#,
        )
        .unwrap();
        assert!(opts.on_change.is_some());
        assert!(opts.on_timeout.is_some());
        let opts = decode_opts("{}").unwrap();
        assert!(opts.on_change.is_none() && opts.on_timeout.is_none());
    }
}
