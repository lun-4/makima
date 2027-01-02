use makima_domain::LockExt;
use std::collections::BTreeMap;
use std::fmt;
use std::fs;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use humantime::format_duration;
use jiff::{Timestamp, tz::TimeZone};
use makima_config::ClockFormat;
use makima_highlight::StyledSegment;
use makima_lua_macro::{lua_fn, lua_table};
use makima_markdown::render::{Line as MarkdownLine, Span as MarkdownSpan, StyleToken};
use makima_protocol::hello::ClientId;
use makima_protocol::ui::Asker;
use mlua::{FromLua, Function, Lua, Result as LuaResult, Table, UserDataRef, Value as LuaValue};
use serde::de::{self, Unexpected, Visitor};
use serde::{Deserialize, Deserializer, Serialize};
use strum::VariantNames;
use unicode_width::{UnicodeWidthChar, UnicodeWidthStr};

use makima_agent::plan_state;
use makima_agent::types::InlineStyle;
use makima_agent::{AgentRef, POST_LEVELS, Post, PostLevel, SnapshotLine, SnapshotSpan, SpanStyle};

use crate::agent_errors::AgentApiError;
use crate::api::agent::{LuaAgent, LuaAgentRef, focused_agent_ref, send_post};
use crate::api::registry::PluginRegistry;
use crate::api::util::command::{
    Anchor, Border, BuiltinAction, Dimension, FloatConfig, FloatConfigPatch, HintEntries,
    HintWriter, Split, TitlePos, UiAction, WinCommand, WinEvent, for_acting_client, ui_send,
};
use crate::api::util::ctx::LuaCtx;
use crate::api::util::lua_serde::{
    from_lua_data, from_lua_serde, into_lua_serde, table_expected, to_lua,
};
use crate::api::util::pair::{Pair, err_pair, try_pair};
use crate::api::util::picker::{
    PickerCallbackEntry, PickerCallbacks, PickerItems, PickerOpts, PickerResult,
};
use crate::api::util::window::{WindowKind, WindowSize};
use crate::docs::{FnDoc, ParamDoc};
pub(crate) mod bar;
pub(crate) mod blit;
pub(crate) mod buf;
pub(crate) mod label;
pub(crate) mod toast;
pub(crate) mod view;
pub(crate) mod win;

use crate::runtime::{
    acting_client, calling_agent, current_managed_turn, in_delegated_tool, pinned_target,
    tool_call_agent, validate_plugin_effect, with_task_bufs,
};
use buf::lines_to_lua;
use label::{set_assistant_label__doc, set_thinking_label__doc};
use toast::{toast__doc, toast__register};
use view::{
    agent_view__doc, agent_view__register, agent_views__doc, agent_views__register,
    session_view__doc, session_view__register, session_views__doc, session_views__register,
};
use win::WinHandle;

const POST_OPTIONS: &[&str] = &[POST_AGENT_KEY, "level"];
const POST_AGENT_KEY: &str = "agent";
const NO_PLAN_FILE_ERR: &str = "this agent has no plan file";
const NO_PLAN_ERR: &str = "write the plan first, this file is missing or empty";
const NOT_SUBMITTED_ERR: &str = "the plan was not submitted, try again";
const POST_OPTS_TYPE: &str = "post options";
const DIMENSION_EXPECTED: &str = "a cell count or a \"N%\" string";
const PERCENT_SUFFIX: char = '%';
const DEFAULT_TERMINAL_SIZE: (u16, u16) = (80, 24);
pub(crate) const UNKNOWN_ANCHOR_ERR: &str = "your plugin shows no bar item with the anchor id";

pub(crate) struct HintStore {
    hints: BTreeMap<Arc<str>, Vec<(String, String)>>,
}

pub(crate) type PendingHintStore = Arc<Mutex<Option<Vec<(String, String)>>>>;

impl HintStore {
    pub fn new() -> Self {
        Self {
            hints: BTreeMap::new(),
        }
    }

    pub fn set(&mut self, plugin: Arc<str>, spans: Vec<(String, String)>) {
        if spans.is_empty() {
            self.hints.remove(&plugin);
        } else {
            self.hints.insert(plugin, spans);
        }
    }

    pub fn snapshot_entries(&self) -> HintEntries {
        self.hints
            .iter()
            .map(|(k, v)| (Arc::clone(k), v.clone()))
            .collect()
    }
}

impl PluginRegistry for HintStore {
    type Released = ();

    fn clear_plugin(&mut self, plugin: &str) {
        self.hints.retain(|k, _| k.as_ref() != plugin);
    }

    fn settle(lua: &Lua, (): ()) {
        publish_hint_snapshot(lua);
    }
}

pub(crate) fn publish_hint_snapshot(lua: &Lua) {
    if let Some(store) = lua.app_data_ref::<HintStore>() {
        let entries = store.snapshot_entries();
        if let Some(writer) = lua.app_data_ref::<HintWriter>() {
            writer.publish(entries);
        }
    }
}

/// `makima.ui.open_win` and `win:set_config` options. `open_win` fills an
/// absent field with its default; `set_config` leaves it unchanged. An
/// unknown `anchor`, `border`, `title_pos` or `split` name reads as the
/// default.
#[derive(Default, Deserialize)]
pub(crate) struct WinOpts {
    kind: Option<WindowKind>,
    content_rows: Option<usize>,
    width: Option<DimensionArg>,
    height: Option<DimensionArg>,
    row: Option<i16>,
    col: Option<i16>,
    anchor: Option<String>,
    border: Option<String>,
    title: Option<String>,
    title_pos: Option<String>,
    footer: Option<Vec<(String, String)>>,
    zindex: Option<u16>,
    cursor_line: Option<bool>,
    reserved_bottom: Option<usize>,
    reserved_top: Option<usize>,
    split: Option<String>,
    order: Option<u16>,
    focus: Option<bool>,
    visible: Option<bool>,
    needs_input: Option<bool>,
    stack: Option<bool>,
    close_on_click_outside: Option<bool>,
}

from_lua_serde!(WinOpts);

/// `makima.ui.action` options.
#[derive(Default, Deserialize)]
pub(crate) struct ActionOpts {
    anchor: Option<String>,
}

from_lua_serde!(ActionOpts);

impl WinOpts {
    fn into_config(self) -> FloatConfig {
        let defaults = FloatConfig::default();
        FloatConfig {
            kind: self.kind,
            content_rows: self.content_rows.unwrap_or(defaults.content_rows),
            width: self
                .width
                .and_then(|DimensionArg(d)| d)
                .unwrap_or(defaults.width),
            height: self
                .height
                .and_then(|DimensionArg(d)| d)
                .unwrap_or(defaults.height),
            row: self.row,
            col: self.col,
            anchor: self
                .anchor
                .as_deref()
                .map(Anchor::parse)
                .unwrap_or_default(),
            border: self
                .border
                .as_deref()
                .map(Border::parse)
                .unwrap_or_default(),
            title: self.title.unwrap_or_default(),
            title_pos: self
                .title_pos
                .as_deref()
                .map(TitlePos::parse)
                .unwrap_or_default(),
            footer: self.footer.unwrap_or_default(),
            zindex: self.zindex.unwrap_or(defaults.zindex),
            cursor_line: self.cursor_line.unwrap_or(defaults.cursor_line),
            reserved_bottom: self.reserved_bottom.unwrap_or(defaults.reserved_bottom),
            reserved_top: self.reserved_top.unwrap_or(defaults.reserved_top),
            split: self.split.as_deref().map(Split::parse).unwrap_or_default(),
            order: self.order.unwrap_or(defaults.order),
            visible: self.visible.unwrap_or(defaults.visible),
            needs_input: self.needs_input.unwrap_or(defaults.needs_input),
            stack: self.stack.unwrap_or(defaults.stack),
            close_on_click_outside: self
                .close_on_click_outside
                .unwrap_or(defaults.close_on_click_outside),
        }
    }

    pub(crate) fn into_patch(self) -> FloatConfigPatch {
        FloatConfigPatch {
            content_rows: self.content_rows,
            width: self.width.and_then(|DimensionArg(d)| d),
            height: self.height.and_then(|DimensionArg(d)| d),
            anchor: self.anchor.as_deref().map(Anchor::parse),
            border: self.border.as_deref().map(Border::parse),
            title: self.title,
            title_pos: self.title_pos.as_deref().map(TitlePos::parse),
            footer: self.footer.filter(|footer| !footer.is_empty()),
            zindex: self.zindex,
            cursor_line: self.cursor_line,
            reserved_bottom: self.reserved_bottom,
            reserved_top: self.reserved_top,
            split: self.split.as_deref().map(Split::parse),
            order: self.order,
            needs_input: self.needs_input,
            ..FloatConfigPatch::default()
        }
    }
}

/// A window dimension: a cell count, or `"N%"` of the terminal. A string
/// that is neither reads as absent.
struct DimensionArg(Option<Dimension>);

impl<'de> Deserialize<'de> for DimensionArg {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(DimensionVisitor).map(Self)
    }
}

struct DimensionVisitor;

impl Visitor<'_> for DimensionVisitor {
    type Value = Option<Dimension>;

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str(DIMENSION_EXPECTED)
    }

    fn visit_i64<E: de::Error>(self, cells: i64) -> Result<Self::Value, E> {
        u16::try_from(cells)
            .map(|cells| Some(Dimension::Abs(cells)))
            .map_err(|_| E::invalid_value(Unexpected::Signed(cells), &self))
    }

    fn visit_u64<E: de::Error>(self, cells: u64) -> Result<Self::Value, E> {
        u16::try_from(cells)
            .map(|cells| Some(Dimension::Abs(cells)))
            .map_err(|_| E::invalid_value(Unexpected::Unsigned(cells), &self))
    }

    fn visit_str<E>(self, text: &str) -> Result<Self::Value, E> {
        Ok(match text.strip_suffix(PERCENT_SUFFIX) {
            Some(percent) => percent.parse().ok().map(Dimension::Percent),
            None => text.parse().ok().map(Dimension::Abs),
        })
    }
}

#[derive(Default, Deserialize)]
struct BufOpts {
    #[serde(default)]
    scratch: bool,
}

from_lua_serde!(BufOpts);

#[derive(Default, Deserialize)]
struct HighlightOpts {
    #[serde(default)]
    independent: bool,
    #[serde(default)]
    prefix: String,
}

from_lua_serde!(HighlightOpts);

#[derive(Serialize)]
struct TerminalSize {
    cols: u16,
    rows: u16,
}

into_lua_serde!(TerminalSize);

#[derive(Serialize)]
struct TruncatedText<'a> {
    head: &'a str,
    tail: &'a str,
}

/// A `set_status_hint` entry: `{key, label?}`.
#[derive(Deserialize)]
struct HintSpan(String, #[serde(default)] String);

from_lua_serde!(HintSpan);

/// `makima.ui.post` options. `post` answers an unknown key or level as
/// `(nil, err)`, so they are kept here rather than raised.
struct PostOpts {
    unknown_key: Option<String>,
    level: Option<String>,
    agent: Option<String>,
}

#[derive(Deserialize)]
struct PostOptFields {
    level: Option<String>,
}

impl FromLua for PostOpts {
    fn from_lua(value: LuaValue, _: &Lua) -> LuaResult<Self> {
        let LuaValue::Table(opts) = &value else {
            return Err(table_expected(&value, POST_OPTS_TYPE));
        };
        for entry in opts.pairs::<LuaValue, LuaValue>() {
            let (key, _) = entry?;
            let known =
                matches!(&key, LuaValue::String(name) if POST_OPTIONS.contains(&&*name.to_str()?));
            if !known {
                return Ok(Self {
                    unknown_key: Some(key.to_string()?),
                    level: None,
                    agent: None,
                });
            }
        }
        let agent = opts
            .get::<Option<UserDataRef<LuaAgent>>>(POST_AGENT_KEY)?
            .map(|agent| agent.identity());
        let PostOptFields { level } = from_lua_data(value)?;
        Ok(Self {
            unknown_key: None,
            level,
            agent,
        })
    }
}

/// Creates a new buffer for building UI content. The first buffer you
/// create in a task becomes the "live" buffer, streamed to the UI while
/// your tool runs. Pass `{ scratch = true }` to opt out: a toast or an
/// interactive prompt raised from inside a tool needs its own window
/// without stealing the live stream.
///
/// @param opts table? Optional. `scratch` (boolean, default false): never claim the live pane.
/// @return (Buf) Buffer handle.
/// @example
/// local buf = makima.ui.buf()
/// buf:line("hello world")
/// local toast = makima.ui.buf({ scratch = true })
/// toast:line("copied!")
#[lua_fn]
fn buf(lua: &Lua, opts: Option<BufOpts>) -> LuaResult<buf::BufHandle> {
    let BufOpts { scratch } = opts.unwrap_or_default();
    Ok(with_task_bufs(lua, |store| {
        if scratch {
            store.create()
        } else {
            store.create_live()
        }
    }))
}

/// Formats a Unix timestamp as local time using the configured clock.
///
/// @param epoch_ms integer Unix timestamp in milliseconds.
/// @param style string? Output style: `time`, `weekday`, or `date`. Defaults to `time`.
/// @return (string) Formatted local time.
#[lua_fn]
fn format_time(lua: &Lua, epoch_ms: u64, style: Option<String>) -> LuaResult<String> {
    let format = lua
        .app_data_ref::<ClockFormat>()
        .map_or(ClockFormat::System, |f| *f);
    let ts = Timestamp::from_second((epoch_ms / 1000) as i64)
        .map_err(|e| mlua::Error::runtime(e.to_string()))?
        .to_zoned(TimeZone::system());
    let clock = if matches!(format, ClockFormat::Hour12) {
        "%-I:%M %p"
    } else {
        "%H:%M"
    };
    let pattern = match style.as_deref() {
        Some("weekday") => format!("%a {clock}"),
        Some("date") => format!("%b %-d, {clock}"),
        _ => clock.to_owned(),
    };
    Ok(ts.strftime(&pattern).to_string())
}

/// Looks up a semantic color from the current theme. Use this to keep
/// your plugin's colors consistent with the rest of the UI.
///
/// @param name string Semantic color name, e.g. "accent" or "background".
/// @return (string|nil) "#rrggbb" hex color, or nil if the name is unknown.
/// @example
/// local accent = makima.ui.theme_color("accent")
/// if accent then
///   buf:line({ { "note", { fg = accent, bold = true } } })
/// end
#[lua_fn]
fn theme_color(lua: &Lua, name: String) -> LuaResult<mlua::Value> {
    let Some((r, g, b)) = makima_highlight::theme_color(&name) else {
        return Ok(mlua::Value::Nil);
    };
    Ok(mlua::Value::String(
        lua.create_string(format!("#{r:02x}{g:02x}{b:02x}"))?,
    ))
}

/// Syntax-highlights a chunk of source code. Returns a table of styled
/// lines that you can feed into a buffer. Each line is a list of
/// `{text, style}` spans where style is a `{fg, bold?, italic?, underline?}` table.
///
/// @param code string Source text to highlight.
/// @param lang string Language identifier, e.g. "rust", "python".
/// @param opts table? Options. Fields:
///   - independent (boolean): highlight each line without cross-line context. Default false.
///   - prefix (string): prepend to the source before highlighting (affects token context). Default "".
/// @return (table) Lines: `{ { {text, style}, ... }, ... }`. Each style is `{fg, bold?, italic?, underline?}`.
/// @example
/// local lines = makima.ui.highlight("fn main() {}", "rust")
/// for _, spans in ipairs(lines) do
///   buf:line(spans)
/// end
#[lua_fn]
async fn highlight(
    lua: Lua,
    code: String,
    lang: String,
    opts: Option<HighlightOpts>,
) -> LuaResult<LuaValue> {
    let HighlightOpts {
        independent,
        prefix,
    } = opts.unwrap_or_default();
    let segments = smol::unblock(move || {
        makima_highlight::pool::run(move || {
            if independent {
                makima_highlight::highlight_lines_independent(&lang, &code)
            } else {
                makima_highlight::highlight_code(&lang, &code, &prefix)
            }
        })
    })
    .await;
    lines_to_lua(&lua, &highlighted_lines(segments))
}

/// Renders Markdown into styled lines ready to display in a buffer.
/// Each span's style is either a named string ("bold", "heading",
/// "inline_code", "link", etc.) or a `{fg, bold?, italic?, underline?}` table
/// for syntax-highlighted code blocks.
///
/// @param text string Markdown source.
/// @param width integer Wrap width in columns.
/// @return (table) Lines: `{ { {text, style}, ... }, ... }`.
/// @example
/// local size = makima.ui.terminal_size()
/// local lines = makima.ui.markdown("# Hello\n\nSome **bold** text.", size.cols)
/// for _, spans in ipairs(lines) do
///   buf:line(spans)
/// end
#[lua_fn]
async fn markdown(lua: Lua, text: String, width: u16) -> LuaResult<LuaValue> {
    let lines = smol::unblock(move || {
        makima_highlight::pool::run(move || makima_markdown::render::render(&text, width))
    })
    .await;
    lines_to_lua(&lua, &markdown_lines(lines))
}

/// Formats a number of seconds into a short, human-friendly string.
/// Useful for displaying elapsed time in status messages.
///
/// @param secs integer Duration in seconds.
/// @return (string) Human-readable duration, e.g. "1m30s".
/// @example
/// makima.ui.humantime(90)   -- "1m30s"
/// makima.ui.humantime(3661) -- "1h1m1s"
#[lua_fn]
fn humantime(_lua: &Lua, secs: u64) -> LuaResult<String> {
    Ok(format_duration(Duration::from_secs(secs))
        .to_string()
        .replace(' ', ""))
}

/// Returns the size of the terminal of whoever uses makima. Handy for sizing
/// floating windows or wrapping text to fit the screen. When several clients
/// show the session, it is the one whose command, key or click runs this, or
/// else the one that was used last. Without any, or for one that does not count
/// in characters, it is 80 by 24. While makima starts and loads its plugins, there
/// is no client yet, so ask when you draw.
///
/// @return (table) `{cols, rows}`, terminal width and height in characters.
/// @example
/// local size = makima.ui.terminal_size()
/// local half_width = math.floor(size.cols / 2)
#[lua_fn]
fn terminal_size(lua: &Lua) -> LuaResult<TerminalSize> {
    let (cols, rows) = screen_size(lua);
    Ok(TerminalSize { cols, rows })
}

/// The screens of the clients of a worker, in columns and rows.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Screens {
    /// Where the user did something last.
    pub(crate) active: Option<ClientId>,
    pub(crate) sizes: Vec<(ClientId, (u16, u16))>,
}

impl Screens {
    fn of(&self, client: Option<ClientId>) -> Option<(u16, u16)> {
        let mut sizes = self.sizes.iter();
        let (_, size) = sizes.find(|(id, _)| Some(*id) == client)?;
        Some(*size)
    }
}

fn screen_size(lua: &Lua) -> (u16, u16) {
    let screens = lua.app_data_ref::<Screens>();
    let screens = screens.as_ref();
    let of = |client| screens.and_then(|screens| screens.of(client));
    of(acting_client(lua))
        .or_else(|| of(screens?.active))
        .or_else(tty_size)
        .unwrap_or(DEFAULT_TERMINAL_SIZE)
}

/// `crossterm::terminal::size` runs `tput cols` and `tput lines` when there is
/// no tty, two process spawns that block the Lua thread on every call in
/// headless and test runs. The ioctl alone gives the same answer whenever a
/// terminal is attached.
#[cfg(unix)]
pub fn tty_size() -> Option<(u16, u16)> {
    crossterm::terminal::window_size()
        .ok()
        .map(|size| (size.columns, size.rows))
}

#[cfg(not(unix))]
pub fn tty_size() -> Option<(u16, u16)> {
    crossterm::terminal::size().ok()
}

/// Returns the display width of a string in terminal cells, matching
/// how `ratatui` measures text.
///
/// @param text string The text to measure.
/// @return (integer) Number of display cells the text occupies.
/// @example
/// local w = makima.ui.display_width("hello")
#[lua_fn]
fn display_width(_lua: &Lua, text: String) -> LuaResult<usize> {
    Ok(text.width())
}

/// Splits a string at a display-cell boundary.
///
/// @param text string The text to split.
/// @param max_width integer Maximum display cells for the head.
/// @return (table) `{head = string, tail = string}`.
/// @example
/// local t = makima.ui.truncate_text("hello world", 5)
/// -- t.head == "hello", t.tail == " world"
#[lua_fn]
fn truncate_text(lua: &Lua, text: String, max_width: usize) -> LuaResult<LuaValue> {
    let head = text_head(&text, max_width);
    to_lua(
        lua,
        &TruncatedText {
            head,
            tail: &text[head.len()..],
        },
    )
}

/// Longest prefix of `s` that fits in `max_width` display columns. Char
/// widths can add up to less than the string's width (an emoji with a
/// presentation selector), so the cut is measured as a string too.
fn text_head(s: &str, max_width: usize) -> &str {
    let mut width = 0;
    let mut head = s;
    for (index, ch) in s.char_indices() {
        width += ch.width().unwrap_or(0);
        if width > max_width {
            head = &s[..index];
            break;
        }
    }
    while head.width() > max_width
        && let Some((last, _)) = head.char_indices().next_back()
    {
        head = &head[..last];
    }
    head
}

/// Sets the terminal emulator's window title. Pass an empty string to
/// clear it.
///
/// The title passes through tmux, GNU screen, and zellij untouched, and
/// control characters are stripped, so model text cannot inject escape
/// sequences into the terminal. On exit makima hands the title back to the
/// shell, on terminals that support the title stack.
///
/// @param title string New window title, e.g. `"● 3/5 tests"`.
/// @return
/// @example
/// makima.ui.set_window_title("makima: " .. session_name)
/// -- Give the title back to the shell:
/// makima.ui.set_window_title("")
#[lua_fn]
fn set_window_title(
    _lua: &Lua,
    #[ctx] tx: flume::Sender<UiAction>,
    title: String,
) -> LuaResult<()> {
    let _ = tx.try_send(UiAction::SetWindowTitle(title));
    Ok(())
}

/// Runs a built-in UI action by name, exactly as its default keybinding
/// would. Handy when a default key never reaches makima because tmux or
/// your terminal grabs it first: bind a new key with `makima.keymap.set`
/// and call this from it.
///
/// Valid names: `"file_picker"`, `"search"`, `"tasks"`, `"help"`,
/// `"plan_toggle"`, `"plan_editor"`, `"plan_submit"`, `"edit_input"`,
/// `"pop_queue"`, `"prev_chat"`, `"next_chat"`, `"model_picker"`,
/// `"show_all_thinking"`, `"collapse_all_thinking"`, `"mode_menu"`,
/// `"thinking_menu"`, `"permission_menu"`, `"resume_auto_scroll"`,
/// `"history_prev"`, `"history_next"`, `"move_to_background"`,
/// `"scroll_half_up"`, `"scroll_half_down"`, `"scroll_top"`,
/// `"defer_input"`, `"toggle_mode"`, `"copy_prompt"`, `"cut_prompt"`,
/// `"delete_word"`, `"kill_line"`, `"line_start"`, `"line_end"`, `"undo"`,
/// `"paste_image"`.
/// The thinking actions affect the focused chat's transcript. The history
/// actions replace the input with the prompt sent before or after the one it
/// shows, like the up and down arrows from the first and last line.
///
/// `copy_prompt` puts the whole prompt on the clipboard, wherever the cursor
/// is. `cut_prompt` does the same and then empties the prompt, but only when
/// the copy worked, so nothing is lost. Both do nothing on an empty prompt.
/// `toggle_mode` switches between the modes, as Shift+Tab does. The editing
/// actions (`delete_word` to `undo`) act on the prompt. `paste_image` puts
/// the image on the clipboard into the prompt, when the model takes images.
///
/// Most actions have a default key. To move one to another key, bind its
/// name with `makima.keymap.set`, and read its key with
/// `makima.keymap.chord`.
///
/// The menu actions open the menu next to `opts.anchor`, one of your
/// `makima.ui.bar` items. When that item is not on screen, or you name
/// none, the menu opens at the bottom left. Pressing the anchor again
/// closes the menu.
///
/// The action runs in the tab of the agent that asked, see [`makima.ui`](#makima-ui).
/// `plan_submit` submits the plan of that agent, also when another chat is in
/// front. From a tool, it returns an error when the agent has no plan yet, or
/// when the submission could not be recorded.
///
/// For slash commands rather than keybound actions, see
/// `makima.api.run_command`.
///
/// @param name string Action name, e.g. `"file_picker"`.
/// @param opts table? Fields:
///   - anchor (string?): the id of one of your bar items.
/// @return (boolean|nil, string|nil) `true` on success, or nil and an error message for an unknown name or anchor.
/// @example
/// -- Open the built-in file picker with Ctrl+Q instead of Ctrl+S:
/// makima.keymap.set("n", "<C-q>", function()
///   makima.ui.action("file_picker")
/// end)
/// -- A bar item that opens the mode menu above itself:
/// makima.ui.bar.set("mode", {
///   bar = "bottom",
///   side = "left",
///   order = 1,
///   content = "mode",
///   on_click = function()
///     makima.ui.action("mode_menu", { anchor = "mode" })
///   end,
/// })
#[lua_fn]
fn action(
    lua: &Lua,
    #[ctx] tx: flume::Sender<UiAction>,
    #[ctx] plugin: Arc<str>,
    name: String,
    opts: Option<ActionOpts>,
) -> LuaResult<Pair<bool>> {
    let action = try_pair!(name.parse::<BuiltinAction>().map_err(|_| format!(
        "unknown action '{name}' (valid: {})",
        BuiltinAction::VARIANTS.join(", ")
    )));
    let anchor = match opts.unwrap_or_default().anchor {
        Some(id) => Some(try_pair!(
            bar::handle_of(lua, &plugin, &id).ok_or_else(|| format!("{UNKNOWN_ANCHOR_ERR} '{id}'"))
        )),
        None => None,
    };
    if action == BuiltinAction::PlanSubmit
        && let Some(agent) = tool_call_agent(lua)
    {
        try_pair!(record_submission(&agent));
    }
    let action = for_acting_client(
        lua,
        UiAction::Builtin {
            asker: asker(lua),
            action,
            anchor,
        },
    );
    try_pair!(ui_send(Some(&tx), action));
    Ok((Some(true), None))
}

fn asker(lua: &Lua) -> Option<Asker> {
    calling_agent(lua).map(|agent| Asker {
        session_id: agent.manager().journal().session_id(),
        agent: agent.id(),
    })
}

/// The frontend warns the user when it cannot show a plan for review, but it
/// does not answer, so a tool would tell the model that its plan was submitted.
fn record_submission(agent: &AgentRef) -> Result<(), String> {
    let config = agent
        .effective_config()
        .map_err(|error| error.to_string())?;
    let path = config
        .as_ref()
        .and_then(|config| config.mode.plan_path())
        .ok_or(NO_PLAN_FILE_ERR)?;
    match fs::read_to_string(path) {
        Ok(plan) if !plan.trim().is_empty() => plan_state::mark_submitted(agent, path, &plan)
            .map_err(|error| format!("{NOT_SUBMITTED_ERR}: {error}")),
        _ => Err(format!("{NO_PLAN_ERR}: {}", path.display())),
    }
}

/// Opens {path} in the user's `$EDITOR` (e.g. vim, nano) and waits for
/// it to close. This suspends the TUI while the editor is running.
/// Returns the editor's exit code so you can check if the user saved.
/// The editor takes the whole terminal, whichever tab is on screen. A
/// relative {path} starts at the working directory of the agent that asked.
///
/// In a session that the ukai daemon runs, the user edits a copy, and the changes
/// are written to {path} when the editor closes. A file over 8 MiB or one that is
/// not UTF-8 text is refused with a notice. If the file changed in the meantime,
/// it stays as it is, and a notice names the file that has the user's text.
///
/// An editor that opens a window of its own may return before the user wrote
/// anything. What is saved in a copy later is still written to {path} while the
/// client runs, but nothing tells the plugin.
///
/// @param path string File to open.
/// @return (integer) Editor exit code, or -1 if no editor opened or the changes could not be saved.
/// @example
/// local code = makima.ui.open_editor("/tmp/scratch.lua")
/// if code == 0 then
///   makima.notify("File saved")
/// end
#[lua_fn]
async fn open_editor(lua: Lua, #[ctx] tx: flume::Sender<UiAction>, path: String) -> LuaResult<i32> {
    if validate_plugin_effect(&lua).is_err() {
        return Ok(-1);
    }
    let target = if in_delegated_tool(&lua) {
        match current_managed_turn(&lua) {
            Some(turn) => {
                if turn.validate_active().is_err() {
                    return Ok(-1);
                }
                match turn.agent_ref() {
                    Ok(target) => Some(target),
                    Err(_) => return Ok(-1),
                }
            }
            None => None,
        }
    } else {
        pinned_target(&lua).map(|target| target.target)
    };
    if let Some(services) = crate::orchestration::services(&lua) {
        let Some(target) = &target else {
            return Ok(-1);
        };
        if target.validate_live().is_err() || services.validate_target(target).is_err() {
            return Ok(-1);
        }
    }
    let (reply_tx, reply_rx) = flume::bounded::<i32>(1);
    if tx
        .try_send(for_acting_client(
            &lua,
            UiAction::OpenEditor {
                target,
                path: PathBuf::from(path),
                reply_tx,
            },
        ))
        .is_err()
    {
        return Ok(-1);
    }
    Ok(reply_rx.recv_async().await.unwrap_or(-1))
}

/// Opens a fuzzy-filtering list picker dialog and blocks until the user
/// decides. Items are ranked by match score with matched characters
/// highlighted, exactly like the built-in pickers. Filter edits keep the
/// current row instead of jumping to the best match.
///
/// The dialog opens in the tab of the agent that asked, see [`makima.ui`](#makima-ui).
///
/// An item's optional `age` field is a timestamp from `makima.time.now` or
/// `makima.time.at`, not an elapsed duration. The host renders it as a live
/// delta (for example `9s` or `4d 7h 23m 9s`) and refreshes it about once
/// per second while the dialog is open. `detail` and `age` can coexist;
/// age follows the detail.
///
/// @param items table List of items: plain strings, or `{ label, detail?, section?, section_detail?, age? }` tables.
/// @param opts table? Options:
///   - title (string): dialog title.
///   - footer (table): key-hint pairs for the footer border. Each entry is `{key, label}`.
///   - cursor (integer): initial 1-based item index. Default 1.
///   - submit_keys (table): extra key names that confirm the selection, in the "ctrl+o" notation; enter always confirms.
///   - notify_initial (boolean): fire `on_change` for the initial item. Default false.
///   - timeout_ms (integer): idle window; when it elapses `on_timeout` fires, and keeps firing while the dialog stays idle. Zero or omitted disables the window.
///   - on_change (function): `on_change(item, index)` with the original item and its 1-based index, fired when the selection moves.
///   - on_timeout (function): `on_timeout()` when the idle window elapses.
/// @return (table) `{ type = "choice", index = n }` with the 1-based index of the chosen item, `{ type = "delete", index = n }` when the user presses Ctrl+D twice on an item (the first press shows the notice "Press Ctrl+D again to delete"), or `{ type = "close" }` when dismissed with Esc or Ctrl+C, or when its tab or the UI goes away.
/// @example
/// local result = makima.ui.open_list_picker({ "alpha", "beta" }, { title = "Pick" })
/// if result.type == "choice" then
///   makima.notify("Picked " .. result.index)
/// end
#[lua_fn]
async fn open_list_picker(
    lua: Lua,
    #[ctx] tx: flume::Sender<UiAction>,
    items: PickerItems,
    opts: Option<PickerOpts>,
) -> LuaResult<PickerResult> {
    let PickerItems { originals, specs } = items;
    let PickerOpts {
        config,
        on_change,
        on_timeout,
    } = opts.unwrap_or_default();
    let id = crate::api::util::picker::alloc_picker_id();
    // The `AppDataRef` guard is `!Send`, so scope it: the call parks on the
    // reply below and only the id must survive into that future.
    {
        let store = lua
            .app_data_ref::<PickerCallbacks>()
            .ok_or_else(|| mlua::Error::runtime("picker callback store unavailable"))?;
        store.insert(
            id,
            PickerCallbackEntry {
                items: originals,
                on_change,
                on_timeout,
            },
        );
    }
    let (reply_tx, reply_rx) = flume::bounded::<PickerResult>(1);
    if tx
        .try_send(for_acting_client(
            &lua,
            UiAction::OpenListPicker {
                asker: asker(&lua),
                id,
                items: specs,
                config,
                reply_tx,
            },
        ))
        .is_err()
    {
        if let Some(store) = lua.app_data_ref::<PickerCallbacks>() {
            store.remove(id);
        }
        return Ok(PickerResult::Close);
    }
    Ok(match reply_rx.recv_async().await {
        Ok(result) => result,
        // The sender was dropped (the UI process is gone) and its `Done`
        // event never arrives, so drain the callback entry here; the
        // caller's close path still runs on the synthesized dismiss.
        Err(_) => {
            if let Some(store) = lua.app_data_ref::<PickerCallbacks>() {
                store.remove(id);
            }
            PickerResult::Close
        }
    })
}

/// Opens a floating or split window that displays the contents of {buf}.
/// Returns a Win handle you can use to receive events, update layout,
/// and close the window when you are done.
///
/// The window opens in the tab of the agent that asked, see [`makima.ui`](#makima-ui).
///
/// A window to browse, pick or read something should name its `kind`. The
/// host then sizes it to its buffer and centers it by the same rule as the
/// built-in windows, also when the buffer or the terminal changes. `width`,
/// `height`, `row`, `col` and `anchor` have no effect on it.
///
/// @param buf Buf Buffer to display.
/// @param opts table Float configuration. Fields:
///   - kind (string?): what the floating window is. "list": rows to browse or pick from, at least 40% and at most 70% of the terminal height, and never shorter than it was since it opened, so typing a filter does not move it. "dialog": anything else, as tall as its content and at most 70%. Both are 65% of the terminal width. Any other name is an error.
///   - content_rows (integer): with `kind`, rows to make room for while the buffer has fewer, for example because it is filled after the window opens. Default 0.
///   - width (integer|string): window width. Integer for absolute columns; "N%" for percent of terminal width. Default "60%".
///   - height (integer|string): window height. Integer for absolute rows; "N%" for percent of terminal height. Default "70%".
///   - row (integer?): row offset from the anchor corner. Negative values move up.
///   - col (integer?): column offset from the anchor corner.
///   - anchor (string): corner the (row, col) offset is relative to. One of "NW" (default), "NE", "SW", "SE".
///   - border (string): border style. One of "rounded" (default), "single", "double", "none".
///   - title (string): text shown in the top border. Default "".
///   - title_pos (string): title alignment. One of "left" (default), "center", "right".
///   - footer (table): key-hint pairs shown in the bottom border. Each entry is {key, label}.
///   - zindex (integer): stacking order. Default 50.
///   - cursor_line (boolean): highlight the focused row. Default false.
///   - reserved_top (integer): how many of the first rows stay at the top while the others scroll. Default 0.
///   - reserved_bottom (integer): how many of the last rows stay at the bottom while the others scroll. In a window too short for all reserved rows, one row is left to scroll, the bottom goes before the top, and of a part that is cut the last rows stay. Default 0.
///   - split (string): dock the window to an edge instead of floating. One of "above", "below", "left", "right", "panel", or "" (floating, default).
///   - order (integer): paint order among split windows at the same edge. Default 50.
///   - focus (boolean): whether the window takes keyboard focus on open. Default true.
///   - visible (boolean): whether the window is initially visible. Default true.
///   - needs_input (boolean): whether the window means the session needs user input. Default false.
///   - close_on_click_outside (boolean): close the focused floating window when the user clicks outside it. Your loop gets a `close` event. Default false.
/// @return (Win) Window handle.
/// @example
/// local buf = makima.ui.buf()
/// buf:line("Pick an option:")
/// local win = makima.ui.open_win(buf, {
///   title = "Menu",
///   kind = "list",
///   cursor_line = true,
///   footer = { { "q", "quit" }, { "Enter", "select" } },
/// })
#[lua_fn]
fn open_win(
    lua: &Lua,
    #[ctx] tx: flume::Sender<UiAction>,
    buf: mlua::AnyUserData,
    opts: WinOpts,
) -> LuaResult<WinHandle> {
    let buf_handle = buf.borrow::<buf::BufHandle>()?;
    let focus = opts.focus.unwrap_or(true);
    let config = opts.into_config();
    let visible = config.visible;

    let (term_cols, term_rows) = screen_size(lua);
    let (width, height) = match config.kind {
        Some(kind) => WindowSize::new(kind).fit(
            term_cols,
            term_rows,
            config.content_height(buf_handle.buf.len()),
        ),
        None => (
            config.width.resolve(term_cols),
            config.height.resolve(term_rows),
        ),
    };
    let border = config.border.thickness();

    // Unbounded on both sides: a full channel would silently drop keys or,
    // worse, a Close command, leaving a zombie modal. Producers are human- or
    // plugin-rate and both ends are drained every tick, so growth is bounded
    // in practice.
    let (event_tx, event_rx) = flume::unbounded::<WinEvent>();
    let (cmd_tx, cmd_rx) = flume::unbounded::<WinCommand>();

    let _ = tx.try_send(for_acting_client(
        lua,
        UiAction::OpenWin {
            asker: asker(lua),
            buf: buf_handle.buf.clone(),
            config,
            focus,
            event_tx,
            cmd_rx,
        },
    ));

    Ok(WinHandle::new(
        event_rx,
        cmd_tx,
        width.saturating_sub(border),
        height.saturating_sub(border),
        visible,
    ))
}

#[allow(non_upper_case_globals)]
pub(crate) const set_status_hint__doc: FnDoc = FnDoc {
    name: "set_status_hint",
    args: "{spans}",
    desc: "Shows key hints in the input box's hint row for your plugin. Each hint is a {key, label} pair. Pass nil to clear your plugin's hints. Only your own hints are affected, other plugins keep theirs.",
    params: &[ParamDoc {
        name: "{spans}",
        ty: "table|nil",
        desc: "Sequence of {key, label} pairs, e.g. `{{\"q\", \"quit\"}, {\"j\", \"down\"}}`. Pass nil to remove the plugin's hints.",
    }],
    returns: "",
    guard: None,
    example: "makima.ui.set_status_hint({ {\"q\", \"quit\"}, {\"j\", \"down\"} })\n-- later, clear them:\nmakima.ui.set_status_hint(nil)",
};

/// Resolve the agent that has UI focus now. Later focus changes do not
/// retarget the returned reference. Pass it to `makima.agent.get(ctx, ref)` for
/// control; this call grants no authority. Delegated tool handlers cannot read
/// UI focus.
///
/// @return (AgentRef?, string?) Visibility-only reference, or nil and an error when no agent has focus.
/// @example
/// local focused, err = makima.ui.focused_agent()
/// if focused then
///   local agent = assert(makima.agent.get(ctx, focused))
///   local model = assert(agent:config(ctx)).model
/// end
#[lua_fn]
fn focused_agent(lua: &Lua) -> LuaResult<Pair<LuaAgentRef>> {
    Ok((Some(try_pair!(focused_agent_ref(lua))), None))
}

/// Switches the focused session to {agent}'s chat, closing the task switcher
/// if it is open. The user sees a warning when the session shows no chat for
/// that agent.
///
/// @param agent AgentRef The agent, from `agent:ref()` or an entry of `agent_views`.
/// @return (boolean|nil, string|nil) `true` once asked, or nil and an error.
/// @example
/// for _, entry in ipairs(makima.ui.agent_views() or {}) do
///   if entry.view.status == "streaming" then
///     makima.ui.focus_agent(entry.agent)
///     break
///   end
/// end
#[lua_fn]
fn focus_agent(
    lua: &Lua,
    #[ctx] tx: flume::Sender<UiAction>,
    agent: UserDataRef<LuaAgentRef>,
) -> LuaResult<Pair<bool>> {
    let action = for_acting_client(lua, UiAction::FocusAgent(agent.agent_id()));
    try_pair!(ui_send(Some(&tx), action));
    Ok((Some(true), None))
}

/// Show {text} as a row in the chat of the agent {ctx} is pinned to. A post
/// is for the user only: it never reaches the model, and later focus changes
/// do not move it. It is saved with the session and comes back on restore.
/// Trusted commands, keymaps and callbacks can post; delegated tool handlers
/// cannot, since their tool row already speaks for them.
///
/// `makima.agent.spawn` posts a row for each child it shows; see its `show`
/// option.
///
/// @param ctx LuaCtx Trusted invocation context.
/// @param text string Row text. Must not be blank.
/// @param opts table? Optional fields:
///   `level` (string?) - "info" (default), "warn" or "error".
///   `agent` (Agent?) - a child spawned from Lua that the post is about. The row
///     is underlined; clicking it opens the child's chat. If no unique chat is
///     available, a status message explains why it cannot open. Keeps that child's
///     transcript when this post survives a rewind.
/// Any other option key is an error.
/// @return (boolean?, string?) True once sent, or nil and an error.
/// @example
/// local ok, err = makima.ui.post(ctx, "review found 3 issues", {
///   level = "warn",
///   agent = reviewer,
/// })
#[lua_fn]
fn post(
    lua: &Lua,
    ctx: UserDataRef<LuaCtx>,
    text: String,
    opts: Option<PostOpts>,
) -> LuaResult<Pair<bool>> {
    let target = try_pair!(ctx.trusted(lua));
    if text.trim().is_empty() {
        return Ok(err_pair(AgentApiError::BlankPost));
    }
    let mut post = Post {
        text,
        level: PostLevel::default(),
        agent: None,
    };
    if let Some(opts) = opts {
        if let Some(key) = opts.unknown_key {
            return Ok(err_pair(format!(
                "{}: {key}",
                AgentApiError::UnknownPostOption
            )));
        }
        if let Some(level) = opts.level {
            post.level = try_pair!(PostLevel::parse(&level).ok_or_else(|| format!(
                "{} '{level}', expected one of: {}",
                AgentApiError::UnknownPostLevel,
                POST_LEVELS.join(", ")
            )));
        }
        post.agent = opts.agent;
    }
    try_pair!(send_post(lua, target, post));
    Ok((Some(true), None))
}

lua_table! {
    /// Functions for building interactive UI. Create buffers to hold
    /// content, open floating or split windows to display them, highlight
    /// code, render markdown, and show status hints.
    ///
    /// `open_win`, `open_list_picker` and `action` act in the tab of the agent
    /// that the calling code runs for:
    ///
    /// - the agent that made the call, for a tool handler, its `start` callback,
    ///   and the slot layers and pre-tool-call hook around it
    /// - the agent of the chat in front, if it is awake, for a command and a keymap
    /// - the agent of its `ctx`, for an event or state callback and a compaction
    ///   strategy
    /// - the same agent, for what these start with `makima.async.run`, for the
    ///   `makima.set_notify_handler` handler that takes their notice, and for an
    ///   event that a tool fires with `makima.api.exec_autocmds`
    ///
    /// If another tab is on screen, what opens waits in its own tab. A window that
    /// opens with the focus, or a list, marks that tab as needing input. If the
    /// tab is closed or replaced first, nothing opens: `win:recv()` returns a
    /// `close` event, `open_list_picker` returns `{ type = "close" }`, and `action`
    /// still returns `true`.
    ///
    /// All other code acts in the tab on screen, such as a timer, a
    /// `makima.defer_fn` callback, the `restore` of a tool, a click, the callback
    /// of a list picker or toast, and an event without `ctx`, also one that a
    /// plugin fires outside a tool.
    ///
    /// ```lua
    /// local buf = makima.ui.buf()
    /// buf:line("hello from my plugin!")
    /// local win = makima.ui.open_win(buf, { title = "Greeting", width = "50%", height = 5 })
    /// ```
    extend "makima.ui" => pub(crate) fn add_ui_fns(plugin: Arc<str>), DOCS [
        buf, theme_color, format_time, highlight, markdown, humantime, terminal_size,
        display_width, truncate_text, focused_agent, post, toast(plugin),
        agent_view, agent_views, session_view, session_views,
        manual action, manual focus_agent, manual open_editor, manual open_list_picker, manual open_win,
        manual set_status_hint,
        manual set_window_title, manual set_assistant_label, manual set_thinking_label,
    ]
}

pub(crate) fn create_ui_table(
    lua: &Lua,
    ui_action_tx: Option<flume::Sender<UiAction>>,
    plugin: Arc<str>,
    pending_hint: Option<crate::api::ui::PendingHintStore>,
) -> LuaResult<Table> {
    let t = lua.create_table()?;
    add_ui_fns(&t, lua, Arc::clone(&plugin))?;
    t.set("bar", bar::create_bar_table(lua, Arc::clone(&plugin))?)?;

    if let Some(tx) = ui_action_tx {
        set_window_title__register(&t, lua, tx.clone())?;
        action__register(&t, lua, tx.clone(), Arc::clone(&plugin))?;
        focus_agent__register(&t, lua, tx.clone())?;
        open_editor__register(&t, lua, tx.clone())?;
        open_list_picker__register(&t, lua, tx.clone())?;
        open_win__register(&t, lua, tx)?;
    }

    let pending = pending_hint;
    for (name, kind) in [
        ("set_assistant_label", label::MessageLabel::Assistant),
        ("set_thinking_label", label::MessageLabel::Thinking),
    ] {
        let p = Arc::clone(&plugin);
        t.set(
            name,
            lua.create_function(move |lua, func: Option<Function>| {
                label::set_policy(lua, kind, &p, func)
            })?,
        )?;
    }

    let p = Arc::clone(&plugin);
    t.set(
        "set_status_hint",
        lua.create_function(move |lua, spans: Option<Vec<HintSpan>>| {
            let spans: Option<Vec<(String, String)>> = spans.map(|spans| {
                spans
                    .into_iter()
                    .map(|HintSpan(key, label)| (key, label))
                    .collect()
            });
            if crate::runtime::loading_plugin_is(lua, &p)
                && let Some(pending) = &pending
            {
                *pending.lock_unpoisoned() = spans;
                return Ok(());
            }
            if let Some(mut store) = lua.app_data_mut::<HintStore>() {
                match spans {
                    Some(spans) => store.set(Arc::clone(&p), spans),
                    None => store.clear_plugin(&p),
                }
            }
            publish_hint_snapshot(lua);
            Ok(())
        })?,
    )?;

    Ok(t)
}

fn highlighted_lines(lines: Vec<Vec<StyledSegment>>) -> Vec<SnapshotLine> {
    lines
        .into_iter()
        .map(|segments| SnapshotLine {
            spans: segments
                .into_iter()
                .map(|segment| SnapshotSpan {
                    style: SpanStyle::Inline(InlineStyle {
                        fg: Some(segment.fg),
                        bold: segment.bold,
                        italic: segment.italic,
                        underline: segment.underline,
                        ..InlineStyle::default()
                    }),
                    text: segment.text,
                })
                .collect(),
        })
        .collect()
}

/// Most spans become a named style string. `Highlight` tokens carry their
/// own rgb, so they become an inline `{fg, bold, italic, underline}` table.
///
/// No wildcard arm on `StyleToken`: adding a variant is a compile error
/// here, so we can't forget to map it.
fn markdown_style(span: &MarkdownSpan) -> SpanStyle {
    let name = match &span.style {
        StyleToken::Text => emphasis_style_name(span.emphasis),
        StyleToken::InlineCode => "inline_code",
        StyleToken::Highlight {
            fg,
            bold,
            italic,
            underline,
        } => {
            return SpanStyle::Inline(InlineStyle {
                fg: Some(*fg),
                bold: *bold,
                italic: *italic,
                underline: *underline,
                ..InlineStyle::default()
            });
        }
        StyleToken::CodeBar => "code_gutter",
        StyleToken::QuoteBar => "quote_bar",
        StyleToken::Heading => "heading",
        StyleToken::Link => "link",
        StyleToken::LinkTarget => "link_target",
        StyleToken::ListMarker => "list_marker",
        StyleToken::TableBorder => "table_border",
        StyleToken::HorizontalRule => "horizontal_rule",
    };
    SpanStyle::Named(name.to_owned())
}

/// Flatten `Emphasis` to a single named style. Strike wins over bold/italic
/// (the Lua theme has no combined slot). Underline only appears in
/// `Highlight` tokens, not here.
fn emphasis_style_name(e: makima_markdown::Emphasis) -> &'static str {
    if e.strike {
        "strikethrough"
    } else if e.bold && e.italic {
        "bold_italic"
    } else if e.bold {
        "bold"
    } else if e.italic {
        "italic"
    } else {
        ""
    }
}

fn markdown_lines(lines: Vec<MarkdownLine>) -> Vec<SnapshotLine> {
    lines
        .into_iter()
        .map(|line| SnapshotLine {
            spans: line
                .spans
                .into_iter()
                .map(|span| SnapshotSpan {
                    style: markdown_style(&span),
                    text: span.text,
                })
                .collect(),
        })
        .collect()
}

#[cfg(test)]
mod tests;
