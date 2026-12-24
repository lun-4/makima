use std::fmt;
use std::ops::Not;
use std::sync::Arc;

use makima_agent::types::InlineStyle;
use makima_agent::{SharedBuf, SnapshotLine, SnapshotSpan, SpanStyle};
use makima_lua_macro::{lua_class, lua_fn};
use mlua::{AnyUserData, FromLua, Function, Lua, Result as LuaResult, Value as LuaValue};
use serde::de::value::MapAccessDeserializer;
use serde::de::{self, IgnoredAny, MapAccess, SeqAccess, Unexpected, Visitor};
use serde::ser::SerializeSeq;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use super::blit;
use crate::api::util::lua_serde::{from_lua_serde, to_lua};
use crate::runtime::{TaskHandle, lock_cell};

const BODY_KEY: &str = "body";
const LINE_EXPECTED: &str = "a string or a table of spans";
const SPAN_EXPECTED: &str = "a span {text, style?}";
const STYLE_EXPECTED: &str = "nil, a string name, or a table {fg?, bg?, bold?, ...}";

/// `live_buf` tracks the first buffer a handler creates, the one
/// that gets streamed to the UI during execution.
pub(crate) struct BufferStore {
    buffers: Vec<Arc<SharedBuf>>,
    live_buf: Option<Arc<SharedBuf>>,
    slots: Vec<HandlerSlot>,
}

/// `buf:on(...)` roots a Lua closure from the Rust side, and that closure
/// usually captures its own handle. The Lua GC cannot see this cycle, so
/// each registration is tracked on the task that made it and `clear`
/// (TaskScope drop) breaks the cycle when the task retires.
pub(crate) enum HandlerSlot {
    Click(Arc<SharedBuf>),
    Change(Arc<SharedBuf>),
}

impl HandlerSlot {
    fn clear(&self) {
        match self {
            Self::Click(buf) => buf.clear_click(),
            Self::Change(buf) => buf.clear_on_change(),
        }
    }
}

fn track_slot(lua: &Lua, slot: HandlerSlot) {
    if let Some(h) = lua.app_data_ref::<TaskHandle>() {
        lock_cell(&h).bufs.track(slot);
    }
}

impl BufferStore {
    pub fn new() -> Self {
        Self {
            buffers: Vec::new(),
            live_buf: None,
            slots: Vec::new(),
        }
    }

    pub fn create(&mut self) -> BufHandle {
        let buf = Arc::new(SharedBuf::new());
        self.buffers.push(Arc::clone(&buf));
        BufHandle { buf }
    }

    pub fn create_live(&mut self) -> BufHandle {
        let handle = self.create();
        if self.live_buf.is_none() {
            self.live_buf = Some(Arc::clone(&handle.buf));
        }
        handle
    }

    pub fn track(&mut self, slot: HandlerSlot) {
        self.slots.push(slot);
    }

    pub fn clear(&mut self) {
        for slot in self.slots.drain(..) {
            slot.clear();
        }
        self.buffers.clear();
        self.live_buf = None;
    }

    pub fn live_buf(&self) -> Option<&Arc<SharedBuf>> {
        self.live_buf.as_ref()
    }
}

/// The click handler lives on the `SharedBuf` itself, so every handle
/// wrapping the same buf (clones, replies, restores, foreign wrappers from
/// `on_live_buf`) routes clicks to the one handler the owner registered.
#[derive(Clone)]
pub(crate) struct BufHandle {
    pub buf: Arc<SharedBuf>,
}

impl BufHandle {
    /// Wraps a buf owned by another task, e.g. a child tool's live buf
    /// delivered through `on_live_buf`. Clicks still reach the owner's
    /// handler.
    pub(crate) fn foreign(buf: Arc<SharedBuf>) -> Self {
        Self { buf }
    }

    pub(crate) fn click_fn(&self) -> Option<Function> {
        click_fn(&self.buf)
    }

    fn set_click(&self, f: Function) {
        self.buf.set_click(Arc::new(f));
    }
}

pub(crate) fn click_fn(buf: &SharedBuf) -> Option<Function> {
    let f = buf.click()?.downcast::<Function>().ok()?;
    Some((*f).clone())
}

/// The buf a tool reply or restore return uses as its body: the value
/// itself, or its `body` field.
struct ReplyBuf(Option<Arc<SharedBuf>>);

impl FromLua for ReplyBuf {
    fn from_lua(value: LuaValue, _: &Lua) -> LuaResult<Self> {
        let ud = match value {
            LuaValue::UserData(ud) => ud,
            LuaValue::Table(reply) => match reply.get::<Option<AnyUserData>>(BODY_KEY) {
                Ok(Some(ud)) => ud,
                _ => return Ok(Self(None)),
            },
            _ => return Ok(Self(None)),
        };
        Ok(Self(
            ud.borrow::<BufHandle>()
                .ok()
                .map(|handle| Arc::clone(&handle.buf)),
        ))
    }
}

pub(crate) fn buf_from_reply(lua: &Lua, val: &LuaValue) -> Option<Arc<SharedBuf>> {
    ReplyBuf::from_lua(val.clone(), lua).ok()?.0
}

/// Appends a single line to the end of the buffer. You can pass a
/// plain string for unstyled text, or a table of `{text, style?}` spans
/// for rich content. Style can be a named string like "bold" or
/// "keyword", or an inline table `{fg?, bg?, bold?, italic?, underline?, dim?, strikethrough?, reversed?}`
/// with "#rrggbb" color strings.
///
/// @param line string|table Plain string, or a sequence of spans: `{ {text, style?}, ... }`.
/// @return
/// @example
/// buf:line("plain text")
/// buf:line({ { "ERROR", { fg = "#ff0000", bold = true } }, { " something broke" } })
#[lua_fn]
fn line(_lua: &Lua, this: &BufHandle, line: LuaLine) -> LuaResult<()> {
    this.buf.append(line.0);
    Ok(())
}

/// Appends several lines at once. Each entry uses the same format as
/// `buf:line()`, so you can mix plain strings and styled spans.
///
/// @param lines table Sequence of line values, each the same format accepted by `buf:line`.
/// @return
/// @example
/// buf:lines({
///   "first line",
///   { { "styled ", "bold" }, { "second line" } },
///   "third line",
/// })
#[lua_fn]
fn lines(_lua: &Lua, this: &BufHandle, lines: Vec<LuaLine>) -> LuaResult<()> {
    for LuaLine(line) in lines {
        this.buf.append(line);
    }
    Ok(())
}

/// Replaces every line in the buffer with {lines}. Use this when you
/// want to redraw the whole buffer, for example after the user toggles
/// a view.
///
/// @param lines table Sequence of line values, each the same format accepted by `buf:line`.
/// @return
/// @example
/// buf:set_lines({ "new content", "replaces everything" })
#[lua_fn]
fn set_lines(_lua: &Lua, this: &BufHandle, lines: Vec<LuaLine>) -> LuaResult<()> {
    this.buf
        .set_lines(lines.into_iter().map(|LuaLine(line)| line).collect());
    Ok(())
}

/// Returns how many lines the buffer currently holds.
///
/// @return (integer) Line count.
/// @example
/// if buf:len() == 0 then
///   buf:line("(empty)")
/// end
#[lua_fn]
fn len(_lua: &Lua, this: &BufHandle) -> LuaResult<usize> {
    Ok(this.buf.len())
}

/// Returns all lines in the buffer as a Lua table. Each line is a
/// sequence of `{text, style?}` spans, the same format `buf:line()`
/// accepts. Useful for reading back content, copying it to another
/// buffer, or round-tripping through `set_lines()`.
///
/// @return (table) Sequence of lines.
/// @example
/// local lines = buf:get_lines()
/// buf:set_lines(lines) -- round-trip
#[lua_fn]
fn get_lines(lua: &Lua, this: &BufHandle) -> LuaResult<LuaValue> {
    lines_to_lua(lua, &this.buf.read())
}

/// Registers an event handler on the buffer.
///
/// Supported events:
/// - "click": fires when the user clicks a line. The handler receives
///   a click-event table whose `row` is 1-based, with `row = 0` for clicks
///   on chrome or outside the content. Transcript buffers deliver clicks
///   here; float windows deliver them from `win:recv()` as a `click` event
///   that also carries `col`.
/// - "change": fires synchronously after every mutation (`line`,
///   `lines`, `set_lines`). Must not yield.
///
/// Calling `on()` again for the same event replaces the previous handler.
///
/// @param event string Event name: "click" or "change".
/// @param callback function Handler function. For "click", receives a click-event table. For "change", receives no arguments.
/// @return
/// @example
/// buf:on("click", function(ev)
///   makima.notify("Clicked row " .. ev.row)
/// end)
#[lua_fn]
fn on(lua: &Lua, this: &BufHandle, event: String, callback: Function) -> LuaResult<()> {
    match event.as_str() {
        "click" => {
            this.set_click(callback);
            track_slot(lua, HandlerSlot::Click(Arc::clone(&this.buf)));
            Ok(())
        }
        // Change callbacks fire inline from buf mutations, so they
        // must not yield or mutate this buffer.
        "change" => {
            this.buf.set_on_change(move || {
                if let Err(e) = callback.call::<()>(()) {
                    tracing::warn!(error = %e, "buf change callback failed");
                }
            });
            track_slot(lua, HandlerSlot::Change(Arc::clone(&this.buf)));
            Ok(())
        }
        _ => Err(mlua::Error::runtime(format!("unsupported event: {event}"))),
    }
}

/// Programmatically fires the buffer's click handler with event {ev}.
/// Does nothing if no click handler is registered. Useful for testing
/// or simulating user interaction from code.
///
/// @param ev table Click event table passed to the handler.
/// @return
/// @example
/// buf:click({ row = 1 })
#[lua_fn]
async fn click(_lua: Lua, this: mlua::UserDataRef<BufHandle>, ev: LuaValue) -> LuaResult<()> {
    // Extract the handler before the await: holding the UserDataRef
    // across it would block the handler's own calls back into this buf
    // (mlua `send` borrows are exclusive).
    let f = this.click_fn();
    drop(this);
    match f {
        Some(f) => f.call_async::<()>(ev).await,
        None => Ok(()),
    }
}

/// Replaces the whole buffer with a pixel frame drawn as `"▀"` cells.
/// Each cell's foreground is the top pixel and its background the
/// bottom one, so one text line fits two pixel rows. When {height} is
/// odd the last line leaves its background unset and the terminal
/// default shows through.
///
/// {fb} is a Luau `buffer` of raw pixel bytes in row-major order,
/// top-left origin. Its size must be exactly
/// `width * height * bytes_per_pixel` for the chosen format, otherwise
/// the call throws. A mismatch usually means a wrong width or format,
/// and an early error beats hunting down a garbled frame.
///
/// Formats: "rgb" is the default at 3 bytes per pixel. "rgba" and
/// "bgra" take 4 bytes per pixel and ignore the 4th byte. "bgra" is
/// what a little-endian `uint32` holding `0xRRGGBB` looks like in
/// memory, the layout doomgeneric uses for its framebuffer.
///
/// `char` swaps the `"▀"` glyph for another one column wide string,
/// e.g. `"█"` when only the foreground color should show. The
/// foreground still comes from the top pixel and the background from
/// the bottom one, whatever the glyph.
///
/// @param fb buffer Raw pixel bytes.
/// @param width integer Frame width in pixels, > 0.
/// @param height integer Frame height in pixels, > 0.
/// @param opts table|nil Options: `format` = "rgb"|"rgba"|"bgra", `char` = one column wide string.
/// @return
/// @example
/// local fb = buffer.create(160 * 100 * 3)
/// buffer.writeu8(fb, (y * 160 + x) * 3, 255) -- red channel
/// buf:blit(fb, 160, 100)
/// buf:blit(fb32, 160, 100, { format = "bgra", char = "█" })
#[lua_fn]
fn blit(
    _lua: &Lua,
    this: &BufHandle,
    fb: mlua::Buffer,
    width: u32,
    height: u32,
    opts: Option<BlitOpts>,
) -> LuaResult<()> {
    let BlitOpts { format, cell } = opts.unwrap_or_default();
    let fmt = blit::parse_format(format.as_deref().unwrap_or(blit::DEFAULT_FORMAT))
        .map_err(mlua::Error::external)?;
    let cell = cell.as_deref().unwrap_or(blit::DEFAULT_CELL);
    let lines = blit::render(&fb.to_vec(), width as usize, height as usize, fmt, cell)
        .map_err(mlua::Error::external)?;
    this.buf.set_lines(lines);
    Ok(())
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct BlitOpts {
    format: Option<String>,
    #[serde(rename = "char")]
    cell: Option<String>,
}

from_lua_serde!(BlitOpts);

lua_class! {
    /// A content buffer that holds styled lines of text. Create one with
    /// `makima.ui.buf()` and pass it to `makima.ui.open_win()` to show it in
    /// a floating or split window.
    ///
    /// ```lua
    /// local buf = makima.ui.buf()
    /// buf:line("hello")
    /// buf:line({ { "world", "bold" } })
    /// ```
    "makima.ui.Buf" => BufHandle, DOCS [line, lines, set_lines, len, get_lines, on, click, blit]
}

/// A buffer line as Lua writes it: a plain string, or a sequence of
/// `{text, style?}` spans.
pub(crate) struct LuaLine(pub(crate) SnapshotLine);

from_lua_serde!(LuaLine);

impl<'de> Deserialize<'de> for LuaLine {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(LineVisitor).map(Self)
    }
}

struct LineVisitor;

impl<'de> Visitor<'de> for LineVisitor {
    type Value = SnapshotLine;

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str(LINE_EXPECTED)
    }

    fn visit_str<E>(self, text: &str) -> Result<SnapshotLine, E> {
        Ok(SnapshotLine::plain(text.to_owned()))
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<SnapshotLine, A::Error> {
        let mut spans = Vec::with_capacity(seq.size_hint().unwrap_or_default());
        while let Some(LuaSpan(span)) = seq.next_element()? {
            spans.push(span);
        }
        Ok(SnapshotLine { spans })
    }

    /// mlua reads an empty table as a map.
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<SnapshotLine, A::Error> {
        if map.next_key::<IgnoredAny>()?.is_some() {
            return Err(de::Error::invalid_type(Unexpected::Map, &self));
        }
        Ok(SnapshotLine { spans: Vec::new() })
    }
}

struct LuaSpan(SnapshotSpan);

impl<'de> Deserialize<'de> for LuaSpan {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_seq(SpanVisitor).map(Self)
    }
}

struct SpanVisitor;

impl<'de> Visitor<'de> for SpanVisitor {
    type Value = SnapshotSpan;

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str(SPAN_EXPECTED)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<SnapshotSpan, A::Error> {
        let text = seq
            .next_element()?
            .ok_or_else(|| de::Error::invalid_length(0, &self))?;
        let style = seq
            .next_element::<Option<LuaStyle>>()?
            .flatten()
            .map_or(SpanStyle::Default, |LuaStyle(style)| style);
        Ok(SnapshotSpan { text, style })
    }
}

/// A span style: a theme name, or an inline [`StyleTable`].
pub(super) struct LuaStyle(pub(super) SpanStyle);

impl<'de> Deserialize<'de> for LuaStyle {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(StyleVisitor).map(Self)
    }
}

struct StyleVisitor;

impl<'de> Visitor<'de> for StyleVisitor {
    type Value = SpanStyle;

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str(STYLE_EXPECTED)
    }

    fn visit_str<E>(self, name: &str) -> Result<SpanStyle, E> {
        Ok(SpanStyle::Named(name.to_owned()))
    }

    fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<SpanStyle, A::Error> {
        StyleTable::deserialize(MapAccessDeserializer::new(map))
            .map(|table| SpanStyle::Inline(table.into()))
    }
}

/// `{fg?, bg?, bold?, italic?, underline?, dim?, strikethrough?, reversed?}`
/// with `"#rrggbb"` colors. A color that is not one is dropped; a flag is
/// written only when set.
#[derive(Default, Serialize, Deserialize)]
struct StyleTable {
    fg: Option<String>,
    bg: Option<String>,
    #[serde(default, skip_serializing_if = "Not::not")]
    bold: bool,
    #[serde(default, skip_serializing_if = "Not::not")]
    italic: bool,
    #[serde(default, skip_serializing_if = "Not::not")]
    underline: bool,
    #[serde(default, skip_serializing_if = "Not::not")]
    dim: bool,
    #[serde(default, skip_serializing_if = "Not::not")]
    strikethrough: bool,
    #[serde(default, skip_serializing_if = "Not::not")]
    reversed: bool,
}

impl From<StyleTable> for InlineStyle {
    fn from(table: StyleTable) -> Self {
        Self {
            fg: table.fg.as_deref().and_then(parse_hex_color),
            bg: table.bg.as_deref().and_then(parse_hex_color),
            bold: table.bold,
            italic: table.italic,
            underline: table.underline,
            dim: table.dim,
            strikethrough: table.strikethrough,
            reversed: table.reversed,
        }
    }
}

impl From<&InlineStyle> for StyleTable {
    fn from(style: &InlineStyle) -> Self {
        Self {
            fg: style.fg.map(hex_color),
            bg: style.bg.map(hex_color),
            bold: style.bold,
            italic: style.italic,
            underline: style.underline,
            dim: style.dim,
            strikethrough: style.strikethrough,
            reversed: style.reversed,
        }
    }
}

/// Lines in the shape [`LuaLine`] reads back: `{ { {text, style?}, ... }, ... }`.
struct LinesRef<'a>(&'a [SnapshotLine]);

impl Serialize for LinesRef<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(self.0.iter().map(LineRef))
    }
}

struct LineRef<'a>(&'a SnapshotLine);

impl Serialize for LineRef<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(self.0.spans.iter().map(SpanRef))
    }
}

struct SpanRef<'a>(&'a SnapshotSpan);

impl Serialize for SpanRef<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let SnapshotSpan { text, style } = self.0;
        let styled = !matches!(style, SpanStyle::Default);
        let mut seq = serializer.serialize_seq(Some(1 + usize::from(styled)))?;
        seq.serialize_element(text)?;
        match style {
            SpanStyle::Default => {}
            SpanStyle::Named(name) => seq.serialize_element(name)?,
            SpanStyle::Inline(inline) => seq.serialize_element(&StyleTable::from(inline))?,
        }
        seq.end()
    }
}

pub(crate) fn line_to_lua(lua: &Lua, line: &SnapshotLine) -> LuaResult<LuaValue> {
    to_lua(lua, &LineRef(line))
}

pub(crate) fn lines_to_lua(lua: &Lua, lines: &[SnapshotLine]) -> LuaResult<LuaValue> {
    to_lua(lua, &LinesRef(lines))
}

fn hex_color((r, g, b): (u8, u8, u8)) -> String {
    format!("#{r:02x}{g:02x}{b:02x}")
}

/// `#rrggbb`, in either case.
pub fn parse_hex_color(text: &str) -> Option<(u8, u8, u8)> {
    let digits = text.strip_prefix('#')?;
    if digits.len() != 6 || !digits.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return None;
    }
    let [_, r, g, b] = u32::from_str_radix(digits, 16).ok()?.to_be_bytes();
    Some((r, g, b))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::util::lua_serde::from_lua;
    use test_case::test_case;

    const UNKNOWN_FIELD_MSG: &str = "unknown field `fromat`";

    #[test]
    fn clear_frees_all_buffers() {
        let mut store = BufferStore::new();
        let a = store.create();
        let b = store.create();
        store.clear();
        assert_eq!(Arc::strong_count(&a.buf), 1);
        assert_eq!(Arc::strong_count(&b.buf), 1);
    }

    #[test_case("#ff0000", Some((255, 0, 0))   ; "red")]
    #[test_case("#00ff00", Some((0, 255, 0))    ; "green")]
    #[test_case("#0000ff", Some((0, 0, 255))    ; "blue")]
    #[test_case("#AABBCC", Some((0xAA, 0xBB, 0xCC)) ; "uppercase_hex")]
    #[test_case("ff0000",  None                 ; "missing_hash_prefix")]
    #[test_case("#fff",    None                 ; "short_3_digit_hex")]
    #[test_case("#gggggg", None                 ; "invalid_hex_digits")]
    #[test_case("#ff00",   None                 ; "too_short")]
    #[test_case("#ff000000", None               ; "too_long_8_digits")]
    #[test_case("",        None                 ; "empty_string")]
    #[test_case("#aé€",  None                 ; "six_bytes_that_are_not_six_digits")]
    #[test_case("#+f+f+f", None                 ; "signs_are_no_digits")]
    fn hex_color_parsing(input: &str, expected: Option<(u8, u8, u8)>) {
        assert_eq!(parse_hex_color(input), expected);
    }

    fn test_lua() -> mlua::Lua {
        let lua = mlua::Lua::new();
        lua.set_app_data(BufferStore::new());
        lua
    }

    fn eval(lua: &mlua::Lua, source: &str) -> LuaValue {
        lua.load(format!("return {source}")).eval().unwrap()
    }

    #[test_case(r#""hello world""#, vec![("hello world", SpanStyle::Default)] ; "plain_string")]
    #[test_case(r#"{ { "fn ", "keyword" }, { "main()" } }"#, vec![("fn ", SpanStyle::Named("keyword".into())), ("main()", SpanStyle::Default)] ; "styled_spans")]
    #[test_case("{}", vec![] ; "empty_table")]
    fn parse_line_cases(source: &str, expected: Vec<(&str, SpanStyle)>) {
        let lua = test_lua();
        let LuaLine(line) = from_lua(eval(&lua, source)).unwrap();
        let spans: Vec<(&str, SpanStyle)> = line
            .spans
            .iter()
            .map(|span| (span.text.as_str(), span.style.clone()))
            .collect();
        assert_eq!(spans, expected);
    }

    #[test_case("42" ; "line_from_number")]
    #[test_case("{ true }" ; "span_from_boolean")]
    #[test_case("{ { 42 } }" ; "span_with_number_text")]
    fn parse_line_rejects(source: &str) {
        let lua = test_lua();
        assert!(from_lua::<LuaLine>(eval(&lua, source)).is_err());
    }

    fn bold_dim_style(fg: Option<(u8, u8, u8)>) -> InlineStyle {
        InlineStyle {
            fg,
            bold: true,
            dim: true,
            ..InlineStyle::default()
        }
    }

    #[test_case(r##"{ fg = "#ff8000", bold = true, dim = true }"##, Some(bold_dim_style(Some((255, 128, 0)))) ; "inline_table")]
    #[test_case(r#"{ fg = "not_a_color" }"#, Some(InlineStyle::default()) ; "invalid_hex_color_is_dropped")]
    #[test_case("{}", Some(InlineStyle::default()) ; "empty_table")]
    #[test_case("99", None ; "integer_is_rejected")]
    fn parse_style_cases(source: &str, expected: Option<InlineStyle>) {
        let lua = test_lua();
        let style = from_lua::<LuaStyle>(eval(&lua, source))
            .ok()
            .map(|LuaStyle(style)| style);
        assert_eq!(style, expected.map(SpanStyle::Inline));
    }

    #[test]
    fn buf_handle_line_and_len_via_lua() {
        let lua = test_lua();
        let handle = lua.app_data_mut::<BufferStore>().unwrap().create();
        let buf = Arc::clone(&handle.buf);

        let ud = lua.create_userdata(handle).unwrap();
        lua.globals().set("buf", ud).unwrap();

        lua.load(r#"buf:line("hello")"#).exec().unwrap();
        lua.load(r#"buf:line({ { "styled", "dim" } })"#)
            .exec()
            .unwrap();

        let len: usize = lua.load("return buf:len()").eval().unwrap();
        assert_eq!(len, 2);

        assert_eq!(buf.len(), 2);
    }

    #[test]
    fn buf_handle_lines_adds_multiple() {
        let lua = test_lua();
        let handle = {
            let mut store = lua.app_data_mut::<BufferStore>().unwrap();
            store.create()
        };

        let ud = lua.create_userdata(handle).unwrap();
        lua.globals().set("buf", ud).unwrap();

        lua.load(r#"buf:lines({ "a", "b", "c" })"#).exec().unwrap();
        let len: usize = lua.load("return buf:len()").eval().unwrap();
        assert_eq!(len, 3);
    }

    #[test]
    fn buf_handle_line_with_inline_style_via_lua() {
        let lua = test_lua();
        let handle = lua.app_data_mut::<BufferStore>().unwrap().create();
        let buf = Arc::clone(&handle.buf);

        let ud = lua.create_userdata(handle).unwrap();
        lua.globals().set("buf", ud).unwrap();

        lua.load(r##"buf:line({ { "ERROR", { fg = "#ff0000", bold = true } } })"##)
            .exec()
            .unwrap();

        let snap = buf.take();
        assert_eq!(snap.lines.len(), 1);
        assert_eq!(snap.lines[0].spans[0].text, "ERROR");
        match &snap.lines[0].spans[0].style {
            SpanStyle::Inline(i) => {
                assert_eq!(i.fg, Some((255, 0, 0)));
                assert!(i.bold);
            }
            other => panic!("expected inline style, got {other:?}"),
        }
    }

    #[test]
    fn create_live_second_call_does_not_overwrite_first() {
        let mut store = BufferStore::new();
        let handle1 = store.create_live();
        let handle2 = store.create_live();
        assert!(!Arc::ptr_eq(&handle1.buf, &handle2.buf));
        handle1.buf.append(SnapshotLine { spans: vec![] });
        let live = store.live_buf().unwrap();
        assert_eq!(live.len(), 1);
    }

    #[test]
    fn clear_resets_live_buf() {
        let mut store = BufferStore::new();
        store.create_live();
        assert!(store.live_buf().is_some());
        store.clear();
        assert!(store.live_buf().is_none());
    }

    #[test]
    fn live_buf_reflects_writes_through_handle() {
        let mut store = BufferStore::new();
        let handle = store.create_live();
        handle.buf.append(SnapshotLine {
            spans: vec![SnapshotSpan {
                text: "via arc".into(),
                style: SpanStyle::Default,
            }],
        });
        assert_eq!(handle.buf.len(), 1);
        assert_eq!(store.live_buf().unwrap().len(), 1);
    }

    #[test]
    fn set_lines_replaces_content() {
        let lua = test_lua();
        let handle = {
            let mut store = lua.app_data_mut::<BufferStore>().unwrap();
            store.create()
        };
        let ud = lua.create_userdata(handle).unwrap();
        lua.globals().set("buf", ud).unwrap();

        lua.load(r#"buf:lines({ "a", "b", "c", "d", "e" })"#)
            .exec()
            .unwrap();
        let len: usize = lua.load("return buf:len()").eval().unwrap();
        assert_eq!(len, 5);

        lua.load(r#"buf:set_lines({ "x", "y" })"#).exec().unwrap();
        let len: usize = lua.load("return buf:len()").eval().unwrap();
        assert_eq!(len, 2, "set_lines should replace, not append");
    }

    #[test]
    fn get_lines_round_trips_styles() {
        let lua = test_lua();
        set_buf_global(&lua);

        lua.load(
            r##"
            buf:set_lines({
                "plain",
                { { "named ", "tool" }, { "rest" } },
                { { "inline", { fg = "#ff8000", bg = "#001122", bold = true, dim = true } } },
                {},
            })
            buf:set_lines(buf:get_lines())
            "##,
        )
        .exec()
        .unwrap();

        let ud: mlua::AnyUserData = lua.globals().get("buf").unwrap();
        let lines = ud.borrow::<BufHandle>().unwrap().buf.read();
        assert_eq!(lines.len(), 4);
        assert_eq!(lines[0].spans[0].text, "plain");
        assert_eq!(lines[0].spans[0].style, SpanStyle::Default);
        assert_eq!(lines[1].spans[0].style, SpanStyle::Named("tool".into()));
        assert_eq!(lines[1].spans[1].style, SpanStyle::Default);
        assert_eq!(
            lines[2].spans[0].style,
            SpanStyle::Inline(InlineStyle {
                fg: Some((255, 128, 0)),
                bg: Some((0, 17, 34)),
                bold: true,
                dim: true,
                ..InlineStyle::default()
            })
        );
        assert!(lines[3].spans.is_empty());
    }

    #[test]
    fn buf_on_unsupported_event_errors() {
        let lua = test_lua();
        set_buf_global(&lua);

        let result = lua.load(r#"buf:on("hover", function() end)"#).exec();
        assert!(result.is_err());
        let err = result.unwrap_err().to_string();
        assert!(err.contains("unsupported event"), "got: {err}");
    }

    fn set_buf_global(lua: &mlua::Lua) {
        let handle = {
            let mut store = lua.app_data_mut::<BufferStore>().unwrap();
            store.create()
        };
        let ud = lua.create_userdata(handle).unwrap();
        lua.globals().set("buf", ud).unwrap();
    }

    #[test]
    fn buf_on_click_stores_in_handle_slot_and_replaces() {
        let lua = test_lua();
        set_buf_global(&lua);

        let handle = {
            let ud: mlua::AnyUserData = lua.globals().get("buf").unwrap();
            ud.borrow::<BufHandle>().unwrap().clone()
        };
        assert!(handle.click_fn().is_none());

        lua.load(r#"buf:on("click", function() return 1 end)"#)
            .exec()
            .unwrap();
        let first = handle.click_fn().expect("handler stored in handle slot");

        lua.load(r#"buf:on("click", function() return 2 end)"#)
            .exec()
            .unwrap();
        let second = handle
            .click_fn()
            .expect("second on() replaces, not removes");
        assert_ne!(
            first.call::<i64>(()).unwrap(),
            second.call::<i64>(()).unwrap()
        );
    }

    #[test]
    fn buf_click_invokes_own_handler_and_noops_without_one() {
        let lua = test_lua();
        set_buf_global(&lua);

        smol::block_on(async {
            lua.load(r#"buf:click({ row = 3 })"#)
                .exec_async()
                .await
                .expect("click without handler is a no-op");

            lua.load(
                r#"
                clicked_row = nil
                buf:on("click", function(ev) clicked_row = ev.row end)
                buf:click({ row = 3 })
                "#,
            )
            .exec_async()
            .await
            .unwrap();
        });
        let row: i64 = lua.globals().get("clicked_row").unwrap();
        assert_eq!(row, 3);
    }

    /// A foreign wrapper (the shape `on_live_buf` hands to a batch) must
    /// route clicks to the handler the owning task registered: the click
    /// slot lives on the SharedBuf, not on any one handle.
    #[test]
    fn foreign_handle_shares_click_handler() {
        let lua = test_lua();
        set_buf_global(&lua);
        lua.load(r#"buf:on("click", function(ev) clicked_row = ev.row end)"#)
            .exec()
            .unwrap();

        let buf = lua
            .globals()
            .get::<mlua::AnyUserData>("buf")
            .unwrap()
            .borrow::<BufHandle>()
            .map(|h| Arc::clone(&h.buf))
            .unwrap();
        lua.globals()
            .set(
                "foreign",
                lua.create_userdata(BufHandle::foreign(buf)).unwrap(),
            )
            .unwrap();

        smol::block_on(async {
            lua.load(r#"foreign:click({ row = 7 })"#)
                .exec_async()
                .await
                .unwrap();
        });
        let row: i64 = lua.globals().get("clicked_row").unwrap();
        assert_eq!(row, 7);
    }

    /// A handler must be able to call back into its own buf (every
    /// ToolView toggle does), so the click method may not hold the
    /// userdata borrow across the handler call.
    #[test]
    fn buf_click_handler_can_mutate_own_buf() {
        let lua = test_lua();
        set_buf_global(&lua);

        smol::block_on(async {
            lua.load(
                r#"
                buf:on("click", function() buf:set_lines({ { { "toggled" } } }) end)
                buf:click({ row = 1 })
                "#,
            )
            .exec_async()
            .await
            .expect("handler mutating its own buf must not fail borrow");
        });
        let text: String = lua
            .load(r#"return buf:get_lines()[1][1][1]"#)
            .eval()
            .unwrap();
        assert_eq!(text, "toggled");
    }

    #[test]
    fn blit_replaces_content_with_rendered_frame() {
        let lua = test_lua();
        set_buf_global(&lua);

        lua.load(
            r#"
            buf:set_lines({ "a", "b", "c" })
            local fb = buffer.create(2 * 2 * 3)
            buffer.writeu8(fb, 0, 255)
            buffer.writeu8(fb, 4, 255)
            buffer.writeu8(fb, 8, 255)
            buf:blit(fb, 2, 2)
            "#,
        )
        .exec()
        .unwrap();

        let mut bytes = [0u8; 12];
        (bytes[0], bytes[4], bytes[8]) = (255, 255, 255);
        let fmt = blit::parse_format(blit::DEFAULT_FORMAT).unwrap();
        let expected = blit::render(&bytes, 2, 2, fmt, blit::DEFAULT_CELL).unwrap();
        let ud: mlua::AnyUserData = lua.globals().get("buf").unwrap();
        assert_eq!(*ud.borrow::<BufHandle>().unwrap().buf.read(), expected);
    }

    #[test_case(r#"buf:blit(buffer.create(3), 1, 1, { fromat = "bgra" })"#, UNKNOWN_FIELD_MSG ; "opts_key_typo")]
    #[test_case(r#"buf:blit(buffer.create(3), 1, 1, { format = "argb" })"#, "unknown format" ; "unknown_format")]
    #[test_case(r#"buf:blit(buffer.create(5), 1, 1)"#, "needs exactly 3" ; "wrong_size")]
    fn blit_throws(code: &str, expected: &str) {
        let lua = test_lua();
        set_buf_global(&lua);

        let err = lua.load(code).exec().unwrap_err().to_string();
        assert!(err.contains(expected), "expected {expected:?} in: {err}");
    }

    #[test]
    fn buf_on_change_fires_for_mutations_without_recursion() {
        let lua = test_lua();
        set_buf_global(&lua);

        lua.load(
            r#"
            changes = 0
            buf:on("change", function()
                changes = changes + 1
                -- Mutating the watched buf must not recurse.
                if changes == 1 then buf:line("from-watcher") end
            end)
            buf:line("a")
            buf:lines({ "b", "c" })
            buf:set_lines({ "x" })
            "#,
        )
        .exec()
        .unwrap();

        // line + 2x lines + set_lines = 4; the recursive append was dropped.
        let changes: i64 = lua.globals().get("changes").unwrap();
        assert_eq!(changes, 4);
    }
}
