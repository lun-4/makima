use std::collections::VecDeque;
use std::fmt;
use std::time::{Duration, Instant};

use mlua::{Lua, Result as LuaResult, Table, Value};
use serde::de::value::MapAccessDeserializer;
use serde::de::{self, MapAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize};

use crate::api::util::lua_serde::{from_lua, to_lua};
use crate::docs::FnDoc;

/// Max time the UI waits for a splash frame from the host. The pull is
/// best-effort: a dead or bogged-down renderer never freezes a frame. It
/// blocks at most this long only when the host is slow (a fast host replies
/// immediately), so a generous value keeps a load-starved Lua host from
/// failing a frame without slowing the common case.
pub const SPLASH_PULL_TIMEOUT: Duration = Duration::from_millis(100);
const FIELD_STYLE: &str = "field";
const STYLE_EXPECTED: &str = "a splash style name, \"#rrggbb\" or a {fg, bold} table";

/// Style of one splash segment. `Field` keeps the fixed `" .:+*"` LUT so the
/// bundled starfield is one segment per background row with no per-cell hex.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SplashStyle {
    Field,
    Hex(u8, u8, u8),
    Rgba {
        fg: Option<(u8, u8, u8)>,
        bold: bool,
    },
}

#[derive(Debug, Clone, Deserialize)]
pub struct SplashRow {
    pub glyphs: String,
    pub style: SplashStyle,
}

/// A completed splash area. `rows` is the flattened, per-row list of segments
/// (row 0's segments then row 1's and so on), where each row's glyph strings
/// concatenate to `width` after truncation. The blitter walks them left to
/// right, wrapping at `width`, so it never needs explicit row boundaries.
#[derive(Debug, Clone)]
pub struct SplashFrame {
    pub width: u16,
    pub height: u16,
    pub rows: Vec<SplashRow>,
}

impl SplashFrame {
    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }
}

/// Version/update information the Rust host pushes to Lua and plugins read
/// via `makima.version()`. Cached on the Lua thread (the request handler and
/// every plugin share it), so a plain struct in `app_data` suffices.
#[derive(Debug, Clone, Default)]
pub struct VersionInfo {
    pub current: String,
    pub latest: Option<String>,
}

/// Splash render timings the host measures and plugins read via
/// `makima.perf.timings()`. Cached on the Lua thread like [`VersionInfo`]: the
/// frame request handler records, plugins read, no locking needed.
#[derive(Debug, Clone, Default)]
pub struct PerfInfo {
    /// Duration of the most recent `splash.render` invocation, in ms.
    pub render_ms: f32,
    /// Completion timestamps of recent renders; [`Self::fps`] counts the
    /// ones inside the trailing second.
    renders: VecDeque<Instant>,
}

impl PerfInfo {
    /// Register one completed render. The elapsed time becomes `render_ms`;
    /// the completion timestamp feeds the fps window.
    pub fn record_render(&mut self, render_elapsed: Duration) {
        let now = Instant::now();
        self.render_ms = render_elapsed.as_secs_f32() * 1000.0;
        self.renders.push_back(now);
        while self
            .renders
            .front()
            .is_some_and(|t| now.duration_since(*t) > Duration::from_secs(1))
        {
            self.renders.pop_front();
        }
    }

    /// Renders completed in the trailing second.
    pub fn fps(&self) -> f32 {
        let cutoff = Instant::now() - Duration::from_secs(1);
        self.renders.iter().filter(|t| **t > cutoff).count() as f32
    }
}

fn parse_hex(s: &str) -> Option<(u8, u8, u8)> {
    let s = s.strip_prefix('#')?;
    if s.len() != 6 {
        return None;
    }
    Some((
        u8::from_str_radix(&s[0..2], 16).ok()?,
        u8::from_str_radix(&s[2..4], 16).ok()?,
        u8::from_str_radix(&s[4..6], 16).ok()?,
    ))
}

impl<'de> Deserialize<'de> for SplashStyle {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(SplashStyleVisitor)
    }
}

struct SplashStyleVisitor;

impl<'de> Visitor<'de> for SplashStyleVisitor {
    type Value = SplashStyle;

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str(STYLE_EXPECTED)
    }

    fn visit_str<E: de::Error>(self, name: &str) -> Result<SplashStyle, E> {
        if name == FIELD_STYLE {
            return Ok(SplashStyle::Field);
        }
        parse_hex(name)
            .map(|(r, g, b)| SplashStyle::Hex(r, g, b))
            .ok_or_else(|| E::custom(format!("unknown splash style '{name}'")))
    }

    fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<SplashStyle, A::Error> {
        let RgbaStyle { fg, bold } = RgbaStyle::deserialize(MapAccessDeserializer::new(map))?;
        let fg = fg
            .map(|fg| {
                parse_hex(&fg)
                    .ok_or_else(|| de::Error::custom(format!("bad splash fg color '{fg}'")))
            })
            .transpose()?;
        Ok(SplashStyle::Rgba { fg, bold })
    }
}

/// `{fg?, bold?}`: an absent `fg` degrades to the host theme's foreground,
/// and a stale `bg` key is ignored since the host paints its own background.
#[derive(Deserialize)]
struct RgbaStyle {
    fg: Option<String>,
    #[serde(default)]
    bold: bool,
}

/// Convert a `splash.render` Lua return (a table of rows) into a `SplashFrame`.
/// Row glyph strings are truncated so each row never exceeds `width`; missing
/// rows or short rows are left as-is (the blitter clips and skips spaces).
pub(crate) fn frame_from_lua(value: Value, width: u16, height: u16) -> LuaResult<SplashFrame> {
    let row_segments: Vec<Option<Vec<SplashRow>>> = from_lua(value)?;
    let mut rows: Vec<SplashRow> = Vec::new();
    for segments in row_segments.into_iter().take(height as usize).flatten() {
        let mut row_len = 0usize;
        for mut row in segments {
            row_len += row.glyphs.chars().count();
            while row_len > width as usize {
                row.glyphs.pop();
                row_len -= 1;
            }
            rows.push(row);
            if row_len >= width as usize {
                break;
            }
        }
    }
    Ok(SplashFrame {
        width,
        height,
        rows,
    })
}

#[derive(Serialize)]
struct VersionView<'a> {
    current: &'a str,
    latest: Option<&'a str>,
    update_available: bool,
}

/// Guard-free read-only `makima.version()` returning `{ current, latest,
/// update_available }`. The host owns the update check and pushes the result
/// via [`Request::SetVersion`]; plugins only mirror it.
pub(crate) fn register_version_api(lua: &Lua, makima: &Table) -> LuaResult<()> {
    let f = lua.create_function(|lua, ()| {
        let info = lua
            .app_data_ref::<VersionInfo>()
            .as_deref()
            .cloned()
            .unwrap_or_default();
        to_lua(
            lua,
            &VersionView {
                current: &info.current,
                latest: info.latest.as_deref(),
                update_available: info.latest.is_some(),
            },
        )
    })?;
    makima.set("version", f)?;
    Ok(())
}

/// Outcome of a host pull. The UI treats `Missing` (the renderer answered that
/// it has nothing) as a dead renderer to suppress, while `Unknown` (the reply
/// was still computing when the timeout hit, or the handle is disconnected)
/// means "retry": a cold Lua JIT routinely misses the first frame or two but
/// warms up within the entry fade.
#[derive(Debug, Clone)]
pub enum SplashPull {
    Frame(SplashFrame),
    Missing,
    Unknown,
}

impl SplashPull {
    pub fn frame(self) -> Option<SplashFrame> {
        match self {
            SplashPull::Frame(f) => Some(f),
            _ => None,
        }
    }
}

/// Documentation for `makima.version()`, which is registered by hand (see
/// `register_version_api`) so it cannot carry a `#[lua_fn]` doc block.
#[allow(non_upper_case_globals)]
pub(crate) const version__doc: FnDoc = FnDoc {
    name: "version",
    args: "",
    desc: "Read the current makima version and, if the built-in update check found one, the newer version. Rust owns the update check; plugins only mirror it, so the version text and update notice belong to whoever draws them.",
    params: &[],
    returns: "(table) { current = string, latest = string|nil, update_available = boolean }",
    example: "local v = makima.version()\nif v.update_available then\n  print(\"run makima update to get v\" .. v.latest)\nend",
    guard: None,
};

#[cfg(test)]
mod tests {
    use super::*;
    use test_case::test_case;

    const BAD_FG_MSG: &str = "bad splash fg color 'red'";
    const MISSING_STYLE_MSG: &str = "missing field `style`";

    fn style_from_lua(source: &str) -> LuaResult<SplashStyle> {
        let lua = Lua::new();
        let value: Value = lua.load(source).eval()?;
        from_lua(value)
    }

    fn segment_from_lua(source: &str) -> LuaResult<SplashRow> {
        let lua = Lua::new();
        let value: Value = lua.load(source).eval()?;
        from_lua(value)
    }

    #[test_case("{}", None, false ; "empty_table_degrades_to_host_fg")]
    #[test_case(r##"{ fg = "#112233", bold = true }"##, Some((0x11, 0x22, 0x33)), true ; "fg_hex_and_bold")]
    #[test_case(r##"{ fg = "#112233", bg = "#ff0000" }"##, Some((0x11, 0x22, 0x33)), false ; "ignores_bg_key")]
    fn parse_style_cases(source: &str, fg: Option<(u8, u8, u8)>, bold: bool) {
        assert_eq!(
            style_from_lua(source).unwrap(),
            SplashStyle::Rgba { fg, bold }
        );
    }

    #[test]
    fn parse_style_rejects_bad_fg() {
        let err = style_from_lua("{ fg = \"red\" }").unwrap_err();
        assert!(err.to_string().contains(BAD_FG_MSG));
    }

    #[test]
    fn parse_segment_missing_style_errors() {
        let err = segment_from_lua("{ glyphs = \"x\" }").unwrap_err();
        assert!(err.to_string().contains(MISSING_STYLE_MSG));
    }
}
