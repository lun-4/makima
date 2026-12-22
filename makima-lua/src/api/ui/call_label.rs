//! How a row for a tool call opens: a status glyph, then `tool> `. The
//! frontend draws the calls it knows from the same constants, and paints the
//! pair as a chip wherever it finds [`CALL_LABEL_STYLE`].

use makima_agent::{SnapshotLine, SnapshotSpan, SpanStyle};
use makima_lua_macro::lua_fn;
use mlua::{Lua, Result as LuaResult, Value as LuaValue};
use serde::Deserialize;

use super::buf::line_to_lua;
use crate::api::util::lua_serde::from_lua_serde;

pub const LABEL_SEPARATOR: &str = "> ";
pub const CALL_LABEL_STYLE: &str = "tool_prefix";
pub const CALL_DONE_GLYPH: &str = "● ";
/// The frontend swaps spans of this style for its live spinner.
pub const SPINNER_STYLE: &str = "spinner";

const PENDING_GLYPH: &str = "○ ";
const RUNNING_GLYPH: &str = "· ";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum CallStatus {
    Pending,
    Running,
    Success,
    Error,
}

from_lua_serde!(CallStatus);

impl CallStatus {
    fn glyph(self) -> (&'static str, &'static str) {
        match self {
            Self::Pending => (PENDING_GLYPH, "dim"),
            Self::Running => (RUNNING_GLYPH, SPINNER_STYLE),
            Self::Success => (CALL_DONE_GLYPH, "tool_success"),
            Self::Error => (CALL_DONE_GLYPH, "tool_error"),
        }
    }
}

fn call_label_line(tool: &str, status: CallStatus) -> SnapshotLine {
    let (glyph, style) = status.glyph();
    let span = |text: String, style: &str| SnapshotSpan {
        text,
        style: SpanStyle::Named(style.to_owned()),
    };
    SnapshotLine {
        spans: vec![
            span(glyph.to_owned(), style),
            span(format!("{tool}{LABEL_SEPARATOR}"), CALL_LABEL_STYLE),
        ],
    }
}

/// Returns the spans that open a row for a tool call, the way the transcript
/// opens its own. Use it when your tool runs other tools and lists them:
/// the label is drawn as a chip in the color of the status, and a running
/// call gets the live spinner. Append your own spans after it.
///
/// @param tool string Name of the tool.
/// @param status string `"pending"`, `"running"`, `"success"` or `"error"`.
/// @return (table) A line of spans for a buffer.
/// @example
/// local line = makima.ui.call_label("bash", "running")
/// line[#line + 1] = { "cargo test" }
/// buf:line(line)
#[lua_fn]
pub(crate) fn call_label(lua: &Lua, tool: String, status: CallStatus) -> LuaResult<LuaValue> {
    line_to_lua(lua, &call_label_line(&tool, status))
}

#[cfg(test)]
mod tests {
    use super::{
        CALL_DONE_GLYPH, CALL_LABEL_STYLE, CallStatus, PENDING_GLYPH, RUNNING_GLYPH, SPINNER_STYLE,
        call_label_line,
    };
    use makima_agent::SpanStyle;
    use test_case::test_case;

    #[test_case(CallStatus::Pending, PENDING_GLYPH, "dim"; "pending")]
    #[test_case(CallStatus::Running, RUNNING_GLYPH, SPINNER_STYLE; "running")]
    #[test_case(CallStatus::Success, CALL_DONE_GLYPH, "tool_success"; "success")]
    #[test_case(CallStatus::Error, CALL_DONE_GLYPH, "tool_error"; "error")]
    fn label_follows_its_status_glyph(status: CallStatus, glyph: &str, style: &str) {
        let spans: Vec<_> = call_label_line("bash", status)
            .spans
            .into_iter()
            .map(|span| (span.text, span.style))
            .collect();
        let named = |style: &str| SpanStyle::Named(style.to_owned());
        assert_eq!(
            spans,
            [
                (glyph.to_owned(), named(style)),
                ("bash> ".to_owned(), named(CALL_LABEL_STYLE)),
            ]
        );
    }
}
