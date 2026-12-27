//! The look of makima for the web client, which cannot read themes.

use std::collections::BTreeMap;

use makima_config::ToolOutputLines;
use ratatui::style::{Color, Modifier, Style};
use serde_json::{Value, json};

use makima_ui::highlight::syntax_theme;
use makima_ui::theme::Theme;

/// Names that workers use for the style of a span, and some that only the web client uses.
const STYLES: &[&str] = &[
    "accent",
    "active",
    "bold",
    "bold_italic",
    "cancelled",
    "code_gutter",
    "completion_file",
    "completion_model",
    "completion_skill",
    "completion_subagent",
    "cursor",
    "cursor_unfocused",
    "diff_new",
    "diff_old",
    "dim",
    "error",
    "foreground",
    "heading",
    "horizontal_rule",
    "index_keyword",
    "index_line_nr",
    "index_section",
    "inline_code",
    "italic",
    "item",
    "item_desc",
    "item_match",
    "item_match_selected",
    "item_selected",
    "keybind_desc",
    "keybind_key",
    "keybind_section",
    "keyword",
    "line_nr",
    "link",
    "link_target",
    "list_marker",
    "match",
    "match_selected",
    "mode_bash",
    "mode_build",
    "mode_custom",
    "mode_plan",
    "path",
    "pending",
    "quote_bar",
    "section",
    "selected",
    "spinner",
    "status_dim",
    "status_notice",
    "status_retry_error",
    "status_retry_info",
    "status_yolo",
    "strikethrough",
    "success",
    "table_border",
    "todo_cancelled",
    "todo_completed",
    "todo_in_progress",
    "todo_pending",
    "tool",
    "tool_annotation",
    "tool_dim",
    "tool_error",
    "tool_path",
    "tool_prefix",
    "tool_success",
    "warning",
];

fn rgb(color: Option<Color>) -> Option<[u8; 3]> {
    match color {
        Some(Color::Rgb(red, green, blue)) => Some([red, green, blue]),
        _ => None,
    }
}

fn inline(style: Style) -> Value {
    let has = |modifier| style.add_modifier.contains(modifier);
    let fields = [
        ("fg", rgb(style.fg).map(|color| json!(color))),
        ("bg", rgb(style.bg).map(|color| json!(color))),
        ("bold", has(Modifier::BOLD).then_some(json!(true))),
        ("italic", has(Modifier::ITALIC).then_some(json!(true))),
        (
            "underline",
            has(Modifier::UNDERLINED).then_some(json!(true)),
        ),
        ("dim", has(Modifier::DIM).then_some(json!(true))),
        (
            "strikethrough",
            has(Modifier::CROSSED_OUT).then_some(json!(true)),
        ),
        ("reversed", has(Modifier::REVERSED).then_some(json!(true))),
    ];
    let present = fields
        .into_iter()
        .filter_map(|(name, value)| Some((name.to_owned(), value?)));
    Value::Object(present.collect())
}

/// makima's own theme: the colours of the page, the named styles as the protocol's inline ones, and
/// what a worker has to know to draw tool output for this client.
pub fn web_look() -> Result<Value, String> {
    let theme = Theme::bundled_default()?;
    let syntax = syntax_theme(&theme);
    let colors: BTreeMap<&String, &(u8, u8, u8)> = syntax.colors().iter().collect();
    let styles: BTreeMap<&str, Value> = STYLES
        .iter()
        .map(|name| (*name, inline(theme.style(name))))
        .collect();
    let mut look = json!({
        "background": rgb(Some(theme.background)),
        "foreground": rgb(Some(theme.foreground)),
        "styles": styles,
        "appearance": {
            "syntax": syntax.syntax(),
            "colors": colors,
            "output_lines": ToolOutputLines::DEFAULT,
        },
    });
    // The order of a map depends on what else is built along with this crate.
    look.sort_all_objects();
    if let Some(scopes) = look["appearance"]["syntax"]["scopes"].as_array_mut() {
        scopes.sort_by_cached_key(Value::to_string);
    }
    Ok(look)
}
