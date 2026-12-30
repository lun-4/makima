//! Plugin windows. The worker owns the buffer, one client sizes the window
//! and the others draw the same grid clipped to their own size.

use serde::{Deserialize, Deserializer, Serialize};

use crate::buffer::{BufferSnapshot, BufferUpdate};
use crate::hello::ClientId;
use crate::key::KeyEvent;
use crate::ui::Asker;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct WindowId(pub u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Dimension {
    Abs(u16),
    Percent(u16),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Anchor {
    NW,
    NE,
    SW,
    SE,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Border {
    None,
    Single,
    Double,
    Rounded,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Split {
    None,
    Above,
    Below,
    Left,
    Right,
    Panel,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TitlePos {
    Left,
    Center,
    Right,
}

/// What a centered window is, which decides its size.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WindowKind {
    /// Rows to browse or pick from. It never shrinks while it is open.
    List,
    /// It always fits its content.
    Dialog,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WindowConfig {
    /// The client sizes and centers the window by what it is. `width`, `height`
    /// and `anchor` are for clients that do not know this.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<WindowKind>,
    /// Rows a window with a `kind` makes room for when its buffer has fewer.
    #[serde(default)]
    pub content_rows: usize,
    pub width: Dimension,
    pub height: Dimension,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub row: Option<i16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub col: Option<i16>,
    pub anchor: Anchor,
    pub border: Border,
    pub title: String,
    pub title_pos: TitlePos,
    /// `(key, label)` pairs.
    pub footer: Vec<(String, String)>,
    pub zindex: u16,
    pub cursor_line: bool,
    pub reserved_bottom: usize,
    pub reserved_top: usize,
    pub split: Split,
    pub order: u16,
    pub visible: bool,
    pub needs_input: bool,
    pub stack: bool,
    /// A click beside the window closes it while it has the focus.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub close_on_click_outside: bool,
}

/// Absent fields stay as they are. For `row` and `col`, `null` clears the
/// value, which is not the same as leaving the field out.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct WindowConfigPatch {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_rows: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub width: Option<Dimension>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub height: Option<Dimension>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "clearable"
    )]
    pub row: Option<Option<i16>>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "clearable"
    )]
    pub col: Option<Option<i16>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub anchor: Option<Anchor>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub border: Option<Border>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title_pos: Option<TitlePos>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub footer: Option<Vec<(String, String)>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub zindex: Option<u16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor_line: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reserved_bottom: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reserved_top: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub split: Option<Split>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub order: Option<u16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub visible: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub needs_input: Option<bool>,
}

fn clearable<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<Option<i16>>, D::Error> {
    Option::deserialize(deserializer).map(Some)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Size {
    pub width: u16,
    pub height: u16,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WindowOpen {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub asker: Option<Asker>,
    pub win: WindowId,
    pub config: WindowConfig,
    pub focus: bool,
    pub buffer: BufferSnapshot,
    /// The client whose resize events size the window.
    pub sized_by: ClientId,
    /// The content size that client reported, absent until it did.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size: Option<Size>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WindowUpdate {
    pub win: WindowId,
    pub update: BufferUpdate,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum WindowCommand {
    SetConfig {
        config: WindowConfigPatch,
    },
    /// 0-based, unlike the rows of a [`WindowEvent`].
    SetCursor {
        line: usize,
    },
    SetVisible {
        visible: bool,
    },
    /// The plugin heard of a [`WindowEvent::Scroll`] of this client. Until each
    /// was heard, a cursor that moves does not move the view: that was meant
    /// for the place the view had before.
    ScrollHeard,
    /// The sizing client changed, or it reported another size.
    SetSize {
        sized_by: ClientId,
        size: Size,
    },
    Close,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WindowCommandParams {
    pub win: WindowId,
    pub command: WindowCommand,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum WindowEvent {
    Key {
        key: KeyEvent,
    },
    Resize(Size),
    Paste {
        text: String,
    },
    /// `row` is 1-based; 0 means the border, title or footer.
    Click {
        row: u32,
        col: u16,
    },
    /// The user moved the view. `top` is its first row, counted as in a click.
    Scroll {
        top: u32,
    },
    Close,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WindowEventParams {
    pub win: WindowId,
    pub event: WindowEvent,
}

/// The client could not apply an update, so it draws what it has and ignores
/// diffs until the worker sends this window's snapshot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WindowResync {
    pub win: WindowId,
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, from_str, from_value, json, to_value};
    use test_case::test_case;

    use super::{WindowCommand, WindowConfigPatch, WindowId, WindowUpdate};
    use crate::buffer::{BufferDiff, BufferUpdate, InlineStyle, Line, Span, Splice, Style};
    use crate::method::WIN_UPDATE;
    use crate::rpc::{Message, Notification};

    const GOLDEN_UPDATE: &str = r#"{"jsonrpc":"2.0","method":"_makima/ui/win/update","params":{"update":{"base":3,"splices":[{"delete":1,"insert":[{"spans":[{"text":"plain"},{"style":{"named":"warning"},"text":"named"},{"style":{"inline":{"bold":true,"fg":[1,2,3]}},"text":"inline"}]}],"start":2}],"type":"diff","version":4},"win":7}}"#;

    #[test]
    fn window_update_wire_form_is_stable() {
        let span = |text: &str, style| Span {
            text: text.into(),
            style,
        };
        let line = Line {
            spans: vec![
                span("plain", Style::Default),
                span("named", Style::Named("warning".into())),
                span(
                    "inline",
                    Style::Inline(InlineStyle {
                        fg: Some((1, 2, 3)),
                        bold: true,
                        ..InlineStyle::default()
                    }),
                ),
            ],
        };
        let params = WindowUpdate {
            win: WindowId(7),
            update: BufferUpdate::Diff(BufferDiff {
                base: 3,
                version: 4,
                splices: vec![Splice {
                    start: 2,
                    delete: 1,
                    insert: vec![line.into()],
                }],
            }),
        };
        let notification = Notification::new(WIN_UPDATE, &params).unwrap();
        let line = Message::Notification(notification).encode().unwrap();
        assert_eq!(
            from_str::<Value>(&line).unwrap(),
            from_str::<Value>(GOLDEN_UPDATE).unwrap()
        );

        let Message::Notification(received) = Message::decode(&line).unwrap() else {
            panic!("an update is a notification");
        };
        assert_eq!(from_value::<WindowUpdate>(received.params).unwrap(), params);
    }

    #[test_case(None, json!({}) ; "unset")]
    #[test_case(Some(None), json!({ "row": null }) ; "clear")]
    #[test_case(Some(Some(-2)), json!({ "row": -2 }) ; "set")]
    fn a_patch_keeps_unset_apart_from_clear(row: Option<Option<i16>>, wire: Value) {
        let command = WindowCommand::SetConfig {
            config: WindowConfigPatch {
                row,
                ..WindowConfigPatch::default()
            },
        };
        let sent = to_value(&command).unwrap();
        assert_eq!(sent["config"], wire);
        assert_eq!(from_value::<WindowCommand>(sent).unwrap(), command);
    }
}
