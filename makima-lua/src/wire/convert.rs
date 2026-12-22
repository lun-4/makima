//! Internal UI types to wire types and back. Structs are taken apart field by
//! field and enums matched without wildcards, so a new field or variant does
//! not compile until it crosses too.

use std::sync::Arc;
use std::time::Duration;

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use makima_agent::types::InlineStyle;
use makima_agent::{SnapshotLine, SnapshotSpan, SpanStyle};
use makima_protocol::buffer::{self, Line, Span, Style};
use makima_protocol::{key, session, ui, window};

use crate::{
    Anchor, Border, BuiltinAction, Dimension, FloatConfig, FloatConfigPatch, MessageLabel,
    NoticeLevel, PickerConfig, PickerItemSpec, PickerResult, SessionRequest, Split, TitlePos,
    WinCommand, WinEvent, WinView,
};

const CTRL_PREFIX: &str = "ctrl+";
const ALT_PREFIX: &str = "alt+";
const SHIFT_PREFIX: &str = "shift+";
const SPACE_NAME: &str = "space";
const TAB_NAME: &str = "tab";
const NAMED_KEYS: &[(&str, key::KeyCode)] = &[
    ("enter", key::KeyCode::Enter),
    ("esc", key::KeyCode::Esc),
    (TAB_NAME, key::KeyCode::Tab),
    ("backspace", key::KeyCode::Backspace),
    ("delete", key::KeyCode::Delete),
    ("insert", key::KeyCode::Insert),
    ("up", key::KeyCode::Up),
    ("down", key::KeyCode::Down),
    ("left", key::KeyCode::Left),
    ("right", key::KeyCode::Right),
    ("home", key::KeyCode::Home),
    ("end", key::KeyCode::End),
    ("pageup", key::KeyCode::PageUp),
    ("pagedown", key::KeyCode::PageDown),
];

macro_rules! mirror_enum {
    ($internal:ty, $wire:ty { $($variant:ident),+ $(,)? }) => {
        impl From<$internal> for $wire {
            fn from(value: $internal) -> Self {
                match value { $(<$internal>::$variant => Self::$variant,)+ }
            }
        }

        impl From<$wire> for $internal {
            fn from(value: $wire) -> Self {
                match value { $(<$wire>::$variant => Self::$variant,)+ }
            }
        }
    };
}

macro_rules! mirror_struct {
    ($internal:ident, $wire:ty { $($field:ident),+ ; into $($converted:ident),+ $(,)? }) => {
        impl From<$internal> for $wire {
            fn from(value: $internal) -> Self {
                let $internal { $($field,)+ $($converted,)+ } = value;
                Self { $($field,)+ $($converted: $converted.into(),)+ }
            }
        }

        impl From<$wire> for $internal {
            fn from(value: $wire) -> Self {
                type Wire = $wire;
                let Wire { $($field,)+ $($converted,)+ } = value;
                Self { $($field,)+ $($converted: $converted.into(),)+ }
            }
        }
    };
}

macro_rules! mirror_patch {
    ($internal:ident, $wire:ty { $($field:ident),+ ; into $($converted:ident),+ $(,)? }) => {
        impl From<$internal> for $wire {
            fn from(value: $internal) -> Self {
                let $internal { $($field,)+ $($converted,)+ } = value;
                Self { $($field,)+ $($converted: $converted.map(Into::into),)+ }
            }
        }

        impl From<$wire> for $internal {
            fn from(value: $wire) -> Self {
                type Wire = $wire;
                let Wire { $($field,)+ $($converted,)+ } = value;
                Self { $($field,)+ $($converted: $converted.map(Into::into),)+ }
            }
        }
    };
}

mirror_enum!(Anchor, window::Anchor { NW, NE, SW, SE });
mirror_enum!(
    Border,
    window::Border {
        None,
        Single,
        Double,
        Rounded
    }
);
mirror_enum!(
    Split,
    window::Split {
        None,
        Above,
        Below,
        Left,
        Right,
        Panel
    }
);
mirror_enum!(
    TitlePos,
    window::TitlePos {
        Left,
        Center,
        Right
    }
);
mirror_enum!(NoticeLevel, ui::NoticeLevel { Info, Warn, Error });
mirror_enum!(
    MessageLabel,
    ui::MessageLabel {
        Assistant,
        Thinking
    }
);
mirror_enum!(
    BuiltinAction,
    ui::BuiltinAction {
        FilePicker,
        Search,
        Tasks,
        Help,
        PlanToggle,
        PlanEditor,
        PlanSubmit,
        EditInput,
        PopQueue,
        PrevChat,
        NextChat,
        ModelPicker,
        ShowAllThinking,
        CollapseAllThinking,
        ModeMenu,
        ThinkingMenu,
        PermissionMenu,
        ResumeAutoScroll,
    }
);

mirror_struct!(FloatConfig, window::WindowConfig {
    row, col, title, footer, zindex, cursor_line, reserved_bottom, reserved_top, order, visible,
    needs_input, stack;
    into width, height, anchor, border, title_pos, split
});
mirror_patch!(FloatConfigPatch, window::WindowConfigPatch {
    row, col, title, footer, zindex, cursor_line, reserved_bottom, reserved_top, order, visible,
    needs_input;
    into width, height, anchor, border, title_pos, split
});

impl From<Dimension> for window::Dimension {
    fn from(value: Dimension) -> Self {
        match value {
            Dimension::Abs(cells) => Self::Abs(cells),
            Dimension::Percent(percent) => Self::Percent(percent),
        }
    }
}

impl From<window::Dimension> for Dimension {
    fn from(value: window::Dimension) -> Self {
        match value {
            window::Dimension::Abs(cells) => Self::Abs(cells),
            window::Dimension::Percent(percent) => Self::Percent(percent),
        }
    }
}

impl From<WinCommand> for window::WindowCommand {
    fn from(value: WinCommand) -> Self {
        match value {
            WinCommand::SetConfig(patch) => Self::SetConfig {
                config: patch.into(),
            },
            WinCommand::SetCursor(line) => Self::SetCursor { line },
            WinCommand::SetVisible(visible) => Self::SetVisible { visible },
            WinCommand::Close => Self::Close,
        }
    }
}

/// `None` for a size, which only matters to a client that does not size the
/// window itself.
pub(super) fn win_command(command: window::WindowCommand) -> Option<WinCommand> {
    Some(match command {
        window::WindowCommand::SetConfig { config } => WinCommand::SetConfig(config.into()),
        window::WindowCommand::SetCursor { line } => WinCommand::SetCursor(line),
        window::WindowCommand::SetVisible { visible } => WinCommand::SetVisible(visible),
        window::WindowCommand::SetSize {
            sized_by: _,
            size: _,
        } => return None,
        window::WindowCommand::Close => WinCommand::Close,
    })
}

/// `None` for a key the wire cannot name.
pub(super) fn wire_event(event: WinEvent) -> Option<window::WindowEvent> {
    Some(match event {
        WinEvent::Key { key } => window::WindowEvent::Key {
            key: parse_key(&key)?,
        },
        WinEvent::Resize { width, height } => {
            window::WindowEvent::Resize(window::Size { width, height })
        }
        WinEvent::Paste { text } => window::WindowEvent::Paste { text },
        WinEvent::Click { row, col } => window::WindowEvent::Click { row, col },
        WinEvent::Close => window::WindowEvent::Close,
    })
}

impl From<window::WindowEvent> for WinEvent {
    fn from(event: window::WindowEvent) -> Self {
        match event {
            window::WindowEvent::Key { key } => Self::Key {
                key: key_name(&key),
            },
            window::WindowEvent::Resize(window::Size { width, height }) => {
                Self::Resize { width, height }
            }
            window::WindowEvent::Paste { text } => Self::Paste { text },
            window::WindowEvent::Click { row, col } => Self::Click { row, col },
            window::WindowEvent::Close => Self::Close,
        }
    }
}

/// Reads the notation of `WinEvent::Key` without folding anything, because
/// plugins compare these strings: `A` keeps its case, and `shift+a`, which a
/// clicked footer hint can send, keeps its shift. The UI writes back-tab with
/// its shift in front of the other modifiers.
pub(super) fn parse_key(name: &str) -> Option<key::KeyEvent> {
    let mut parsed = key::KeyEvent {
        code: key::KeyCode::Tab,
        ctrl: false,
        alt: false,
        shift: false,
    };
    let mut rest = name;
    let mut shift_leads = false;
    loop {
        let (flag, prefix) = if rest.starts_with(CTRL_PREFIX) {
            (&mut parsed.ctrl, CTRL_PREFIX)
        } else if rest.starts_with(ALT_PREFIX) {
            (&mut parsed.alt, ALT_PREFIX)
        } else if rest.starts_with(SHIFT_PREFIX) {
            shift_leads = rest.len() == name.len();
            (&mut parsed.shift, SHIFT_PREFIX)
        } else {
            break;
        };
        *flag = true;
        rest = &rest[prefix.len()..];
    }
    let mut chars = rest.chars();
    parsed.code = match (chars.next(), chars.as_str()) {
        (Some(only), "") => key::KeyCode::Char(only),
        _ if rest == SPACE_NAME => key::KeyCode::Char(' '),
        _ if rest == TAB_NAME && shift_leads && (parsed.ctrl || parsed.alt) => {
            parsed.shift = false;
            key::KeyCode::BackTab
        }
        (Some('f'), number) if number.starts_with(|c: char| c.is_ascii_digit()) => {
            key::KeyCode::F(number.parse().ok()?)
        }
        _ => NAMED_KEYS
            .iter()
            .find(|(named, _)| *named == rest)
            .map(|(_, code)| *code)?,
    };
    Some(parsed)
}

pub(super) fn key_name(event: &key::KeyEvent) -> String {
    let key::KeyEvent {
        code,
        ctrl,
        alt,
        shift,
    } = *event;
    let back_tab = code == key::KeyCode::BackTab;
    let mut name = String::new();
    for (held, prefix) in [
        (back_tab, SHIFT_PREFIX),
        (ctrl, CTRL_PREFIX),
        (alt, ALT_PREFIX),
        (shift && !back_tab, SHIFT_PREFIX),
    ] {
        if held {
            name.push_str(prefix);
        }
    }
    match code {
        key::KeyCode::Char(' ') => name.push_str(SPACE_NAME),
        key::KeyCode::Char(typed) => name.push(typed),
        key::KeyCode::F(number) => name.push_str(&format!("f{number}")),
        key::KeyCode::BackTab => name.push_str(TAB_NAME),
        key::KeyCode::Enter
        | key::KeyCode::Esc
        | key::KeyCode::Tab
        | key::KeyCode::Backspace
        | key::KeyCode::Delete
        | key::KeyCode::Insert
        | key::KeyCode::Up
        | key::KeyCode::Down
        | key::KeyCode::Left
        | key::KeyCode::Right
        | key::KeyCode::Home
        | key::KeyCode::End
        | key::KeyCode::PageUp
        | key::KeyCode::PageDown => name.extend(
            NAMED_KEYS
                .iter()
                .filter(|(_, named)| *named == code)
                .map(|(name, _)| *name),
        ),
    }
    name
}

/// `None` for a key no plugin can name, such as a media key.
pub(super) fn wire_key(event: KeyEvent) -> Option<key::KeyEvent> {
    let code = match event.code {
        KeyCode::Char(typed) => key::KeyCode::Char(typed),
        KeyCode::F(number) => key::KeyCode::F(number),
        KeyCode::Enter => key::KeyCode::Enter,
        KeyCode::Esc => key::KeyCode::Esc,
        KeyCode::Tab => key::KeyCode::Tab,
        KeyCode::BackTab => key::KeyCode::BackTab,
        KeyCode::Backspace => key::KeyCode::Backspace,
        KeyCode::Delete => key::KeyCode::Delete,
        KeyCode::Insert => key::KeyCode::Insert,
        KeyCode::Up => key::KeyCode::Up,
        KeyCode::Down => key::KeyCode::Down,
        KeyCode::Left => key::KeyCode::Left,
        KeyCode::Right => key::KeyCode::Right,
        KeyCode::Home => key::KeyCode::Home,
        KeyCode::End => key::KeyCode::End,
        KeyCode::PageUp => key::KeyCode::PageUp,
        KeyCode::PageDown => key::KeyCode::PageDown,
        KeyCode::Null
        | KeyCode::CapsLock
        | KeyCode::ScrollLock
        | KeyCode::NumLock
        | KeyCode::PrintScreen
        | KeyCode::Pause
        | KeyCode::Menu
        | KeyCode::KeypadBegin
        | KeyCode::Media(_)
        | KeyCode::Modifier(_) => return None,
    };
    Some(key::KeyEvent {
        code,
        ctrl: event.modifiers.contains(KeyModifiers::CONTROL),
        alt: event.modifiers.contains(KeyModifiers::ALT),
        shift: event.modifiers.contains(KeyModifiers::SHIFT),
    })
}

pub(super) fn terminal_key(event: key::KeyEvent) -> KeyEvent {
    let key::KeyEvent {
        code,
        ctrl,
        alt,
        shift,
    } = event;
    let code = match code {
        key::KeyCode::Char(typed) => KeyCode::Char(typed),
        key::KeyCode::F(number) => KeyCode::F(number),
        key::KeyCode::Enter => KeyCode::Enter,
        key::KeyCode::Esc => KeyCode::Esc,
        key::KeyCode::Tab => KeyCode::Tab,
        key::KeyCode::BackTab => KeyCode::BackTab,
        key::KeyCode::Backspace => KeyCode::Backspace,
        key::KeyCode::Delete => KeyCode::Delete,
        key::KeyCode::Insert => KeyCode::Insert,
        key::KeyCode::Up => KeyCode::Up,
        key::KeyCode::Down => KeyCode::Down,
        key::KeyCode::Left => KeyCode::Left,
        key::KeyCode::Right => KeyCode::Right,
        key::KeyCode::Home => KeyCode::Home,
        key::KeyCode::End => KeyCode::End,
        key::KeyCode::PageUp => KeyCode::PageUp,
        key::KeyCode::PageDown => KeyCode::PageDown,
    };
    let modifiers = [
        (ctrl, KeyModifiers::CONTROL),
        (alt, KeyModifiers::ALT),
        (shift, KeyModifiers::SHIFT),
    ]
    .into_iter()
    .filter_map(|(held, modifier)| held.then_some(modifier))
    .collect();
    KeyEvent::new(code, modifiers)
}

impl From<WinView> for ui::WinView {
    fn from(view: WinView) -> Self {
        let WinView {
            scroll_top,
            line_count,
            height,
            auto_scroll,
        } = view;
        Self {
            scroll_top,
            line_count,
            height,
            auto_scroll,
        }
    }
}

impl From<ui::WinView> for WinView {
    fn from(view: ui::WinView) -> Self {
        let ui::WinView {
            scroll_top,
            line_count,
            height,
            auto_scroll,
        } = view;
        Self {
            scroll_top,
            line_count,
            height,
            auto_scroll,
        }
    }
}

pub(super) fn wire_picker(
    picker: u64,
    items: Vec<PickerItemSpec>,
    config: PickerConfig,
) -> ui::ListPicker {
    let PickerConfig {
        title,
        footer,
        cursor,
        submit_keys,
        notify_initial,
        timeout,
    } = config;
    ui::ListPicker {
        picker,
        items: items.into_iter().map(Into::into).collect(),
        title,
        footer,
        cursor,
        submit_keys: submit_keys.into_iter().filter_map(wire_key).collect(),
        notify_initial,
        timeout_ms: timeout.map(millis),
    }
}

pub(super) fn list_picker(picker: ui::ListPicker) -> (u64, Vec<PickerItemSpec>, PickerConfig) {
    let ui::ListPicker {
        picker,
        items,
        title,
        footer,
        cursor,
        submit_keys,
        notify_initial,
        timeout_ms,
    } = picker;
    (
        picker,
        items.into_iter().map(Into::into).collect(),
        PickerConfig {
            title,
            footer,
            cursor,
            submit_keys: submit_keys.into_iter().map(terminal_key).collect(),
            notify_initial,
            timeout: timeout_ms.map(Duration::from_millis),
        },
    )
}

fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

impl From<PickerItemSpec> for ui::PickerItem {
    fn from(item: PickerItemSpec) -> Self {
        let PickerItemSpec {
            label,
            detail,
            section,
            section_detail,
            age,
        } = item;
        Self {
            label,
            detail,
            section,
            section_detail,
            since_ms: age.map(millis),
        }
    }
}

impl From<ui::PickerItem> for PickerItemSpec {
    fn from(item: ui::PickerItem) -> Self {
        let ui::PickerItem {
            label,
            detail,
            section,
            section_detail,
            since_ms,
        } = item;
        Self {
            label,
            detail,
            section,
            section_detail,
            age: since_ms.map(Duration::from_millis),
        }
    }
}

impl From<PickerResult> for ui::PickerResult {
    fn from(result: PickerResult) -> Self {
        match result {
            PickerResult::Choice(index) => Self::Choice { index },
            PickerResult::Delete(index) => Self::Delete { index },
            PickerResult::Close => Self::Close,
        }
    }
}

impl From<ui::PickerResult> for PickerResult {
    fn from(result: ui::PickerResult) -> Self {
        match result {
            ui::PickerResult::Choice { index } => Self::Choice(index),
            ui::PickerResult::Delete { index } => Self::Delete(index),
            ui::PickerResult::Close => Self::Close,
        }
    }
}

impl From<SessionRequest> for session::SessionRequest {
    fn from(request: SessionRequest) -> Self {
        match request {
            SessionRequest::List => Self::List,
            SessionRequest::ListAll => Self::ListAll,
            SessionRequest::Live => Self::Live,
            SessionRequest::Read { id } => Self::Read { id },
            SessionRequest::Messages { id, last } => Self::Messages { id, last },
            SessionRequest::New { prompt, focus } => Self::New { prompt, focus },
            SessionRequest::Focus { id } => Self::Focus { id },
            SessionRequest::Delete { id } => Self::Delete { id },
            SessionRequest::SetTitle { id, title } => Self::SetTitle { id, title },
        }
    }
}

impl From<session::SessionRequest> for SessionRequest {
    fn from(request: session::SessionRequest) -> Self {
        match request {
            session::SessionRequest::List => Self::List,
            session::SessionRequest::ListAll => Self::ListAll,
            session::SessionRequest::Live => Self::Live,
            session::SessionRequest::Read { id } => Self::Read { id },
            session::SessionRequest::Messages { id, last } => Self::Messages { id, last },
            session::SessionRequest::New { prompt, focus } => Self::New { prompt, focus },
            session::SessionRequest::Focus { id } => Self::Focus { id },
            session::SessionRequest::Delete { id } => Self::Delete { id },
            session::SessionRequest::SetTitle { id, title } => Self::SetTitle { id, title },
        }
    }
}

/// The wire form of {new}, sharing every line that {old} already has in the
/// same place from the top or from the bottom. Only the others are copied.
pub(super) fn wire_lines(old: &[Arc<Line>], new: &[SnapshotLine]) -> Vec<Arc<Line>> {
    new.iter()
        .enumerate()
        .map(|(row, line)| {
            let from_bottom = (row + old.len()).checked_sub(new.len());
            [Some(row), from_bottom]
                .into_iter()
                .flatten()
                .filter_map(|row| old.get(row))
                .find(|known| same_line(known, line))
                .map_or_else(|| Arc::new(wire_line(line)), Arc::clone)
        })
        .collect()
}

fn same_line(wire: &Line, line: &SnapshotLine) -> bool {
    let Line { spans } = wire;
    spans.len() == line.spans.len()
        && spans.iter().zip(&line.spans).all(|(wire, span)| {
            let Span { text, style } = wire;
            *text == span.text && same_style(style, &span.style)
        })
}

fn same_style(wire: &Style, style: &SpanStyle) -> bool {
    match style {
        SpanStyle::Default => *wire == Style::Default,
        SpanStyle::Named(name) => matches!(wire, Style::Named(known) if known == name),
        SpanStyle::Inline(inline) => {
            matches!(wire, Style::Inline(known) if *known == wire_inline(inline))
        }
    }
}

fn wire_line(line: &SnapshotLine) -> Line {
    let SnapshotLine { spans } = line;
    Line {
        spans: spans
            .iter()
            .map(|SnapshotSpan { text, style }| Span {
                text: text.clone(),
                style: match style {
                    SpanStyle::Default => Style::Default,
                    SpanStyle::Named(name) => Style::Named(name.clone()),
                    SpanStyle::Inline(inline) => Style::Inline(wire_inline(inline)),
                },
            })
            .collect(),
    }
}

fn wire_inline(style: &InlineStyle) -> buffer::InlineStyle {
    let InlineStyle {
        fg,
        bg,
        bold,
        italic,
        underline,
        dim,
        strikethrough,
        reversed,
    } = *style;
    buffer::InlineStyle {
        fg,
        bg,
        bold,
        italic,
        underline,
        dim,
        strikethrough,
        reversed,
    }
}

pub(super) fn snapshot_line(line: &Arc<Line>) -> SnapshotLine {
    let Line { spans } = line.as_ref();
    SnapshotLine {
        spans: spans
            .iter()
            .map(|Span { text, style }| SnapshotSpan {
                text: text.clone(),
                style: match style {
                    Style::Default => SpanStyle::Default,
                    Style::Named(name) => SpanStyle::Named(name.clone()),
                    Style::Inline(inline) => SpanStyle::Inline(snapshot_inline(inline)),
                },
            })
            .collect(),
    }
}

fn snapshot_inline(style: &buffer::InlineStyle) -> InlineStyle {
    let buffer::InlineStyle {
        fg,
        bg,
        bold,
        italic,
        underline,
        dim,
        strikethrough,
        reversed,
    } = *style;
    InlineStyle {
        fg,
        bg,
        bold,
        italic,
        underline,
        dim,
        strikethrough,
        reversed,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use test_case::test_case;

    #[test_case("a" ; "lower_case")]
    #[test_case("A" ; "upper_case")]
    #[test_case("é" ; "not_ascii")]
    #[test_case("+" ; "plus")]
    #[test_case("f")]
    #[test_case("space")]
    #[test_case("ctrl++" ; "ctrl_plus")]
    #[test_case("ctrl+space")]
    #[test_case("ctrl+alt+x")]
    #[test_case("shift+a" ; "shift_from_a_footer_hint")]
    #[test_case("shift+tab")]
    #[test_case("shift+ctrl+tab" ; "back_tab_with_ctrl")]
    #[test_case("ctrl+shift+tab" ; "tab_with_ctrl_and_shift")]
    #[test_case("ctrl+alt+shift+pagedown")]
    #[test_case("insert")]
    #[test_case("f5")]
    #[test_case("alt+f12")]
    fn key_names_survive_the_wire(name: &str) {
        assert_eq!(key_name(&parse_key(name).unwrap()), name);
    }

    #[test_case("" ; "empty")]
    #[test_case("ctrl+" ; "dangling_modifier")]
    #[test_case("bogus" ; "unknown")]
    fn unnameable_keys_are_refused(name: &str) {
        assert_eq!(parse_key(name), None);
    }

    #[test]
    fn picker_survives_the_wire() {
        const PICKER: u64 = 7;
        let items = vec![
            PickerItemSpec {
                label: "alpha".into(),
                detail: Some("detail".into()),
                section: Some("section".into()),
                section_detail: Some("section detail".into()),
                age: Some(Duration::from_millis(1_700_000_000_400)),
            },
            PickerItemSpec::default(),
        ];
        let config = PickerConfig {
            title: Some("Pick".into()),
            footer: Some(vec![("Enter".into(), "open".into())]),
            cursor: Some(1),
            submit_keys: vec![
                KeyEvent::new(
                    KeyCode::Char('o'),
                    KeyModifiers::CONTROL | KeyModifiers::ALT,
                ),
                KeyEvent::new(KeyCode::BackTab, KeyModifiers::SHIFT),
            ],
            notify_initial: true,
            timeout: Some(Duration::from_millis(250)),
        };
        assert_eq!(
            list_picker(wire_picker(PICKER, items.clone(), config.clone())),
            (PICKER, items, config)
        );
    }

    #[test]
    fn unchanged_lines_are_shared_not_copied() {
        let line = |text: &str| SnapshotLine::plain(text.into());
        let old = wire_lines(&[], &[line("a"), line("b"), line("c")]);
        let new = wire_lines(&old, &[line("a"), line("new"), line("b"), line("c")]);
        let shared: Vec<bool> = new
            .iter()
            .map(|line| old.iter().any(|known| Arc::ptr_eq(known, line)))
            .collect();
        assert_eq!(shared, [true, false, true, true]);
    }
}
