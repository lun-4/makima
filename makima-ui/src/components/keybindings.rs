use arc_swap::ArcSwap;
use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use makima_lua::{Bound, BuiltinAction, KeymapSnapshot, canonical_key, chord_label};
use std::borrow::Cow;
use std::fmt::Write;
use std::sync::{Arc, LazyLock};
use strum::EnumIter;
use unicode_width::UnicodeWidthStr;

static LIVE: LazyLock<ArcSwap<KeymapSnapshot>> = LazyLock::new(ArcSwap::default);

macro_rules! mod_key {
    ($suffix:expr) => {
        concat!("Ctrl+", $suffix)
    };
}

macro_rules! upper {
    ('a') => {
        "A"
    };
    ('b') => {
        "B"
    };
    ('c') => {
        "C"
    };
    ('d') => {
        "D"
    };
    ('e') => {
        "E"
    };
    ('f') => {
        "F"
    };
    ('g') => {
        "G"
    };
    ('h') => {
        "H"
    };
    ('i') => {
        "I"
    };
    ('j') => {
        "J"
    };
    ('k') => {
        "K"
    };
    ('l') => {
        "L"
    };
    ('m') => {
        "M"
    };
    ('n') => {
        "N"
    };
    ('o') => {
        "O"
    };
    ('p') => {
        "P"
    };
    ('q') => {
        "Q"
    };
    ('r') => {
        "R"
    };
    ('s') => {
        "S"
    };
    ('t') => {
        "T"
    };
    ('u') => {
        "U"
    };
    ('v') => {
        "V"
    };
    ('w') => {
        "W"
    };
    ('x') => {
        "X"
    };
    ('y') => {
        "Y"
    };
    ('z') => {
        "Z"
    };
}

macro_rules! ctrl_bind {
    ($char:tt) => {
        Bind {
            code: KeyCode::Char($char),
            modifiers: KeyModifiers::CONTROL,
            label: mod_key!(upper!($char)),
        }
    };
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Bind {
    pub code: KeyCode,
    pub modifiers: KeyModifiers,
    pub label: &'static str,
}

impl Bind {
    pub fn matches(&self, key: KeyEvent) -> bool {
        key.code == self.code && key.modifiers == self.modifiers
    }

    pub const fn to_key_event(self) -> KeyEvent {
        KeyEvent {
            code: self.code,
            modifiers: self.modifiers,
            kind: crossterm::event::KeyEventKind::Press,
            state: crossterm::event::KeyEventState::NONE,
        }
    }
}

pub mod key {
    use super::Bind;
    use crossterm::event::{KeyCode, KeyModifiers};

    pub const QUIT: Bind = ctrl_bind!('c');
    pub const HELP: Bind = ctrl_bind!('h');
    pub const SCROLL_HALF_UP: Bind = ctrl_bind!('u');
    pub const SCROLL_HALF_DOWN: Bind = ctrl_bind!('d');
    pub const SCROLL_LINE_UP: Bind = ctrl_bind!('y');
    pub const SCROLL_LINE_DOWN: Bind = ctrl_bind!('e');
    pub const SCROLL_TOP: Bind = ctrl_bind!('g');
    pub const SCROLL_BOTTOM: Bind = Bind {
        code: KeyCode::Char('g'),
        modifiers: KeyModifiers::CONTROL.union(KeyModifiers::ALT),
        label: "Ctrl+Alt+G",
    };
    pub const BACKGROUND: Bind = ctrl_bind!('b');
    pub const POP_QUEUE: Bind = ctrl_bind!('q');
    pub const DELETE_WORD: Bind = ctrl_bind!('w');
    pub const SEARCH: Bind = ctrl_bind!('f');
    pub const FILE_PICKER: Bind = ctrl_bind!('s');
    pub const OPEN_EDITOR: Bind = ctrl_bind!('o');
    pub const PLAN_TOGGLE: Bind = ctrl_bind!('t');
    pub const TASKS: Bind = ctrl_bind!('x');
    pub const MODEL_PICKER: Bind = ctrl_bind!('m');
    pub const REFRESH: Bind = ctrl_bind!('r');
    pub const SUSPEND: Bind = ctrl_bind!('z');
    pub const KILL_LINE: Bind = ctrl_bind!('k');
    pub const LINE_START: Bind = ctrl_bind!('a');
    pub const LINE_END: Bind = ctrl_bind!('e');
    pub const EDIT_INPUT: Bind = Bind {
        code: KeyCode::Char('o'),
        modifiers: KeyModifiers::ALT,
        label: "Alt+O",
    };
    pub const SHOW_ALL_THINKING: Bind = Bind {
        code: KeyCode::Char('s'),
        modifiers: KeyModifiers::ALT,
        label: "Alt+S",
    };
    pub const COLLAPSE_ALL_THINKING: Bind = Bind {
        code: KeyCode::Char('h'),
        modifiers: KeyModifiers::ALT,
        label: "Alt+H",
    };
    /// From a session that goes on elsewhere. `QUIT` would first cancel
    /// what it does.
    pub const LEAVE_THREAD: Bind = Bind {
        code: KeyCode::Char('q'),
        modifiers: KeyModifiers::ALT,
        label: "Alt+Q",
    };
    pub const DEFER_INPUT: Bind = Bind {
        code: KeyCode::Char('m'),
        modifiers: KeyModifiers::ALT,
        label: "Alt+M",
    };
    pub const UNDO: Bind = Bind {
        code: KeyCode::Char('z'),
        modifiers: KeyModifiers::ALT,
        label: "Alt+Z",
    };
}

/// Follows the keymap of the session on screen, which hints and the keys of
/// forms read, like [`crate::theme::current`].
pub fn follow(keymap: Arc<KeymapSnapshot>) {
    LIVE.store(keymap);
}

pub fn live() -> Arc<KeymapSnapshot> {
    LIVE.load_full()
}

/// What {key} runs on the chat screen.
pub fn bound(key: KeyEvent) -> Option<Bound> {
    LIVE.load().bound(key.code, key.modifiers)
}

/// What {key} runs when no plugin can run anything.
pub fn default_bound(key: KeyEvent) -> Option<Bound> {
    KeymapSnapshot::default().bound(key.code, key.modifiers)
}

pub fn is_key_of(action: BuiltinAction, key: KeyEvent) -> bool {
    LIVE.load().chord(action) == Some(canonical_key(key.code, key.modifiers))
}

/// The key of {action} as a hint names it, or none when it has none.
pub fn key_of(action: BuiltinAction) -> Option<String> {
    LIVE.load().chord(action).map(chord_label)
}

/// The default key of {action}, whatever a plugin bound.
pub fn default_key_of(action: BuiltinAction) -> Option<String> {
    KeymapSnapshot::default().chord(action).map(chord_label)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, EnumIter)]
pub enum KeybindContext {
    General,
    Editing,
    Streaming,
    Picker,
    FormInput,
    TaskPicker,
    ThemePicker,
    ModelPicker,
    QueueFocus,
    CommandPalette,
    Search,
    FilePicker,
}

impl KeybindContext {
    pub const fn label(self) -> &'static str {
        match self {
            Self::General => "General",
            Self::Editing => "Editing",
            Self::Streaming => "While Streaming",
            Self::Picker => "Pickers",
            Self::FormInput => "Form",
            Self::TaskPicker => "Task Picker",
            Self::ThemePicker => "Theme Picker",
            Self::ModelPicker => "Model Picker",
            Self::QueueFocus => "Queue",
            Self::CommandPalette => "Commands",
            Self::Search => "Search",
            Self::FilePicker => "File Picker",
        }
    }

    pub const fn parent(self) -> Option<KeybindContext> {
        match self {
            Self::TaskPicker
            | Self::ThemePicker
            | Self::ModelPicker
            | Self::QueueFocus
            | Self::CommandPalette
            | Self::Search
            | Self::FilePicker => Some(Self::Picker),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Platform {
    All,
    MacOnly,
    UnixOnly,
}

impl Platform {
    pub const fn is_visible(self) -> bool {
        match self {
            Self::All => true,
            Self::MacOnly => cfg!(target_os = "macos"),
            Self::UnixOnly => cfg!(unix),
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub enum KeyLabel {
    /// The key that runs the action now.
    Action(BuiltinAction),
    Single(&'static str),
    Alt(&'static str, &'static str),
    /// Alt on Mac, Single (first) on other platforms
    MacAlt(&'static str, &'static str),
    /// Multi on Mac, Multi (first slice) on other platforms
    MacMulti(&'static [&'static str], &'static [&'static str]),
}

pub const ALT_SEP: &str = " / ";

#[derive(Debug, Clone)]
pub enum ResolvedLabel {
    Single(Cow<'static, str>),
    Alt(&'static str, &'static str),
    Multi(&'static [&'static str]),
}

impl ResolvedLabel {
    pub fn display_width(&self) -> usize {
        match self {
            Self::Single(s) => UnicodeWidthStr::width(s.as_ref()),
            Self::Alt(a, b) => {
                let sep_w = UnicodeWidthStr::width(ALT_SEP);
                UnicodeWidthStr::width(*a) + sep_w + UnicodeWidthStr::width(*b)
            }
            Self::Multi(keys) => {
                let sep_w = UnicodeWidthStr::width(ALT_SEP);
                keys.iter()
                    .map(|k| UnicodeWidthStr::width(*k))
                    .sum::<usize>()
                    + sep_w * keys.len().saturating_sub(1)
            }
        }
    }
}

impl KeyLabel {
    /// None for an action that has no key.
    pub fn resolve(self) -> Option<ResolvedLabel> {
        Some(match self {
            Self::Action(action) => ResolvedLabel::Single(key_of(action)?.into()),
            Self::Single(s) => ResolvedLabel::Single(s.into()),
            Self::Alt(a, b) => ResolvedLabel::Alt(a, b),
            Self::MacAlt(a, b) => {
                if cfg!(target_os = "macos") {
                    ResolvedLabel::Alt(a, b)
                } else {
                    ResolvedLabel::Single(a.into())
                }
            }
            Self::MacMulti(normal, mac) => {
                if cfg!(target_os = "macos") {
                    ResolvedLabel::Multi(mac)
                } else {
                    ResolvedLabel::Multi(normal)
                }
            }
        })
    }

    #[cfg(test)]
    fn flat_str(&self) -> String {
        match self.resolve().expect("every default has a key") {
            ResolvedLabel::Single(s) => s.into_owned(),
            ResolvedLabel::Alt(a, b) => format!("{a}/{b}"),
            ResolvedLabel::Multi(keys) => keys.join("/"),
        }
    }
}

pub struct Keybind {
    pub label: KeyLabel,
    pub description: &'static str,
    pub context: KeybindContext,
    pub platform: Platform,
}

pub const KEYBINDS: &[Keybind] = &[
    Keybind {
        label: KeyLabel::Single(key::QUIT.label),
        description: "Quit / clear input / copy selection",
        context: KeybindContext::General,
        platform: Platform::All,
    },
    Keybind {
        label: KeyLabel::Action(BuiltinAction::Help),
        description: "Show keybindings",
        context: KeybindContext::General,
        platform: Platform::All,
    },
    Keybind {
        label: KeyLabel::Action(BuiltinAction::Search),
        description: "Search messages",
        context: KeybindContext::General,
        platform: Platform::All,
    },
    Keybind {
        label: KeyLabel::Action(BuiltinAction::FilePicker),
        description: "File picker",
        context: KeybindContext::General,
        platform: Platform::All,
    },
    Keybind {
        label: KeyLabel::Action(BuiltinAction::PlanEditor),
        description: "Open plan in editor",
        context: KeybindContext::General,
        platform: Platform::All,
    },
    Keybind {
        label: KeyLabel::Action(BuiltinAction::PlanToggle),
        description: "Toggle plan panel",
        context: KeybindContext::General,
        platform: Platform::All,
    },
    Keybind {
        label: KeyLabel::Action(BuiltinAction::Tasks),
        description: "Open tasks",
        context: KeybindContext::General,
        platform: Platform::All,
    },
    Keybind {
        label: KeyLabel::Action(BuiltinAction::ModelPicker),
        description: "Model picker",
        context: KeybindContext::General,
        platform: Platform::All,
    },
    Keybind {
        label: KeyLabel::Action(BuiltinAction::ShowAllThinking),
        description: "Show all thinking",
        context: KeybindContext::General,
        platform: Platform::All,
    },
    Keybind {
        label: KeyLabel::Action(BuiltinAction::CollapseAllThinking),
        description: "Collapse all thinking",
        context: KeybindContext::General,
        platform: Platform::All,
    },
    Keybind {
        label: KeyLabel::Single(key::SUSPEND.label),
        description: "Suspend process",
        context: KeybindContext::General,
        platform: Platform::UnixOnly,
    },
    Keybind {
        label: KeyLabel::Single("Enter"),
        description: "Submit prompt",
        context: KeybindContext::Editing,
        platform: Platform::All,
    },
    Keybind {
        label: KeyLabel::MacMulti(
            &["Shift+Enter", "Ctrl+Enter", "Ctrl+J", "Alt+Enter"],
            &["⇧↵", "⌃↵", "⌃J", "⌥↵"],
        ),
        description: "Newline",
        context: KeybindContext::Editing,
        platform: Platform::All,
    },
    Keybind {
        label: KeyLabel::Action(BuiltinAction::ToggleMode),
        description: "Toggle mode",
        context: KeybindContext::Editing,
        platform: Platform::All,
    },
    Keybind {
        label: KeyLabel::Single("/command"),
        description: "Open command palette",
        context: KeybindContext::Editing,
        platform: Platform::All,
    },
    Keybind {
        label: KeyLabel::Action(BuiltinAction::DeleteWord),
        description: "Delete word backward",
        context: KeybindContext::Editing,
        platform: Platform::All,
    },
    Keybind {
        label: KeyLabel::Single("⌥⌫"),
        description: "Delete word backward",
        context: KeybindContext::Editing,
        platform: Platform::MacOnly,
    },
    Keybind {
        label: KeyLabel::MacMulti(&["Alt+←", "Alt+→"], &["⌥←", "⌥→"]),
        description: "Move word left / right",
        context: KeybindContext::Editing,
        platform: Platform::All,
    },
    Keybind {
        label: KeyLabel::Single("Shift+motion"),
        description: "Select text",
        context: KeybindContext::Editing,
        platform: Platform::All,
    },
    Keybind {
        label: KeyLabel::Alt(mod_key!("Del"), "⌥Del"),
        description: "Delete word forward",
        context: KeybindContext::Editing,
        platform: Platform::MacOnly,
    },
    Keybind {
        label: KeyLabel::Action(BuiltinAction::KillLine),
        description: "Delete to end of line",
        context: KeybindContext::Editing,
        platform: Platform::All,
    },
    Keybind {
        label: KeyLabel::Action(BuiltinAction::LineStart),
        description: "Jump to start of line",
        context: KeybindContext::Editing,
        platform: Platform::All,
    },
    Keybind {
        label: KeyLabel::Alt("Home", "End"),
        description: "Jump to start/end of line",
        context: KeybindContext::Editing,
        platform: Platform::All,
    },
    Keybind {
        label: KeyLabel::Action(BuiltinAction::ScrollHalfUp),
        description: "Scroll half page up",
        context: KeybindContext::Editing,
        platform: Platform::All,
    },
    Keybind {
        label: KeyLabel::Action(BuiltinAction::ScrollHalfDown),
        description: "Scroll half page down",
        context: KeybindContext::Editing,
        platform: Platform::All,
    },
    Keybind {
        label: KeyLabel::Action(BuiltinAction::CopyPrompt),
        description: "Copy the whole prompt",
        context: KeybindContext::Editing,
        platform: Platform::All,
    },
    Keybind {
        label: KeyLabel::Action(BuiltinAction::CutPrompt),
        description: "Cut the whole prompt",
        context: KeybindContext::Editing,
        platform: Platform::All,
    },
    Keybind {
        label: KeyLabel::Action(BuiltinAction::PasteImage),
        description: "Paste an image, or the image whose path is on the clipboard",
        context: KeybindContext::Editing,
        platform: Platform::All,
    },
    Keybind {
        label: KeyLabel::MacMulti(&["Alt+←", "Alt+→"], &["⌥←", "⌥→"]),
        description: "Go over the attached images, at the end of the text",
        context: KeybindContext::Editing,
        platform: Platform::All,
    },
    Keybind {
        label: KeyLabel::Single("Del"),
        description: "Remove the image that is picked",
        context: KeybindContext::Editing,
        platform: Platform::All,
    },
    Keybind {
        label: KeyLabel::Action(BuiltinAction::LineEnd),
        description: "Jump to end of line",
        context: KeybindContext::Editing,
        platform: Platform::All,
    },
    Keybind {
        label: KeyLabel::Action(BuiltinAction::ScrollTop),
        description: "Scroll to top",
        context: KeybindContext::Editing,
        platform: Platform::All,
    },
    Keybind {
        label: KeyLabel::Action(BuiltinAction::ResumeAutoScroll),
        description: "Scroll to bottom",
        context: KeybindContext::Editing,
        platform: Platform::All,
    },
    Keybind {
        label: KeyLabel::Action(BuiltinAction::MoveToBackground),
        description: "Move the running tool call to the background",
        context: KeybindContext::Streaming,
        platform: Platform::All,
    },
    Keybind {
        label: KeyLabel::Action(BuiltinAction::PopQueue),
        description: "Pop queue",
        context: KeybindContext::Editing,
        platform: Platform::All,
    },
    Keybind {
        label: KeyLabel::Action(BuiltinAction::EditInput),
        description: "Edit input in external editor",
        context: KeybindContext::Editing,
        platform: Platform::All,
    },
    Keybind {
        label: KeyLabel::Action(BuiltinAction::Undo),
        description: "Undo the last edit, clear or recall",
        context: KeybindContext::Editing,
        platform: Platform::All,
    },
    Keybind {
        label: KeyLabel::Action(BuiltinAction::DeferInput),
        description: "Defer an input prompt, press again to restore",
        context: KeybindContext::General,
        platform: Platform::All,
    },
    Keybind {
        label: KeyLabel::Alt("↑", "↓"),
        description: "Navigate input history",
        context: KeybindContext::Streaming,
        platform: Platform::All,
    },
    Keybind {
        label: KeyLabel::Single("Esc Esc"),
        description: "Cancel active work on the viewed agent or open its rewind picker if it is idle",
        context: KeybindContext::Streaming,
        platform: Platform::All,
    },
    Keybind {
        label: KeyLabel::Alt("↑", "↓"),
        description: "Navigate options",
        context: KeybindContext::FormInput,
        platform: Platform::All,
    },
    Keybind {
        label: KeyLabel::Single("Enter"),
        description: "Select option",
        context: KeybindContext::FormInput,
        platform: Platform::All,
    },
    Keybind {
        label: KeyLabel::Single("Space"),
        description: "Toggle parallel implementation",
        context: KeybindContext::FormInput,
        platform: Platform::All,
    },
    Keybind {
        label: KeyLabel::Action(BuiltinAction::PlanEditor),
        description: "Edit plan",
        context: KeybindContext::FormInput,
        platform: Platform::All,
    },
    Keybind {
        label: KeyLabel::Action(BuiltinAction::ModelPicker),
        description: "Choose implementation model",
        context: KeybindContext::FormInput,
        platform: Platform::All,
    },
    Keybind {
        label: KeyLabel::Single("Esc"),
        description: "Close",
        context: KeybindContext::FormInput,
        platform: Platform::All,
    },
    Keybind {
        label: KeyLabel::Alt("↑", "↓"),
        description: "Navigate",
        context: KeybindContext::Picker,
        platform: Platform::All,
    },
    Keybind {
        label: KeyLabel::Single("Enter"),
        description: "Select",
        context: KeybindContext::Picker,
        platform: Platform::All,
    },
    Keybind {
        label: KeyLabel::Single("Esc"),
        description: "Close",
        context: KeybindContext::Picker,
        platform: Platform::All,
    },
    Keybind {
        label: KeyLabel::Single("Type"),
        description: "Filter",
        context: KeybindContext::Picker,
        platform: Platform::All,
    },
    Keybind {
        label: KeyLabel::Alt("PageUp", "PageDown"),
        description: "Scroll page up / down",
        context: KeybindContext::Picker,
        platform: Platform::All,
    },
    Keybind {
        label: KeyLabel::Alt(key::SCROLL_HALF_UP.label, key::SCROLL_HALF_DOWN.label),
        description: "Scroll page up / down",
        context: KeybindContext::Picker,
        platform: Platform::All,
    },
    Keybind {
        label: KeyLabel::Single("Enter"),
        description: "Delete item",
        context: KeybindContext::QueueFocus,
        platform: Platform::All,
    },
    Keybind {
        label: KeyLabel::Single("e"),
        description: "Take item back into the input to edit it",
        context: KeybindContext::QueueFocus,
        platform: Platform::All,
    },
    Keybind {
        label: KeyLabel::Single("Tab"),
        description: "Complete command",
        context: KeybindContext::CommandPalette,
        platform: Platform::All,
    },
    Keybind {
        label: KeyLabel::Single("Tab/Shift+Tab"),
        description: "Move between the model list and its options",
        context: KeybindContext::ModelPicker,
        platform: Platform::All,
    },
    Keybind {
        label: KeyLabel::Single("↑/↓ or Space/←/→"),
        description: "Cycle the focused option through its values",
        context: KeybindContext::ModelPicker,
        platform: Platform::All,
    },
    Keybind {
        label: KeyLabel::Single("!/@/#/$"),
        description: "Set tier (strong/medium/weak/compaction) from the model list",
        context: KeybindContext::ModelPicker,
        platform: Platform::All,
    },
];

pub fn all_contexts() -> impl Iterator<Item = KeybindContext> {
    use strum::IntoEnumIterator;
    KeybindContext::iter()
}

pub(crate) fn key_event_to_string(key: &KeyEvent) -> String {
    let mut s = String::new();
    let mods = key.modifiers;
    let is_char = matches!(key.code, KeyCode::Char(_));
    if mods.contains(KeyModifiers::CONTROL) {
        s.push_str("ctrl+");
    }
    if mods.contains(KeyModifiers::ALT) {
        s.push_str("alt+");
    }
    if mods.contains(KeyModifiers::SHIFT) && !is_char {
        s.push_str("shift+");
    }
    match key.code {
        KeyCode::Char(' ') => s.push_str("space"),
        KeyCode::Char(c) => s.push(c),
        KeyCode::Enter => s.push_str("enter"),
        KeyCode::Esc => s.push_str("esc"),
        KeyCode::Tab => s.push_str("tab"),
        KeyCode::BackTab => {
            if !s.contains("shift+") {
                s.insert_str(0, "shift+");
            }
            s.push_str("tab");
        }
        KeyCode::Backspace => s.push_str("backspace"),
        KeyCode::Delete => s.push_str("delete"),
        KeyCode::Up => s.push_str("up"),
        KeyCode::Down => s.push_str("down"),
        KeyCode::Left => s.push_str("left"),
        KeyCode::Right => s.push_str("right"),
        KeyCode::Home => s.push_str("home"),
        KeyCode::End => s.push_str("end"),
        KeyCode::PageUp => s.push_str("pageup"),
        KeyCode::PageDown => s.push_str("pagedown"),
        KeyCode::F(n) => write!(s, "f{n}").unwrap(),
        KeyCode::Insert => s.push_str("insert"),
        _ => {}
    }
    s
}

/// The human-facing form of a key: each `+`-separated segment of
/// [`key_event_to_string`] title-cased (`ctrl+d` -> `Ctrl+D`).
pub fn key_display(key: &KeyEvent) -> String {
    key_event_to_string(key)
        .split('+')
        .map(|seg| {
            let mut chars = seg.chars();
            let head = chars
                .next()
                .map(|c| c.to_uppercase().collect::<String>())
                .unwrap_or_default();
            format!("{head}{}", chars.collect::<String>())
        })
        .collect::<Vec<_>>()
        .join("+")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crossterm::event::KeyEvent;
    use test_case::test_case;

    #[test_case(KeyEvent::new(KeyCode::Char('d'), KeyModifiers::CONTROL), "ctrl+d")]
    #[test_case(KeyEvent::new(KeyCode::Char('x'), KeyModifiers::ALT), "alt+x")]
    #[test_case(KeyEvent::new(KeyCode::Tab, KeyModifiers::SHIFT), "shift+tab")]
    #[test_case(KeyEvent::new(KeyCode::BackTab, KeyModifiers::SHIFT), "shift+tab")]
    #[test_case(KeyEvent::new(KeyCode::Char(' '), KeyModifiers::NONE), "space")]
    #[test_case(KeyEvent::new(KeyCode::F(5), KeyModifiers::NONE), "f5")]
    #[test_case(KeyEvent::new(KeyCode::Char('a'), KeyModifiers::NONE), "a")]
    fn key_event_to_string_cases(input: KeyEvent, expected: &str) {
        assert_eq!(key_event_to_string(&input), expected);
    }

    #[test_case(KeyEvent::new(KeyCode::Char('d'), KeyModifiers::CONTROL), "Ctrl+D")]
    #[test_case(KeyEvent::new(KeyCode::Tab, KeyModifiers::SHIFT), "Shift+Tab")]
    #[test_case(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE), "Enter")]
    #[test_case(KeyEvent::new(KeyCode::Esc, KeyModifiers::NONE), "Esc")]
    fn key_display_title_cases_segments(input: KeyEvent, expected: &str) {
        assert_eq!(key_display(&input), expected);
    }

    #[test]
    fn bind_requires_exact_modifiers() {
        let bind = key::OPEN_EDITOR; // Ctrl+O
        let exact = KeyEvent::new(KeyCode::Char('o'), KeyModifiers::CONTROL);
        let extra = KeyEvent::new(
            KeyCode::Char('o'),
            KeyModifiers::CONTROL | KeyModifiers::SHIFT,
        );
        let wrong = KeyEvent::new(KeyCode::Char('o'), KeyModifiers::ALT);

        assert!(bind.matches(exact));
        assert!(!bind.matches(extra), "extra modifiers should not match");
        assert!(!bind.matches(wrong), "wrong modifier should not match");
    }

    #[test_case(key::HELP, BuiltinAction::Help ; "help")]
    #[test_case(key::SEARCH, BuiltinAction::Search ; "search")]
    #[test_case(key::FILE_PICKER, BuiltinAction::FilePicker ; "file_picker")]
    #[test_case(key::OPEN_EDITOR, BuiltinAction::PlanEditor ; "plan_editor")]
    #[test_case(key::PLAN_TOGGLE, BuiltinAction::PlanToggle ; "plan_toggle")]
    #[test_case(key::TASKS, BuiltinAction::Tasks ; "tasks")]
    #[test_case(key::MODEL_PICKER, BuiltinAction::ModelPicker ; "model_picker")]
    #[test_case(key::SHOW_ALL_THINKING, BuiltinAction::ShowAllThinking ; "show_all_thinking")]
    #[test_case(key::COLLAPSE_ALL_THINKING, BuiltinAction::CollapseAllThinking ; "collapse_all_thinking")]
    #[test_case(key::DELETE_WORD, BuiltinAction::DeleteWord ; "delete_word")]
    #[test_case(key::KILL_LINE, BuiltinAction::KillLine ; "kill_line")]
    #[test_case(key::LINE_START, BuiltinAction::LineStart ; "line_start")]
    #[test_case(key::LINE_END, BuiltinAction::LineEnd ; "line_end")]
    #[test_case(key::SCROLL_HALF_UP, BuiltinAction::ScrollHalfUp ; "scroll_half_up")]
    #[test_case(key::SCROLL_HALF_DOWN, BuiltinAction::ScrollHalfDown ; "scroll_half_down")]
    #[test_case(key::SCROLL_TOP, BuiltinAction::ScrollTop ; "scroll_top")]
    #[test_case(key::SCROLL_BOTTOM, BuiltinAction::ResumeAutoScroll ; "scroll_bottom")]
    #[test_case(key::BACKGROUND, BuiltinAction::MoveToBackground ; "move_to_background")]
    #[test_case(key::POP_QUEUE, BuiltinAction::PopQueue ; "pop_queue")]
    #[test_case(key::EDIT_INPUT, BuiltinAction::EditInput ; "edit_input")]
    #[test_case(key::UNDO, BuiltinAction::Undo ; "undo")]
    #[test_case(key::DEFER_INPUT, BuiltinAction::DeferInput ; "defer_input")]
    fn bind_is_the_default_key_of_its_action(bind: Bind, action: BuiltinAction) {
        let defaults = KeymapSnapshot::default();
        assert_eq!(
            defaults.chord(action),
            Some(canonical_key(bind.code, bind.modifiers))
        );
        assert_eq!(default_key_of(action).as_deref(), Some(bind.label));
    }

    #[test]
    fn every_context_has_at_least_one_keybind() {
        for ctx in all_contexts() {
            let has_own = KEYBINDS.iter().any(|kb| kb.context == ctx);
            let has_parent = ctx
                .parent()
                .is_some_and(|p| KEYBINDS.iter().any(|kb| kb.context == p));
            assert!(
                has_own || has_parent,
                "context {:?} has no keybinds and no parent with keybinds",
                ctx,
            );
        }
    }

    #[test]
    fn no_duplicate_entries() {
        for (i, a) in KEYBINDS.iter().enumerate() {
            for (j, b) in KEYBINDS.iter().enumerate() {
                if i != j && a.context == b.context {
                    assert!(
                        a.label.flat_str() != b.label.flat_str() || a.description != b.description,
                        "duplicate keybind: {} - {} in {:?}",
                        a.label.flat_str(),
                        a.description,
                        a.context,
                    );
                }
            }
        }
    }
}
