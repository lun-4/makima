use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use makima_protocol::key;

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

/// Reads the notation of `WinEvent::Key` without folding anything, because
/// plugins compare these strings: `A` keeps its case, and `shift+a`, which a
/// clicked footer hint can send, keeps its shift. The UI writes back-tab with
/// its shift in front of the other modifiers.
pub(in crate::wire) fn parse_key(name: &str) -> Option<key::KeyEvent> {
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

pub(in crate::wire) fn key_name(event: &key::KeyEvent) -> String {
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
pub(in crate::wire) fn wire_key(event: KeyEvent) -> Option<key::KeyEvent> {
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

pub(in crate::wire) fn terminal_key(event: key::KeyEvent) -> KeyEvent {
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
}
