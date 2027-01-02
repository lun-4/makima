use crate::components::ModalScroll;
use crate::components::Overlay;
use crate::components::keybindings::{
    self, ALT_SEP, KEYBINDS, KeybindContext, ResolvedLabel, all_contexts, key,
};
use crate::components::modal::Modal;
use crate::components::scrollbar::{ScrollbarHit, render_vertical_scrollbar};
use crate::theme;

use crossterm::event::{KeyCode, KeyEvent};
use makima_lua::{BuiltinAction, KeymapRhs, WindowKind, WindowSize, canonical_key, chord_label};
use ratatui::Frame;
use ratatui::layout::Rect;
use ratatui::text::{Line, Span};
use ratatui::widgets::Paragraph;
use unicode_width::UnicodeWidthStr;

const TITLE: &str = " Keybindings ";
const KEY_COL_GAP: usize = 2;
const PREFIX_TOP: &str = "  ";
const PREFIX_CHILD: &str = "    ";
const PLUGINS_SECTION: &str = "Plugins";

const INPUT_PREFIXES: &[(&str, &str)] = &[
    ("!", "Run shell command (visible to agent)"),
    ("!!", "Run shell command (hidden from agent)"),
];

pub struct HelpModal {
    open: bool,
    scroll: ModalScroll,
    scrollbar_hit: Option<ScrollbarHit>,
}

fn key_spans(label: ResolvedLabel, pad: usize, prefix: &str) -> Vec<Span<'static>> {
    let theme = theme::current();
    match label {
        ResolvedLabel::Single(s) => {
            let w = UnicodeWidthStr::width(s.as_ref());
            let trailing = pad.saturating_sub(w);
            vec![Span::styled(
                format!("{prefix}{s}{:trailing$}", ""),
                theme.keybind_key,
            )]
        }
        ResolvedLabel::Alt(a, b) => multi_key_spans(&[a, b], pad, prefix, &theme),
        ResolvedLabel::Multi(keys) => multi_key_spans(keys, pad, prefix, &theme),
    }
}

fn multi_key_spans(
    keys: &[&'static str],
    pad: usize,
    prefix: &str,
    theme: &crate::theme::Theme,
) -> Vec<Span<'static>> {
    let sep_w = UnicodeWidthStr::width(ALT_SEP);
    let content_w: usize = keys
        .iter()
        .map(|k| UnicodeWidthStr::width(*k))
        .sum::<usize>()
        + sep_w * keys.len().saturating_sub(1);
    let trailing = pad.saturating_sub(content_w);
    let mut spans = Vec::with_capacity(keys.len() * 2);
    for (i, k) in keys.iter().enumerate() {
        if i > 0 {
            spans.push(Span::styled(ALT_SEP, theme.keybind_desc));
        }
        let text = if i == 0 && i == keys.len() - 1 {
            format!("{prefix}{k}{:trailing$}", "")
        } else if i == 0 {
            format!("{prefix}{k}")
        } else if i == keys.len() - 1 {
            format!("{k}{:trailing$}", "")
        } else {
            (*k).to_string()
        };
        spans.push(Span::styled(text, theme.keybind_key));
    }
    spans
}

impl HelpModal {
    pub fn new() -> Self {
        Self {
            open: false,
            scroll: ModalScroll::new_top(),
            scrollbar_hit: None,
        }
    }

    pub fn is_open(&self) -> bool {
        self.open
    }

    pub fn toggle(&mut self) {
        self.open = !self.open;
        self.scroll.reset();
    }

    pub fn close(&mut self) {
        self.open = false;
        self.scroll.reset();
    }

    pub fn scroll(&mut self, delta: i32) {
        self.scroll.scroll(delta);
    }

    pub fn scroll_to_line(&mut self, line: u32) {
        self.scroll.scroll_to(line);
    }

    pub fn scrollbar_hit(&self) -> Option<ScrollbarHit> {
        self.scrollbar_hit
    }

    pub fn content_len(&self) -> u32 {
        self.scroll.content_len()
    }

    pub fn scroll_line(&self) -> u32 {
        self.scroll.offset()
    }

    pub fn handle_key(&mut self, key_event: KeyEvent) -> bool {
        let close = key_event.code == KeyCode::Esc
            || keybindings::is_key_of(BuiltinAction::Help, key_event)
            || key::QUIT.matches(key_event);
        if close {
            self.close();
            return true;
        }
        self.scroll.handle_key(key_event);
        true
    }

    pub fn view(&mut self, frame: &mut Frame, area: Rect) -> Rect {
        self.scrollbar_hit = None;
        if !self.open {
            return Rect::default();
        }

        let mut lines: Vec<Line> = Vec::new();
        let theme = theme::current();

        let rows: Vec<_> = KEYBINDS
            .iter()
            .filter(|kb| kb.platform.is_visible())
            .filter_map(|kb| Some((kb.context, kb.label.resolve()?, kb.description)))
            .collect();
        let plugin_rows = plugin_rows();
        let key_col_width = rows
            .iter()
            .map(|(_, label, _)| label.display_width())
            .chain(plugin_rows.iter().map(|(label, _)| label.display_width()))
            .max()
            .unwrap_or(0)
            + KEY_COL_GAP;

        let mut first = true;
        for ctx in all_contexts() {
            if ctx.parent().is_some() {
                continue;
            }
            if !first {
                lines.push(Line::default());
            }
            first = false;

            lines.push(Line::from(Span::styled(
                format!("  {}", ctx.label()),
                theme.keybind_section,
            )));

            for (_, label, description) in rows.iter().filter(|(context, ..)| *context == ctx) {
                let mut spans = key_spans(label.clone(), key_col_width, PREFIX_TOP);
                spans.push(Span::styled(*description, theme.keybind_desc));
                lines.push(Line::from(spans));
            }

            for child in all_contexts() {
                if child.parent() != Some(ctx) {
                    continue;
                }
                let child_binds: Vec<_> = rows
                    .iter()
                    .filter(|(context, ..)| *context == child)
                    .collect();
                if child_binds.is_empty() {
                    continue;
                }
                lines.push(Line::default());
                lines.push(Line::from(Span::styled(
                    format!("    {}", child.label()),
                    theme.keybind_section,
                )));
                for (_, label, description) in child_binds {
                    let mut spans =
                        key_spans(label.clone(), key_col_width - KEY_COL_GAP, PREFIX_CHILD);
                    spans.push(Span::styled(*description, theme.keybind_desc));
                    lines.push(Line::from(spans));
                }
            }

            if ctx == KeybindContext::Editing {
                lines.push(Line::default());
                lines.push(Line::from(Span::styled(
                    "    Input Prefixes",
                    theme.keybind_section,
                )));
                for &(pfx, desc) in INPUT_PREFIXES {
                    let mut spans = key_spans(
                        ResolvedLabel::Single(pfx.into()),
                        key_col_width - KEY_COL_GAP,
                        PREFIX_CHILD,
                    );
                    spans.push(Span::styled(desc, theme.keybind_desc));
                    lines.push(Line::from(spans));
                }
            }
        }

        if !plugin_rows.is_empty() {
            lines.push(Line::default());
            lines.push(Line::from(Span::styled(
                format!("  {PLUGINS_SECTION}"),
                theme.keybind_section,
            )));
            for (label, desc) in plugin_rows {
                let mut spans = key_spans(label, key_col_width, PREFIX_TOP);
                spans.push(Span::styled(desc, theme.keybind_desc));
                lines.push(Line::from(spans));
            }
        }

        let total = lines.len() as u32;
        let modal = Modal {
            title: TITLE,
            size: &mut WindowSize::new(WindowKind::List),
        };
        let (popup, inner) = modal.render(frame, area, total);
        let viewport_h = inner.height;
        self.scroll.update_dimensions(total, viewport_h);
        let scroll = self.scroll.offset();

        let paragraph = Paragraph::new(lines.split_off(scroll as usize));
        frame.render_widget(paragraph, inner);

        if total > u32::from(viewport_h) {
            self.scrollbar_hit = render_vertical_scrollbar(frame, inner, total, scroll);
        }

        popup
    }
}

/// The keys that plugins bound to functions of their own and described.
fn plugin_rows() -> Vec<(ResolvedLabel, String)> {
    keybindings::live()
        .entries
        .iter()
        .filter(|entry| entry.rhs == KeymapRhs::Callback && !entry.desc.is_empty())
        .map(|entry| {
            let chord = canonical_key(entry.key, entry.modifiers);
            (
                ResolvedLabel::Single(chord_label(chord).into()),
                entry.desc.clone(),
            )
        })
        .collect()
}

impl Overlay for HelpModal {
    fn is_open(&self) -> bool {
        self.is_open()
    }

    fn close(&mut self) {
        self.close()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::components::key as key_ev;
    use crossterm::event::KeyCode;
    use test_case::test_case;

    #[test_case(key_ev(KeyCode::Esc)       ; "esc_closes")]
    #[test_case(key::QUIT.to_key_event()    ; "ctrl_c_closes")]
    #[test_case(key::HELP.to_key_event()    ; "ctrl_h_closes")]
    fn handle_key_closes(k: KeyEvent) {
        let mut modal = HelpModal::new();
        modal.toggle();
        assert!(modal.handle_key(k));
        assert!(!modal.is_open());
    }

    #[test]
    fn handle_key_consumes_all() {
        let mut modal = HelpModal::new();
        modal.toggle();
        assert!(modal.handle_key(key_ev(KeyCode::Char('a'))));
        assert!(modal.is_open());
    }
}
