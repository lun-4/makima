//! The status gutter and label chip that open every message and tool call.
//!
//! Both are painted while drawing. The laid out lines keep the plain `label> `
//! text, which is as wide as its chip, so wrapping, search and copying never
//! see the chip.

use ratatui::layout::Rect;
use ratatui::style::{Color, Style};
use ratatui::text::{Line, Span};

use super::{DisplayMessage, DisplayRole, message_prefix, message_style};
use crate::animation::spinner_frame;
use crate::components::ToolStatus;
use crate::components::tool_display::status_style;
use crate::theme;
use makima_lua::{CALL_DONE_GLYPH, LABEL_SEPARATOR};

/// Columns left of the transcript text: the status glyph and a space.
pub(super) const GUTTER: u16 = 2;

const POWERLINE_ARROW: &str = "\u{e0b0}";
const PLAIN_ARROW: &str = ">";

/// The part of `area` that holds text, right of the gutter.
pub(super) fn content_area(area: Rect) -> Rect {
    Rect {
        x: area.x.saturating_add(GUTTER),
        width: area.width.saturating_sub(GUTTER),
        ..area
    }
}

/// What the marks of one frame have in common.
#[derive(Clone, Copy)]
pub(super) struct Marks {
    spinner: char,
    chip_end: &'static str,
}

impl Marks {
    pub fn new(elapsed_ms: u128, powerline_arrows: bool) -> Self {
        Self {
            spinner: spinner_frame(elapsed_ms),
            chip_end: if powerline_arrows {
                POWERLINE_ARROW
            } else {
                PLAIN_ARROW
            },
        }
    }

    pub fn tool(self, status: ToolStatus) -> Mark {
        self.mark(status_style(status), status == ToolStatus::InProgress, true)
    }

    /// `None` for a plan, which opens with a rule of its own.
    pub fn message(self, msg: &DisplayMessage) -> Option<Mark> {
        if msg.plan_path.is_some() {
            return None;
        }
        let style = message_style(&msg.role);
        let chip = matches!(msg.role, DisplayRole::User | DisplayRole::Assistant)
            && msg.result_preview.is_none()
            && !message_prefix(msg, &style).is_empty();
        Some(self.mark(style.prefix_style, false, chip))
    }

    pub fn streaming(self, role: &DisplayRole) -> Mark {
        self.mark(
            message_style(role).prefix_style,
            true,
            *role == DisplayRole::Assistant,
        )
    }

    fn mark(self, style: Style, running: bool, chip: bool) -> Mark {
        Mark {
            color: style.fg.unwrap_or(theme::current().foreground),
            spinner: running.then_some(self.spinner),
            chip_end: chip.then_some(self.chip_end),
        }
    }
}

#[derive(Clone, Copy)]
pub(super) struct Mark {
    color: Color,
    spinner: Option<char>,
    chip_end: Option<&'static str>,
}

impl Mark {
    /// The glyph sits on the chip, which keeps its shape when the spinner
    /// settles into the dot.
    pub fn gutter(self) -> Line<'static> {
        let style = match self.chip_end {
            Some(_) => self.chip_style(),
            None => Style::new().fg(self.color),
        };
        Line::from(match self.spinner {
            Some(frame) => Span::styled(format!("{frame} "), style),
            None => Span::styled(CALL_DONE_GLYPH, style),
        })
    }

    /// Gives a call nested in this one a chip of its own, in the color of the
    /// status glyph that sits before its label.
    pub fn paint_child(self, line: &mut Line<'static>, label_idx: usize) {
        let Some(glyph) = label_idx
            .checked_sub(1)
            .and_then(|glyph_idx| line.spans.get_mut(glyph_idx))
        else {
            return;
        };
        let child = Self {
            color: glyph.style.fg.unwrap_or(self.color),
            ..self
        };
        glyph.style = child.chip_style();
        child.paint_label(line, label_idx);
    }

    /// Turns the `label> ` span at `label_idx` into a chip.
    pub fn paint_label(self, line: &mut Line<'static>, label_idx: usize) {
        let Some(chip_end) = self.chip_end else {
            return;
        };
        let Some(label) = line
            .spans
            .get(label_idx)
            .and_then(|span| span.content.strip_suffix(LABEL_SEPARATOR))
            .map(str::to_owned)
        else {
            return;
        };
        line.spans.splice(
            label_idx..=label_idx,
            [
                Span::styled(label, self.chip_style().bold()),
                Span::styled(chip_end, Style::new().fg(self.color)),
                Span::raw(" "),
            ],
        );
    }

    /// Swaps the colors itself: selections and search jumps highlight with
    /// `Modifier::REVERSED`, which a chip that used it too would swallow.
    fn chip_style(self) -> Style {
        Style::new().fg(theme::current().background).bg(self.color)
    }
}

#[cfg(test)]
mod tests {
    use super::{GUTTER, Mark, Marks, PLAIN_ARROW, POWERLINE_ARROW, content_area};
    use crate::components::{DisplayMessage, DisplayRole, ToolStatus};
    use crate::theme;
    use crate::wrap::total_rows;
    use makima_lua::{CALL_DONE_GLYPH, LABEL_SEPARATOR};
    use ratatui::layout::Rect;
    use ratatui::style::{Modifier, Style};
    use ratatui::text::{Line, Span};
    use test_case::test_case;

    const LABEL: &str = "claude-opus-5-6";
    const BODY: &str = "one two three";
    const WIDEST: u16 = 40;

    fn labelled() -> Vec<Line<'static>> {
        vec![Line::from(vec![
            Span::raw(format!("{LABEL}{LABEL_SEPARATOR}")),
            Span::raw(BODY),
        ])]
    }

    fn is_filled(span: &Span<'_>, mark: Mark) -> bool {
        span.style.bg == Some(mark.color) && span.style.fg == Some(theme::current().background)
    }

    #[test_case(ToolStatus::InProgress, false; "running")]
    #[test_case(ToolStatus::Success, true; "success")]
    #[test_case(ToolStatus::Error, true; "error")]
    fn chip_fills_the_gutter(status: ToolStatus, has_dot: bool) {
        let _guard = theme::theme_test_guard();
        let mark = Marks::new(0, true).tool(status);
        let gutter = mark.gutter();
        assert_eq!(gutter.width(), usize::from(GUTTER));
        assert!(gutter.spans.iter().all(|span| is_filled(span, mark)));
        assert_eq!(gutter.spans[0].content == CALL_DONE_GLYPH, has_dot);
    }

    #[test]
    fn status_colors_the_whole_chip() {
        let _guard = theme::theme_test_guard();
        let marks = Marks::new(0, true);
        let theme = theme::current();
        assert_eq!(
            Some(marks.tool(ToolStatus::Success).color),
            theme.tool_success.fg
        );
        assert_eq!(
            Some(marks.tool(ToolStatus::Error).color),
            theme.tool_error.fg
        );
    }

    #[test_case(true, POWERLINE_ARROW; "arrow")]
    #[test_case(false, PLAIN_ARROW; "plain")]
    fn label_becomes_chip_without_moving_text(powerline_arrows: bool, chip_end: &str) {
        let _guard = theme::theme_test_guard();
        let mark = Marks::new(0, powerline_arrows).tool(ToolStatus::Success);
        let plain = labelled();
        let mut painted = plain.clone();
        mark.paint_label(&mut painted[0], 0);

        let spans = &painted[0].spans;
        assert_eq!(spans[0].content, LABEL);
        assert!(is_filled(&spans[0], mark));
        assert!(!spans[0].style.add_modifier.contains(Modifier::REVERSED));
        assert_eq!(spans[1].content, chip_end);
        assert_eq!(spans[1].style, Style::new().fg(mark.color));
        for width in 1..=WIDEST {
            assert_eq!(total_rows(&painted, width), total_rows(&plain, width));
        }
    }

    #[test_case(DisplayRole::User, true; "user")]
    #[test_case(DisplayRole::Assistant, true; "assistant")]
    #[test_case(DisplayRole::Thinking, false; "thinking_stays_subdued")]
    #[test_case(DisplayRole::Error, false; "error")]
    fn only_turns_get_a_chip(role: DisplayRole, chip: bool) {
        let _guard = theme::theme_test_guard();
        let msg = DisplayMessage::new(role, BODY.into());
        let mark = Marks::new(0, true).message(&msg).expect("a mark");
        assert_eq!(mark.chip_end.is_some(), chip);
        assert_eq!(is_filled(&mark.gutter().spans[0], mark), chip);
    }

    #[test_case(Rect::new(3, 1, 10, 5) => Rect::new(5, 1, 8, 5); "roomy")]
    #[test_case(Rect::new(0, 0, 1, 5) => Rect::new(2, 0, 0, 5); "narrower_than_gutter")]
    fn content_sits_right_of_gutter(area: Rect) -> Rect {
        content_area(area)
    }
}
