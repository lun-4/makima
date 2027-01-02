//! The status gutter and label chip that open every message and tool call.
//!
//! Both are painted while drawing. The laid out lines keep the plain `label > `
//! text, which is as wide as its chip, so wrapping, search and copying never
//! see the chip.

use ratatui::layout::Rect;
use ratatui::style::{Color, Style};
use ratatui::text::{Line, Span};

use super::{DisplayMessage, DisplayRole, message_prefix, message_style};
use crate::animation::{pulse, spinner_frame};
use crate::components::ToolStatus;
use crate::components::tool_display::{CHIP_SEPARATOR, status_style};
use crate::theme::{self, dim_style};

/// Columns left of the transcript text. They are the left edge of a chip. A
/// spinner turns there while work without a chip runs.
pub(super) const GUTTER: u16 = 1;

const POWERLINE_ARROW: &str = "\u{e0b0}";
const PLAIN_ARROW: &str = ">";

/// How far a chip fades into the background at the low point of its pulse. Much
/// further, and its label is hard to read.
const PULSE_DEPTH: f32 = 0.35;

/// What closes a chip.
pub(super) fn chip_end(powerline_arrows: bool) -> &'static str {
    if powerline_arrows {
        POWERLINE_ARROW
    } else {
        PLAIN_ARROW
    }
}

/// A chip of {parts}, each its text on its fill. With the powerline arrow the fills meet; with the
/// plain one a `>` stands between them. {chip_end} closes it.
pub(super) fn chip_spans(
    parts: impl IntoIterator<Item = (String, Color)>,
    chip_end: &'static str,
) -> Vec<Span<'static>> {
    let on_fill = |fill: Color| Style::new().fg(theme::current().background).bg(fill);
    let mut spans = Vec::new();
    let mut last: Option<Color> = None;
    for (text, fill) in parts {
        if let Some(before) = last
            && chip_end == PLAIN_ARROW
        {
            spans.push(Span::styled(chip_end, Style::new().fg(before).bg(fill)));
        }
        spans.push(Span::styled(text, on_fill(fill).bold()));
        last = Some(fill);
    }
    spans.extend(last.map(|fill| Span::styled(chip_end, Style::new().fg(fill))));
    spans
}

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
    chip_dim: f32,
    chip_end: &'static str,
}

impl Marks {
    pub fn new(elapsed_ms: u128, powerline_arrows: bool) -> Self {
        Self {
            spinner: spinner_frame(elapsed_ms),
            chip_dim: pulse(elapsed_ms) * PULSE_DEPTH,
            chip_end: chip_end(powerline_arrows),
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

    /// Running work shows as a pulse of the whole chip, because a glyph on its
    /// fill is hard to see in a small font. Without a chip it shows as a spinner.
    fn mark(self, style: Style, running: bool, chip: bool) -> Mark {
        let style = if running && chip {
            dim_style(style, self.chip_dim)
        } else {
            style
        };
        Mark {
            color: style.fg.unwrap_or(theme::current().foreground),
            spinner: (running && !chip).then_some(self.spinner),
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
    pub fn gutter(self) -> Line<'static> {
        let style = match self.chip_end {
            Some(_) => self.chip_style(),
            None => Style::new().fg(self.color),
        };
        Line::from(Span::styled(self.spinner.unwrap_or(' ').to_string(), style))
    }

    /// Turns the `label > ` span that opens {line} into a chip.
    pub fn paint_label(self, line: &mut Line<'static>) {
        let Some(chip_end) = self.chip_end else {
            return;
        };
        let Some(label) = line
            .spans
            .first()
            .and_then(|span| span.content.strip_suffix(CHIP_SEPARATOR))
            .map(|label| format!("{label} "))
        else {
            return;
        };
        let mut chip = chip_spans([(label, self.color)], chip_end);
        chip.push(Span::raw(" "));
        line.spans.splice(..1, chip);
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
    use crate::animation::{PULSE_PERIOD_MS, spinner_frame};
    use crate::components::tool_display::{CHIP_SEPARATOR, status_style};
    use crate::components::{DisplayMessage, DisplayRole, ToolStatus};
    use crate::theme;
    use crate::wrap::total_rows;
    use ratatui::layout::Rect;
    use ratatui::style::{Modifier, Style};
    use ratatui::text::{Line, Span};
    use test_case::test_case;

    const LABEL: &str = "claude-opus-5-6";
    const BODY: &str = "one two three";
    const WIDEST: u16 = 40;

    fn labelled() -> Vec<Line<'static>> {
        vec![Line::from(vec![
            Span::raw(format!("{LABEL}{CHIP_SEPARATOR}")),
            Span::raw(BODY),
        ])]
    }

    fn is_filled(span: &Span<'_>, mark: Mark) -> bool {
        span.style.bg == Some(mark.color) && span.style.fg == Some(theme::current().background)
    }

    #[test_case(ToolStatus::InProgress; "running")]
    #[test_case(ToolStatus::Success; "success")]
    #[test_case(ToolStatus::Error; "error")]
    fn chip_fills_the_gutter(status: ToolStatus) {
        let _guard = theme::theme_test_guard();
        let mark = Marks::new(0, true).tool(status);
        let gutter = mark.gutter();
        assert_eq!(gutter.width(), usize::from(GUTTER));
        assert!(gutter.spans.iter().all(|span| is_filled(span, mark)));
        assert_eq!(gutter.spans[0].content, " ");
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
        mark.paint_label(&mut painted[0]);

        let spans = &painted[0].spans;
        assert_eq!(spans[0].content, format!("{LABEL} "));
        assert!(is_filled(&spans[0], mark));
        assert!(!spans[0].style.add_modifier.contains(Modifier::REVERSED));
        assert_eq!(spans[1].content, chip_end);
        assert_eq!(spans[1].style, Style::new().fg(mark.color));
        for width in 1..=WIDEST {
            assert_eq!(total_rows(&painted, width), total_rows(&plain, width));
        }
    }

    #[test_case(ToolStatus::InProgress, true; "running")]
    #[test_case(ToolStatus::Success, false; "success")]
    #[test_case(ToolStatus::Error, false; "error")]
    fn only_a_running_chip_pulses(status: ToolStatus, pulses: bool) {
        let _guard = theme::theme_test_guard();
        let [rest, low] =
            [0, PULSE_PERIOD_MS / 2].map(|elapsed| Marks::new(elapsed, true).tool(status).color);
        assert_eq!(Some(rest), status_style(status).fg);
        assert_eq!(rest != low, pulses);
    }

    #[test_case(DisplayRole::Assistant, ' '; "chip")]
    #[test_case(DisplayRole::Thinking, spinner_frame(0); "no_chip")]
    fn only_work_without_a_chip_spins(role: DisplayRole, glyph: char) {
        let _guard = theme::theme_test_guard();
        let gutter = Marks::new(0, true).streaming(&role).gutter();
        assert_eq!(gutter.spans[0].content, glyph.to_string());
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

    #[test_case(Rect::new(3, 1, 10, 5) => Rect::new(4, 1, 9, 5); "roomy")]
    #[test_case(Rect::new(0, 0, 1, 5) => Rect::new(1, 0, 0, 5); "as_narrow_as_the_gutter")]
    fn content_sits_right_of_gutter(area: Rect) -> Rect {
        content_area(area)
    }
}
