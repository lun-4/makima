use crate::theme::{self, Theme};

use ratatui::Frame;
use ratatui::layout::{Constraint, Flex, Layout, Rect};
use ratatui::style::Style;
use ratatui::text::Line;
use ratatui::widgets::{Block, BorderType, Clear, Paragraph, Wrap};

pub const CHROME_LINES: u16 = 2;

/// Popup size as a share of the screen. Every overlay picks one of these, so
/// overlays that should look alike share a size by name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ModalSize {
    pub width_percent: u16,
    pub max_height_percent: u16,
}

impl ModalSize {
    pub const PICKER: Self = Self::new(65, 80);
    pub const FILES: Self = Self::new(60, 80);
    pub const HELP: Self = Self::new(50, 80);
    pub const SEARCH: Self = Self::new(50, 60);

    const fn new(width_percent: u16, max_height_percent: u16) -> Self {
        Self {
            width_percent,
            max_height_percent,
        }
    }
}

pub struct Modal<'a> {
    pub title: &'a str,
    pub size: ModalSize,
}

impl Modal<'_> {
    pub fn render(&self, frame: &mut Frame, area: Rect, content_height: u16) -> (Rect, Rect) {
        let max_h = (area.height as u32 * self.size.max_height_percent as u32 / 100) as u16;
        let total_h = (content_height + CHROME_LINES)
            .min(max_h)
            .max(CHROME_LINES + 1);

        let [popup] = Layout::vertical([Constraint::Length(total_h)])
            .flex(Flex::Center)
            .areas(area);
        let popup = self.centered_columns(popup);

        frame.render_widget(Clear, popup);

        let block = panel_block(self.title).style(Style::new().bg(theme::current().background));
        let inner = block.inner(popup);
        frame.render_widget(block, popup);
        (popup, inner)
    }

    /// Width of the area `render` draws content in, so callers can measure
    /// wrapped content before rendering.
    pub fn inner_width(&self, area: Rect) -> u16 {
        self.centered_columns(area)
            .width
            .saturating_sub(CHROME_LINES)
    }

    fn centered_columns(&self, area: Rect) -> Rect {
        let [columns] = Layout::horizontal([Constraint::Percentage(self.size.width_percent)])
            .flex(Flex::Center)
            .areas(area);
        columns
    }
}

pub(crate) fn panel_block(title: &str) -> Block<'static> {
    let t = theme::current();
    Block::bordered()
        .border_type(BorderType::Rounded)
        .border_style(t.panel_border)
        .title(title.to_string())
        .title_style(t.panel_title)
}

/// Rows `lines` fill when wrapped inside a panel `width` columns wide,
/// border included.
pub(crate) fn framed_height(lines: Vec<Line<'static>>, width: u16) -> u16 {
    Paragraph::new(lines)
        .wrap(Wrap { trim: false })
        .line_count(width.saturating_sub(CHROME_LINES)) as u16
        + CHROME_LINES
}

pub(crate) fn render_form(
    t: &Theme,
    title: &str,
    frame: &mut Frame,
    area: Rect,
    lines: Vec<Line<'static>>,
) {
    let paragraph = Paragraph::new(lines)
        .style(Style::new().fg(t.foreground))
        .wrap(Wrap { trim: false })
        .block(panel_block(title));
    frame.render_widget(paragraph, area);
}
