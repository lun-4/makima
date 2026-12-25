use crate::components::scrollbar::saturating_u16;
use crate::theme::{self, Theme};

use makima_lua::WindowSize;
use ratatui::Frame;
use ratatui::layout::Rect;
use ratatui::style::Style;
use ratatui::text::Line;
use ratatui::widgets::{Block, BorderType, Clear, Paragraph, Wrap};

pub const CHROME_LINES: u16 = 2;

/// A centered window. [`WindowSize`] decides how large it is.
pub struct Modal<'a> {
    pub title: &'a str,
    pub size: &'a mut WindowSize,
}

impl Modal<'_> {
    pub fn render(self, frame: &mut Frame, area: Rect, content_rows: u32) -> (Rect, Rect) {
        let (width, height) = self.size.fit(
            area.width,
            area.height,
            saturating_u16(content_rows).saturating_add(CHROME_LINES),
        );
        let popup = centered(area, width, height);

        frame.render_widget(Clear, popup);

        let block = panel_block(self.title).style(Style::new().bg(theme::current().background));
        let inner = block.inner(popup);
        frame.render_widget(block, popup);
        (popup, inner)
    }

    /// Width of the area `render` draws content in, so callers can measure
    /// wrapped content before rendering.
    pub fn inner_width(area: Rect) -> u16 {
        WindowSize::width(area.width).saturating_sub(CHROME_LINES)
    }
}

pub(crate) fn centered(area: Rect, width: u16, height: u16) -> Rect {
    Rect::new(
        area.x + area.width.saturating_sub(width) / 2,
        area.y + area.height.saturating_sub(height) / 2,
        width,
        height,
    )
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
    let rows = Paragraph::new(lines)
        .wrap(Wrap { trim: false })
        .line_count(width.saturating_sub(CHROME_LINES));
    saturating_u16(rows).saturating_add(CHROME_LINES)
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
