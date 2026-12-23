//! QR codes in a terminal, for the camera of a phone.

use qrcode::{Color, EcLevel, QrCode};
use ratatui::Frame;
use ratatui::layout::Rect;
use ratatui::style::{Color as Paint, Style};
use ratatui::text::Line;
use ratatui::widgets::{Clear, Paragraph, Wrap};
use unicode_width::UnicodeWidthStr;

use crate::theme;

/// A camera needs light around the code. The norm says 4, and phones do with 2.
const MARGIN: usize = 2;
const SCAN: &str =
    "Scan it with your phone. It works once, for 10 minutes. c copies it, Esc closes.";
const NO_PAGE: &str = "Open the web client on your phone and scan this there. With `makima daemon --phone-page <URL>` the code opens the page by itself.";
const TOO_SMALL: &str = "This window is too small for the code. Make it larger, or copy the text with c and open it on the phone:";

/// The code as lines of half blocks, light on dark. `None` when {text} is too long for one.
pub fn qr_code(text: &str) -> Option<Vec<String>> {
    let code = QrCode::with_error_correction_level(text, EcLevel::L).ok()?;
    let side = code.width() + 2 * MARGIN;
    let is_light = |x: usize, y: usize| {
        let inside = |at: usize| at.checked_sub(MARGIN).filter(|at| *at < code.width());
        match (inside(x), inside(y)) {
            (Some(x), Some(y)) => code[(x, y)] == Color::Light,
            _ => y < side,
        }
    };
    let row = |y: usize| {
        (0..side)
            .map(|x| match (is_light(x, y), is_light(x, y + 1)) {
                (true, true) => '█',
                (true, false) => '▀',
                (false, true) => '▄',
                (false, false) => ' ',
            })
            .collect()
    };
    Some((0..side).step_by(2).map(row).collect())
}

pub(super) fn draw(frame: &mut Frame, area: Rect, text: &str, opens: bool) {
    let t = theme::current();
    let code = qr_code(text).unwrap_or_default();
    let help = if opens { SCAN } else { NO_PAGE };
    let width = code.first().map_or(0, |line| line.width());
    let fits = !code.is_empty()
        && width <= usize::from(area.width)
        && code.len() + 2 <= usize::from(area.height);
    frame.render_widget(Clear, area);
    let background = Style::new().bg(t.background);
    if !fits {
        let lines = vec![
            Line::styled(TOO_SMALL, t.todo_in_progress),
            Line::default(),
            Line::raw(text.to_owned()),
        ];
        let page = Paragraph::new(lines).wrap(Wrap { trim: false });
        frame.render_widget(page.style(background), area);
        return;
    }
    // The colours of a theme may be too close for a camera.
    let ink = Style::new()
        .fg(Paint::Rgb(255, 255, 255))
        .bg(Paint::Rgb(0, 0, 0));
    let mut lines: Vec<Line> = code.into_iter().map(|row| Line::styled(row, ink)).collect();
    lines.push(Line::styled(help, t.item_desc));
    let page = Paragraph::new(lines).centered().style(background);
    frame.render_widget(page, area);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_code_is_square_and_has_light_around_it() {
        let code = qr_code("https://example.org/#phone1").unwrap();
        let width = code[0].chars().count();
        assert!(code.len() == width.div_ceil(2));
        assert!(code[0].chars().all(|half| half == '█'));
        // The last line is half a line, as the number of rows is odd.
        let (last, others) = code.split_last().unwrap();
        assert!(last.chars().all(|half| half == '▀'));
        let is_framed = |line: &String| line.starts_with("██") && line.ends_with("██");
        assert!(others.iter().all(is_framed));
    }
}
