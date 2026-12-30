//! What lets a device in: a QR code for the camera of a phone, and a command for a machine.

use ratatui::Frame;
use ratatui::layout::{Constraint, Flex, Layout, Rect};
use ratatui::style::{Color, Style};
use ratatui::text::Line;
use ratatui::widgets::{Clear, Paragraph, Wrap};
use ukai_protocol::{DARK_MODULE, Invitation};
use unicode_width::UnicodeWidthStr;

use makima_ui::components::hint_line;
use makima_ui::components::modal::{CHROME_LINES, panel_block};
use makima_ui::components::scrollbar::saturating_u16;
use makima_ui::theme;

use super::parts::COPY_HINT;

/// A camera needs light around the code. The norm says 4, and phones do with 2.
const MARGIN: usize = 2;
const TITLE: &str = " Add a device ";
const TEXT_WIDTH: u16 = 76;
const SCAN: &str = "Phone: scan the code with the ukai app or the camera.";
const SCAN_WITHOUT_PAGE: &str = "Phone: scan the code with the ukai app. With `makima ukai daemon --phone-page <URL>` the camera opens the web client.";
const TOO_SMALL: &str = "Phone: make this window larger to see the QR code.";
const MACHINE: &str = "Machine: run this there, with a daemon running.";
const LIFETIME: &str = "The code works once, for 10 minutes.";

/// A QR code as lines of half blocks, light on dark.
pub fn qr_lines(code: &[String]) -> Vec<String> {
    if code.is_empty() {
        return Vec::new();
    }
    let side = code.len() + 2 * MARGIN;
    let is_light = |x: usize, y: usize| {
        let row = y.checked_sub(MARGIN).and_then(|y| code.get(y));
        let module = x
            .checked_sub(MARGIN)
            .and_then(|x| row?.get(x..x + DARK_MODULE.len()));
        y < side && module != Some(DARK_MODULE)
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
    (0..side).step_by(2).map(row).collect()
}

/// What to do with an invitation whose code is shown.
pub fn invitation_help(invitation: &Invitation) -> [String; 4] {
    let scan = match invitation.url {
        Some(_) => SCAN,
        None => SCAN_WITHOUT_PAGE,
    };
    help(scan, invitation)
}

fn help(phone: &str, invitation: &Invitation) -> [String; 4] {
    let command = invitation.command();
    [
        phone.to_owned(),
        MACHINE.to_owned(),
        command,
        LIFETIME.to_owned(),
    ]
}

pub(super) fn draw(frame: &mut Frame, area: Rect, invitation: &Invitation) {
    let code = qr_lines(&invitation.qr);
    let side = saturating_u16(code.first().map_or(0, |line| line.width()));
    let rows = saturating_u16(code.len());
    let width = area
        .width
        .min(side.max(TEXT_WIDTH).saturating_add(CHROME_LINES));
    let text = |lines: [String; 4]| {
        let lines = lines.map(Line::raw).into_iter();
        let lines: Vec<Line> = lines.chain([hint_line(COPY_HINT)]).collect();
        let text = Paragraph::new(lines).wrap(Wrap { trim: false });
        let height = saturating_u16(text.line_count(width.saturating_sub(CHROME_LINES)));
        (text, height)
    };
    let (mut help_text, mut help_rows) = text(invitation_help(invitation));
    let needed = rows.saturating_add(help_rows).saturating_add(CHROME_LINES);
    let fits = rows > 0 && needed <= area.height && side.saturating_add(CHROME_LINES) <= width;
    let code_rows = if fits { rows } else { 0 };
    if !fits {
        (help_text, help_rows) = text(help(TOO_SMALL, invitation));
    }

    let height = code_rows + help_rows + CHROME_LINES;
    let [popup] = Layout::vertical([Constraint::Length(height)])
        .flex(Flex::Center)
        .areas(area);
    let [popup] = Layout::horizontal([Constraint::Length(width)])
        .flex(Flex::Center)
        .areas(popup);
    let block = panel_block(TITLE).style(Style::new().bg(theme::current().background));
    let inner = block.inner(popup);
    frame.render_widget(Clear, popup);
    frame.render_widget(block, popup);
    let [above, below] =
        Layout::vertical([Constraint::Length(code_rows), Constraint::Fill(1)]).areas(inner);
    // The colours of a theme may be too close for a camera.
    let ink = Style::new()
        .fg(Color::Rgb(255, 255, 255))
        .bg(Color::Rgb(0, 0, 0));
    let code: Vec<Line> = code.into_iter().map(|row| Line::styled(row, ink)).collect();
    frame.render_widget(Paragraph::new(code).centered(), above);
    frame.render_widget(help_text, below);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_code_has_two_rows_in_a_line_and_light_around_it() {
        let code = ["###", "#.#", "..#"].map(str::to_owned);
        assert_eq!(
            qr_lines(&code),
            ["███████", "██ ▄ ██", "████▄██", "▀▀▀▀▀▀▀"]
        );
        assert!(qr_lines(&[]).is_empty());
    }
}
