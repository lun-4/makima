//! A thread whose folder is gone. It can be read and nothing else, until the
//! folder is back.

use crossterm::event::{KeyCode, KeyEvent};
use ratatui::Frame;
use ratatui::layout::{Constraint, Layout, Rect};
use ratatui::style::Style;
use ratatui::text::Line;
use ratatui::widgets::{Paragraph, Wrap};
use ukai_protocol::{Remedy, ThreadInfo};

use crate::components::scrollbar::saturating_u16;
use crate::markdown::{plain_lines, text_to_lines};
use crate::theme;

use super::daemon::World;
use super::transcript::Said;

const COPY_AGAIN: &str =
    "The copy it worked in is gone, so nothing can run here. Press c to copy the project again.";
const RELOCATE: &str =
    "The project's folder is gone, so nothing can run here. Press l to say where it is now.";
const ONLY_READ: &str = "The folder it worked in is gone, so nothing can run here.";
/// Of what a tool printed.
const OUTPUT_LINES: usize = 12;
const PAGE_OVERLAP: u16 = 2;

pub(super) const HINTS: &[(&str, &str)] = &[
    ("↑↓", "scroll"),
    ("c", "copy again"),
    ("l", "relocate"),
    ("Esc", "back"),
];

pub(super) struct Reader {
    pub(super) thread: ThreadInfo,
    said: Vec<Said>,
    /// From the end, where reading starts.
    above_end: u16,
    page: u16,
    most: u16,
}

impl Reader {
    pub(super) fn new(thread: ThreadInfo, said: Vec<Said>) -> Self {
        Self {
            thread,
            said,
            above_end: 0,
            page: 0,
            most: 0,
        }
    }

    pub(super) fn scroll(&mut self, rows: i32) {
        let to = i32::from(self.above_end) - rows;
        self.above_end = to.clamp(0, i32::from(self.most)) as u16;
    }

    /// Whether the key was for scrolling.
    pub(super) fn handle_key(&mut self, key: KeyEvent) -> bool {
        let page = i32::from(self.page.saturating_sub(PAGE_OVERLAP).max(1));
        match key.code {
            KeyCode::Up => self.scroll(-1),
            KeyCode::Down => self.scroll(1),
            KeyCode::PageUp => self.scroll(-page),
            KeyCode::PageDown => self.scroll(page),
            KeyCode::Home => self.above_end = self.most,
            KeyCode::End => self.above_end = 0,
            _ => return false,
        }
        true
    }

    pub(super) fn draw(&mut self, frame: &mut Frame, area: Rect, world: &World) {
        let t = theme::current();
        let why = match self.thread.remedy(&world.projects) {
            Some(Remedy::CopyAgain(_)) => COPY_AGAIN,
            Some(Remedy::Relocate(_)) => RELOCATE,
            None => ONLY_READ,
        };
        let why = Paragraph::new(vec![
            Line::styled(world.place_of(&self.thread), t.accent),
            Line::styled(format!("{}: {why}", self.thread.cwd), t.todo_in_progress),
        ])
        .wrap(Wrap { trim: false });
        let rows = saturating_u16(why.line_count(area.width));
        let [head, _, body] = Layout::vertical([
            Constraint::Length(rows),
            Constraint::Length(1),
            Constraint::Min(0),
        ])
        .areas(area);
        frame.render_widget(why, head);
        let text = Paragraph::new(self.lines(body.width)).wrap(Wrap { trim: false });
        self.page = body.height;
        self.most = saturating_u16(text.line_count(body.width)).saturating_sub(body.height);
        self.above_end = self.above_end.min(self.most);
        frame.render_widget(text.scroll((self.most - self.above_end, 0)), body);
    }

    fn lines(&self, width: u16) -> Vec<Line<'static>> {
        let t = theme::current();
        let plain = Style::new();
        let mut lines = Vec::new();
        for said in &self.said {
            match said {
                Said::User(text) => lines.extend(plain_lines(text, "you> ", t.user, t.user)),
                Said::Agent(text) => {
                    lines.extend(text_to_lines(text, "", plain, plain, width, None));
                }
                Said::Tool { name, input } => {
                    lines.push(Line::styled(format!("● {name}> {input}"), t.tool));
                    continue;
                }
                Said::Output { text, is_error } => {
                    let style = if *is_error { t.error } else { t.tool_dim };
                    let shown = text.lines().take(OUTPUT_LINES);
                    lines.extend(shown.map(|line| Line::styled(format!("  {line}"), style)));
                    let more = text.lines().count().saturating_sub(OUTPUT_LINES);
                    if more > 0 {
                        lines.push(Line::styled(format!("  ({more} more lines)"), t.tool_dim));
                    }
                }
            }
            lines.push(Line::default());
        }
        lines
    }
}
