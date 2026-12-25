use std::borrow::Cow;

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use ratatui::Frame;
use ratatui::layout::Rect;
use ratatui::style::Style;
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Paragraph, Wrap};
use unicode_segmentation::UnicodeSegmentation;

use makima_agent::permissions::{DEFAULT_DENY_GUIDANCE, PermissionAnswer, generalized_scopes};
use makima_agent::session::AnswerKey;
#[cfg(test)]
use makima_agent::{AgentId, session::AnswerRouter};
use makima_config::ToolKey;

use crate::click::{ClickTarget, HitTarget};
use crate::components::Overlay;
use crate::components::is_ctrl;
use crate::components::keybindings::key;
use crate::components::scrollbar::saturating_u16;
use crate::components::truncate::{self, drawn_width};
use crate::highlight::TAB_SPACES;
use crate::text_buffer::TextBuffer;
use crate::theme;
use crate::wrap::{Measure, index_at};

const GUIDANCE_PREFIX: &str = "  guide ";
const INDENT: &str = "  ";
/// Goes before the further lines of a value, below the label of the first.
const NEXT_LINE_LABEL: &str = "      ";
const MAIN_ASKER_LABEL: &str = "agent ";
/// Goes before the name, as whatever comes after may be the model's.
const MODEL_ASKER_LABEL: &str = "agent named by the model: ";
const BLANK_NAME: &str = "(blank)";
/// Characters that take columns, draw nothing and are not whitespace.
const BLANKS: [char; 3] = ['\u{115f}', '\u{2800}', '\u{1d159}'];

/// One row of the request and the mark that says how much is missing.
const MIN_BODY_ROWS: u16 = 2;
/// The body starts and ends with a blank row.
const BLANK_ROWS: usize = 2;
/// The rows a paragraph can skip, less the blank row the body starts with.
const MAX_SCROLL: u16 = u16::MAX - 1;

const HINT_ALLOW_ROW: &[(&str, &str)] = &[
    ("y", "Allow"),
    ("a", "Always (project)"),
    ("A", "Always (all projects)"),
    ("s", "Session"),
];
const HINT_DENY_ROW: &[(&str, &str)] = &[
    ("n", "Deny"),
    ("d", "Deny-always (project)"),
    ("D", "Deny-always (all)"),
];
const HINT_DEFER_ROW: &[(&str, &str)] = &[(key::DEFER_INPUT.label, "defer, keep typing")];

const CONFIRM_ALLOW_PROJECT_HINTS: &[(&str, &str)] = &[
    ("Enter / y", "Confirm allow-always (project)"),
    ("any", "Cancel"),
];
const CONFIRM_ALLOW_ALL_HINTS: &[(&str, &str)] = &[
    ("Enter / y", "Confirm allow-always (all projects)"),
    ("any", "Cancel"),
];
const CONFIRM_SESSION_HINTS: &[(&str, &str)] =
    &[("Enter / y", "Confirm allow (session)"), ("any", "Cancel")];
const CONFIRM_DENY_PROJECT_HINTS: &[(&str, &str)] = &[
    ("Enter / y", "Confirm deny-always (project)"),
    ("any", "Cancel"),
];
const CONFIRM_DENY_ALL_HINTS: &[(&str, &str)] = &[
    ("Enter / y", "Confirm deny-always (all projects)"),
    ("any", "Cancel"),
];

const DENY_GUIDANCE_HINTS: &[(&str, &str)] = &[("Enter", "Deny"), ("Esc", "Cancel")];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum PromptState {
    #[default]
    Normal,
    ConfirmAllowAlwaysLocal,
    ConfirmAllowAlwaysGlobal,
    ConfirmAllowSession,
    ConfirmDenyAlwaysLocal,
    ConfirmDenyAlwaysGlobal,
    DenyEditing,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HintAction {
    Char(char),
    Enter,
    Esc,
    AnyCancel,
    Defer,
}

#[derive(Debug, Clone)]
struct HintCell {
    key: &'static str,
    desc: &'static str,
    action: HintAction,
}

impl HintCell {
    fn new(key: &'static str, desc: &'static str, action: HintAction) -> Self {
        Self { key, desc, action }
    }
}

fn hint_cells(row: &[(&'static str, &'static str)]) -> Vec<HintCell> {
    row.iter()
        .map(|&(key, desc)| {
            let action = key
                .chars()
                .next()
                .map_or(HintAction::Defer, HintAction::Char);
            HintCell::new(key, desc, action)
        })
        .collect()
}

fn confirm_row(hints: &[(&'static str, &'static str)], action: HintAction) -> Vec<Vec<HintCell>> {
    vec![vec![
        HintCell::new(hints[0].0, hints[0].1, action),
        HintCell::new("any", "Cancel", HintAction::AnyCancel),
    ]]
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct GuidanceHit {
    rect: Rect,
}

#[allow(clippy::large_enum_variant)]
pub enum PermissionPrompt {
    Closed,
    Open {
        guidance: Option<Box<GuidanceHit>>,
        ask: AnswerKey,
        tool: ToolKey,
        scopes: Vec<String>,
        allow_scopes: Vec<String>,
        state: PromptState,
        buffer: TextBuffer,
        /// Rows of a request that does not fit above the ones on screen.
        scroll: u16,
        /// Rows of the request the last frame showed.
        page: u16,
    },
}

impl Overlay for PermissionPrompt {
    fn is_open(&self) -> bool {
        matches!(self, Self::Open { .. })
    }

    fn is_modal(&self) -> bool {
        false
    }

    fn close(&mut self) {
        *self = Self::Closed;
    }
}

/// The agent behind a prompt whose chat is not on screen.
pub(crate) struct Asker {
    pub(crate) name: String,
    pub(crate) named_by_model: bool,
}

impl Asker {
    /// The row that names the agent, cut to {width} columns so that no name
    /// takes a row from the tool and the scope.
    fn row(&self, width: u16) -> Line<'static> {
        let label = match self.named_by_model {
            true => MODEL_ASKER_LABEL,
            false => MAIN_ASKER_LABEL,
        };
        let name = self.name.replace(BLANKS, " ");
        let words = name.split_whitespace().filter(|word| drawn_width(word) > 0);
        let mut name = words.collect::<Vec<_>>().join(" ");
        if name.is_empty() {
            name = BLANK_NAME.into();
        }
        let room = usize::from(width).saturating_sub(INDENT.len());
        let label = truncate::ellipsize_end(label, room, truncate::ELLIPSIS);
        let room = room - drawn_width(&label);
        let name = truncate::ellipsize_end(&name, room, truncate::ELLIPSIS);
        request_row(&label, &name)
    }
}

impl PermissionPrompt {
    pub fn new() -> Self {
        Self::Closed
    }

    #[cfg(test)]
    pub fn open(&mut self, tool: ToolKey, scopes: Vec<String>) {
        let pending = AnswerRouter::default().register(AgentId::generate());
        self.open_request(pending.key(), tool, scopes);
    }

    pub(crate) fn open_request(&mut self, ask: AnswerKey, tool: ToolKey, scopes: Vec<String>) {
        let allow_scopes = generalized_scopes(&tool, &scopes);
        let allow_scopes = if allow_scopes == scopes {
            vec![]
        } else {
            allow_scopes
        };
        *self = Self::Open {
            ask,
            tool,
            scopes,
            allow_scopes,
            state: PromptState::Normal,
            buffer: TextBuffer::new(String::new()),
            guidance: None,
            scroll: 0,
            page: 0,
        };
    }

    pub(crate) fn tool(&self) -> Option<&ToolKey> {
        match self {
            Self::Open { tool, .. } => Some(tool),
            Self::Closed => None,
        }
    }

    pub(crate) fn answer_key(&self) -> Option<&AnswerKey> {
        match self {
            Self::Open { ask, .. } => Some(ask),
            Self::Closed => None,
        }
    }

    /// Scrolls the request {delta} rows up; the next frame stops at its ends.
    pub(crate) fn scroll(&mut self, delta: i32) {
        if let Self::Open { scroll, .. } = self {
            let target = i32::from(*scroll).saturating_sub(delta);
            *scroll = saturating_u16(usize::try_from(target).unwrap_or(0));
        }
    }

    pub fn handle_key(&mut self, key: KeyEvent) -> Option<PermissionAnswer> {
        let Self::Open {
            state,
            buffer,
            page,
            ..
        } = self
        else {
            return None;
        };
        if is_ctrl(&key) && key.code == KeyCode::Char('c') {
            return Some(PermissionAnswer::Deny);
        }
        if *state == PromptState::DenyEditing {
            return match key.code {
                KeyCode::Enter => {
                    let text = buffer.value().trim().to_string();
                    if text.is_empty() {
                        Some(PermissionAnswer::Deny)
                    } else {
                        Some(PermissionAnswer::DenyWithGuidance(text))
                    }
                }
                KeyCode::Esc => {
                    *buffer = TextBuffer::new(String::new());
                    *state = PromptState::Normal;
                    None
                }
                _ => {
                    buffer.handle_key(key);
                    None
                }
            };
        }
        if key
            .modifiers
            .intersects(KeyModifiers::CONTROL | KeyModifiers::ALT)
        {
            return None;
        }
        let page = i32::from(*page);
        match key.code {
            KeyCode::PageUp => {
                self.scroll(page);
                return None;
            }
            KeyCode::PageDown => {
                self.scroll(-page);
                return None;
            }
            _ => {}
        }
        let confirm_answer = match *state {
            PromptState::ConfirmAllowAlwaysLocal => Some(PermissionAnswer::AllowAlwaysLocal),
            PromptState::ConfirmAllowAlwaysGlobal => Some(PermissionAnswer::AllowAlwaysGlobal),
            PromptState::ConfirmAllowSession => Some(PermissionAnswer::AllowSession),
            PromptState::ConfirmDenyAlwaysLocal => Some(PermissionAnswer::DenyAlwaysLocal),
            PromptState::ConfirmDenyAlwaysGlobal => Some(PermissionAnswer::DenyAlwaysGlobal),
            _ => None,
        };
        if let Some(answer) = confirm_answer {
            return match key.code {
                KeyCode::Char('y') | KeyCode::Enter => Some(answer),
                _ => {
                    *state = PromptState::Normal;
                    None
                }
            };
        }
        match key.code {
            KeyCode::Char('y') => Some(PermissionAnswer::AllowOnce),
            KeyCode::Char('n') => {
                *state = PromptState::DenyEditing;
                None
            }
            KeyCode::Char('a') => {
                *state = PromptState::ConfirmAllowAlwaysLocal;
                None
            }
            KeyCode::Char('A') => {
                *state = PromptState::ConfirmAllowAlwaysGlobal;
                None
            }
            KeyCode::Char('d') => {
                *state = PromptState::ConfirmDenyAlwaysLocal;
                None
            }
            KeyCode::Char('D') => {
                *state = PromptState::ConfirmDenyAlwaysGlobal;
                None
            }
            KeyCode::Char('s') => {
                *state = PromptState::ConfirmAllowSession;
                None
            }
            _ => None,
        }
    }

    pub fn handle_paste(&mut self, text: &str) -> bool {
        let Self::Open { state, buffer, .. } = self else {
            return false;
        };
        if *state == PromptState::DenyEditing {
            buffer.insert_text(text);
            return true;
        }
        false
    }

    /// {asker} is the row that names the agent, when it needs naming.
    fn body_lines(&self, asker: Option<Line<'static>>) -> Vec<Line<'static>> {
        let Self::Open {
            tool,
            scopes,
            allow_scopes,
            state,
            buffer,
            ..
        } = self
        else {
            return vec![];
        };
        let t = theme::current();
        let label_style = t.tool_dim;

        let mut lines = vec![Line::raw("")];
        lines.extend(asker);
        lines.push(request_row("tool  ", &tool.to_string()));
        for (i, s) in scopes.iter().enumerate() {
            let label = if i == 0 { "scope " } else { "    + " };
            lines.extend(request_rows(label, s));
        }

        if !allow_scopes.is_empty() {
            for (i, g) in allow_scopes.iter().enumerate() {
                let label = if i == 0 { "allow " } else { "    + " };
                lines.extend(request_rows(label, g));
            }
        }

        if *state == PromptState::DenyEditing {
            let text = buffer.value();
            let (display_text, cursor_pos) = if text.is_empty() {
                (DEFAULT_DENY_GUIDANCE, 0)
            } else {
                (text.as_str(), buffer.cursor_byte_offset())
            };
            let display = Span::raw(display_text);
            let cursor = display
                .styled_graphemes(Style::default())
                .find_map(|grapheme| {
                    let start = grapheme.symbol.as_ptr() as usize - display_text.as_ptr() as usize;
                    let end = start + grapheme.symbol.len();
                    (cursor_pos < end).then_some((start, end))
                });
            let (start, end) = cursor.unwrap_or((cursor_pos, cursor_pos));
            let cursor_text = cursor.map_or(" ", |_| &display_text[start..end]);
            let mut spans = vec![Span::styled(GUIDANCE_PREFIX, label_style)];
            spans.push(Span::styled(
                display_text[..start].to_string(),
                if text.is_empty() {
                    t.tool_dim
                } else {
                    Style::default()
                },
            ));
            spans.push(Span::styled(
                cursor_text.to_string(),
                Style::new().reversed(),
            ));
            spans.push(Span::styled(
                display_text[end..].to_string(),
                if text.is_empty() {
                    t.tool_dim
                } else {
                    Style::default()
                },
            ));
            lines.push(Line::from(spans));
        }

        lines.push(Line::raw(""));
        lines
    }

    fn hint_rows(&self) -> Vec<Vec<HintCell>> {
        let Self::Open { state, .. } = self else {
            return vec![];
        };
        match *state {
            PromptState::ConfirmAllowAlwaysLocal => {
                confirm_row(CONFIRM_ALLOW_PROJECT_HINTS, HintAction::Enter)
            }
            PromptState::ConfirmAllowAlwaysGlobal => {
                confirm_row(CONFIRM_ALLOW_ALL_HINTS, HintAction::Enter)
            }
            PromptState::ConfirmAllowSession => {
                confirm_row(CONFIRM_SESSION_HINTS, HintAction::Enter)
            }
            PromptState::ConfirmDenyAlwaysLocal => {
                confirm_row(CONFIRM_DENY_PROJECT_HINTS, HintAction::Enter)
            }
            PromptState::ConfirmDenyAlwaysGlobal => {
                confirm_row(CONFIRM_DENY_ALL_HINTS, HintAction::Enter)
            }
            PromptState::DenyEditing => vec![vec![
                HintCell::new(
                    DENY_GUIDANCE_HINTS[0].0,
                    DENY_GUIDANCE_HINTS[0].1,
                    HintAction::Enter,
                ),
                HintCell::new(
                    DENY_GUIDANCE_HINTS[1].0,
                    DENY_GUIDANCE_HINTS[1].1,
                    HintAction::Esc,
                ),
            ]],
            PromptState::Normal => vec![
                hint_cells(HINT_ALLOW_ROW),
                hint_cells(HINT_DENY_ROW),
                vec![HintCell::new(
                    HINT_DEFER_ROW[0].0,
                    HINT_DEFER_ROW[0].1,
                    HintAction::Defer,
                )],
            ],
        }
    }

    pub(crate) fn view(
        &mut self,
        frame: &mut Frame,
        area: Rect,
        asker: Option<&Asker>,
    ) -> Vec<HitTarget> {
        if !self.is_open() {
            return Vec::new();
        }
        let t = theme::current();
        let block = Block::default()
            .borders(ratatui::widgets::Borders::ALL)
            .border_type(ratatui::widgets::BorderType::Rounded)
            .border_style(t.panel_border)
            .title_top(Line::from(" Permission Required ").left_aligned())
            .title_style(t.panel_title);
        let inner = block.inner(area);
        frame.render_widget(block, area);
        frame.render_widget(Block::default().style(Style::new().bg(t.background)), inner);

        let body = self.body_lines(asker.map(|asker| asker.row(inner.width)));
        let guidance_start = {
            let mut measure = Measure::new(inner.width);
            let mut row = 0u16;
            let mut start = None;
            for (index, line) in body.iter().enumerate() {
                if index + 2 == body.len() {
                    start = Some(row);
                }
                row = row.saturating_add(measure.rows(line).max(1));
            }
            start
        };
        let body_rows = Paragraph::new(body.clone())
            .wrap(Wrap { trim: false })
            .line_count(inner.width);
        let rows = self.hint_rows();
        let hints = place_hints(&rows, inner.width);
        let room = inner
            .height
            .saturating_sub(hints_height(&hints))
            .max(MIN_BODY_ROWS)
            .min(inner.height);
        let fitted = self.fit_body(body_rows, room);
        let body_area = Rect {
            height: fitted.shown,
            ..inner
        };
        frame.render_widget(
            Paragraph::new(body)
                .style(Style::new().fg(t.foreground))
                .wrap(Wrap { trim: false })
                .scroll((fitted.above, 0)),
            body_area,
        );
        let mut hints_top = body_area.bottom();
        if let Some(mark) = fitted.mark
            && hints_top < inner.bottom()
        {
            let line = Line::styled(format!("{INDENT}{mark}"), t.status_notice);
            frame
                .buffer_mut()
                .set_line(inner.x, hints_top, &line, inner.width);
            hints_top += 1;
        }

        let cell_hits = render_hints(frame, inner, hints_top, &rows, hints);
        let mut hits = Vec::new();
        for (row, cells) in rows.iter().enumerate() {
            for (cell, hint) in cells.iter().enumerate() {
                let Some(rect) = cell_hits
                    .iter()
                    .find(|((r, c), _)| *r == row && *c == cell)
                    .map(|(_, rect)| *rect)
                else {
                    continue;
                };
                hits.push(HitTarget {
                    rect,
                    target: if hint.action == HintAction::Defer {
                        ClickTarget::DeferInput
                    } else {
                        ClickTarget::PermissionHint {
                            row: row as u16,
                            cell: cell as u16,
                        }
                    },
                });
            }
        }
        if let Self::Open {
            state,
            guidance: guidance_hit,
            ..
        } = self
            && *state == PromptState::DenyEditing
        {
            // Without its first row on screen a click cannot be placed in it.
            let start = guidance_start
                .and_then(|start| start.checked_sub(fitted.above))
                .unwrap_or(fitted.shown);
            let rect = Rect::new(
                inner.x,
                inner.y.saturating_add(start),
                inner.width,
                fitted.shown.saturating_sub(start),
            );
            *guidance_hit = (rect.height > 0).then(|| Box::new(GuidanceHit { rect }));
            if rect.height > 0 {
                hits.push(HitTarget {
                    rect,
                    target: ClickTarget::PermissionGuidance,
                });
            }
        }
        hits
    }

    pub fn click_hint(&mut self, row: u16, cell: u16) -> Option<PermissionAnswer> {
        let rows = self.hint_rows();
        let action = rows.get(row as usize)?.get(cell as usize)?.action;
        let key = match action {
            HintAction::Char(ch) => KeyEvent::new(KeyCode::Char(ch), KeyModifiers::NONE),
            HintAction::Enter => KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE),
            HintAction::Esc | HintAction::AnyCancel => {
                KeyEvent::new(KeyCode::Esc, KeyModifiers::NONE)
            }
            HintAction::Defer => return None,
        };
        self.handle_key(key)
    }

    pub fn click_guidance(&mut self, pos: ratatui::layout::Position) {
        let Some(line) = self.body_lines(None).into_iter().rev().nth(1) else {
            return;
        };
        let Self::Open {
            state,
            buffer,
            guidance,
            ..
        } = self
        else {
            return;
        };
        if *state != PromptState::DenyEditing {
            return;
        }
        let Some(guidance) = guidance.as_deref() else {
            return;
        };
        if !guidance.rect.contains(pos) {
            return;
        }
        let row = pos.y.saturating_sub(guidance.rect.y);
        let col = pos.x.saturating_sub(guidance.rect.x);
        let index = index_at(&line, guidance.rect.width, row, col)
            .saturating_sub(GUIDANCE_PREFIX.len())
            .min(buffer.value().len());
        buffer.set_cursor_byte_offset(index);
    }

    pub(crate) fn height(&self, width: u16, asker: Option<&Asker>) -> u16 {
        let inner_width = width.saturating_sub(2);
        let asker = asker.map(|asker| asker.row(inner_width));
        let body_rows = Paragraph::new(self.body_lines(asker))
            .wrap(Wrap { trim: false })
            .line_count(inner_width);
        let hints = place_hints(&self.hint_rows(), inner_width);
        saturating_u16(body_rows).saturating_add(hints_height(&hints) + 3)
    }

    /// Fits a body of {rows} rows into {room}. Its blank rows go first. When
    /// that is not enough, a mark takes the last row: it counts the rows that
    /// are missing, and those above once the end is on screen. The guidance is
    /// the last row, so the end shows while it is edited.
    fn fit_body(&mut self, rows: usize, room: u16) -> FittedBody {
        let content = rows.saturating_sub(BLANK_ROWS);
        if content <= usize::from(room) {
            let blank = rows > usize::from(room);
            return FittedBody {
                above: u16::from(blank),
                shown: saturating_u16(if blank { content } else { rows }),
                mark: None,
            };
        }
        let shown = room.saturating_sub(1);
        let missing = content - usize::from(shown);
        let last = saturating_u16(missing).min(MAX_SCROLL);
        let Self::Open {
            state,
            scroll,
            page,
            ..
        } = self
        else {
            unreachable!("only an open prompt is drawn");
        };
        *page = shown;
        *scroll = (*scroll).min(last);
        let editing = *state == PromptState::DenyEditing;
        let above = if editing { last } else { *scroll };
        let mark = match missing - usize::from(above) {
            0 if editing => format!("… {missing} rows above"),
            0 => format!("… {missing} rows above (PageUp)"),
            below => format!("… {below} more rows (PageDown)"),
        };
        FittedBody {
            above: above + 1,
            shown,
            mark: Some(mark),
        }
    }
}

struct FittedBody {
    /// Rows of the body above the first one shown.
    above: u16,
    shown: u16,
    mark: Option<String>,
}

/// One row for each line of {value}, so that it reads as it runs.
fn request_rows(label: &'static str, value: &str) -> impl Iterator<Item = Line<'static>> {
    value.split('\n').enumerate().map(move |(index, line)| {
        let label = if index == 0 { label } else { NEXT_LINE_LABEL };
        request_row(label, &visible(line))
    })
}

/// {line} with nothing in it that would not be drawn: a tab becomes spaces,
/// and a character that takes no column its code, like `\u{1b}`.
fn visible(line: &str) -> String {
    line.graphemes(true)
        .map(|grapheme| match grapheme {
            "\t" => Cow::Borrowed(TAB_SPACES),
            _ if drawn_width(grapheme) == 0 => Cow::Owned(grapheme.escape_unicode().to_string()),
            _ => Cow::Borrowed(grapheme),
        })
        .collect()
}

fn request_row(label: &str, value: &str) -> Line<'static> {
    let t = theme::current();
    Line::from(vec![
        Span::raw(INDENT),
        Span::styled(label.to_owned(), t.tool_dim),
        Span::styled(value.to_owned(), Style::new().fg(t.foreground)),
    ])
}

/// Where a hint goes, below and to the right of the first one, with the row and
/// cell that name it.
type PlacedHint = ((usize, usize), Rect);

/// Places {rows} in {width} columns. The cells of a column line up, and one
/// that no longer fits starts a new row. A row with a single cell has nothing
/// to line up with.
fn place_hints(rows: &[Vec<HintCell>], width: u16) -> Vec<PlacedHint> {
    let cell_width = |cell: &HintCell| saturating_u16(cell.key.len() + cell.desc.len() + 3);
    let column_width = |column: usize| {
        rows.iter()
            .filter(|row| row.len() > 1)
            .filter_map(|row| row.get(column))
            .map(cell_width)
            .max()
            .unwrap_or(0)
    };
    let mut placed = Vec::new();
    let mut y = 0;
    for (row_index, row) in rows.iter().enumerate() {
        let mut x = 0;
        for (cell_index, cell) in row.iter().enumerate() {
            let own = cell_width(cell).min(width);
            if x > 0 && x + own > width {
                y += 1;
                x = 0;
            }
            placed.push(((row_index, cell_index), Rect::new(x, y, own, 1)));
            x += column_width(cell_index);
        }
        y += 1;
    }
    placed
}

fn hints_height(hints: &[PlacedHint]) -> u16 {
    hints.last().map_or(0, |(_, rect)| rect.bottom())
}

/// Draws the {hints} that fit into {inner} from the row {top} on, and returns
/// where they went.
fn render_hints(
    frame: &mut Frame,
    inner: Rect,
    top: u16,
    rows: &[Vec<HintCell>],
    mut hints: Vec<PlacedHint>,
) -> Vec<PlacedHint> {
    let t = theme::current();
    hints.retain_mut(|((row, cell), rect)| {
        rect.x += inner.x;
        rect.y += top;
        if rect.y >= inner.bottom() {
            return false;
        }
        let cell = &rows[*row][*cell];
        let spans = vec![
            Span::raw("  "),
            Span::styled(format!("{} ", cell.key), t.keybind_key),
            Span::styled(cell.desc, t.tool_dim),
        ];
        frame.render_widget(Paragraph::new(Line::from(spans)), *rect);
        true
    });
    hints
}

#[cfg(test)]
mod tests {
    use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
    use makima_agent::permissions::PermissionAnswer;
    use makima_config::ToolKey;
    use ratatui::Terminal;
    use ratatui::backend::TestBackend;
    use ratatui::layout::{Position, Rect};
    use test_case::test_case;

    use crate::click::ClickTarget;
    use crate::text_buffer::TextBuffer;

    use super::{MAX_SCROLL, PermissionPrompt, PromptState};

    fn open_prompt() -> PermissionPrompt {
        let mut prompt = PermissionPrompt::new();
        prompt.open(ToolKey::native("bash"), vec!["execute".into()]);
        prompt
    }

    fn ctrl_c() -> KeyEvent {
        KeyEvent::new(KeyCode::Char('c'), KeyModifiers::CONTROL)
    }

    fn key(code: KeyCode) -> KeyEvent {
        KeyEvent::new(code, KeyModifiers::NONE)
    }

    #[test]
    fn ctrl_c_denies() {
        let mut prompt = open_prompt();
        assert_eq!(prompt.handle_key(ctrl_c()), Some(PermissionAnswer::Deny));
        // Also test from editing state
        let mut prompt2 = open_prompt();
        prompt2.handle_key(key(KeyCode::Char('n')));
        prompt2.handle_key(key(KeyCode::Char('t')));
        assert_eq!(prompt2.handle_key(ctrl_c()), Some(PermissionAnswer::Deny));
    }

    #[test]
    fn n_goes_to_deny_editing() {
        let mut prompt = open_prompt();
        assert_eq!(prompt.handle_key(key(KeyCode::Char('n'))), None);
        if let PermissionPrompt::Open { state, .. } = &prompt {
            assert_eq!(*state, PromptState::DenyEditing);
        } else {
            panic!("expected Open");
        }
    }

    #[test]
    fn deny_editing_esc_returns_to_normal() {
        let mut prompt = open_prompt();
        prompt.handle_key(key(KeyCode::Char('n')));
        prompt.handle_key(key(KeyCode::Char('t')));
        assert_eq!(prompt.handle_key(key(KeyCode::Esc)), None);
        if let PermissionPrompt::Open { state, buffer, .. } = &prompt {
            assert_eq!(*state, PromptState::Normal);
            assert!(buffer.value().is_empty());
        } else {
            panic!("expected Open");
        }
    }

    #[test]
    fn deny_editing_enter_empty_sends_deny() {
        let mut prompt = open_prompt();
        prompt.handle_key(key(KeyCode::Char('n')));
        assert_eq!(
            prompt.handle_key(key(KeyCode::Enter)),
            Some(PermissionAnswer::Deny)
        );
    }

    #[test]
    fn deny_editing_with_text_sends_guidance() {
        let mut prompt = open_prompt();
        prompt.handle_key(key(KeyCode::Char('n')));
        prompt.handle_paste("Use cat");
        assert_eq!(
            prompt.handle_key(key(KeyCode::Enter)),
            Some(PermissionAnswer::DenyWithGuidance("Use cat".into()))
        );
    }

    #[test]
    fn handle_paste_requires_editing_mode() {
        let mut prompt = open_prompt();
        assert!(!prompt.handle_paste("ignored"));
        prompt.handle_key(key(KeyCode::Char('n')));
        assert!(prompt.handle_paste("accepted"));
        if let PermissionPrompt::Open { buffer, .. } = &prompt {
            assert_eq!(buffer.value(), "accepted");
        } else {
            panic!("expected Open");
        }
    }

    #[test]
    fn wildcard_tool_key_opens() {
        let mut prompt = PermissionPrompt::new();
        prompt.open(ToolKey::Wildcard, vec![]);
        assert!(matches!(prompt, PermissionPrompt::Open { .. }));
    }

    #[test]
    fn click_hint_matches_its_key() {
        let mut prompt = open_prompt();
        assert_eq!(prompt.click_hint(0, 0), Some(PermissionAnswer::AllowOnce));
        let mut prompt = open_prompt();
        prompt.click_hint(1, 0);
        if let PermissionPrompt::Open { state, .. } = &prompt {
            assert_eq!(*state, PromptState::DenyEditing);
        } else {
            panic!("expected Open");
        }
    }

    #[test]
    fn defer_hint_has_actionable_hit() {
        let mut prompt = open_prompt();
        let mut terminal = Terminal::new(TestBackend::new(120, 40)).unwrap();
        let mut hits = Vec::new();
        terminal
            .draw(|frame| hits = prompt.view(frame, frame.area(), None))
            .unwrap();
        let hit = hits
            .iter()
            .find(|hit| hit.target == ClickTarget::DeferInput)
            .unwrap();
        let rendered = terminal.backend().buffer();
        let text: String = (hit.rect.x..hit.rect.right())
            .map(|x| rendered[Position::new(x, hit.rect.y)].symbol())
            .collect();
        assert!(text.contains("defer, keep typing"));
    }

    #[test_case("hello world", 16, 0, 14, 5 ; "past_word_wrapped_row_end")]
    #[test_case("hello world", 16, 1, 0, 6 ; "continuation_word_start")]
    #[test_case("hello world", 16, 1, 2, 8 ; "continuation_word_inside")]
    #[test_case("hello world", 16, 1, 15, 11 ; "past_final_row_end")]
    #[test_case("abcdefghijklmnopqrst", 12, 2, 0, 12 ; "continuation_long_word")]
    #[test_case("漢字 abc", 16, 0, 9, 0 ; "wide_grapheme_second_cell")]
    #[test_case("e\u{301}cole", 16, 0, 9, 3 ; "combining_grapheme")]
    #[test_case("a    b", 12, 1, 0, 5 ; "swallowed_whitespace")]
    #[test_case("ab\ncd", 16, 0, 10, 3 ; "filtered_newline_keeps_source_offset")]
    fn guidance_click_matches_rendered_text(
        text: &str,
        width: u16,
        row: u16,
        col: u16,
        expected_byte: usize,
    ) {
        let mut prompt = open_prompt();
        prompt.handle_key(key(KeyCode::Char('n')));
        prompt.handle_paste(text);
        let mut terminal = Terminal::new(TestBackend::new(80, 60)).unwrap();
        let mut hits = Vec::new();
        terminal
            .draw(|frame| hits = prompt.view(frame, Rect::new(2, 3, width + 2, 50), None))
            .unwrap();
        let hit = hits
            .iter()
            .find(|hit| hit.target == ClickTarget::PermissionGuidance)
            .unwrap();
        let position = Position::new(hit.rect.x + col, hit.rect.y + row);
        prompt.click_guidance(position);
        let PermissionPrompt::Open { buffer, .. } = &mut prompt else {
            panic!("expected Open");
        };
        assert_eq!(buffer.cursor_byte_offset(), expected_byte);
        buffer.insert_text("X");
        let mut expected = text.to_string();
        expected.insert(expected_byte, 'X');
        assert_eq!(buffer.value(), expected);
        terminal
            .draw(|frame| {
                prompt.view(frame, Rect::new(2, 3, width + 2, 50), None);
            })
            .unwrap();
        let rendered = terminal.backend().buffer();
        assert!(rendered.content.iter().any(|cell| cell.symbol() == "X"));
    }

    #[test]
    fn guidance_caret_preserves_combining_grapheme() {
        let mut prompt = open_prompt();
        prompt.handle_key(key(KeyCode::Char('n')));
        if let PermissionPrompt::Open { buffer, .. } = &mut prompt {
            *buffer = TextBuffer::new("e\u{301}cole".to_string());
            buffer.set_cursor(0, 1);
        }
        let lines = prompt.body_lines(None);
        let guide = &lines[lines.len() - 2];
        assert!(guide.spans.iter().any(|span| span.content == "e\u{301}"));
    }

    /// Asks for `SCOPES` numbered urls, one row each, which stay as they are in
    /// an always-allow rule and so add no rows of their own.
    fn long_prompt() -> PermissionPrompt {
        asking("webfetch", (0..SCOPES).map(numbered_url).collect())
    }

    /// The same rows as [`long_prompt`], as the lines of one scope.
    fn many_lines_prompt() -> PermissionPrompt {
        let lines: Vec<String> = (0..SCOPES).map(numbered_url).collect();
        asking("webfetch", vec![lines.join("\n")])
    }

    fn numbered_url(index: usize) -> String {
        format!("url-{index:02}")
    }

    fn asking(tool: &str, scopes: Vec<String>) -> PermissionPrompt {
        let mut prompt = PermissionPrompt::new();
        prompt.open(ToolKey::native(tool), scopes);
        prompt
    }

    /// The rows of {prompt} in a panel {width} columns wide with room for
    /// {height} rows.
    fn panel(prompt: &mut PermissionPrompt, width: u16, height: u16) -> Vec<String> {
        let area = Rect::new(0, 0, width, prompt.height(width, None).min(height));
        let mut terminal = Terminal::new(TestBackend::new(width, height)).unwrap();
        terminal
            .draw(|frame| {
                prompt.view(frame, area, None);
            })
            .unwrap();
        let cells = terminal.backend().buffer().content();
        cells
            .chunks(usize::from(width))
            .map(|row| row.iter().map(|cell| cell.symbol()).collect())
            .collect()
    }

    fn visible_scopes(rows: &[String]) -> Vec<usize> {
        (0..SCOPES)
            .filter(|index| rows.concat().contains(&numbered_url(*index)))
            .collect()
    }

    const SCOPES: usize = 40;
    const NORMAL_HINTS: &[&str] = &[
        "y Allow",
        "a Always (project)",
        "A Always (all projects)",
        "s Session",
        "n Deny",
        "d Deny-always (project)",
        "D Deny-always (all)",
        "defer, keep typing",
    ];
    const CONFIRM_HINTS: &[&str] = &["Enter / y Confirm", "any Cancel"];
    const EDITING_HINTS: &[&str] = &["Enter Deny", "Esc Cancel"];

    #[test_case(None, NORMAL_HINTS ; "asking")]
    #[test_case(Some('A'), CONFIRM_HINTS ; "confirming")]
    #[test_case(Some('n'), EDITING_HINTS ; "editing")]
    fn answer_keys_show_at_every_size(press: Option<char>, hints: &[&str]) {
        for (width, height) in [(120, 30), (80, 20), (80, 8), (60, 9), (40, 12)] {
            for mut prompt in [open_prompt(), long_prompt(), many_lines_prompt()] {
                press.map(|char| prompt.handle_key(key(KeyCode::Char(char))));
                let rows = panel(&mut prompt, width, height);
                for hint in hints {
                    assert!(
                        rows.iter().any(|row| row.contains(hint)),
                        "{hint} at {width}x{height}: {rows:#?}"
                    );
                }
            }
        }
    }

    /// A request that does not fit says how many rows are missing, and
    /// PageDown shows all of them before the count turns around.
    #[test_case(long_prompt, 80, 20 ; "usual")]
    #[test_case(long_prompt, 80, 8 ; "short")]
    #[test_case(long_prompt, 40, 9 ; "narrow_and_short")]
    #[test_case(many_lines_prompt, 80, 20 ; "many_lines")]
    #[test_case(many_lines_prompt, 40, 9 ; "many_lines_narrow_and_short")]
    fn cut_request_counts_what_is_missing_and_scrolls(
        prompt: fn() -> PermissionPrompt,
        width: u16,
        height: u16,
    ) {
        let mut prompt = prompt();
        let mut rows = panel(&mut prompt, width, height);
        let mut seen = visible_scopes(&rows);
        loop {
            let missing = SCOPES - seen.last().map_or(0, |last| last + 1);
            if missing == 0 {
                break;
            }
            let mark = format!("… {missing} more rows (PageDown)");
            assert!(rows.concat().contains(&mark), "{mark}: {rows:#?}");
            prompt.handle_key(key(KeyCode::PageDown));
            rows = panel(&mut prompt, width, height);
            let shown = visible_scopes(&rows);
            assert!(shown.last() > seen.last(), "{rows:#?}");
            seen.extend(shown);
        }
        seen.sort_unstable();
        seen.dedup();
        assert_eq!(seen, Vec::from_iter(0..SCOPES));
        assert!(rows.concat().contains("rows above (PageUp)"), "{rows:#?}");

        for _ in 0..SCOPES {
            prompt.handle_key(key(KeyCode::PageUp));
            rows = panel(&mut prompt, width, height);
        }
        assert!(rows.concat().contains("tool  webfetch"), "{rows:#?}");
    }

    /// More rows than a paragraph can scroll past. The end cannot come on screen
    /// then, so the mark keeps saying that there is more.
    #[test]
    fn end_out_of_reach_stays_marked() {
        const LINES: usize = 70_000;
        const MARK: &str = "more rows (PageDown)";
        let mut prompt = asking("webfetch", vec!["\n".repeat(LINES)]);
        let mut rows_below = || -> usize {
            let rows = panel(&mut prompt, 80, 20);
            let mark = rows.iter().find(|row| row.contains(MARK)).unwrap();
            prompt.scroll(-i32::MAX);
            mark.split(' ').find_map(|word| word.parse().ok()).unwrap()
        };
        let from_the_top = rows_below();
        assert_eq!(rows_below(), from_the_top - usize::from(MAX_SCROLL));
    }

    const SCRIPT: &str = "if true; then # keep\n\trm -r build\n\nfi";

    /// A script reads line by line, and so does the rule that would allow it.
    #[test_case("bash", &[SCRIPT, "ls -l"], &[
        "  tool  bash",
        "  scope if true; then # keep",
        "          rm -r build",
        "",
        "        fi",
        "      + ls -l",
        "  allow if true; then # keep",
        "          rm -r build",
        "",
        "        fi",
        "      + ls *",
    ] ; "script")]
    #[test_case("write", &["/a\nb/c"], &[
        "  tool  write",
        "  scope /a",
        "        b/c",
        "  allow /a",
        "        b/**",
    ] ; "path")]
    fn each_line_of_a_scope_has_its_own_row(tool: &str, scopes: &[&str], expected: &[&str]) {
        let mut prompt = asking(tool, scopes.iter().map(|&scope| scope.into()).collect());
        let rows = panel(&mut prompt, 80, 40);
        let shown: Vec<&str> = rows
            .iter()
            .map(|row| row.trim_matches('│').trim_end())
            .skip_while(|row| !row.starts_with("  tool"))
            .take(expected.len())
            .collect();
        assert_eq!(shown, expected);
    }

    #[test_case("true # list\nrm -r build", "true # listrm -r build" ; "line_break")]
    #[test_case("rm -r build\t/srv", "rm -r build/srv" ; "tab")]
    #[test_case("rm -r build\r", "rm -r build" ; "carriage_return")]
    #[test_case("rm -r \u{1b}[8mbuild", "rm -r [8mbuild" ; "escape")]
    #[test_case("rm -r \u{202e}build", "rm -r build" ; "text_direction")]
    #[test_case("rm -r bu\u{200b}ild", "rm -r build" ; "zero_width_space")]
    #[test_case("rm -r \u{1}build", "rm -r \u{2}build" ; "two_control_characters")]
    fn different_commands_look_different(command: &str, other: &str) {
        let shown = |command: &str| panel(&mut asking("bash", vec![command.into()]), 80, 40);
        assert_ne!(shown(command), shown(other));
    }

    /// The blank rows around a request go before any of it does.
    #[test]
    fn request_that_fits_without_its_blank_rows_is_not_cut() {
        const BLANK_ROWS: u16 = 3;
        let mut prompt = open_prompt();
        let height = prompt.height(80, None) - BLANK_ROWS;
        let rows = panel(&mut prompt, 80, height);
        assert!(!rows.concat().contains('…'), "{rows:#?}");
        for text in ["tool  bash", "scope execute", "defer, keep typing"] {
            assert!(rows.concat().contains(text), "{text}: {rows:#?}");
        }
    }

    #[test]
    fn guidance_stays_visible_below_a_cut_request() {
        const GUIDANCE: &str = "use the local copy";
        let mut prompt = long_prompt();
        prompt.handle_key(key(KeyCode::Char('n')));
        prompt.handle_paste(GUIDANCE);
        let rows = panel(&mut prompt, 80, 10);
        assert!(rows.concat().contains(GUIDANCE), "{rows:#?}");
        assert!(rows.concat().contains("rows above"), "{rows:#?}");
    }

    #[test]
    fn click_confirm_row_accepts() {
        let mut prompt = open_prompt();
        prompt.click_hint(0, 1);
        if let PermissionPrompt::Open { state, .. } = &prompt {
            assert_eq!(*state, PromptState::ConfirmAllowAlwaysLocal);
        } else {
            panic!("expected Open");
        }
        assert_eq!(
            prompt.click_hint(0, 0),
            Some(PermissionAnswer::AllowAlwaysLocal)
        );
    }
}
