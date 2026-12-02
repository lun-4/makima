use std::borrow::Cow;
use std::mem;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::Instant;

use crossterm::event::{KeyCode, KeyEvent};
use ignore::WalkBuilder;
use ignore::overrides::OverrideBuilder;
use makima_match::{
    CompletionMatch, CompletionMatchOptions, compare_completion_matches, completion_match,
};
use nucleo::{Config, Nucleo, Utf32String};
use nucleo_matcher::pattern::{CaseMatching, Normalization};
use ratatui::Frame;
use ratatui::layout::{Constraint, Layout, Position, Rect};
use ratatui::style::{Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::Paragraph;
use tracing::warn;
use unicode_width::UnicodeWidthChar;

use crate::animation::spinner_frame;
use crate::click::{ClickTarget, HitTarget, PickerId, ScrollOwner};
use crate::components::Overlay;
use crate::components::coherent_completion::{CoherentCompletion, Publication};
use crate::components::keybindings::key;
use crate::components::list_picker::{SEARCH_PREFIX_WIDTH, click_search_buffer};
use crate::components::modal::Modal;
use crate::components::scrollbar::{ScrollbarHit, render_vertical_scrollbar, saturating_u16};
use crate::repaint::{Cadence, Dirty};
use crate::text_buffer::TextBuffer;
use crate::theme;

const TITLE: &str = " Files ";
const TITLE_WALKING: &str = " Files (scanning…) ";
const WIDTH_PERCENT: u16 = 60;
const MAX_HEIGHT_PERCENT: u16 = 80;
const SEARCH_ROW: u16 = 1;
const NO_MATCHES: &str = "  No matches";
const LABEL_INDENT: &str = "  ";
pub(crate) const EMPTY_DIR_MSG: &str = "Current directory is empty";
const WALKER_CRASHED_MSG: &str = "File scanner crashed";
const PENDING_DEBOUNCE_MS: u128 = 100;
const MAX_MATERIALIZED: u32 = 640;

pub enum FilePickerModalAction {
    Consumed,
    Select(String),
    Close,
}

struct Match {
    path: String,
    completion: CompletionMatch,
}

struct Session {
    nucleo: Nucleo<()>,
    publication: CoherentCompletion,
    matches: Vec<Match>,
    coarse_match_count: u32,
    materialized_count: u32,
    final_match_count: u32,
    truncated: bool,

    search: TextBuffer,
    selected: usize,
    scroll_offset: usize,
    viewport_height: usize,
    inner_area: Rect,
    input_area: Rect,

    cancel: Arc<AtomicBool>,
    done_rx: flume::Receiver<()>,
    started_at: Instant,

    walking: bool,
    /// The matcher owes an answer. Nothing delivers it, so `tick` has to look.
    matching: bool,
    visible: bool,
}

impl Drop for Session {
    fn drop(&mut self) {
        self.cancel.store(true, Ordering::Relaxed);
    }
}

pub struct FilePickerModal {
    scrollbar_hit: Option<ScrollbarHit>,
    row_hits: Vec<(Rect, usize)>,
    session: Option<Session>,
}

pub(super) fn normalize_file_query(query: &str) -> Cow<'_, str> {
    if cfg!(windows) && query.contains('\\') {
        Cow::Owned(query.replace('\\', "/"))
    } else {
        Cow::Borrowed(query)
    }
}

/// Spawns the async file walker for a cwd, shared by the file picker and the
/// `@` completion menu. Returns the nucleo, a done signal, and the cancel flag.
pub(super) fn spawn_file_walker(
    cwd: &str,
) -> Option<(Nucleo<()>, flume::Receiver<()>, Arc<AtomicBool>)> {
    let notify = Arc::new(|| {});
    let nucleo = Nucleo::new(Config::DEFAULT.match_paths(), notify, None, 1);
    let injector = nucleo.injector();
    let cancel = Arc::new(AtomicBool::new(false));
    let cancel_clone = cancel.clone();
    let (done_tx, done_rx) = flume::bounded(1);

    let root = PathBuf::from(cwd);
    if let Err(e) = thread::Builder::new()
        .name("file-walker".into())
        .spawn(move || {
            let overrides = OverrideBuilder::new(&root)
                .add("!.git")
                .unwrap()
                .build()
                .unwrap();
            WalkBuilder::new(&root)
                .hidden(false)
                .overrides(overrides)
                .build_parallel()
                .run(|| {
                    let injector = injector.clone();
                    let cancel = cancel.clone();
                    let root = root.clone();
                    Box::new(move |entry| {
                        if cancel.load(Ordering::Relaxed) {
                            return ignore::WalkState::Quit;
                        }
                        let Ok(entry) = entry else {
                            return ignore::WalkState::Continue;
                        };
                        if !entry
                            .file_type()
                            .is_some_and(|ft| ft.is_file() || ft.is_dir() || ft.is_symlink())
                        {
                            return ignore::WalkState::Continue;
                        }
                        let path = entry.path().strip_prefix(&root).unwrap_or(entry.path());
                        // A walker path becomes prompt text: `/` on every
                        // platform. Windows names cannot contain a backslash.
                        let mut name = path
                            .to_string_lossy()
                            .replace(std::path::MAIN_SEPARATOR, "/");
                        // `file_type` is an lstat, so follow the symlink to learn
                        // whether it points at a directory.
                        let is_directory = entry.file_type().is_some_and(|ft| ft.is_dir())
                            || entry.file_type().is_some_and(|ft| ft.is_symlink())
                                && entry.path().metadata().is_ok_and(|m| m.is_dir());
                        if is_directory {
                            name.push('/');
                        }
                        injector.push((), |_, cols| {
                            cols[0] = Utf32String::from(name.as_str());
                        });
                        ignore::WalkState::Continue
                    })
                });
            let _ = done_tx.send(());
        })
    {
        warn!("{WALKER_CRASHED_MSG}: failed to spawn thread: {e}");
        return None;
    }

    Some((nucleo, done_rx, cancel_clone))
}

impl FilePickerModal {
    pub fn new() -> Self {
        Self {
            scrollbar_hit: None,
            row_hits: Vec::new(),
            session: None,
        }
    }

    pub fn open(&mut self, cwd: &str) {
        self.close();

        let Some((nucleo, done_rx, cancel_clone)) = spawn_file_walker(cwd) else {
            return;
        };

        self.session = Some(Session {
            nucleo,
            publication: CoherentCompletion::default(),
            matches: Vec::new(),
            coarse_match_count: 0,
            materialized_count: 0,
            final_match_count: 0,
            truncated: false,
            search: TextBuffer::new(String::new()),
            selected: 0,
            scroll_offset: 0,
            viewport_height: 0,
            inner_area: Rect::default(),
            input_area: Rect::default(),
            cancel: cancel_clone,
            done_rx,
            started_at: Instant::now(),
            walking: true,
            matching: false,
            visible: false,
        });
    }

    pub fn close(&mut self) {
        self.session = None;
    }

    pub fn is_open(&self) -> bool {
        self.session.is_some()
    }

    #[cfg(test)]
    pub fn contains(&self, pos: Position) -> bool {
        self.session
            .as_ref()
            .is_some_and(|s| s.visible && s.inner_area.contains(pos))
    }

    pub fn scroll(&mut self, delta: i32) {
        let Some(s) = &mut self.session else { return };
        s.scroll_offset = if delta > 0 {
            s.scroll_offset.saturating_sub(delta as usize)
        } else {
            s.scroll_offset
                .saturating_add(delta.unsigned_abs() as usize)
        };
        clamp_scroll(s);
    }

    pub fn handle_paste(&mut self, text: &str) -> bool {
        let Some(s) = &mut self.session else {
            return false;
        };
        edit_query(s, |search| search.insert_text(text));
        true
    }

    pub fn handle_key(&mut self, key: KeyEvent) -> FilePickerModalAction {
        let Some(s) = &mut self.session else {
            return FilePickerModalAction::Close;
        };

        match key.code {
            KeyCode::Esc => return FilePickerModalAction::Close,
            KeyCode::Enter => {
                if !s.visible || !s.publication.ready() {
                    return FilePickerModalAction::Consumed;
                }
                if let Some(m) = s.matches.get(s.selected) {
                    return FilePickerModalAction::Select(m.path.clone());
                }
                return FilePickerModalAction::Close;
            }
            KeyCode::Up => move_selection(s, -1),
            KeyCode::Down => move_selection(s, 1),
            KeyCode::Backspace => edit_query(s, TextBuffer::remove_char),
            KeyCode::Left => s.search.move_left(),
            KeyCode::Right => s.search.move_right(),
            KeyCode::Home => s.search.move_home(),
            KeyCode::End => s.search.move_end(),
            _ if key::DELETE_WORD.matches(key) => {
                edit_query(s, TextBuffer::remove_word_before_cursor);
            }
            _ if key::SCROLL_HALF_UP.matches(key) => {
                move_selection(s, -((s.viewport_height / 2).max(1) as isize))
            }
            _ if key::SCROLL_HALF_DOWN.matches(key) => {
                move_selection(s, (s.viewport_height / 2).max(1) as isize)
            }
            _ if key::SCROLL_LINE_UP.matches(key) => move_selection(s, -1),
            _ if key::SCROLL_LINE_DOWN.matches(key) => move_selection(s, 1),
            _ if super::is_ctrl(&key) => {}
            KeyCode::Char(c) => edit_query(s, |search| search.push_char(c)),
            _ => {}
        }
        FilePickerModalAction::Consumed
    }

    pub fn cadence(&self) -> Cadence {
        let Some(s) = self.session.as_ref() else {
            return Cadence::IDLE;
        };
        Cadence::any([
            Cadence::when(s.visible && s.walking, Cadence::SPINNER),
            // Results stream in all through the walk, and the spinner above is
            // already bringing the loop back for them. Once it ends, every
            // keystroke leaves one last answer in flight, and the list sits on
            // the old query until someone looks.
            Cadence::when(
                s.publication.needs_repaint(s.matching) && !s.walking,
                Cadence::PENDING,
            ),
        ])
    }

    /// Returns the frame owed plus a message to flash if the picker gave up.
    pub fn tick(&mut self) -> (Dirty, Option<String>) {
        let Some(s) = self.session.as_mut() else {
            return (Dirty::NO, None);
        };

        let status = s.nucleo.tick(0);
        s.matching = status.running;
        let publication = s
            .publication
            .observe(status, s.nucleo.snapshot().pattern().column_pattern(0));
        // The title says "scanning…" while walking, so finishing redraws too.
        let mut dirty = Dirty::NO;

        if s.walking {
            match s.done_rx.try_recv() {
                Ok(()) => {
                    s.walking = false;
                    dirty = Dirty::YES;
                }
                Err(flume::TryRecvError::Disconnected) => {
                    warn!("{WALKER_CRASHED_MSG}: walker thread panicked");
                    self.session = None;
                    return (Dirty::YES, Some(WALKER_CRASHED_MSG.into()));
                }
                Err(flume::TryRecvError::Empty) => {}
            }
        }

        // An empty walk has nothing to pick. Flash and close no matter how the
        // picker got here, even if the debounce already flipped it visible.
        if !s.walking && s.nucleo.injector().injected_items() == 0 {
            self.session = None;
            return (Dirty::YES, Some(EMPTY_DIR_MSG.into()));
        }

        if !s.visible {
            let has_files = s.nucleo.injector().injected_items() > 0;
            let debounce_elapsed = s.started_at.elapsed().as_millis() >= PENDING_DEBOUNCE_MS;

            if has_files || (s.walking && debounce_elapsed) {
                s.visible = true;
                dirty = Dirty::YES;
            }
        }

        if publication != Publication::Wait
            && let Some(s) = self.session.as_mut()
        {
            refresh_matches(s);
            if publication == Publication::Commit {
                s.selected = 0;
                s.scroll_offset = 0;
            }
            clamp_selection(s);
            dirty = Dirty::YES;
        }

        (dirty, None)
    }

    pub fn select(&mut self, index: usize) -> bool {
        let Some(s) = &mut self.session else {
            return false;
        };
        if index >= s.matches.len() {
            return false;
        }
        s.selected = index;
        ensure_visible(s);
        true
    }

    pub fn click_input(&mut self, pos: Position) -> bool {
        let Some(s) = self.session.as_mut().filter(|s| s.visible) else {
            return false;
        };
        let prefix_width = SEARCH_PREFIX_WIDTH * if s.walking { 2 } else { 1 };
        click_search_buffer(&mut s.search, s.input_area, pos, prefix_width)
    }

    pub fn scroll_to_line(&mut self, line: u16) {
        let Some(s) = &mut self.session else { return };
        let content_len = s.matches.len() + usize::from(s.truncated);
        let max = content_len.saturating_sub(s.viewport_height);
        s.scroll_offset = (line as usize).min(max);
        s.selected = s.selected.min(s.matches.len().saturating_sub(1));
    }

    pub fn hits(&self) -> Vec<HitTarget> {
        let Some(s) = self.session.as_ref().filter(|s| s.visible) else {
            return Vec::new();
        };
        let mut hits: Vec<HitTarget> = self
            .row_hits
            .iter()
            .map(|&(rect, index)| HitTarget {
                rect,
                target: ClickTarget::PickerRow {
                    picker: PickerId::File,
                    index,
                },
            })
            .collect();
        if !s.input_area.is_empty() {
            hits.push(HitTarget {
                rect: s.input_area,
                target: ClickTarget::PickerInput(PickerId::File),
            });
        }
        if let Some(hit) = self.scrollbar_hit {
            hits.push(HitTarget {
                rect: hit.area,
                target: ClickTarget::Scrollbar(ScrollOwner::Picker(PickerId::File)),
            });
        }
        hits
    }

    pub fn scroll_line(&self) -> u16 {
        self.session
            .as_ref()
            .map_or(0, |s| saturating_u16(s.scroll_offset))
    }

    pub fn content_len(&self) -> Option<u16> {
        self.session
            .as_ref()
            .map(|s| saturating_u16(s.matches.len() + usize::from(s.truncated)))
    }

    pub fn view(&mut self, frame: &mut Frame, area: Rect) -> Rect {
        self.row_hits = Vec::new();
        let s = match &mut self.session {
            Some(s) if s.visible => s,
            _ => {
                self.scrollbar_hit = None;
                return Rect::default();
            }
        };

        let match_count = saturating_u16(s.matches.len());
        let title = if s.walking { TITLE_WALKING } else { TITLE };

        let has_query_without_matches = s.matches.is_empty() && !s.search.value().is_empty();
        let max_visible = area.height.saturating_sub(SEARCH_ROW + 2);
        let content_rows = if has_query_without_matches {
            1
        } else {
            match_count.min(max_visible)
        };

        let modal = Modal {
            title,
            width_percent: WIDTH_PERCENT,
            max_height_percent: MAX_HEIGHT_PERCENT,
        };
        let (popup, inner) = modal.render(frame, area, content_rows + SEARCH_ROW);
        s.inner_area = inner;
        let follow_selection = s.viewport_height == 0 || selection_visible(s);
        let viewport_height = inner.height.saturating_sub(SEARCH_ROW) as usize;
        let resized = s.viewport_height != viewport_height;
        s.viewport_height = viewport_height;
        if resized && follow_selection {
            ensure_visible(s);
        } else {
            clamp_scroll(s);
        }

        let [list_area, search_area] =
            Layout::vertical([Constraint::Min(1), Constraint::Length(1)]).areas(inner);

        let row_hits = render_list(frame, list_area, s);
        s.input_area = search_area;
        render_search(frame, search_area, s);

        self.row_hits = row_hits;
        let content_len = s.matches.len() + usize::from(s.truncated);
        self.scrollbar_hit = if content_len > s.viewport_height {
            render_vertical_scrollbar(
                frame,
                list_area,
                saturating_u16(content_len),
                saturating_u16(s.scroll_offset),
            )
        } else {
            None
        };

        popup
    }
}

impl Overlay for FilePickerModal {
    fn is_open(&self) -> bool {
        self.is_open()
    }

    fn close(&mut self) {
        self.close();
    }

    fn cadence(&self) -> Cadence {
        self.cadence()
    }
}

fn edit_query(s: &mut Session, edit: impl FnOnce(&mut TextBuffer)) {
    let previous = s.search.value();
    edit(&mut s.search);
    if s.search.value() != previous {
        reparse_pattern(s);
    }
}

fn reparse_pattern(s: &mut Session) {
    let query = s.search.value();
    s.nucleo.pattern.reparse(
        0,
        &normalize_file_query(&query),
        CaseMatching::Smart,
        Normalization::Smart,
        false,
    );
    s.publication.query_reparsed(
        s.nucleo.pattern.column_pattern(0),
        s.nucleo.injector().injected_items() > 0,
    );
}

fn refresh_matches(s: &mut Session) {
    let snapshot = s.nucleo.snapshot();
    let coarse_match_count = snapshot.matched_item_count();
    let materialized_count = coarse_match_count.min(MAX_MATERIALIZED);
    let query = s.search.value();
    let query = normalize_file_query(&query);
    let options = CompletionMatchOptions {
        case_matching: CaseMatching::Smart,
        normalization: Normalization::Smart,
    };
    let mut paths: Vec<String> = snapshot
        .matched_items(0..materialized_count)
        .map(|item| item.matcher_columns[0].to_string())
        .collect();
    paths.sort();
    let mut matches = paths
        .into_iter()
        .enumerate()
        .filter_map(|(source_order, path)| {
            completion_match(&query, &path, options).map(|m| (source_order, path, m))
        })
        .collect::<Vec<_>>();
    matches.sort_by(
        |(left_order, left_path, left), (right_order, right_path, right)| {
            compare_completion_matches(
                left,
                right,
                0,
                0,
                *left_order,
                *right_order,
                left_path,
                right_path,
            )
        },
    );
    s.coarse_match_count = coarse_match_count;
    s.materialized_count = materialized_count;
    s.final_match_count = matches.len() as u32;
    s.truncated = coarse_match_count > materialized_count;
    s.matches = matches
        .into_iter()
        .map(|(_, path, completion)| Match { path, completion })
        .collect();
}

fn move_selection(s: &mut Session, delta: isize) {
    if s.matches.is_empty() {
        return;
    }
    let new = (s.selected as isize + delta).clamp(0, s.matches.len() as isize - 1);
    s.selected = new as usize;
    ensure_visible(s);
}

fn clamp_selection(s: &mut Session) {
    if s.matches.is_empty() {
        s.selected = 0;
        s.scroll_offset = 0;
    } else {
        s.selected = s.selected.min(s.matches.len() - 1);
        clamp_scroll(s);
    }
}

fn selection_visible(s: &Session) -> bool {
    s.selected >= s.scroll_offset && s.selected < s.scroll_offset + s.viewport_height
}

fn clamp_scroll(s: &mut Session) {
    let content_len = s.matches.len() + usize::from(s.truncated);
    if content_len > s.viewport_height {
        s.scroll_offset = s.scroll_offset.min(content_len - s.viewport_height);
    } else {
        s.scroll_offset = 0;
    }
}

fn ensure_visible(s: &mut Session) {
    if s.viewport_height == 0 {
        return;
    }
    if s.selected < s.scroll_offset {
        s.scroll_offset = s.selected;
    } else if s.selected >= s.scroll_offset + s.viewport_height {
        s.scroll_offset = s.selected + 1 - s.viewport_height;
    }
    clamp_scroll(s);
}

fn render_list(frame: &mut Frame, area: Rect, s: &Session) -> Vec<(Rect, usize)> {
    let t = theme::current();

    if s.matches.is_empty() {
        if !s.search.value().is_empty() {
            frame.render_widget(
                Paragraph::new(vec![Line::from(Span::styled(NO_MATCHES, t.item_desc))]),
                area,
            );
        }
        return Vec::new();
    }

    let content_len = s.matches.len() + usize::from(s.truncated);
    let at_bottom = s.scroll_offset + s.viewport_height >= content_len;
    let hint_row = usize::from(s.truncated && at_bottom);
    let visible_rows = s.viewport_height.saturating_sub(hint_row);

    let max_label_width = area.width.saturating_sub(LABEL_INDENT.len() as u16) as usize;
    let end = (s.scroll_offset + visible_rows).min(s.matches.len());

    let mut lines: Vec<Line> = Vec::new();
    let mut row_hits = Vec::new();
    for (i, m) in s.matches[s.scroll_offset..end].iter().enumerate() {
        let selected = s.scroll_offset + i == s.selected;
        row_hits.push((
            Rect::new(area.x, area.y + lines.len() as u16, area.width, 1),
            s.scroll_offset + i,
        ));
        lines.push(build_highlighted_line(
            &m.path,
            &m.completion.indices,
            max_label_width,
            selected,
            &t,
        ));
    }

    if hint_row > 0 {
        let n = s.coarse_match_count - s.materialized_count;
        lines.push(Line::from(Span::styled(
            format!("{LABEL_INDENT}+{n} more files not ranked"),
            t.item_desc,
        )));
    }

    frame.render_widget(Paragraph::new(lines), area);
    row_hits
}

fn render_search(frame: &mut Frame, area: Rect, s: &Session) {
    let t = theme::current();
    let query = s.search.value();
    let cursor_byte = TextBuffer::char_to_byte(&query, s.search.x());
    let (before, rest) = query.split_at(cursor_byte);
    let mut chars = rest.chars();
    let cursor_char = chars.next().unwrap_or(' ');
    let after = chars.as_str();

    let mut spans = vec![super::chevron_span()];

    if s.walking {
        let ch = spinner_frame(s.started_at.elapsed().as_millis());
        spans.push(Span::styled(format!("{ch} "), t.item_desc));
    }

    spans.extend([
        Span::styled(before.to_owned(), Style::default()),
        Span::styled(cursor_char.to_string(), t.cursor),
        Span::styled(after.to_owned(), Style::default()),
    ]);

    frame.render_widget(Paragraph::new(vec![Line::from(spans)]), area);
}

fn build_highlighted_line<'a>(
    text: &str,
    indices: &[u32],
    max_width: usize,
    selected: bool,
    t: &'a theme::Theme,
) -> Line<'a> {
    let base = if selected { t.item_selected } else { t.item };
    let highlight = base
        .fg(t.accent.fg.unwrap_or_default())
        .add_modifier(Modifier::BOLD);

    let mut spans = vec![Span::styled(LABEL_INDENT, base)];
    let mut in_match = false;
    let mut run = String::new();
    let mut width = 0usize;

    for (i, ch) in text.chars().enumerate() {
        let cw = ch.width().unwrap_or(0);
        if width + cw > max_width {
            break;
        }
        width += cw;

        let is_match = indices.binary_search(&(i as u32)).is_ok();
        if is_match != in_match && !run.is_empty() {
            spans.push(Span::styled(
                mem::take(&mut run),
                if in_match { highlight } else { base },
            ));
        }
        in_match = is_match;
        run.push(ch);
    }

    if !run.is_empty() {
        spans.push(Span::styled(run, if in_match { highlight } else { base }));
    }

    Line::from(spans)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::repaint::expect::{OWED, QUIET};
    use crossterm::event::{KeyEventKind, KeyEventState, KeyModifiers};
    use ratatui::Terminal;
    use ratatui::backend::TestBackend;
    use std::time::Duration;
    use test_case::test_case;

    /// Waits on the matcher are bounded by wall clock, not by a tick budget:
    /// nucleo matches on a worker thread, and a tight loop can burn through N
    /// ticks before that thread is ever scheduled.
    const CONVERGE_TIMEOUT: Duration = Duration::from_secs(30);
    /// Far enough from `PENDING_DEBOUNCE_MS` that no scheduling delay can
    /// cross it in either direction.
    const DEBOUNCE_HELD_OFF: Duration = Duration::from_secs(60);
    const NEVER_CONVERGED: &str = "picker never rebuilt its matches from later ticks";

    const MAIN_PATH: &str = "src/main.rs";
    const MAIN_PATH_BACKSLASH: &str = r"src\main.rs";
    const README_PATH: &str = "docs/readme.md";
    const README_QUERY: &str = "readme";

    /// Ticks until `ready` holds, collecting the frames owed on the way, or
    /// `None` if the picker never got there.
    fn tick_until(picker: &mut FilePickerModal, ready: impl Fn(&Session) -> bool) -> Option<Dirty> {
        let deadline = Instant::now() + CONVERGE_TIMEOUT;
        let mut dirty = Dirty::NO;
        while Instant::now() < deadline {
            let (owed, _) = picker.tick();
            dirty |= owed;
            if picker.session.as_ref().is_some_and(&ready) {
                return Some(dirty);
            }
            std::thread::yield_now();
        }
        None
    }

    fn key(code: KeyCode) -> KeyEvent {
        KeyEvent {
            code,
            modifiers: KeyModifiers::NONE,
            kind: KeyEventKind::Press,
            state: KeyEventState::NONE,
        }
    }

    #[test_case(u16::MAX as usize; "maximum")]
    #[test_case(u16::MAX as usize + 2; "over_maximum")]
    fn large_picker_saturates_rendered_ranges(count: usize) {
        let mut picker = picker_with_matches(count);
        picker.session.as_mut().unwrap().scroll_offset = count - 1;
        assert_eq!(picker.scroll_line(), saturating_u16(count - 1));
        let mut terminal = Terminal::new(TestBackend::new(80, 24)).unwrap();
        terminal
            .draw(|frame| {
                picker.view(frame, frame.area());
            })
            .unwrap();
        assert_eq!(picker.content_len(), Some(u16::MAX));
        assert_eq!(picker.scrollbar_hit.unwrap().content_len, u16::MAX);
        assert_eq!(picker.session.as_ref().unwrap().matches.len(), count);
    }

    #[test_case(false; "wheel")]
    #[test_case(true; "absolute")]
    fn manual_viewport_survives_render_and_resize(absolute: bool) {
        let mut picker = picker_with_matches(40);
        let mut terminal = Terminal::new(TestBackend::new(80, 24)).unwrap();
        let mut render = |picker: &mut FilePickerModal, height| {
            terminal
                .draw(|frame| {
                    picker.view(frame, Rect::new(0, 0, 80, height));
                })
                .unwrap();
        };
        render(&mut picker, 24);
        if absolute {
            picker.scroll_to_line(20);
        } else {
            picker.scroll(-20);
        }
        render(&mut picker, 24);
        assert_eq!(picker.scroll_line(), 20);
        assert_eq!(picker.row_hits.first().unwrap().1, 20);
        assert_eq!(picker.session.as_ref().unwrap().selected, 0);
        clamp_selection(picker.session.as_mut().unwrap());
        render(&mut picker, 18);
        assert_eq!(picker.scroll_line(), 20);
        picker.handle_key(key(KeyCode::Down));
        render(&mut picker, 18);
        assert_eq!(picker.row_hits.first().unwrap().1, 1);
        picker.scroll_to_line(u16::MAX);
        render(&mut picker, 24);
        let session = picker.session.as_ref().unwrap();
        assert_eq!(session.scroll_offset, 40 - session.viewport_height);
    }

    #[test_case(false; "settled")]
    #[test_case(true; "walking_spinner")]
    fn rendered_search_click_accounts_for_prefix(walking: bool) {
        let mut picker = picker_with_matches(1);
        let session = picker.session.as_mut().unwrap();
        session.walking = walking;
        session.search = TextBuffer::new("a界z".into());
        let mut terminal = Terminal::new(TestBackend::new(80, 24)).unwrap();
        terminal
            .draw(|frame| {
                picker.view(frame, frame.area());
            })
            .unwrap();
        let hit = picker
            .hits()
            .into_iter()
            .find(|hit| hit.target == ClickTarget::PickerInput(PickerId::File))
            .unwrap();
        let prefix = SEARCH_PREFIX_WIDTH * if walking { 2 } else { 1 };
        assert!(!picker.click_input(Position::new(hit.rect.x, hit.rect.y - 1)));
        assert!(picker.click_input(Position::new(hit.rect.x + prefix + 2, hit.rect.y)));
        assert_eq!(picker.session.as_ref().unwrap().search.x(), 1);
        assert!(picker.click_input(Position::new(hit.rect.x + prefix + 3, hit.rect.y)));
        assert_eq!(picker.session.as_ref().unwrap().search.x(), 2);
        picker.close();
        assert!(picker.hits().is_empty());
    }

    fn pending_picker() -> (FilePickerModal, flume::Sender<()>) {
        let mut picker = FilePickerModal::new();
        let notify = Arc::new(|| {});
        let nucleo = Nucleo::new(Config::DEFAULT.match_paths(), notify, None, 1);
        let (done_tx, done_rx) = flume::bounded(1);
        picker.session = Some(Session {
            nucleo,
            publication: CoherentCompletion::default(),
            matches: Vec::new(),
            coarse_match_count: 0,
            materialized_count: 0,
            final_match_count: 0,
            truncated: false,
            search: TextBuffer::new(String::new()),
            selected: 0,
            scroll_offset: 0,
            viewport_height: 0,
            inner_area: Rect::default(),
            input_area: Rect::default(),
            cancel: Arc::new(AtomicBool::new(false)),
            done_rx,
            started_at: Instant::now(),
            walking: true,
            matching: false,
            visible: false,
        });
        (picker, done_tx)
    }

    fn inject_file(picker: &FilePickerModal, path: &str) {
        let s = picker.session.as_ref().unwrap();
        s.nucleo.injector().push((), |_, cols| {
            cols[0] = Utf32String::from(path);
        });
    }

    /// Files are counted straight off the injector, so one tick settles the
    /// question. `started_at` in the future keeps the debounce out of it,
    /// however long the test is descheduled for.
    fn tick_once_before_the_debounce(picker: &mut FilePickerModal) {
        picker.session.as_mut().unwrap().started_at = Instant::now() + DEBOUNCE_HELD_OFF;
        let _ = picker.tick();
    }

    /// Nothing else in the app knows the walk is running, so the picker is the
    /// one that has to claim the spinner. `view` draws nothing until files
    /// arrive, so a hidden walk claiming `SPINNER` would animate pixels that
    /// are not on screen.
    #[test_case(&[MAIN_PATH] => Cadence::SPINNER ; "on_screen_walk_spins")]
    #[test_case(&[]          => Cadence::IDLE    ; "hidden_walk_does_not")]
    fn walking_picker_spins_only_once_it_is_on_screen(files: &[&str]) -> Cadence {
        let (mut picker, _done_tx) = pending_picker();
        for path in files {
            inject_file(&picker, path);
        }
        tick_once_before_the_debounce(&mut picker);

        let s = picker.session.as_ref().unwrap();
        assert!(s.walking);
        assert_eq!(
            s.visible,
            !files.is_empty(),
            "the picker shows itself exactly when it has something"
        );
        picker.cadence()
    }

    /// Neither ending leaves anything to pick, so the picker closes itself.
    /// The close comes back as a frame and a flash, and the empty picker then
    /// stops owing frames, or the loop never settles again.
    #[test_case(true  => EMPTY_DIR_MSG      ; "walk_finished_with_nothing")]
    #[test_case(false => WALKER_CRASHED_MSG ; "walker_died")]
    fn self_close_flashes_once_then_stays_quiet(walk_finished: bool) -> String {
        let (mut picker, done_tx) = pending_picker();
        if walk_finished {
            done_tx.send(()).unwrap();
        } else {
            drop(done_tx);
        }

        let (dirty, flash) = picker.tick();
        assert!(picker.session.is_none());
        assert_eq!(dirty, Dirty::YES, "{OWED}");
        assert_eq!(picker.tick(), (Dirty::NO, None), "{QUIET}");
        flash.unwrap()
    }

    /// A walk with nothing to show yet still opens once it drags on, so the
    /// user is not left staring at an unchanged screen.
    #[test]
    fn pending_debounce_controls_visibility() {
        let (mut picker, _done_tx) = pending_picker();
        tick_once_before_the_debounce(&mut picker);
        assert!(!picker.session.as_ref().unwrap().visible, "hidden so far");

        picker.session.as_mut().unwrap().started_at = Instant::now() - DEBOUNCE_HELD_OFF;
        let _ = picker.tick();
        assert!(
            picker.session.as_ref().unwrap().visible,
            "shown once the walk drags on"
        );
    }

    /// A finished walk with an unchanged query draws the same pixels every
    /// frame, so the loop has to be free to settle.
    #[test]
    fn settled_picker_owes_no_frame_and_does_not_animate() {
        let (mut picker, done_tx) = pending_picker();
        inject_file(&picker, MAIN_PATH);
        done_tx.send(()).unwrap();

        let deadline = Instant::now() + CONVERGE_TIMEOUT;
        // A quiet tick only says "no new results"; the matcher worker may
        // still hold its lock, in which case one more frame is owed.
        while picker.tick() != (Dirty::NO, None) || picker.cadence() != Cadence::IDLE {
            assert!(Instant::now() < deadline, "the picker never stopped");
            std::thread::yield_now();
        }

        assert_eq!(picker.tick(), (Dirty::NO, None), "{QUIET}");
        assert_eq!(picker.cadence(), Cadence::IDLE);
    }

    /// The matcher answers on a worker thread, long after the keypress was
    /// handled, so typing is only redrawn because a later `tick` reports the
    /// change. Without that the list freezes on the previous query.
    #[test]
    fn query_change_owes_a_frame_from_a_later_tick() {
        let (mut picker, done_tx) = pending_picker();
        inject_file(&picker, MAIN_PATH);
        inject_file(&picker, README_PATH);
        done_tx.send(()).unwrap();
        let _ = tick_until(&mut picker, |s| s.matches.len() == 2).expect(NEVER_CONVERGED);

        for c in README_QUERY.chars() {
            picker.handle_key(key(KeyCode::Char(c)));
        }

        let dirty = tick_until(&mut picker, |s| s.matches.len() == 1).expect(NEVER_CONVERGED);
        assert_eq!(dirty, Dirty::YES, "{OWED}");
        let session = picker.session.as_ref().unwrap();
        assert_eq!(session.matches[0].path, README_PATH);
        assert_eq!(session.coarse_match_count, 1);
        assert_eq!(session.materialized_count, 1);
        assert_eq!(session.final_match_count, 1);
        assert!(!session.truncated);
    }

    /// Nucleo matches on a worker thread and hands the answer to nobody, long
    /// after the keystroke that started it. Only looking again finds it, so an
    /// idle cadence here leaves the list on the previous query until some
    /// unrelated poll comes round. It is not motion either: nothing lands, so
    /// there is nothing to paint.
    #[test_case(true, false  => Cadence::PENDING ; "matching_after_the_walk")]
    #[test_case(true, true   => Cadence::SPINNER ; "walk_spinner_already_comes_back")]
    #[test_case(false, false => Cadence::IDLE    ; "settled")]
    fn a_matcher_mid_answer_keeps_the_loop_coming_back(matching: bool, walking: bool) -> Cadence {
        let (mut picker, _done_tx) = pending_picker();
        let s = picker.session.as_mut().unwrap();
        s.visible = true;
        s.matching = matching;
        s.walking = walking;

        picker.cadence()
    }

    #[test]
    fn esc_returns_close() {
        let (mut picker, _done_tx) = pending_picker();
        assert!(matches!(
            picker.handle_key(key(KeyCode::Esc)),
            FilePickerModalAction::Close
        ));
    }

    #[test]
    fn typing_during_pending_buffers_query() {
        let (mut picker, _done_tx) = pending_picker();
        picker.handle_key(key(KeyCode::Char('m')));
        picker.handle_key(key(KeyCode::Char('a')));
        assert_eq!(picker.session.as_ref().unwrap().search.value(), "ma");
    }

    #[test]
    fn pending_query_consumes_enter_and_preserves_committed_state() {
        let (mut picker, done_tx) = pending_picker();
        inject_file(&picker, MAIN_PATH);
        inject_file(&picker, README_PATH);
        done_tx.send(()).unwrap();
        let _ = tick_until(&mut picker, |s| s.matches.len() == 2).expect(NEVER_CONVERGED);
        picker.session.as_mut().unwrap().visible = true;
        let before_paths = picker
            .session
            .as_ref()
            .unwrap()
            .matches
            .iter()
            .map(|m| m.path.clone())
            .collect::<Vec<_>>();
        let before_counts = {
            let s = picker.session.as_ref().unwrap();
            (
                s.coarse_match_count,
                s.materialized_count,
                s.final_match_count,
            )
        };
        let area = Rect::new(0, 0, 80, 30);
        let mut terminal = Terminal::new(TestBackend::new(80, 30)).unwrap();
        let rendered_rect = std::cell::Cell::new(Rect::default());
        terminal
            .draw(|frame| rendered_rect.set(picker.view(frame, area)))
            .unwrap();
        let before_rect = rendered_rect.get();
        {
            let session = picker.session.as_mut().unwrap();
            session.selected = 1;
            session.scroll_offset = 1;
        }

        for c in README_QUERY.chars() {
            picker.handle_key(key(KeyCode::Char(c)));
        }

        let session = picker.session.as_ref().unwrap();
        assert!(session.publication.pending());
        assert_eq!(session.selected, 1);
        assert_eq!(session.scroll_offset, 1);
        assert_eq!(
            session
                .matches
                .iter()
                .map(|m| m.path.clone())
                .collect::<Vec<_>>(),
            before_paths
        );
        assert_eq!(
            (
                session.coarse_match_count,
                session.materialized_count,
                session.final_match_count
            ),
            before_counts
        );
        assert!(matches!(
            picker.handle_key(key(KeyCode::Enter)),
            FilePickerModalAction::Consumed
        ));
        terminal
            .draw(|frame| rendered_rect.set(picker.view(frame, area)))
            .unwrap();
        assert_eq!(rendered_rect.get(), before_rect);

        let _ = tick_until(&mut picker, |s| s.publication.ready()).expect(NEVER_CONVERGED);
        let session = picker.session.as_ref().unwrap();
        assert_eq!(session.matches.len(), 1);
        assert_eq!(session.matches[0].path, README_PATH);
        assert_eq!(session.selected, 0);
        assert_eq!(session.scroll_offset, 0);
    }

    #[test]
    fn file_picker_query_commit_survives_in_flight_injection() {
        let (mut picker, _done_tx) = pending_picker();
        inject_file(&picker, "needle-first");
        let _ = tick_until(&mut picker, |s| s.matches.len() == 1).expect(NEVER_CONVERGED);
        let injector = picker.session.as_ref().unwrap().nucleo.injector();
        let (entered_tx, entered_rx) = flume::bounded(1);
        let (release_tx, release_rx) = flume::bounded(1);
        let producer = std::thread::spawn(move || {
            injector.push((), |_, columns| {
                entered_tx.send(()).unwrap();
                release_rx.recv().unwrap();
                columns[0] = Utf32String::from("needle-later");
            });
        });
        entered_rx.recv_timeout(CONVERGE_TIMEOUT).unwrap();

        for c in "needle".chars() {
            picker.handle_key(key(KeyCode::Char(c)));
        }
        let _ = tick_until(&mut picker, |s| s.publication.ready()).expect(NEVER_CONVERGED);
        let session = picker.session.as_ref().unwrap();
        assert!(session.walking);
        assert_eq!(session.matches.len(), 1);
        assert_eq!(session.matches[0].path, "needle-first");

        release_tx.send(()).unwrap();
        producer.join().unwrap();
        let _ = tick_until(&mut picker, |s| s.matches.len() == 2).expect(NEVER_CONVERGED);
    }

    #[test]
    fn no_op_edits_preserve_ready_selection() {
        let (mut picker, done_tx) = pending_picker();
        inject_file(&picker, MAIN_PATH);
        done_tx.send(()).unwrap();
        let _ = tick_until(&mut picker, |s| s.matches.len() == 1).expect(NEVER_CONVERGED);
        picker.session.as_mut().unwrap().visible = true;

        assert!(picker.handle_paste(""));
        assert!(matches!(
            picker.handle_key(key(KeyCode::Backspace)),
            FilePickerModalAction::Consumed
        ));
        assert!(matches!(
            picker.handle_key(KeyEvent::new(KeyCode::Char('w'), KeyModifiers::CONTROL)),
            FilePickerModalAction::Consumed
        ));

        let session = picker.session.as_ref().unwrap();
        assert!(session.publication.ready());
        assert_eq!(session.matches.len(), 1);
        assert_eq!(session.selected, 0);
        assert!(matches!(
            picker.handle_key(key(KeyCode::Enter)),
            FilePickerModalAction::Select(path) if path == MAIN_PATH
        ));
    }

    #[test_case(MAIN_PATH; "forward_slashes")]
    #[test_case(MAIN_PATH_BACKSLASH; "backslashes")]
    fn picker_matches_path_without_rewriting_search(query: &str) {
        let (mut picker, _done_tx) = pending_picker();
        inject_file(&picker, MAIN_PATH);
        #[cfg(not(windows))]
        inject_file(&picker, MAIN_PATH_BACKSLASH);
        let _ = tick_until(&mut picker, |s| !s.matches.is_empty()).expect(NEVER_CONVERGED);

        assert!(picker.handle_paste(query));
        let _ = tick_until(&mut picker, |s| s.publication.ready()).expect(NEVER_CONVERGED);

        let s = picker.session.as_ref().unwrap();
        assert_eq!(s.search.value(), query);
        assert_eq!(s.matches.len(), 1);
        let expected_path = if cfg!(windows) { MAIN_PATH } else { query };
        assert!(matches!(
            picker.handle_key(key(KeyCode::Enter)),
            FilePickerModalAction::Select(path) if path == expected_path
        ));
    }

    #[test]
    fn refresh_tracks_materialization_boundary() {
        let (mut picker, _done_tx) = pending_picker();
        for index in 0..=MAX_MATERIALIZED {
            inject_file(&picker, &format!("file-{index:03}.rs"));
        }
        let session = picker.session.as_mut().unwrap();
        session.walking = false;
        while session.nucleo.tick(0).running {}
        refresh_matches(session);

        assert_eq!(session.coarse_match_count, MAX_MATERIALIZED + 1);
        assert_eq!(session.materialized_count, MAX_MATERIALIZED);
        assert_eq!(session.final_match_count, MAX_MATERIALIZED);
        assert!(session.truncated);
        assert_eq!(session.matches.len(), MAX_MATERIALIZED as usize);
    }

    #[test]
    fn truncated_hint_describes_unranked_files() {
        let mut picker = picker_with_matches(MAX_MATERIALIZED as usize);
        let session = picker.session.as_mut().unwrap();
        session.viewport_height = 10;
        session.scroll_offset = MAX_MATERIALIZED as usize + 1 - session.viewport_height;
        session.truncated = true;
        session.coarse_match_count = MAX_MATERIALIZED + 3;
        session.materialized_count = MAX_MATERIALIZED;

        let backend = TestBackend::new(80, 30);
        let mut terminal = Terminal::new(backend).unwrap();
        terminal
            .draw(|frame| {
                render_list(frame, frame.area(), session);
            })
            .unwrap();
        let rendered: String = terminal
            .backend()
            .buffer()
            .content()
            .iter()
            .map(|cell| cell.symbol())
            .collect();
        assert!(rendered.contains("+3 more files not ranked"));
    }

    #[test]
    fn refresh_uses_lexical_source_order_for_ties() {
        let (mut picker, _done_tx) = pending_picker();
        inject_file(&picker, "zeta-file");
        inject_file(&picker, "alpha-file");
        let session = picker.session.as_mut().unwrap();
        session.walking = false;
        while session.nucleo.tick(0).running {}
        refresh_matches(session);

        let labels: Vec<_> = session
            .matches
            .iter()
            .map(|item| item.path.as_str())
            .collect();
        assert_eq!(labels, vec!["alpha-file", "zeta-file"]);
        assert_eq!(session.coarse_match_count, 2);
        assert_eq!(session.materialized_count, 2);
        assert_eq!(session.final_match_count, 2);
        assert!(!session.truncated);
    }

    #[test]
    fn refresh_tracks_final_matches() {
        let (mut picker, _done_tx) = pending_picker();
        inject_file(&picker, "needle-file");
        let session = picker.session.as_mut().unwrap();
        session.walking = false;
        session.nucleo.pattern.reparse(
            0,
            "needle",
            CaseMatching::Smart,
            Normalization::Smart,
            false,
        );
        while session.nucleo.tick(0).running {}
        refresh_matches(session);

        assert_eq!(session.coarse_match_count, 1);
        assert_eq!(session.materialized_count, 1);
        assert_eq!(session.final_match_count, 1);
        assert!(!session.truncated);
        assert_eq!(session.matches.len(), 1);
        assert_eq!(session.matches[0].path, "needle-file");
    }

    fn picker_with_matches(n: usize) -> FilePickerModal {
        let (mut picker, _done_tx) = pending_picker();
        let s = picker.session.as_mut().unwrap();
        s.walking = false;
        s.visible = true;
        s.matches = (0..n)
            .map(|i| Match {
                path: format!("file_{i:03}.rs"),
                completion: completion_match(
                    "",
                    &format!("file_{i:03}.rs"),
                    CompletionMatchOptions::default(),
                )
                .unwrap(),
            })
            .collect();
        s.coarse_match_count = n as u32;
        let materialized_count = n.min(MAX_MATERIALIZED as usize) as u32;
        s.materialized_count = materialized_count;
        s.final_match_count = materialized_count;
        s.truncated = n > MAX_MATERIALIZED as usize;
        picker
    }

    #[test]
    fn resize_clamps_scroll_offset() {
        let mut picker = picker_with_matches(20);
        let s = picker.session.as_mut().unwrap();
        s.viewport_height = 5;
        s.selected = 19;
        s.scroll_offset = 15;
        ensure_visible(s);
        assert_eq!(s.scroll_offset, 15);

        s.viewport_height = 20;
        ensure_visible(s);
        assert_eq!(s.scroll_offset, 0);
    }

    #[test_case(&[], 3 ; "empty_indices")]
    #[test_case(&[0, 2], 5 ; "sparse_match")]
    fn build_highlighted_line_no_panic(indices: &[u32], max_width: usize) {
        let t = theme::current();
        let _ = build_highlighted_line("hello", indices, max_width, false, &t);
    }

    #[test]
    fn build_highlighted_line_truncates_at_max_width() {
        let t = theme::current();
        let line = build_highlighted_line("verylongfilename.rs", &[], 5, false, &t);
        let text: String = line
            .spans
            .iter()
            .skip(1)
            .map(|s| s.content.as_ref())
            .collect();
        assert_eq!(text, "veryl");
    }

    #[test]
    fn build_highlighted_line_unicode_width() {
        let t = theme::current();
        let line = build_highlighted_line("日本語.rs", &[], 6, false, &t);
        let text: String = line
            .spans
            .iter()
            .skip(1)
            .map(|s| s.content.as_ref())
            .collect();
        assert_eq!(text, "日本語");
    }

    #[test_case(0, -10, 0 ; "clamps_at_start")]
    #[test_case(4, 10, 4 ; "clamps_at_end")]
    #[test_case(2, 1, 3 ; "moves_down")]
    #[test_case(2, -1, 1 ; "moves_up")]
    fn move_selection_behavior(start: usize, delta: isize, expected: usize) {
        let mut picker = picker_with_matches(5);
        let s = picker.session.as_mut().unwrap();
        s.viewport_height = 10;
        s.selected = start;
        move_selection(s, delta);
        assert_eq!(s.selected, expected);
    }

    #[test]
    fn move_selection_empty_is_noop() {
        let mut picker = picker_with_matches(0);
        let s = picker.session.as_mut().unwrap();
        s.viewport_height = 10;
        move_selection(s, 5);
        assert_eq!(s.selected, 0);
    }

    #[test_case(0, -3, 3 ; "negative_scrolls_down")]
    #[test_case(5, 2, 3 ; "positive_scrolls_up")]
    fn scroll_updates_viewport(start: usize, delta: i32, expected: usize) {
        let mut picker = picker_with_matches(10);
        let s = picker.session.as_mut().unwrap();
        s.viewport_height = 5;
        s.scroll_offset = start;
        picker.scroll(delta);
        assert_eq!(picker.scroll_line() as usize, expected);
        assert_eq!(picker.session.as_ref().unwrap().selected, 0);
    }

    #[test]
    fn handle_paste_appends_to_search() {
        let (mut picker, _done_tx) = pending_picker();
        picker.handle_key(key(KeyCode::Char('a')));
        assert!(picker.handle_paste("bc"));
        assert_eq!(picker.session.as_ref().unwrap().search.value(), "abc");
    }

    #[test]
    fn handle_paste_returns_false_when_closed() {
        let mut picker = FilePickerModal::new();
        assert!(!picker.handle_paste("test"));
    }

    #[test]
    fn enter_with_selection_returns_path() {
        let mut picker = picker_with_matches(3);
        picker.session.as_mut().unwrap().selected = 1;
        match picker.handle_key(key(KeyCode::Enter)) {
            FilePickerModalAction::Select(path) => assert_eq!(path, "file_001.rs"),
            _ => panic!("expected Select"),
        }
    }

    #[test]
    fn enter_with_no_matches_returns_close() {
        let mut picker = picker_with_matches(0);
        assert!(matches!(
            picker.handle_key(key(KeyCode::Enter)),
            FilePickerModalAction::Close
        ));
    }

    #[test]
    fn backspace_clears_search_and_reparses() {
        let (mut picker, _done_tx) = pending_picker();
        picker.handle_key(key(KeyCode::Char('a')));
        picker.handle_key(key(KeyCode::Char('b')));
        picker.handle_key(key(KeyCode::Backspace));
        assert_eq!(picker.session.as_ref().unwrap().search.value(), "a");
    }

    #[test_case(10, 0, 6 ; "scrolls_down_when_below")]
    #[test_case(2, 10, 2 ; "scrolls_up_when_above")]
    fn ensure_visible_adjusts_scroll(
        selected: usize,
        initial_scroll: usize,
        expected_scroll: usize,
    ) {
        let mut picker = picker_with_matches(20);
        let s = picker.session.as_mut().unwrap();
        s.viewport_height = 5;
        s.selected = selected;
        s.scroll_offset = initial_scroll;
        ensure_visible(s);
        assert_eq!(s.scroll_offset, expected_scroll);
    }

    #[test]
    fn ensure_visible_zero_viewport_no_panic() {
        let mut picker = picker_with_matches(5);
        let s = picker.session.as_mut().unwrap();
        s.viewport_height = 0;
        s.selected = 3;
        ensure_visible(s);
    }

    #[test]
    fn clamp_selection_reduces_when_matches_shrink() {
        let mut picker = picker_with_matches(10);
        let s = picker.session.as_mut().unwrap();
        s.viewport_height = 5;
        s.selected = 9;
        s.matches.truncate(3);
        clamp_selection(s);
        assert_eq!(s.selected, 2);
    }

    #[test]
    fn contains_returns_false_when_not_visible() {
        let (picker, _done_tx) = pending_picker();
        assert!(!picker.contains(Position::new(0, 0)));
    }
}
