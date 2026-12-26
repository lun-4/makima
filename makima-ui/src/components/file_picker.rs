use std::time::Instant;

use crossterm::event::{KeyCode, KeyEvent};
use makima_lua::{LuaPort, WalkStatus, WindowKind, WindowSize};
use makima_match::{
    CompletionMatch, CompletionMatchOptions, compare_completion_matches, completion_match,
};
use nucleo_matcher::pattern::{CaseMatching, Normalization};
use ratatui::Frame;
use ratatui::layout::{Constraint, Layout, Position, Rect};
use ratatui::text::{Line, Span};
use ratatui::widgets::Paragraph;

use crate::animation::spinner_frame;
use crate::app::Notice;
use crate::click::{ClickTarget, HitTarget, PickerId, ScrollOwner};
use crate::components::Overlay;
use crate::components::coherent_completion::{CoherentCompletion, Publication};
use crate::components::file_walker::{FileWalker, WALKER_CRASHED_MSG, normalize_file_query};
use crate::components::keybindings::key;
use crate::components::list_view::{
    ListViewport, SearchLine, indented, match_row, no_matches_line,
};
use crate::components::modal::Modal;
use crate::components::picker::{Picker, PickerList};
use crate::components::scrollbar::{ScrollbarHit, render_vertical_scrollbar, saturating_u32};
use crate::repaint::{Cadence, Dirty};
use crate::text_buffer::TextBuffer;
use crate::theme;

const TITLE: &str = " Files ";
const TITLE_WALKING: &str = " Files (scanning…) ";
const SEARCH_ROW: u16 = 1;
pub(crate) const EMPTY_DIR_MSG: &str = "Current directory is empty";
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
    walker: FileWalker,
    publication: CoherentCompletion,
    matches: Vec<Match>,
    coarse_match_count: u32,
    materialized_count: u32,
    final_match_count: u32,
    truncated: bool,

    search: TextBuffer,
    viewport: ListViewport,
    size: WindowSize,
    inner_area: Rect,
    input_area: Rect,

    started_at: Instant,

    walking: bool,
    /// The matcher owes an answer. Nothing delivers it, so `tick` has to look.
    matching: bool,
    /// Enter came before the matches of the query it was meant for.
    enter_waits: bool,
    visible: bool,
}

pub struct FilePickerModal {
    worker: LuaPort,
    scrollbar_hit: Option<ScrollbarHit>,
    row_hits: Vec<(Rect, usize)>,
    session: Option<Session>,
}

impl FilePickerModal {
    pub fn new(worker: LuaPort) -> Self {
        Self {
            worker,
            scrollbar_hit: None,
            row_hits: Vec::new(),
            session: None,
        }
    }

    pub fn open(&mut self, cwd: &str) {
        self.close();

        self.session = Some(Session {
            walker: FileWalker::spawn(&self.worker, cwd),
            publication: CoherentCompletion::default(),
            matches: Vec::new(),
            coarse_match_count: 0,
            materialized_count: 0,
            final_match_count: 0,
            truncated: false,
            search: TextBuffer::new(String::new()),
            viewport: ListViewport::default(),
            size: WindowSize::new(WindowKind::List),
            inner_area: Rect::default(),
            input_area: Rect::default(),
            started_at: Instant::now(),
            walking: true,
            matching: false,
            enter_waits: false,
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
        let content_rows = s.content_rows();
        s.viewport.scroll(delta, content_rows);
    }

    pub fn handle_paste(&mut self, text: &str) -> bool {
        let Some(s) = &mut self.session else {
            return false;
        };
        s.enter_waits = false;
        edit_query(s, |search| search.insert_text(text));
        true
    }

    pub fn handle_key(&mut self, key: KeyEvent) -> FilePickerModalAction {
        let Some(s) = &mut self.session else {
            return FilePickerModalAction::Close;
        };

        s.enter_waits = key.code == KeyCode::Enter && s.publication.pending();
        match key.code {
            KeyCode::Esc => return FilePickerModalAction::Close,
            KeyCode::Enter => {
                if !s.visible || !s.publication.ready() {
                    return FilePickerModalAction::Consumed;
                }
                return s.accept();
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
            _ if key::SCROLL_HALF_UP.matches(key) => move_selection(s, -s.viewport.half_page()),
            _ if key::SCROLL_HALF_DOWN.matches(key) => move_selection(s, s.viewport.half_page()),
            _ if key::SCROLL_LINE_UP.matches(key) => move_selection(s, -1),
            _ if key::SCROLL_LINE_DOWN.matches(key) => move_selection(s, 1),
            _ if super::is_ctrl(&key) || super::is_alt(&key) => {}
            KeyCode::Char(c) => edit_query(s, |search| search.push_char(c)),
            _ => {}
        }
        FilePickerModalAction::Consumed
    }

    /// Does what an Enter that had to wait was meant to do, once the matches
    /// it waits for are there. While files still come in, none is no answer.
    pub fn take_waiting_enter(&mut self) -> FilePickerModalAction {
        let Some(s) = self
            .session
            .as_mut()
            .filter(|s| s.enter_waits && s.publication.ready())
        else {
            return FilePickerModalAction::Consumed;
        };
        if s.matches.is_empty() && (s.walking || s.has_unmatched_files()) {
            return FilePickerModalAction::Consumed;
        }
        s.enter_waits = false;
        s.accept()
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
                (s.publication.needs_repaint(s.matching) || s.enter_waits) && !s.walking,
                Cadence::PENDING,
            ),
        ])
    }

    /// Returns the frame owed plus the notice saying why, if the picker gave up.
    pub fn tick(&mut self) -> (Dirty, Option<Notice>) {
        let Some(s) = self.session.as_mut() else {
            return (Dirty::NO, None);
        };

        let status = s.walker.nucleo.tick(0);
        s.matching = status.running;
        let publication = s.publication.observe(
            status,
            s.walker.nucleo.snapshot().pattern().column_pattern(0),
        );
        // The title says "scanning…" while walking, so finishing redraws too.
        let mut dirty = Dirty::NO;

        if s.walking {
            match s.walker.status() {
                WalkStatus::Done => {
                    s.walking = false;
                    dirty = Dirty::YES;
                }
                WalkStatus::Crashed => {
                    self.session = None;
                    return (Dirty::YES, Some(Notice::error(WALKER_CRASHED_MSG)));
                }
                WalkStatus::Walking => {}
            }
        }

        // An empty walk has nothing to pick. Say so and close no matter how the
        // picker got here, even if the debounce already flipped it visible.
        if !s.walking && s.walker.nucleo.injector().injected_items() == 0 {
            self.session = None;
            return (Dirty::YES, Some(Notice::info(EMPTY_DIR_MSG)));
        }

        if !s.visible {
            let has_files = s.walker.nucleo.injector().injected_items() > 0;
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
                s.viewport.reset();
            }
            let content_rows = s.content_rows();
            s.viewport.clamp_selection(s.matches.len(), content_rows);
            dirty = Dirty::YES;
        }

        (dirty, None)
    }

    pub fn select(&mut self, index: usize) -> bool {
        let Some(s) = &mut self.session else {
            return false;
        };
        s.enter_waits = false;
        // These rows are about to be replaced.
        if s.publication.pending() {
            return false;
        }
        let content_rows = s.content_rows();
        s.viewport.select(index, s.matches.len(), content_rows)
    }

    pub fn click_input(&mut self, pos: Position) -> bool {
        let Some(s) = self.session.as_mut().filter(|s| s.visible) else {
            return false;
        };
        s.search_line().click(&mut s.search, s.input_area, pos)
    }

    pub fn scroll_to_line(&mut self, line: u32) {
        let Some(s) = &mut self.session else { return };
        let content_rows = s.content_rows();
        s.viewport.scroll_to(line, content_rows);
        s.viewport.selected = s.viewport.selected.min(s.matches.len().saturating_sub(1));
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

    pub fn scroll_line(&self) -> u32 {
        self.session
            .as_ref()
            .map_or(0, |s| saturating_u32(s.viewport.offset))
    }

    pub fn content_len(&self) -> Option<u32> {
        self.session
            .as_ref()
            .map(|s| saturating_u32(s.content_rows()))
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

        let match_count = saturating_u32(s.matches.len());
        let title = if s.walking { TITLE_WALKING } else { TITLE };

        let has_query_without_matches = s.matches.is_empty() && !s.search.value().is_empty();
        let content_rows = if has_query_without_matches {
            1
        } else {
            match_count
        };

        let modal = Modal {
            title,
            size: &mut s.size,
        };
        let (popup, inner) = modal.render(
            frame,
            area,
            content_rows.saturating_add(u32::from(SEARCH_ROW)),
        );
        s.inner_area = inner;
        let follow_selection = s.viewport.height == 0 || s.viewport.is_visible(s.viewport.selected);
        let viewport_height = inner.height.saturating_sub(SEARCH_ROW) as usize;
        let resized = s.viewport.height != viewport_height;
        s.viewport.height = viewport_height;
        let content_rows = s.content_rows();
        if resized && follow_selection {
            s.viewport.reveal(s.viewport.selected, content_rows);
        } else {
            s.viewport.clamp_scroll(content_rows);
        }

        let [list_area, search_area] =
            Layout::vertical([Constraint::Min(1), Constraint::Length(1)]).areas(inner);

        let row_hits = render_list(frame, list_area, s);
        s.input_area = search_area;
        s.search_line().render(frame, search_area, &s.search);

        self.row_hits = row_hits;
        let content_len = s.content_rows();
        self.scrollbar_hit = if content_len > s.viewport.height {
            render_vertical_scrollbar(
                frame,
                list_area,
                saturating_u32(content_len),
                saturating_u32(s.viewport.offset),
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

impl PickerList for FilePickerModal {
    fn hits(&self) -> Vec<HitTarget> {
        self.hits()
    }

    fn select(&mut self, index: usize) -> bool {
        self.select(index)
    }

    fn click_input(&mut self, pos: Position) -> bool {
        self.click_input(pos)
    }

    fn scroll(&mut self, delta: i32) {
        self.scroll(delta);
    }

    fn content_len(&self) -> Option<u32> {
        self.content_len()
    }

    fn scroll_line(&self) -> u32 {
        self.scroll_line()
    }

    fn scroll_to_line(&mut self, line: u32) {
        self.scroll_to_line(line);
    }
}

impl Picker for FilePickerModal {
    fn list(&self) -> Option<&dyn PickerList> {
        Some(self)
    }

    fn list_mut(&mut self) -> Option<&mut dyn PickerList> {
        Some(self)
    }

    fn view(&mut self, frame: &mut Frame, area: Rect) -> Rect {
        self.view(frame, area)
    }

    fn handle_paste(&mut self, text: &str) -> bool {
        self.handle_paste(text)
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
    s.walker.nucleo.pattern.reparse(
        0,
        &normalize_file_query(&query),
        CaseMatching::Smart,
        Normalization::Smart,
        false,
    );
    s.publication.query_reparsed(
        s.walker.nucleo.pattern.column_pattern(0),
        s.walker.nucleo.injector().injected_items() > 0,
    );
}

fn refresh_matches(s: &mut Session) {
    let snapshot = s.walker.nucleo.snapshot();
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
    let content_rows = s.content_rows();
    s.viewport
        .move_clamped(delta, s.matches.len(), content_rows);
}

impl Session {
    fn accept(&self) -> FilePickerModalAction {
        self.matches
            .get(self.viewport.selected)
            .map_or(FilePickerModalAction::Close, |chosen| {
                FilePickerModalAction::Select(chosen.path.clone())
            })
    }

    fn has_unmatched_files(&self) -> bool {
        self.walker.nucleo.snapshot().item_count() < self.walker.nucleo.injector().injected_items()
    }

    fn content_rows(&self) -> usize {
        self.matches.len() + usize::from(self.truncated)
    }

    fn search_line(&self) -> SearchLine {
        let spinner = self
            .walking
            .then(|| spinner_frame(self.started_at.elapsed().as_millis()));
        SearchLine::chevron().with_spinner(spinner)
    }
}

fn render_list(frame: &mut Frame, area: Rect, s: &Session) -> Vec<(Rect, usize)> {
    if s.matches.is_empty() {
        if !s.search.value().is_empty() {
            frame.render_widget(Paragraph::new(no_matches_line()), area);
        }
        return Vec::new();
    }

    let v = &s.viewport;
    let at_bottom = v.offset + v.height >= s.content_rows();
    let hint_row = usize::from(s.truncated && at_bottom);
    let visible_rows = v.height.saturating_sub(hint_row);
    let end = (v.offset + visible_rows).min(s.matches.len());

    let mut lines: Vec<Line> = Vec::new();
    let mut row_hits = Vec::new();
    for (row, index) in (v.offset..end).enumerate() {
        let m = &s.matches[index];
        row_hits.push((Rect::new(area.x, area.y + row as u16, area.width, 1), index));
        lines.push(match_row(
            &m.path,
            &m.completion.indices,
            area.width,
            index == v.selected,
        ));
    }

    if hint_row > 0 {
        let n = s.coarse_match_count - s.materialized_count;
        lines.push(Line::from(Span::styled(
            indented(format!("+{n} more files not ranked")),
            theme::current().item_desc,
        )));
    }

    frame.render_widget(Paragraph::new(lines), area);
    row_hits
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::repaint::expect::{OWED, QUIET};
    use crossterm::event::{KeyEventKind, KeyEventState, KeyModifiers};
    use makima_lua::test_support::EventHandleTestExt;
    use nucleo::{Config, Nucleo, Utf32String};
    use ratatui::Terminal;
    use ratatui::backend::TestBackend;
    use std::sync::Arc;
    use std::time::Duration;
    use test_case::test_case;

    const LEAD_COLUMNS: u16 = 2;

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
    fn large_picker_keeps_its_full_range(count: usize) {
        let mut picker = picker_with_matches(count);
        picker.session.as_mut().unwrap().viewport.offset = count - 1;
        assert_eq!(picker.scroll_line() as usize, count - 1);
        let mut terminal = Terminal::new(TestBackend::new(80, 24)).unwrap();
        terminal
            .draw(|frame| {
                picker.view(frame, frame.area());
            })
            .unwrap();
        let content_rows = picker.session.as_ref().unwrap().content_rows();
        assert_eq!(picker.content_len(), Some(content_rows as u32));
        assert!(picker.scrollbar_hit.is_some());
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
        assert_eq!(picker.session.as_ref().unwrap().viewport.selected, 0);
        render(&mut picker, 18);
        assert_eq!(picker.scroll_line(), 20);
        picker.handle_key(key(KeyCode::Down));
        render(&mut picker, 18);
        assert_eq!(picker.row_hits.first().unwrap().1, 1);
        picker.scroll_to_line(u32::MAX);
        render(&mut picker, 24);
        let session = picker.session.as_ref().unwrap();
        assert_eq!(session.viewport.offset, 40 - session.viewport.height);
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
        let prefix = LEAD_COLUMNS * if walking { 2 } else { 1 };
        assert!(!picker.click_input(Position::new(hit.rect.x, hit.rect.y - 1)));
        assert!(picker.click_input(Position::new(hit.rect.x + prefix + 2, hit.rect.y)));
        assert_eq!(picker.session.as_ref().unwrap().search.x(), 1);
        assert!(picker.click_input(Position::new(hit.rect.x + prefix + 3, hit.rect.y)));
        assert_eq!(picker.session.as_ref().unwrap().search.x(), 2);
        picker.close();
        assert!(picker.hits().is_empty());
    }

    fn pending_picker() -> (FilePickerModal, flume::Sender<()>) {
        let mut picker = FilePickerModal::new(LuaPort::disconnected_for_test());
        let notify = Arc::new(|| {});
        let nucleo = Nucleo::new(Config::DEFAULT.match_paths(), notify, None, 1);
        let (done_tx, done_rx) = flume::bounded(1);
        picker.session = Some(Session {
            walker: FileWalker::new(nucleo, done_rx),
            publication: CoherentCompletion::default(),
            matches: Vec::new(),
            coarse_match_count: 0,
            materialized_count: 0,
            final_match_count: 0,
            truncated: false,
            search: TextBuffer::new(String::new()),
            viewport: ListViewport::default(),
            size: WindowSize::new(WindowKind::List),
            inner_area: Rect::default(),
            input_area: Rect::default(),
            started_at: Instant::now(),
            walking: true,
            matching: false,
            enter_waits: false,
            visible: false,
        });
        (picker, done_tx)
    }

    fn inject_file(picker: &FilePickerModal, path: &str) {
        let s = picker.session.as_ref().unwrap();
        s.walker.nucleo.injector().push((), |_, cols| {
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
    /// The close comes back as a frame and a notice, and the empty picker then
    /// stops owing frames, or the loop never settles again.
    #[test_case(true  => Notice::info(EMPTY_DIR_MSG)       ; "walk_finished_with_nothing")]
    #[test_case(false => Notice::error(WALKER_CRASHED_MSG) ; "walker_died")]
    fn self_close_notices_once_then_stays_quiet(walk_finished: bool) -> Notice {
        let (mut picker, done_tx) = pending_picker();
        if walk_finished {
            done_tx.send(()).unwrap();
        } else {
            drop(done_tx);
        }

        let (dirty, notice) = picker.tick();
        assert!(picker.session.is_none());
        assert_eq!(dirty, Dirty::YES, "{OWED}");
        assert_eq!(picker.tick(), (Dirty::NO, None), "{QUIET}");
        notice.unwrap()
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
            session.viewport.selected = 1;
            session.viewport.offset = 1;
        }

        for c in README_QUERY.chars() {
            picker.handle_key(key(KeyCode::Char(c)));
        }

        let session = picker.session.as_ref().unwrap();
        assert!(session.publication.pending());
        assert_eq!(session.viewport.selected, 1);
        assert_eq!(session.viewport.offset, 1);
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
        assert_eq!(session.viewport.selected, 0);
        assert_eq!(session.viewport.offset, 0);
    }

    fn type_query(picker: &mut FilePickerModal, query: &str) {
        for c in query.chars() {
            picker.handle_key(key(KeyCode::Char(c)));
        }
    }

    fn enter_before_the_matches(files: &[&str], query: &str) -> FilePickerModal {
        let (mut picker, done_tx) = pending_picker();
        for path in files {
            inject_file(&picker, path);
        }
        done_tx.send(()).unwrap();
        let _ = tick_until(&mut picker, |s| {
            s.matches.len() == files.len() && !s.walking
        })
        .expect(NEVER_CONVERGED);
        type_query(&mut picker, query);
        assert!(matches!(
            picker.handle_key(key(KeyCode::Enter)),
            FilePickerModalAction::Consumed
        ));
        assert!(matches!(
            picker.take_waiting_enter(),
            FilePickerModalAction::Consumed
        ));
        picker
    }

    #[test_case(README_QUERY => Some(README_PATH.to_owned()); "takes_the_match")]
    #[test_case("zqzq"       => None                        ; "closes_without_one")]
    fn enter_waits_for_the_matches_of_its_query(query: &str) -> Option<String> {
        let mut picker = enter_before_the_matches(&[MAIN_PATH, README_PATH], query);
        assert_eq!(picker.cadence(), Cadence::PENDING);
        let _ = tick_until(&mut picker, |s| {
            s.publication.ready() && !s.has_unmatched_files()
        })
        .expect(NEVER_CONVERGED);
        match picker.take_waiting_enter() {
            FilePickerModalAction::Select(path) => Some(path),
            FilePickerModalAction::Close => None,
            FilePickerModalAction::Consumed => panic!("the Enter was lost"),
        }
    }

    #[test_case(|picker| { picker.handle_key(key(KeyCode::Char('m'))); } ; "another_key")]
    #[test_case(|picker| { picker.handle_paste("m"); }                  ; "a_paste")]
    #[test_case(|picker| assert!(!picker.select(0))                     ; "click_on_an_old_row")]
    fn anything_after_a_waiting_enter_takes_it_back(then: fn(&mut FilePickerModal)) {
        let mut picker = enter_before_the_matches(&[MAIN_PATH, README_PATH], README_QUERY);
        then(&mut picker);
        let _ = tick_until(&mut picker, |s| s.publication.ready()).expect(NEVER_CONVERGED);
        assert!(matches!(
            picker.take_waiting_enter(),
            FilePickerModalAction::Consumed
        ));
    }

    #[test]
    fn a_waiting_enter_outlasts_a_walk_that_has_no_match_yet() {
        let (mut picker, _done_tx) = pending_picker();
        inject_file(&picker, MAIN_PATH);
        let _ = tick_until(&mut picker, |s| s.matches.len() == 1).expect(NEVER_CONVERGED);
        type_query(&mut picker, README_QUERY);
        picker.handle_key(key(KeyCode::Enter));
        let _ = tick_until(&mut picker, |s| s.publication.ready()).expect(NEVER_CONVERGED);
        assert!(matches!(
            picker.take_waiting_enter(),
            FilePickerModalAction::Consumed
        ));

        inject_file(&picker, README_PATH);
        let _ = tick_until(&mut picker, |s| !s.matches.is_empty()).expect(NEVER_CONVERGED);
        assert!(matches!(
            picker.take_waiting_enter(),
            FilePickerModalAction::Select(path) if path == README_PATH
        ));
    }

    #[test]
    fn file_picker_query_commit_survives_in_flight_injection() {
        let (mut picker, _done_tx) = pending_picker();
        inject_file(&picker, "needle-first");
        let _ = tick_until(&mut picker, |s| s.matches.len() == 1).expect(NEVER_CONVERGED);
        let injector = picker.session.as_ref().unwrap().walker.nucleo.injector();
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
        assert_eq!(session.viewport.selected, 0);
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
        while session.walker.nucleo.tick(0).running {}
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
        session.viewport.height = 10;
        session.viewport.offset = MAX_MATERIALIZED as usize + 1 - session.viewport.height;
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
        while session.walker.nucleo.tick(0).running {}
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
        session.walker.nucleo.pattern.reparse(
            0,
            "needle",
            CaseMatching::Smart,
            Normalization::Smart,
            false,
        );
        while session.walker.nucleo.tick(0).running {}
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

    #[test_case(3 => 20 ; "few_files_get_the_least_height")]
    #[test_case(25 => 28 ; "every_file_has_a_row")]
    #[test_case(200 => 35 ; "many_files_stop_at_the_limit")]
    fn the_window_is_as_tall_as_its_files(files: usize) -> u16 {
        let mut picker = picker_with_matches(files);
        let mut terminal = Terminal::new(TestBackend::new(140, 50)).unwrap();
        let mut popup = Rect::default();
        terminal
            .draw(|frame| popup = picker.view(frame, frame.area()))
            .unwrap();
        popup.height
    }

    #[test_case(0, -3, 3 ; "negative_scrolls_down")]
    #[test_case(5, 2, 3 ; "positive_scrolls_up")]
    fn scroll_updates_viewport(start: usize, delta: i32, expected: usize) {
        let mut picker = picker_with_matches(10);
        let s = picker.session.as_mut().unwrap();
        s.viewport.height = 5;
        s.viewport.offset = start;
        picker.scroll(delta);
        assert_eq!(picker.scroll_line() as usize, expected);
        assert_eq!(picker.session.as_ref().unwrap().viewport.selected, 0);
    }

    #[test]
    fn handle_paste_appends_to_search() {
        let (mut picker, _done_tx) = pending_picker();
        picker.handle_key(key(KeyCode::Char('a')));
        assert!(picker.handle_paste("bc"));
        assert_eq!(picker.session.as_ref().unwrap().search.value(), "abc");
    }

    #[test]
    fn alt_letter_is_not_typed_into_the_search() {
        let (mut picker, _done_tx) = pending_picker();
        picker.handle_key(key(KeyCode::Char('a')));
        picker.handle_key(key::UNDO.to_key_event());
        assert_eq!(picker.session.as_ref().unwrap().search.value(), "a");
    }

    #[test]
    fn handle_paste_returns_false_when_closed() {
        let mut picker = FilePickerModal::new(LuaPort::disconnected_for_test());
        assert!(!picker.handle_paste("test"));
    }

    #[test]
    fn enter_with_selection_returns_path() {
        let mut picker = picker_with_matches(3);
        picker.session.as_mut().unwrap().viewport.selected = 1;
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

    #[test]
    fn contains_returns_false_when_not_visible() {
        let (picker, _done_tx) = pending_picker();
        assert!(!picker.contains(Position::new(0, 0)));
    }
}
