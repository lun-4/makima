use std::cmp::Reverse;

use crate::click::{ClickTarget, HitTarget, PickerId, ScrollOwner};
use crate::components::Overlay;
use crate::components::coherent_completion::Published;
use crate::components::keybindings::key;
use crate::components::list_view::{ListViewport, SearchLine, match_row, no_matches_line};
use crate::components::messages::{RowName, ScrollPlace};
use crate::components::modal::Modal;
use crate::components::picker::{Picker, PickerList};
use crate::components::scrollbar::{ScrollbarHit, render_vertical_scrollbar, saturating_u32};
use crate::text_buffer::TextBuffer;
use crate::theme;
use crossterm::event::{KeyCode, KeyEvent};
use makima_lua::{WindowKind, WindowSize};
use nucleo_matcher::pattern::{Atom, AtomKind, CaseMatching, Normalization};
use nucleo_matcher::{Config, Matcher, Utf32Str};
use ratatui::Frame;
use ratatui::layout::{Constraint, Layout, Position, Rect};
use ratatui::text::Span;
use ratatui::widgets::Paragraph;

const MODAL_TITLE: &str = " Search ";
const SEARCH_ROW: u16 = 1;
const SEARCH_PREFIX: &str = "/ ";

struct SearchMatch {
    row: RowName,
    score: u16,
    display_indices: Vec<u32>,
    display_line: String,
}

pub enum SearchAction {
    Consumed,
    Navigate,
    Select(RowName),
    Close(Option<ScrollPlace>),
}

pub struct SearchModal {
    search: TextBuffer,
    publication: Published<String, Vec<SearchMatch>>,
    viewport: ListViewport,
    size: WindowSize,
    open: bool,
    opened_at: Option<ScrollPlace>,
    scrollbar_hit: Option<ScrollbarHit>,
    row_hits: Vec<(Rect, usize)>,
    popup: Rect,
    input_area: Rect,
    matcher: Matcher,
}

impl SearchModal {
    pub fn new() -> Self {
        Self {
            search: TextBuffer::new(String::new()),
            publication: Published::default(),
            viewport: ListViewport::default(),
            size: WindowSize::new(WindowKind::List),
            open: false,
            opened_at: None,
            scrollbar_hit: None,
            row_hits: Vec::new(),
            popup: Rect::default(),
            input_area: Rect::default(),
            matcher: Matcher::new(Config::DEFAULT),
        }
    }

    fn matches(&self) -> &[SearchMatch] {
        self.publication.value().map_or(&[], Vec::as_slice)
    }

    pub fn open(&mut self, place: ScrollPlace) {
        self.reset();
        self.open = true;
        self.opened_at = Some(place);
    }

    pub fn close(&mut self) {
        self.reset();
    }

    fn reset(&mut self) {
        self.open = false;
        self.search.clear();
        self.publication.commit_sync(String::new(), Vec::new());
        self.viewport.reset();
        self.size = WindowSize::new(WindowKind::List);
        self.opened_at = None;
        self.input_area = Rect::default();
        self.row_hits.clear();
        self.scrollbar_hit = None;
    }

    pub fn is_open(&self) -> bool {
        self.open
    }

    pub fn handle_key(&mut self, key: KeyEvent) -> SearchAction {
        match key.code {
            KeyCode::Esc => SearchAction::Close(self.opened_at.take()),
            KeyCode::Enter => {
                if let Some(m) = self.matches().get(self.viewport.selected) {
                    SearchAction::Select(m.row.clone())
                } else {
                    SearchAction::Close(self.opened_at.take())
                }
            }
            KeyCode::Up => {
                self.move_selection(-1);
                SearchAction::Navigate
            }
            KeyCode::Down => {
                self.move_selection(1);
                SearchAction::Navigate
            }
            _ => {
                if key::DELETE_WORD.matches(key) {
                    self.search.remove_word_before_cursor();
                } else {
                    self.search.handle_key(key);
                }
                SearchAction::Consumed
            }
        }
    }

    fn move_selection(&mut self, delta: isize) {
        let len = self.matches().len();
        self.viewport.move_wrapping(delta, len, len);
    }

    /// `corpus` is called only once there is something to match, so an empty
    /// query never pays to materialize the transcript.
    pub fn update_matches(&mut self, corpus: impl FnOnce() -> Vec<(RowName, String)>) {
        let query = self.search.value();
        let matches = if query.trim().is_empty() {
            Vec::new()
        } else {
            self.build_matches(&query, &corpus())
        };
        self.publication.commit_sync(query, matches);
        self.viewport.reset();
    }

    fn build_matches(&mut self, query: &str, corpus: &[(RowName, String)]) -> Vec<SearchMatch> {
        if query.trim().is_empty() {
            return Vec::new();
        }

        let mut matches = Vec::new();

        let atom = Atom::new(
            query,
            CaseMatching::Smart,
            Normalization::Smart,
            AtomKind::Fuzzy,
            false,
        );

        let mut buf = Vec::new();
        let mut indices = Vec::new();
        for (row, text) in corpus {
            if text.is_empty() {
                continue;
            }
            buf.clear();
            indices.clear();
            let haystack = Utf32Str::new(text, &mut buf);
            if let Some(score) = atom.indices(haystack, &mut self.matcher, &mut indices) {
                let (display_line, display_indices) = pick_display_line(text, &indices);
                matches.push(SearchMatch {
                    row: row.clone(),
                    score,
                    display_indices,
                    display_line,
                });
            }
        }

        matches.sort_by_key(|m| Reverse(m.score));
        matches
    }

    pub fn current_row(&self) -> Option<&RowName> {
        self.matches().get(self.viewport.selected).map(|m| &m.row)
    }

    pub fn scroll(&mut self, delta: i32) {
        let len = self.matches().len();
        self.viewport.scroll(delta, len);
    }

    pub fn click_input(&mut self, pos: Position) -> bool {
        self.open && search_line().click(&mut self.search, self.input_area, pos)
    }

    pub fn select(&mut self, index: usize) -> bool {
        let len = self.matches().len();
        self.viewport.select(index, len, len)
    }

    pub fn scroll_to_line(&mut self, line: u32) {
        let len = self.matches().len();
        self.viewport.scroll_to(line, len);
    }

    pub fn hits(&self) -> Vec<HitTarget> {
        let mut hits: Vec<HitTarget> = self
            .row_hits
            .iter()
            .map(|&(rect, index)| HitTarget {
                rect,
                target: ClickTarget::PickerRow {
                    picker: PickerId::Search,
                    index,
                },
            })
            .collect();
        if !self.input_area.is_empty() {
            hits.push(HitTarget {
                rect: self.input_area,
                target: ClickTarget::PickerInput(PickerId::Search),
            });
        }
        if let Some(hit) = self.scrollbar_hit {
            hits.push(HitTarget {
                rect: hit.area,
                target: ClickTarget::Scrollbar(ScrollOwner::Picker(PickerId::Search)),
            });
        }
        hits
    }

    pub fn content_len(&self) -> u32 {
        saturating_u32(self.matches().len())
    }

    pub fn scroll_line(&self) -> u32 {
        saturating_u32(self.viewport.offset)
    }

    pub fn view(&mut self, frame: &mut Frame, area: Rect) -> Rect {
        self.scrollbar_hit = None;
        self.row_hits = Vec::new();
        self.popup = Rect::default();
        self.input_area = Rect::default();
        if !self.open {
            return Rect::default();
        }

        let content_rows = if self.matches().is_empty() && !self.search.value().is_empty() {
            1
        } else {
            saturating_u32(self.matches().len())
        };

        let modal = Modal {
            title: MODAL_TITLE,
            size: &mut self.size,
        };
        let (popup, inner) = modal.render(
            frame,
            area,
            content_rows.saturating_add(u32::from(SEARCH_ROW)),
        );
        self.popup = popup;
        let viewport_h = inner.height.saturating_sub(SEARCH_ROW) as usize;
        self.viewport.height = viewport_h;

        let [list_area, search_area] =
            Layout::vertical([Constraint::Min(1), Constraint::Length(1)]).areas(inner);

        self.row_hits = self.render_list(frame, list_area, viewport_h);
        self.input_area = search_area;
        search_line().render(frame, search_area, &self.search);

        let total = self.matches().len();
        if total > viewport_h {
            self.scrollbar_hit = render_vertical_scrollbar(
                frame,
                list_area,
                saturating_u32(total),
                saturating_u32(self.viewport.offset),
            );
        }

        popup
    }

    fn render_list(
        &self,
        frame: &mut Frame,
        area: Rect,
        viewport_height: usize,
    ) -> Vec<(Rect, usize)> {
        if self.matches().is_empty() {
            if !self.search.value().is_empty() {
                frame.render_widget(Paragraph::new(no_matches_line()), area);
            }
            return Vec::new();
        }

        let offset = self.viewport.offset;
        let end = (offset + viewport_height).min(self.matches().len());
        let mut lines = Vec::new();
        let mut row_hits = Vec::new();
        for (row, i) in (offset..end).enumerate() {
            let m = &self.matches()[i];
            row_hits.push((Rect::new(area.x, area.y + row as u16, area.width, 1), i));
            lines.push(match_row(
                &m.display_line,
                &m.display_indices,
                area.width,
                i == self.viewport.selected,
            ));
        }

        frame.render_widget(Paragraph::new(lines), area);
        row_hits
    }
}

impl Overlay for SearchModal {
    fn is_open(&self) -> bool {
        self.is_open()
    }

    fn close(&mut self) {
        self.close()
    }
}

impl PickerList for SearchModal {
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
        self.open.then(|| self.content_len())
    }

    fn scroll_line(&self) -> u32 {
        self.scroll_line()
    }

    fn scroll_to_line(&mut self, line: u32) {
        self.scroll_to_line(line);
    }
}

impl Picker for SearchModal {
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
        if self.open {
            self.search.insert_text(text);
        }
        self.open
    }
}

fn pick_display_line(text: &str, indices: &[u32]) -> (String, Vec<u32>) {
    let first_idx = indices.iter().copied().min().unwrap_or(0);
    let mut char_offset = 0u32;
    for line in text.lines() {
        let line_char_count = line.chars().count() as u32;
        if first_idx < char_offset + line_char_count {
            let mut remapped: Vec<u32> = indices
                .iter()
                .filter(|&&i| i >= char_offset && i < char_offset + line_char_count)
                .map(|&i| i - char_offset)
                .collect();
            remapped.sort_unstable();
            return (line.to_string(), remapped);
        }
        char_offset += line_char_count + 1;
    }
    let first_line = text.lines().next().unwrap_or("").to_string();
    (first_line, Vec::new())
}

fn search_line() -> SearchLine {
    SearchLine::new(Span::styled(SEARCH_PREFIX, theme::current().tool_dim))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crossterm::event::{KeyEventKind, KeyEventState, KeyModifiers};
    use test_case::test_case;

    #[test_case(u16::MAX as usize; "maximum")]
    #[test_case(u16::MAX as usize + 2; "over_maximum")]
    fn large_search_saturates_rendered_ranges(count: usize) {
        let mut modal = SearchModal::new();
        modal.open(ScrollPlace::default());
        let query = "item".to_string();
        modal.search = TextBuffer::new(query.clone());
        let matches = (0..count)
            .map(|index| SearchMatch {
                row: RowName::Message(index),
                score: 0,
                display_indices: Vec::new(),
                display_line: String::new(),
            })
            .collect();
        let generation = modal.publication.begin(query.clone());
        modal.publication.commit(generation, query, matches);
        modal.viewport.offset = count - 1;
        assert_eq!(modal.scroll_line() as usize, count - 1);
        let mut terminal =
            ratatui::Terminal::new(ratatui::backend::TestBackend::new(80, 24)).unwrap();
        terminal
            .draw(|frame| {
                modal.view(frame, frame.area());
            })
            .unwrap();
        assert_eq!(modal.content_len() as usize, count);
        assert!(modal.scrollbar_hit.is_some());
        modal.scroll_to_line(u32::MAX);
        assert_eq!(modal.viewport.offset, count - modal.viewport.height);
        assert_eq!(modal.matches().len(), count);
    }

    #[test]
    fn the_height_of_one_search_does_not_reach_the_next() {
        let mut modal = modal_with_query("hit", &["hit"; 100]);
        let mut terminal =
            ratatui::Terminal::new(ratatui::backend::TestBackend::new(140, 50)).unwrap();
        let mut height = |modal: &mut SearchModal| {
            let mut popup = Rect::default();
            terminal
                .draw(|frame| popup = modal.view(frame, frame.area()))
                .unwrap();
            popup.height
        };
        assert_eq!(height(&mut modal), 35);
        modal.search.clear();
        modal.update_matches(Vec::new);
        assert_eq!(height(&mut modal), 35);
        modal.close();
        modal.open(ScrollPlace::default());
        assert_eq!(height(&mut modal), 20);
    }

    #[test_case(0, 0; "prefix")]
    #[test_case(3, 1; "wide_character")]
    #[test_case(6, 4; "combining_character")]
    #[test_case(20, 5; "past_end")]
    fn query_click_moves_caret(column: u16, expected: usize) {
        let mut modal = modal_with_query("a界e\u{301}z", &[]);
        let mut terminal =
            ratatui::Terminal::new(ratatui::backend::TestBackend::new(80, 24)).unwrap();
        terminal
            .draw(|frame| {
                modal.view(frame, frame.area());
            })
            .unwrap();
        let rect = modal
            .hits()
            .into_iter()
            .find(|hit| hit.target == ClickTarget::PickerInput(PickerId::Search))
            .unwrap()
            .rect;
        assert!(modal.click_input(Position::new(rect.x + column, rect.y)));
        assert_eq!(modal.search.x(), expected);
        modal.close();
        assert!(!modal.click_input(Position::new(rect.x, rect.y)));
        assert!(modal.hits().is_empty());
    }

    fn key_event(code: KeyCode) -> KeyEvent {
        KeyEvent {
            code,
            modifiers: KeyModifiers::NONE,
            kind: KeyEventKind::Press,
            state: KeyEventState::NONE,
        }
    }

    fn modal_with_query(query: &str, texts: &[&str]) -> SearchModal {
        let mut modal = SearchModal::new();
        modal.open(ScrollPlace::default());
        modal.search = TextBuffer::new(query.into());
        let row = |(index, text): (usize, &&str)| (RowName::Message(index), (*text).to_owned());
        modal.update_matches(|| texts.iter().enumerate().map(row).collect());
        modal
    }

    #[test]
    fn matching_finds_correct_segments() {
        let modal = modal_with_query("hello", &["hello world", "foo bar", "say hello"]);
        assert_eq!(modal.matches().len(), 2);
        assert!(
            modal
                .matches()
                .iter()
                .all(|m| !m.display_indices.is_empty())
        );
        let rows: Vec<_> = modal.matches().iter().map(|m| &m.row).collect();
        assert!(rows.contains(&&RowName::Message(0)));
        assert!(rows.contains(&&RowName::Message(2)));
    }

    #[test]
    fn matches_sorted_by_score_descending() {
        let modal = modal_with_query("fb", &["foobar", "fb", "f---b"]);
        assert!(modal.matches().len() >= 2);
        for w in modal.matches().windows(2) {
            assert!(w[0].score >= w[1].score);
        }
    }

    #[test]
    fn navigation_wraps_around() {
        let mut modal = modal_with_query("item", &["item a", "item b", "item c"]);
        assert_eq!(modal.viewport.selected, 0);

        modal.handle_key(key_event(KeyCode::Down));
        assert_eq!(modal.viewport.selected, 1);
        modal.handle_key(key_event(KeyCode::Down));
        assert_eq!(modal.viewport.selected, 2);
        modal.handle_key(key_event(KeyCode::Down));
        assert_eq!(modal.viewport.selected, 0);

        modal.handle_key(key_event(KeyCode::Up));
        assert_eq!(modal.viewport.selected, 2);
    }

    #[test]
    fn enter_selects_current_match() {
        let mut modal = modal_with_query("hello", &["hello world", "foo bar", "say hello"]);
        modal.handle_key(key_event(KeyCode::Down));
        let expected = modal.matches()[1].row.clone();

        match modal.handle_key(key_event(KeyCode::Enter)) {
            SearchAction::Select(row) => assert_eq!(row, expected),
            other => panic!("expected Select, got {:?}", std::mem::discriminant(&other)),
        }
    }

    #[test]
    fn enter_on_no_matches_closes() {
        let mut modal = modal_with_query("zzz", &["hello", "world"]);
        assert!(matches!(
            modal.handle_key(key_event(KeyCode::Enter)),
            SearchAction::Close(_)
        ));
    }

    #[test]
    fn close_clears_state() {
        let mut modal = modal_with_query("hello", &["hello world"]);
        assert!(!modal.matches().is_empty());
        modal.close();
        assert!(modal.matches().is_empty());
        assert!(modal.search.value().is_empty());
        assert!(!modal.is_open());
    }

    #[test_case("hello", "hello world\nsecond line", "hello world" ; "match_on_first_line")]
    #[test_case("second", "header\nsecond line\nthird", "second line" ; "match_on_middle_line")]
    fn display_line_picks_matched_line(query: &str, text: &str, expected: &str) {
        let modal = modal_with_query(query, &[text]);
        assert_eq!(modal.matches().len(), 1);
        assert_eq!(modal.matches()[0].display_line, expected);
        assert!(
            modal.matches()[0]
                .display_indices
                .iter()
                .all(|&i| i < expected.len() as u32)
        );
    }

    #[test_case("assistant>", &["you> hello", "assistant> world", "thinking> hmm"], 1 ; "assistant_prefix")]
    #[test_case("you>",  &["you> request", "assistant> response", "bash> output"], 0 ; "you_prefix")]
    fn search_role_prefix_matches(query: &str, texts: &[&str], expected_idx: usize) {
        let modal = modal_with_query(query, texts);
        assert_eq!(modal.matches().len(), 1);
        assert_eq!(modal.matches()[0].row, RowName::Message(expected_idx));
    }
}
