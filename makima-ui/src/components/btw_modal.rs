use crate::components::ModalScroll;
use crate::components::Overlay;
use crate::components::modal::Modal;
use crate::components::scrollbar::{ScrollbarHit, render_vertical_scrollbar, saturating_u16};
use crate::components::streaming_content::StreamingContent;
use crate::theme;

use crossterm::event::{KeyCode, KeyEvent};
use makima_lua::{AsideNews, WindowKind, WindowSize};
use ratatui::Frame;
use ratatui::layout::Rect;
use ratatui::text::{Line, Span};
use ratatui::widgets::{Paragraph, Wrap};

use crate::repaint::{Cadence, Dirty};

const TITLE: &str = " /btw ";
const H_PAD: u16 = 2;

pub struct BtwModal {
    open: bool,
    question: String,
    answer: StreamingContent,
    scroll: ModalScroll,
    scrollbar_hit: Option<ScrollbarHit>,
    rx: Option<flume::Receiver<AsideNews>>,
}

impl BtwModal {
    pub fn new(ms_per_char: u64) -> Self {
        let theme = theme::current();
        Self {
            open: false,
            question: String::new(),
            answer: StreamingContent::new("", theme.assistant, theme.assistant, ms_per_char),
            scroll: ModalScroll::new(),
            scrollbar_hit: None,
            rx: None,
        }
    }

    pub fn open(&mut self, question: &str, rx: flume::Receiver<AsideNews>) {
        self.close();
        self.open = true;
        self.question = question.to_string();
        self.rx = Some(rx);
    }

    pub fn close(&mut self) {
        self.open = false;
        self.question.clear();
        self.answer.clear();
        self.scroll.reset();
        self.rx = None;
    }

    #[cfg(test)]
    pub fn is_streaming(&self) -> bool {
        self.rx.is_some()
    }

    /// Only the typewriter moves on its own, and only while it is on screen.
    /// A pending stream is drained by [`Self::poll`], which reports its own
    /// [`Dirty`].
    pub fn cadence(&self) -> Cadence {
        Cadence::when(self.open && self.answer.is_animating(), Cadence::SMOOTH)
    }

    pub fn is_open(&self) -> bool {
        self.open
    }

    pub fn poll(&mut self) -> Dirty {
        let Some(ref rx) = self.rx else {
            return Dirty::NO;
        };
        let mut dirty = Dirty::NO;
        while let Ok(event) = rx.try_recv() {
            dirty = Dirty::YES;
            match event {
                AsideNews::Text { text } => self.answer.push(&text),
                AsideNews::Discard => self.answer.clear(),
                AsideNews::Done => {
                    self.rx = None;
                    break;
                }
                AsideNews::Error { message: msg } => {
                    self.answer.clear();
                    self.answer.push(&msg);
                    self.rx = None;
                    break;
                }
            }
        }
        dirty
    }

    pub fn scroll(&mut self, delta: i32) {
        self.scroll.scroll(delta);
    }

    pub fn scroll_to_line(&mut self, line: u16) {
        self.scroll.scroll_to(line);
    }

    pub fn scrollbar_hit(&self) -> Option<ScrollbarHit> {
        self.scrollbar_hit
    }

    pub fn content_len(&self) -> u16 {
        self.scroll.content_len()
    }

    pub fn scroll_line(&self) -> u16 {
        self.scroll.offset()
    }

    pub fn handle_key(&mut self, key_event: KeyEvent) {
        match key_event.code {
            KeyCode::Esc | KeyCode::Enter | KeyCode::Char(' ') => {
                self.close();
            }
            _ => {
                self.scroll.handle_key(key_event);
            }
        }
    }

    pub fn view(&mut self, frame: &mut Frame, area: Rect, theme_gen: u64) -> Rect {
        self.scrollbar_hit = None;
        if !self.open {
            return Rect::default();
        }

        let theme = theme::current();
        let padded_width = Modal::inner_width(area).saturating_sub(H_PAD * 2);

        let mut lines: Vec<Line> = Vec::new();
        lines.push(Line::from(Span::styled(
            format!("Q: {}", self.question),
            theme.tool_dim,
        )));
        lines.push(Line::default());

        let md_lines = self.answer.render_lines(padded_width, theme_gen);
        lines.extend_from_slice(md_lines);

        let total = saturating_u16(
            Paragraph::new(lines.clone())
                .wrap(Wrap { trim: false })
                .line_count(padded_width),
        );
        let modal = Modal {
            title: TITLE,
            size: &mut WindowSize::new(WindowKind::Dialog),
        };
        let (popup, inner) = modal.render(frame, area, total);
        let padded = Rect {
            x: inner.x + H_PAD,
            width: inner.width.saturating_sub(H_PAD * 2),
            ..inner
        };
        let viewport_h = padded.height;
        self.scroll.update_dimensions(total, viewport_h);
        let scroll = self.scroll.offset();

        let paragraph = Paragraph::new(lines)
            .wrap(Wrap { trim: false })
            .scroll((scroll, 0));
        frame.render_widget(paragraph, padded);

        if total > viewport_h {
            self.scrollbar_hit = render_vertical_scrollbar(frame, inner, total, scroll);
        }

        popup
    }

    #[cfg(test)]
    pub fn answer_eq(&self, expected: &str) -> bool {
        self.answer == expected
    }
}

impl Overlay for BtwModal {
    fn is_open(&self) -> bool {
        self.is_open()
    }

    fn close(&mut self) {
        self.close()
    }

    fn cadence(&self) -> Cadence {
        self.cadence()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::components::key as key_ev;
    use crossterm::event::KeyCode;
    use ratatui::Terminal;
    use ratatui::backend::TestBackend;
    use test_case::test_case;

    fn open_modal(m: &mut BtwModal, question: &str) -> flume::Sender<AsideNews> {
        let (tx, rx) = flume::bounded(64);
        m.open(question, rx);
        tx
    }

    #[test]
    fn open_sets_question_and_state() {
        let mut m = BtwModal::new(0);
        let _tx = open_modal(&mut m, "why?");
        assert!(m.is_open());
        assert_eq!(m.question, "why?");
        assert!(m.answer.is_empty());
        assert!(m.is_streaming());
    }

    #[test]
    fn close_resets_all_fields() {
        let mut m = BtwModal::new(0);
        let tx = open_modal(&mut m, "q");
        tx.send(AsideNews::Text {
            text: "some answer".into(),
        })
        .unwrap();
        let _ = m.poll();
        m.scroll.update_dimensions(100, 10);
        m.scroll.scroll(-5);
        m.close();
        assert!(!m.is_open());
        assert!(m.question.is_empty());
        assert!(m.answer.is_empty());
        assert_eq!(m.scroll.offset(), 0);
        assert!(!m.is_streaming());
    }

    #[test]
    fn poll_accumulates_text() {
        let mut m = BtwModal::new(0);
        let tx = open_modal(&mut m, "q");
        tx.send(AsideNews::Text {
            text: "hello ".into(),
        })
        .unwrap();
        tx.send(AsideNews::Text {
            text: "world".into(),
        })
        .unwrap();
        let _ = m.poll();
        assert!(m.answer_eq("hello world"));
    }

    #[test]
    fn poll_done_sets_done_and_drops_rx() {
        let mut m = BtwModal::new(0);
        let tx = open_modal(&mut m, "q");
        tx.send(AsideNews::Done).unwrap();
        let _ = m.poll();
        assert!(!m.is_streaming());
        assert!(tx.is_disconnected());
    }

    #[test]
    fn poll_error_replaces_answer_and_marks_done() {
        let mut m = BtwModal::new(0);
        let tx = open_modal(&mut m, "q");
        tx.send(AsideNews::Text {
            text: "partial".into(),
        })
        .unwrap();
        tx.send(AsideNews::Error {
            message: "oops".into(),
        })
        .unwrap();
        let _ = m.poll();
        assert!(m.answer_eq("oops"));
        assert!(!m.is_streaming());
    }

    #[test]
    fn poll_discard_drops_the_rejected_attempt() {
        let mut m = BtwModal::new(0);
        let tx = open_modal(&mut m, "q");
        tx.send(AsideNews::Text {
            text: "let me check".into(),
        })
        .unwrap();
        tx.send(AsideNews::Discard).unwrap();
        tx.send(AsideNews::Text {
            text: "answer".into(),
        })
        .unwrap();
        let _ = m.poll();
        assert!(m.answer_eq("answer"));
    }

    #[test_case(KeyCode::Esc   ; "esc_closes")]
    #[test_case(KeyCode::Enter ; "enter_closes")]
    #[test_case(KeyCode::Char(' ') ; "space_closes")]
    fn dismiss_keys_close(code: KeyCode) {
        let mut m = BtwModal::new(0);
        let _tx = open_modal(&mut m, "q");
        m.handle_key(key_ev(code));
        assert!(!m.is_open());
        assert!(!m.is_streaming());
    }

    #[test]
    fn other_keys_consumed_but_stay_open() {
        let mut m = BtwModal::new(0);
        let _tx = open_modal(&mut m, "q");
        m.handle_key(key_ev(KeyCode::Char('a')));
        assert!(m.is_open());
    }

    /// The answer needs a second row, and would need only one without the
    /// padding of the window.
    #[test]
    fn a_wrapped_answer_is_shown_to_its_end() {
        const COLS: u16 = 80;
        const LAST_WORD: &str = "end";
        let area = Rect::new(0, 0, COLS, 24);
        let padded = usize::from(Modal::inner_width(area) - H_PAD * 2);
        let mut m = BtwModal::new(0);
        let tx = open_modal(&mut m, "why?");
        let answer = format!("{} {LAST_WORD}", "x".repeat(padded - LAST_WORD.len()));
        tx.send(AsideNews::Text { text: answer }).unwrap();
        let _ = m.poll();
        let mut terminal = Terminal::new(TestBackend::new(COLS, area.height)).unwrap();

        terminal
            .draw(|frame| {
                m.view(frame, area, 0);
            })
            .unwrap();

        let rows = terminal.backend().to_string();
        assert!(rows.contains(LAST_WORD), "{rows}");
    }

    #[test]
    fn scroll_up_down() {
        let mut m = BtwModal::new(0);
        let _tx = open_modal(&mut m, "q");
        m.scroll.update_dimensions(100, 10);
        m.scroll.scroll(-5);
        assert_eq!(m.scroll.offset(), 90);
        m.handle_key(key_ev(KeyCode::Up));
        assert_eq!(m.scroll.offset(), 89);
        m.handle_key(key_ev(KeyCode::Down));
        assert_eq!(m.scroll.offset(), 90);
        m.scroll.scroll(200);
        assert_eq!(m.scroll.offset(), 0);
    }

    #[test]
    fn double_open_resets_first() {
        let mut m = BtwModal::new(0);
        let tx1 = open_modal(&mut m, "first");
        tx1.send(AsideNews::Text {
            text: "leftover".into(),
        })
        .unwrap();
        let _ = m.poll();
        m.scroll.update_dimensions(100, 10);
        m.scroll.scroll(-10);
        let _tx2 = open_modal(&mut m, "second");
        assert!(m.is_open());
        assert_eq!(m.question, "second");
        assert!(m.answer.is_empty());
        assert_eq!(m.scroll.offset(), 0);
    }

    #[test]
    fn close_drops_rx_signaling_sender() {
        let mut m = BtwModal::new(0);
        let tx = open_modal(&mut m, "q");
        m.close();
        assert!(tx.send(AsideNews::Text { text: "x".into() }).is_err());
    }

    #[test]
    fn poll_noop_when_no_rx() {
        let mut m = BtwModal::new(0);
        let _ = m.poll();
        assert!(!m.is_open());
    }
}
