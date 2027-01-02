use std::time::{SystemTime, UNIX_EPOCH};

use unicode_width::UnicodeWidthChar;

use crate::app::shell::parse_shell_prefix;
use crate::highlight;
use crate::repaint::Dirty;
use crate::text_buffer::TextBuffer;
use crate::text_buffer::layout::{Layout, Row};
use crate::text_buffer::markers::{
    commands_first, marker, markers, replace_markers, with_all_markers, without_markers,
    without_markers_beyond,
};
use crate::text_buffer::{EditKind, EditResult, Recall, Replaced, is_newline_key};
use crate::theme;

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use makima_commands::{SlashClass, classify_input};
use makima_lua::{Late, LuaPort, Unanswered};
use makima_storage::input_history::{InputHistory, Prompt};
use makima_storage::store::HistoryEntry;
use std::cell::{RefCell, RefMut};
use std::collections::{HashMap, HashSet};
use std::mem;
use std::ops::Range;
use std::sync::Arc;

use makima_providers::ImageSource;

use ratatui::Frame;
use ratatui::layout::{Margin, Rect};
use ratatui::style::{Modifier, Style};
use ratatui::text::{Line, Span, Text};
use ratatui::widgets::{Block, BorderType, Borders, Paragraph};

use super::apply_scroll_delta;
use super::image_strip::ImageStrip;
use super::keybindings::key;
use super::scrollbar::{ScrollbarHit, render_vertical_scrollbar};
use crate::click::HitTarget;
use crate::repaint::Cadence;
use crate::selection::LineBreaks;

const CHEVRON: &str = super::CHEVRON;
const LINE_BREAK: &str = "\n";
const NEWLINE_PAD: &str = "  ";
const HISTORY_NOT_SAVED: &str = "input history entry not saved";
const PREFIX_WIDTH: u16 = 2;
/// The border above the text and the one below it.
const BORDER_ROWS: u16 = 2;
const PLACEHOLDER_SUGGESTIONS: &[&str] = &[
    "research how something works",
    "fix a bug",
    "add a feature",
    "add a database migration",
    "create a helm chart",
    "simplify some function",
    "remove trivial comments",
    "analyze data",
    "profile and improve performance",
    "add tests",
    "add benchmarks",
    "refactor a module",
    "remove dead code",
];

#[derive(Clone, Copy)]
pub enum Placeholder {
    Suggestion,
    Blank,
    Queue,
}

pub enum InputAction {
    Submit(Submission),
    ContinueLine,
    PaletteSync(String),
    /// A prompt of the history took the place of the text.
    Recalled(String),
    CursorMoved,
    Passthrough(KeyEvent),
    None,
}

#[derive(Clone, Default, PartialEq, Eq)]
pub struct Submission {
    pub text: String,
    pub images: Vec<ImageSource>,
}

impl Submission {
    pub fn empty() -> Self {
        Self {
            text: String::new(),
            images: Vec::new(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.text.is_empty() && self.images.is_empty()
    }
}

/// Which files the text refers to exist. The worker is asked once per change
/// of the text, not once per frame.
#[derive(Default)]
struct KnownFiles {
    /// Generation and version of the buffer.
    text: (u64, u64),
    cwd: String,
    exist: HashMap<String, bool>,
    /// What a busy worker was asked, and has not answered yet.
    late: Option<(Vec<String>, Late<Vec<bool>>)>,
}

impl KnownFiles {
    fn has(&self, path: &str) -> bool {
        self.exist.get(path).copied().unwrap_or_default()
    }
}

/// What the user typed. A recall that nobody edited is still in the history, so
/// it is what the recall covers, with the images that went with the recall.
#[derive(Clone, Copy)]
struct Draft<'a> {
    buffer: &'a TextBuffer,
    /// Those that went with an untouched recall.
    carried: &'a [ImageSource],
}

impl<'a> Draft<'a> {
    fn new(buffer: &'a TextBuffer, recalled: Option<&'a Recall>) -> Self {
        match recalled.filter(|recall| recall.is_untouched_in(buffer)) {
            Some(recall) => Self {
                buffer: &recall.draft,
                carried: buffer.images(),
            },
            None => Self {
                buffer,
                carried: &[],
            },
        }
    }

    fn images(self) -> impl Iterator<Item = &'a ImageSource> + Clone {
        self.buffer.images().iter().chain(self.carried)
    }

    fn typed(self) -> Submission {
        let images: Vec<ImageSource> = self.images().cloned().collect();
        Submission {
            text: with_all_markers(self.buffer.value(), images.len()),
            images,
        }
    }
}

/// What another client, an older save or a message that came back left: the
/// markers of images that are not there go, as the next image would take them.
fn from_elsewhere(typed: Submission) -> TextBuffer {
    let text = without_markers_beyond(&typed.text, typed.images.len());
    TextBuffer::with_images(text, typed.images)
}

/// Whether {buffer} has images and nothing else but their markers.
fn holds_only_images(buffer: &TextBuffer) -> bool {
    let count = buffer.images().len();
    let (rest, _) = replace_markers(&buffer.value(), count, 0, |_| String::new());
    count > 0 && rest.trim().is_empty()
}

/// {typed} with {stopped} behind it, whose markers count on from those of
/// {typed}.
pub(crate) fn joined(typed: Submission, stopped: Submission, between: &str) -> Submission {
    let count = typed.images.len();
    let (below, _) = replace_markers(&stopped.text, stopped.images.len(), 0, |n| {
        marker(n + count)
    });
    let images = [typed.images, stopped.images].concat();
    Submission {
        text: with_all_markers(typed.text + between + &below, images.len()),
        images,
    }
}

/// An image on its way from the clipboard, a file or the web.
pub(crate) struct ImagePaste {
    pub(crate) reading: flume::Receiver<Result<Pasted, String>>,
    /// The web address it comes from.
    pub(crate) url: Option<String>,
    /// The `![alt](url)` in the prompt that wait for it.
    pub(crate) links: Vec<String>,
}

/// An image that was read, with its name for the chip, and the text of the
/// prompt that it takes the place of, if any.
#[derive(Clone, Debug)]
pub(crate) struct Pasted {
    pub(crate) source: ImageSource,
    pub(crate) name: String,
    pub(crate) replaces: Option<String>,
}

#[cfg(test)]
impl From<flume::Receiver<Result<Pasted, String>>> for ImagePaste {
    fn from(reading: flume::Receiver<Result<Pasted, String>>) -> Self {
        Self {
            reading,
            url: None,
            links: Vec::new(),
        }
    }
}

#[cfg(test)]
impl From<ImageSource> for Pasted {
    fn from(source: ImageSource) -> Self {
        Self {
            source,
            name: String::new(),
            replaces: None,
        }
    }
}

/// The input of a chat while another chat is in front.
pub(crate) struct ParkedInput {
    buffer: TextBuffer,
    recalled: Option<Recall>,
    stopped: String,
    pub(crate) image_pastes: Vec<ImagePaste>,
}

impl ParkedInput {
    pub(crate) fn new(typed: Submission) -> Self {
        let mut buffer = from_elsewhere(typed);
        buffer.move_to_end();
        Self {
            buffer,
            recalled: None,
            stopped: String::new(),
            image_pastes: Vec::new(),
        }
    }

    fn draft(&self) -> Draft<'_> {
        Draft::new(&self.buffer, self.recalled.as_ref())
    }

    /// See [`InputBox::typed`].
    pub(crate) fn typed(&self) -> Submission {
        self.draft().typed()
    }

    pub(crate) fn draft_lines(&self) -> &[String] {
        self.draft().buffer.lines()
    }

    pub(crate) fn draft_images(&self) -> impl Iterator<Item = &ImageSource> + Clone {
        self.draft().images()
    }
}

pub struct InputBox {
    pub buffer: TextBuffer,
    /// How the buffer's lines break into rows at the last width drawn. Every
    /// reader goes through it, so a frame wraps only the rows on screen.
    layout: RefCell<Layout>,
    /// Labels of known `@`-completion items, used to highlight `@`-tokens in
    /// the input text.
    pub(crate) at_ref_labels: Vec<String>,
    /// Has the files and stores the history. Without one the history stays in
    /// memory and no file is known.
    worker: Option<LuaPort>,
    known_files: KnownFiles,
    history: InputHistory,
    /// The stored history while it loads off the UI thread.
    stored_history: Option<flume::Receiver<InputHistory>>,
    /// The prompt the history last put in the input. It stays the place to go
    /// on from when it is edited or deleted.
    recalled: Option<Recall>,
    /// The text as [`Self::put_stopped`] left it, if there was none of the user in it.
    stopped: String,
    scroll_y: u32,
    follow_cursor: bool,
    placeholder_hint: &'static str,
    strip: ImageStrip,
    /// What the images that are read from the web are named, while they are.
    loading: Vec<String>,
    max_input_lines: u16,
    last_total_lines: u32,
    last_content_height: u16,
    scrollbar_hit: Option<ScrollbarHit>,
    last_width: u16,
    last_focused: bool,
    preferred_column: Option<usize>,
}

impl InputBox {
    /// Shift with a motion selects instead of moving, and runs before the
    /// history keys so a selection on the first line never swaps the text it
    /// is selecting. `Esc` with a selection only drops it.
    pub fn handle_key(&mut self, key: KeyEvent) -> InputAction {
        self.follow_cursor = true;
        if self.image_key(key) {
            return InputAction::PaletteSync(self.buffer.value());
        }
        let shift = key.modifiers.contains(KeyModifiers::SHIFT);

        if matches!(key.code, KeyCode::Up | KeyCode::Down)
            && (shift || key.modifiers == KeyModifiers::NONE)
        {
            if self.move_visual(key.code == KeyCode::Down, shift) {
                return InputAction::CursorMoved;
            }
            if shift {
                return InputAction::None;
            }
            self.preferred_column = None;
            if key.code == KeyCode::Up {
                self.history_up();
            } else {
                self.history_down();
            }
            return InputAction::Recalled(self.buffer.value());
        }
        self.preferred_column = None;

        match key.code {
            KeyCode::Up if self.is_at_first_line() => {
                self.history_up();
                return InputAction::Recalled(self.buffer.value());
            }
            KeyCode::Down if self.is_at_last_line() => {
                self.history_down();
                return InputAction::Recalled(self.buffer.value());
            }
            KeyCode::Esc if self.buffer.deselect() => return InputAction::None,
            KeyCode::Tab | KeyCode::BackTab | KeyCode::Esc => {
                return InputAction::Passthrough(key);
            }
            _ if is_newline_key(&key) => {
                self.buffer.edit(EditKind::Single, TextBuffer::add_line);
                return InputAction::ContinueLine;
            }
            KeyCode::Enter if self.char_before_cursor_is_backslash() => {
                self.continue_line();
                return InputAction::ContinueLine;
            }
            KeyCode::Enter => {
                return match self.current_submission() {
                    Some(sub) => InputAction::Submit(sub),
                    None => InputAction::Submit(Submission::empty()),
                };
            }
            _ if key::UNDO.matches(key) => return self.undo(),
            _ => {}
        }

        match self.buffer.handle_key(key) {
            EditResult::Changed => InputAction::PaletteSync(self.buffer.value()),
            EditResult::Moved => InputAction::CursorMoved,
            EditResult::Ignored => InputAction::None,
        }
    }

    fn undo(&mut self) -> InputAction {
        match self.buffer.undo() {
            Some(None) => {}
            Some(Some(Replaced::Cleared(recalled))) => self.recalled = recalled,
            Some(Some(Replaced::Prompt(prompt))) => {
                if let Some(recall) = &mut self.recalled {
                    recall.prompt = prompt;
                }
            }
            Some(Some(Replaced::Cover { prompt, buffer })) => self.cover_draft(prompt, buffer),
            // An edited prompt without a step left has lost its older ones. The
            // draft would take the typed words with it, so only down leaves it.
            None if self.untouched_recall().is_none() => return InputAction::None,
            None => _ = self.uncover_draft(true),
        }
        InputAction::PaletteSync(self.buffer.value())
    }

    pub fn handle_paste(&mut self, text: &str) -> InputAction {
        self.follow_cursor = true;
        self.preferred_column = None;
        self.strip.unfocus();
        self.buffer
            .edit(EditKind::Single, |buf| buf.insert_text(text));
        InputAction::PaletteSync(self.buffer.value())
    }

    /// Inserting a file path mid-word looks broken ("read/tmp/x" instead of
    /// "read /tmp/x"). This adds spaces around the paste only when needed.
    pub fn handle_paste_with_spaces(&mut self, text: &str) -> InputAction {
        let spaced = self.spaced(text);
        self.handle_paste(&spaced)
    }

    /// {text} with a space before or after it where it would touch a word at
    /// the cursor.
    fn spaced(&self, text: &str) -> String {
        let cursor = (self.buffer.y(), self.buffer.x());
        let (start, end) = self.buffer.selection().unwrap_or((cursor, cursor));
        let before = &self.buffer.lines()[start.0];
        let before = &before[..TextBuffer::char_to_byte(before, start.1)];
        let after = &self.buffer.lines()[end.0];
        let after = &after[TextBuffer::char_to_byte(after, end.1)..];

        let char_before = before.chars().next_back();
        let char_after = after.chars().next();

        let is_word_boundary =
            |c: char| -> bool { c.is_alphanumeric() || c == '_' || ")]}>".contains(c) };

        let needs_leading = char_before.is_some_and(is_word_boundary) && !text.starts_with(' ');
        let marker_after = markers(after, self.buffer.images().len())
            .next()
            .is_some_and(|(marker, _)| marker.start == 0);
        let needs_trailing =
            (char_after.is_some_and(is_word_boundary) || marker_after) && !text.ends_with(' ');

        if !needs_leading && !needs_trailing {
            return text.to_owned();
        }

        let mut spaced = String::with_capacity(
            text.len() + usize::from(needs_leading) + usize::from(needs_trailing),
        );

        if needs_leading {
            spaced.push(' ');
        }
        spaced.push_str(text);
        if needs_trailing {
            spaced.push(' ');
        }
        spaced
    }

    pub fn new(history: InputHistory, max_input_lines: u32, inline_images: bool) -> Self {
        let max_input_lines = max_input_lines.clamp(1, u16::MAX as u32 - 2) as u16;
        Self {
            buffer: TextBuffer::new(String::new()),
            layout: RefCell::default(),
            at_ref_labels: Vec::new(),
            worker: None,
            known_files: KnownFiles::default(),
            history,
            stored_history: None,
            recalled: None,
            stopped: String::new(),
            scroll_y: 0,
            follow_cursor: true,
            placeholder_hint: random_placeholder_hint(),
            strip: ImageStrip::new(inline_images),
            loading: Vec::new(),
            max_input_lines,
            last_total_lines: 1,
            last_content_height: 1,
            scrollbar_hit: None,
            last_width: u16::MAX,
            last_focused: true,
            preferred_column: None,
        }
    }

    pub fn copy_text(&self) -> String {
        self.buffer
            .lines()
            .iter()
            .enumerate()
            .map(|(i, l)| {
                let prefix = if i == 0 { CHEVRON } else { NEWLINE_PAD };
                format!("{prefix}{l}")
            })
            .collect::<Vec<_>>()
            .join("\n")
    }

    fn layout(&self, width: u16) -> RefMut<'_, Layout> {
        self.layout_at(width, self.last_focused)
    }

    fn layout_at(&self, width: u16, focused: bool) -> RefMut<'_, Layout> {
        let mut layout = self.layout.borrow_mut();
        layout.sync(&self.buffer, effective_width(width as usize), focused);
        layout
    }

    /// The selected source text, and the selection goes with it.
    pub fn take_selected_text(&mut self) -> Option<String> {
        let text = self.buffer.selected_text()?;
        self.buffer.deselect();
        Some(text)
    }

    /// Where a copy starts a line, and where it puts back the space that a
    /// row wrapped after.
    pub fn line_breaks(&self, content_width: u16) -> LineBreaks {
        let layout = self.layout(content_width);
        let after_space = layout
            .rows_from(&self.buffer, 0)
            .enumerate()
            .filter(|(_, row)| row.index > 0 && self.wraps_after_space(row))
            .map(|(number, _)| number as u32);
        LineBreaks::from_heights(layout.heights()).with_word_wraps(after_space)
    }

    fn wraps_after_space(&self, row: &Row) -> bool {
        let line = self.buffer.line(row.line);
        let before = &line[..TextBuffer::char_to_byte(line, row.chars.start)];
        before.chars().next_back().is_some_and(char::is_whitespace)
    }

    pub fn height(&self, width: u16) -> u16 {
        let visual_lines = self.layout(width).total_rows() as usize;
        let capped = visual_lines.min(self.max_input_lines as usize) as u16;
        let strip = self
            .strip
            .height(self.buffer.images(), &self.loading, width);
        capped + strip + BORDER_ROWS
    }

    /// Rows of the images above the text in a box {height} rows tall, which
    /// always leaves a row for the text.
    pub fn strip_rows(&self, width: u16, height: u16) -> u16 {
        let strip = self
            .strip
            .height(self.buffer.images(), &self.loading, width);
        strip.min(height.saturating_sub(BORDER_ROWS + 1))
    }

    pub fn is_at_first_line(&self) -> bool {
        self.buffer.y() == 0
    }

    pub fn is_at_last_line(&self) -> bool {
        self.buffer.y() == self.buffer.line_count().saturating_sub(1)
    }

    pub fn char_before_cursor_is_backslash(&self) -> bool {
        let line = &self.buffer.lines()[self.buffer.y()];
        let x = self.buffer.x();
        if x == 0 {
            return false;
        }
        let byte_idx = TextBuffer::char_to_byte(line, x - 1);
        line.as_bytes()[byte_idx] == b'\\'
    }

    pub fn continue_line(&mut self) {
        self.buffer.edit(EditKind::Single, |buf| {
            buf.remove_char();
            buf.add_line();
        });
    }

    pub(crate) fn current_submission(&self) -> Option<Submission> {
        let count = self.buffer.images().len();
        let text = commands_first(self.buffer.value().trim().to_string(), count);
        if text.is_empty() && self.buffer.images().is_empty() {
            return None;
        }
        Some(Submission {
            text,
            images: self.buffer.images().to_vec(),
        })
    }

    pub(crate) fn accept_submission(&mut self, sub: &Submission) {
        if self.current_submission().as_ref() == Some(sub) {
            let recalled = self.untouched_recall().is_some();
            self.record(sub.text.clone());
            if recalled {
                self.uncover_draft(false);
            } else {
                self.discard();
            }
        } else if !sub.is_empty() {
            // It was cleared or changed while it waited for its agent to wake.
            self.buffer.forget_undo();
        }
    }

    pub(crate) fn record_and_discard(&mut self, entry: String) {
        self.record(entry);
        self.discard();
    }

    /// The history keeps no images, so it keeps none of the markers of those
    /// that are attached either.
    fn record(&mut self, entry: String) {
        let entry = without_markers(&entry, self.buffer.images().len());
        if let Some(prompt) = self.history.push(entry)
            && let Some(worker) = &self.worker
        {
            worker.save_prompt(prompt, self.history.max_entries(), HISTORY_NOT_SAVED);
        }
    }

    /// The prompt on screen as the history gave it, until it is edited.
    fn untouched_recall(&self) -> Option<&Recall> {
        self.recalled
            .as_ref()
            .filter(|recall| recall.is_untouched_in(&self.buffer))
    }

    pub(crate) fn holds_recalled_command(&self) -> bool {
        self.untouched_recall().is_some_and(|recall| {
            matches!(classify_input(recall.prompt.text()), SlashClass::Command(_))
        })
    }

    /// Trades places with the input of another chat.
    pub(crate) fn swap(&mut self, parked: &mut ParkedInput) {
        self.strip.unfocus();
        mem::swap(&mut self.buffer, &mut parked.buffer);
        mem::swap(&mut self.recalled, &mut parked.recalled);
        mem::swap(&mut self.stopped, &mut parked.stopped);
        self.preferred_column = None;
        self.follow_cursor = true;
    }

    /// Runs `change` on the input of a chat that is not in front. The input in
    /// front keeps its place on screen.
    pub(crate) fn with_parked<T>(
        &mut self,
        parked: &mut ParkedInput,
        change: impl FnOnce(&mut Self) -> T,
    ) -> T {
        let place = (self.scroll_y, self.follow_cursor);
        self.swap(parked);
        let result = change(self);
        self.swap(parked);
        (self.scroll_y, self.follow_cursor) = place;
        result
    }

    #[cfg(test)]
    pub(crate) fn submit(&mut self) -> Option<Submission> {
        let sub = self.current_submission()?;
        self.accept_submission(&sub);
        Some(sub)
    }

    pub(crate) fn pending_images(&self) -> &[ImageSource] {
        self.buffer.images()
    }

    fn draft(&self) -> Draft<'_> {
        Draft::new(&self.buffer, self.recalled.as_ref())
    }

    /// All that the user typed, as it is. Under a prompt that came from the
    /// history and was not edited, that is the draft it covers.
    pub(crate) fn typed(&self) -> Submission {
        self.draft().typed()
    }

    /// The text of [`Self::typed`].
    pub(crate) fn draft_lines(&self) -> &[String] {
        self.draft().buffer.lines()
    }

    /// The images of [`Self::typed`].
    pub(crate) fn draft_images(&self) -> impl Iterator<Item = &ImageSource> + Clone {
        self.draft().images()
    }

    /// Starts over with {typed}, and the caret behind it.
    pub(crate) fn replace(&mut self, typed: Submission) {
        self.strip.unfocus();
        self.recalled = None;
        self.preferred_column = None;
        self.buffer = from_elsewhere(typed);
        self.buffer.move_to_end();
    }

    /// Takes what waited when the user stopped the agent below what is typed, and the caret stays where it
    /// was. If the user typed nothing, they go on in a new line behind it.
    pub(crate) fn put_stopped(&mut self, stopped: Submission) {
        let caret = self.draft().buffer.cursor_byte_offset();
        let typed = self.typed();
        if typed.text.trim().is_empty() || typed.text == self.stopped {
            let text = typed.text.trim_start();
            // Images alone go on the line of what was stopped before them.
            let text = match stopped.text.is_empty() {
                true => text.strip_suffix(LINE_BREAK).unwrap_or(text),
                false => text,
            };
            let typed = Submission {
                text: text.to_owned(),
                ..typed
            };
            let mut all = joined(typed, stopped, "");
            all.text.push_str(LINE_BREAK);
            self.stopped.clone_from(&all.text);
            return self.replace(all);
        }
        let between = if stopped.text.is_empty() {
            ""
        } else {
            LINE_BREAK
        };
        self.replace(joined(typed, stopped, between));
        self.buffer.set_cursor_byte_offset(caret);
    }

    /// Takes the images and their markers out of the prompt, with no undo
    /// step.
    #[cfg(test)]
    pub(crate) fn take_pending_images(&mut self) -> Vec<ImageSource> {
        let images = self.buffer.images().to_vec();
        self.buffer.drop_images_from(0);
        images
    }

    /// Clears the input as one undo step, unlike [`Self::discard`].
    pub fn clear(&mut self) {
        self.empty_text(String::new());
    }

    /// Empties the text and leaves the images with their markers, which a copy
    /// does not take.
    pub fn clear_text(&mut self) {
        self.empty_text(with_all_markers(String::new(), self.buffer.images().len()));
    }

    /// Undo gives back the text and the images.
    fn empty_text(&mut self, left: String) {
        let cleared = Replaced::Cleared(self.recalled.take());
        self.buffer.replace_undoable(&left, cleared);
        self.buffer.move_to_end();
    }

    pub fn discard(&mut self) {
        self.recalled = None;
        self.buffer.clear();
        self.scroll_y = 0;
    }

    pub fn is_empty(&self) -> bool {
        self.buffer.value().trim().is_empty() && self.buffer.images().is_empty()
    }

    /// Puts the marker of {source} at the cursor, with spaces where it would
    /// touch a word.
    pub fn attach_image(&mut self, source: ImageSource) {
        self.follow_cursor = true;
        self.preferred_column = None;
        self.strip.unfocus();
        let text = self.spaced(&self.buffer.next_marker());
        self.buffer.attach_image(source, &text);
    }

    /// Attaches what was pasted: in the place of the text it replaces, or at
    /// the cursor. Gives `false` when the text it replaces is gone.
    pub(crate) fn attach_pasted(&mut self, pasted: Pasted) -> bool {
        self.strip.name(&pasted.source, pasted.name);
        match pasted.replaces {
            Some(found) => self.buffer.replace_with_image(&found, pasted.source),
            None => {
                self.attach_image(pasted.source);
                true
            }
        }
    }

    /// The name of image {index} for its chip and its window.
    pub(crate) fn image_name(&self, index: usize) -> Option<String> {
        let source = self.buffer.images().get(index)?;
        Some(self.strip.name_of(source))
    }

    /// The name that {source} came with, which a draft keeps.
    pub(crate) fn given_image_name(&self, source: &ImageSource) -> Option<&str> {
        self.strip.given_name(source)
    }

    /// Knows the names of the images that {old} knows, as its draft goes on here.
    pub(crate) fn take_image_names(&mut self, old: &InputBox) {
        self.strip.take_names(&old.strip);
    }

    /// Gives {source} the {name} that its chip shows.
    pub(crate) fn name_image(&mut self, source: &ImageSource, name: String) {
        self.strip.name(source, name);
    }

    pub(crate) fn remove_image(&mut self, index: usize) {
        self.follow_cursor = true;
        self.strip.unfocus();
        self.buffer.remove_images(|it| it == index);
    }

    /// The names of what is read from the web for this prompt.
    pub(crate) fn set_loading(&mut self, loading: Vec<String>) {
        self.loading = loading;
    }

    pub(crate) fn image_hits(&self) -> Vec<HitTarget> {
        self.strip.hits()
    }

    pub(crate) fn poll_images(&mut self) -> Dirty {
        self.strip.poll()
    }

    pub(crate) fn images_cadence(&self) -> Cadence {
        Cadence::any([
            Cadence::when(!self.loading.is_empty(), Cadence::SPINNER),
            Cadence::when(self.strip.is_decoding(), Cadence::PENDING),
        ])
    }

    /// The image that Delete takes, if the keys are on the images.
    #[cfg(test)]
    pub(crate) fn focused_image(&self) -> Option<usize> {
        self.strip.focus()
    }

    /// Alt+Left and Alt+Right go over the images while the cursor is behind
    /// all of the text, and Delete takes the one they are on. Any other key
    /// goes back to the text. Gives whether the key was for the images.
    fn image_key(&mut self, key: KeyEvent) -> bool {
        let count = self.buffer.images().len();
        let is_at_end = self.is_at_last_line()
            && self.buffer.x() == self.buffer.line(self.buffer.y()).chars().count();
        let sideways = matches!(key.code, KeyCode::Left | KeyCode::Right);
        if key.modifiers == KeyModifiers::ALT && sideways && is_at_end && count > 0 {
            return self.strip.move_focus(key.code == KeyCode::Left, count);
        }
        match self.strip.focus() {
            Some(index) if key.code == KeyCode::Delete => {
                self.remove_image(index);
                true
            }
            Some(_) if key.code == KeyCode::Esc => self.strip.unfocus(),
            _ => {
                self.strip.unfocus();
                false
            }
        }
    }

    /// Starts over with `s` and the images, so undo cannot reach the text it
    /// replaces. A marker that `s` lacks goes to its end.
    pub fn set_input(&mut self, s: String) {
        self.preferred_column = None;
        self.strip.unfocus();
        self.buffer = TextBuffer::with_images(s, self.buffer.images().to_vec());
    }

    /// Like [`Self::set_input`], for a change to the same prompt that undo can
    /// take back.
    pub fn edit_input(&mut self, text: &str, cursor: usize) {
        self.preferred_column = None;
        self.buffer
            .edit(EditKind::Single, |buf| buf.replace_text(text, cursor));
    }

    pub fn history_up(&mut self) {
        let shown = self.recalled.as_ref().map(|recall| &*recall.prompt);
        if let Some(older) = self.history.older(shown) {
            self.show_entry(older);
            self.buffer.move_to_end();
        }
    }

    pub fn history_down(&mut self) {
        let Some(recall) = &self.recalled else {
            return;
        };
        if let Some(newer) = self.history.newer(&recall.prompt) {
            self.show_entry(newer);
        } else if let Some(cover) = self.uncover_draft(true) {
            let draft = self.buffer.value();
            self.buffer.replace_undoable(&draft, cover);
        }
    }

    /// The first recall puts the draft aside, each further one is an undo step
    /// of the text that covers it. Images with no text belong to no draft: they
    /// go with the prompt recalled for them.
    fn show_entry(&mut self, prompt: Arc<Prompt>) {
        self.follow_cursor = true;
        self.preferred_column = None;
        if let Some(recall) = &mut self.recalled {
            let left = mem::replace(&mut recall.prompt, Arc::clone(&prompt));
            let text = with_all_markers(prompt.text().to_owned(), self.buffer.images().len());
            self.buffer.replace_undoable(&text, Replaced::Prompt(left));
        } else {
            let carried = match holds_only_images(&self.buffer) {
                true => self.buffer.images().to_vec(),
                false => Vec::new(),
            };
            let cover = TextBuffer::with_images(prompt.text().to_owned(), carried);
            self.cover_draft(prompt, cover);
        }
    }

    /// Puts the typed draft aside with its undo steps. The images of {cover}
    /// went with it from the end of the draft, which keeps the others.
    fn cover_draft(&mut self, prompt: Arc<Prompt>, cover: TextBuffer) {
        let carried = cover.images().len();
        let mut draft = mem::replace(&mut self.buffer, cover);
        draft.drop_images_from(draft.images().len().saturating_sub(carried));
        self.recalled = Some(Recall { prompt, draft });
    }

    /// Brings the typed draft back, and returns what covered it. With {join},
    /// the images of the prompt that covered it go to the end of the draft.
    fn uncover_draft(&mut self, join: bool) -> Option<Replaced> {
        let recall = self.recalled.take()?;
        self.follow_cursor = true;
        self.preferred_column = None;
        let buffer = mem::replace(&mut self.buffer, recall.draft);
        if join {
            self.buffer.join_images(buffer.images());
        }
        self.buffer.deselect();
        Some(Replaced::Cover {
            prompt: recall.prompt,
            buffer,
        })
    }

    /// Whether the stored history has yet to load. Entries replaced before then
    /// would be there twice after it.
    pub(crate) fn history_loading(&self) -> bool {
        self.stored_history.is_some()
    }

    /// Goes to the entry with `id` as the up arrow would. `stored` is a reading
    /// of the store, so the entry and its neighbours can be from another tab.
    pub(crate) fn recall(&mut self, id: u64, stored: &[HistoryEntry]) -> bool {
        self.history.refresh(stored);
        let Some(prompt) = self.history.by_id(id) else {
            return false;
        };
        self.show_entry(prompt);
        self.buffer.move_to_end();
        true
    }

    /// Drops a deleted entry, but leaves its text in every input that shows it.
    pub(crate) fn forget(&mut self, id: u64) {
        self.history.remove(id);
    }

    fn visual_cursor_y(&self, width: u16) -> u32 {
        self.layout(width).cursor_row(&self.buffer)
    }

    /// Moves the caret a drawn row up or down, or gives `false` when there is none.
    pub fn move_row(&mut self, down: bool) -> bool {
        self.follow_cursor = true;
        let has_moved = self.move_visual(down, false);
        if !has_moved {
            self.preferred_column = None;
        }
        has_moved
    }

    /// A row up or down, or `false` when there is none. Shift keeps the anchor
    /// so the motion selects.
    fn move_visual(&mut self, down: bool, select: bool) -> bool {
        let Some((line, x)) = self.visual_target(down) else {
            return false;
        };
        if select {
            self.buffer.set_cursor_extending(line, x);
        } else {
            self.buffer.set_cursor(line, x);
        }
        true
    }

    /// Where one drawn row up or down lands, in (line, char). The preferred
    /// column is measured on the row the caret leaves and kept for as long as
    /// it keeps moving vertically.
    fn visual_target(&mut self, down: bool) -> Option<(usize, usize)> {
        let width = self.last_width;
        let (from, to, rows_in_target) = {
            let layout = self.layout(width);
            let current = layout.cursor_row(&self.buffer);
            let target = if down {
                current
                    .checked_add(1)
                    .filter(|&row| row < layout.total_rows())?
            } else {
                current.checked_sub(1)?
            };
            let from = layout.rows_from(&self.buffer, current).next()?;
            let to = layout.rows_from(&self.buffer, target).next()?;
            let rows_in_target = layout.line_row_count(to.line);
            (from, to, rows_in_target)
        };
        let column = *self.preferred_column.get_or_insert_with(|| {
            usize::from(from.index == 0) * PREFIX_WIDTH as usize
                + self.buffer.lines()[from.line]
                    .chars()
                    .skip(from.chars.start)
                    .take(self.buffer.x() - from.chars.start)
                    .map(|c| c.width().unwrap_or(1))
                    .sum::<usize>()
        });
        let desired = column.saturating_sub(usize::from(to.index == 0) * PREFIX_WIDTH as usize);
        let limit = if to.index + 1 < rows_in_target {
            to.chars.end.saturating_sub(1).max(to.chars.start)
        } else {
            to.chars.end
        };
        let mut x = to.chars.start;
        let mut width = 0;
        for c in self.buffer.lines()[to.line]
            .chars()
            .skip(to.chars.start)
            .take(limit - to.chars.start)
        {
            let w = c.width().unwrap_or(1);
            if width + w > desired {
                break;
            }
            width += w;
            x += 1;
        }
        let wraps_on = to.index + 1 < rows_in_target;
        let x = self
            .buffer
            .beside_markers_on_row(to.line, x, &to.chars, wraps_on);
        Some((to.line, x))
    }

    #[allow(clippy::too_many_arguments)]
    pub fn view(
        &mut self,
        frame: &mut Frame,
        area: Rect,
        placeholder: Placeholder,
        border_style: Style,
        focused: bool,
        top_right_hint: Option<Line<'_>>,
        cwd: &str,
        ghost: Option<&str>,
    ) {
        self.last_focused = focused;
        if self.last_width != area.width {
            self.preferred_column = None;
            self.last_width = area.width;
        }
        self.strip.sync(self.buffer.images());
        let inner = area.inner(Margin::new(0, 1));
        let strip_rows = self.strip_rows(area.width, area.height);
        let (strip_area, text_area) = split_rows(inner, strip_rows);
        let content_height = text_area.height;

        if self.follow_cursor {
            let visual_cursor_y = self.visual_cursor_y(area.width);
            let content_height = u32::from(content_height);
            if visual_cursor_y < self.scroll_y {
                self.scroll_y = visual_cursor_y;
            } else if visual_cursor_y >= self.scroll_y.saturating_add(content_height) {
                self.scroll_y = visual_cursor_y
                    .saturating_sub(content_height)
                    .saturating_add(1);
            }
        }

        let total_rows = self.layout(area.width).total_rows();
        self.last_total_lines = total_rows;
        self.last_content_height = content_height.max(1);
        let max_scroll = self.max_scroll();
        self.scroll_y = self.scroll_y.min(max_scroll);
        let rows = self
            .layout(area.width)
            .rows_from(&self.buffer, self.scroll_y)
            .take(usize::from(content_height))
            .collect::<Vec<Row>>();

        self.look_up_files(cwd, &rows);

        let styled_lines: Vec<Line> = if self.buffer.is_empty() && self.buffer.images().is_empty() {
            let placeholder_base = theme::current().input_placeholder;
            let (head, tail) = match placeholder {
                Placeholder::Suggestion => (
                    "Ask makima to ",
                    vec![
                        Span::styled(
                            self.placeholder_hint,
                            placeholder_base.add_modifier(Modifier::ITALIC),
                        ),
                        Span::styled("...", placeholder_base),
                    ],
                ),
                Placeholder::Queue => ("Queue another prompt...", Vec::new()),
                Placeholder::Blank => (" ", Vec::new()),
            };
            let mut spans = vec![super::chevron_span()];
            if focused && !head.is_empty() {
                spans.push(Span::styled(
                    &head[..1],
                    placeholder_base.patch(theme::cursor_style()),
                ));
                spans.push(Span::styled(&head[1..], placeholder_base));
            } else {
                spans.push(Span::styled(head, placeholder_base));
            }
            spans.extend(tail);
            vec![Line::from(spans)]
        } else {
            let cursor_y = self.buffer.y();
            let t = theme::current();
            let label_set: HashSet<&str> = self.at_ref_labels.iter().map(String::as_str).collect();
            let layout = self.layout(area.width);
            let mut styled_lines = Vec::with_capacity(rows.len());
            for line_rows in rows.chunk_by(|a, b| a.line == b.line) {
                let y = line_rows[0].line;
                let text = self.buffer.line(y);
                let chars: Vec<char> = text.chars().collect();
                let shell_spans = (y == 0).then(|| shell_highlight_spans(text)).flatten();
                let at_spans = at_token_spans(
                    text,
                    |path| self.known_files.has(path),
                    &label_set,
                    t.at_ref,
                    t.at_ref_invalid,
                );
                let styled = merge_styled_spans(shell_spans.as_deref(), at_spans.as_deref());
                styled_lines.extend(wrap_line(
                    &chars,
                    line_rows,
                    layout.line_row_count(y),
                    (y == cursor_y && focused).then_some(self.buffer.x()),
                    self.buffer.selection_on_line(y, chars.len()),
                    styled.as_deref(),
                    y == 0,
                    ghost,
                ));
            }
            styled_lines
        };

        let text = Text::from(styled_lines);
        let mut block = Block::default()
            .borders(Borders::TOP | Borders::BOTTOM)
            .border_type(BorderType::Plain)
            .border_style(border_style);
        if let Some(hint) = top_right_hint {
            block = block.title_top(hint.right_aligned());
        }
        let style = Style::new().fg(theme::current().foreground);
        frame.render_widget(block.style(style), area);
        frame.render_widget(Paragraph::new(text).style(style), text_area);
        self.strip
            .render(frame, strip_area, self.buffer.images(), &self.loading);

        self.scrollbar_hit = if max_scroll > 0 {
            render_vertical_scrollbar(frame, text_area, total_rows, self.scroll_y)
        } else {
            None
        };
    }

    /// Whether an answer about the files that the text names came late.
    pub(crate) fn poll_files(&mut self) -> Dirty {
        let KnownFiles { exist, late, .. } = &mut self.known_files;
        let Some((paths, answer)) = late else {
            return Dirty::NO;
        };
        let Some(found) = answer.poll() else {
            return Dirty::NO;
        };
        exist.extend(mem::take(paths).into_iter().zip(found.unwrap_or_default()));
        *late = None;
        Dirty::YES
    }

    /// Whether [`Self::poll_files`] waits for one.
    pub(crate) fn awaits_files(&self) -> bool {
        self.known_files.late.is_some()
    }

    /// Asks the worker about the files that {rows} name and that it has not
    /// been asked about since the text last changed.
    fn look_up_files(&mut self, cwd: &str, rows: &[Row]) {
        let Some(worker) = &self.worker else {
            return;
        };
        let text = (self.buffer.generation(), self.buffer.version());
        let known = &mut self.known_files;
        // It was asked already, and is busy. What it says of an older text is
        // asked again.
        if known.late.is_some() {
            return;
        }
        if known.text != text || known.cwd != cwd {
            *known = KnownFiles {
                text,
                cwd: cwd.to_owned(),
                exist: HashMap::new(),
                late: None,
            };
        }
        let unknown: Vec<String> = rows
            .chunk_by(|a, b| a.line == b.line)
            .flat_map(|line| makima_lua::parse_at_tokens(self.buffer.line(line[0].line)))
            .filter(|token| token.prefix.is_empty() && !known.exist.contains_key(&token.value))
            .map(|token| token.value)
            .collect();
        if !unknown.is_empty() {
            match worker.files_exist(cwd, unknown.clone()) {
                Ok(exist) => known.exist.extend(unknown.into_iter().zip(exist)),
                Err(Unanswered::Late(late)) => known.late = Some((unknown, late)),
                Err(Unanswered::Refused(_)) => {}
            }
        }
    }

    fn max_scroll(&self) -> u32 {
        self.last_total_lines
            .saturating_sub(u32::from(self.last_content_height))
    }

    pub fn scroll_y(&self) -> u32 {
        self.scroll_y
    }

    pub fn scroll_to_line(&mut self, line: u32) {
        self.scroll_y = line.min(self.max_scroll());
        self.follow_cursor = false;
    }

    pub fn scrollbar_hit(&self) -> Option<ScrollbarHit> {
        self.scrollbar_hit
    }

    pub fn content_len(&self) -> u32 {
        self.last_total_lines
    }

    pub(crate) fn replace_history_from(&mut self, other: &mut Self) {
        self.history = mem::take(&mut other.history);
        self.stored_history = other.stored_history.take();
    }

    /// Has {worker} look up files and store what is submitted from now on, and
    /// adopts the history `stored` delivers once it loads.
    pub(crate) fn connect(&mut self, worker: LuaPort, stored: flume::Receiver<InputHistory>) {
        self.worker = Some(worker);
        self.stored_history = Some(stored);
    }

    /// Takes the stored history once it has loaded.
    pub(crate) fn poll_history(&mut self) {
        if let Some(loaded) = self
            .stored_history
            .as_ref()
            .and_then(|stored| stored.try_recv().ok())
        {
            self.adopt_history(loaded);
        }
    }

    #[cfg(test)]
    pub(crate) fn wait_for_history(&mut self) {
        if let Some(stored) = &self.stored_history {
            let loaded = stored.recv().expect("stored input history");
            self.adopt_history(loaded);
        }
    }

    /// Entries submitted while the stored history loaded go after it. The
    /// worker has them already.
    fn adopt_history(&mut self, loaded: InputHistory) {
        self.stored_history = None;
        let early = mem::replace(&mut self.history, loaded);
        self.history.append(early);
    }

    pub fn scroll(&mut self, delta: i32) {
        self.scroll_y = apply_scroll_delta(self.scroll_y, delta).min(self.max_scroll());
        self.follow_cursor = false;
    }

    /// Move the text cursor to the position corresponding to a mouse click at
    /// the terminal coordinates (row, col) within the input content area.
    pub fn handle_click(&mut self, area: Rect, row: u16, col: u16, focused: bool) {
        self.strip.unfocus();
        let Some((y, x)) = self.click_position(area, row, col, focused) else {
            return;
        };
        self.buffer.set_cursor(y, x);
        self.preferred_column = None;
        self.follow_cursor = true;
    }

    /// Convert a mouse click at terminal (row, col) within the input content
    /// area into a (line_index, char_index) in the text buffer, accounting
    /// for scroll offset, word-wrap, and the chevron/padding prefix.
    fn click_position(
        &self,
        area: Rect,
        row: u16,
        col: u16,
        focused: bool,
    ) -> Option<(usize, usize)> {
        let content_y = row.checked_sub(area.y)?;
        let content_x = col.checked_sub(area.x)?;

        let visual_line = u32::from(content_y) + self.scroll_y;
        let layout = self.layout_at(area.width, focused);
        if visual_line >= layout.total_rows() {
            return None;
        }
        let hit = layout.rows_from(&self.buffer, visual_line).next()?;
        let chars: Vec<char> = self.buffer.line(hit.line).chars().collect();
        let widths: Vec<usize> = chars.iter().map(|c| c.width().unwrap_or(1)).collect();
        let (row_char_start, row_char_end) = (hit.chars.start, hit.chars.end);
        let row_display_width: usize = widths[row_char_start..row_char_end].iter().sum();

        // The first visual row of each buffer line has a 2-cell prefix
        // (chevron or continuation padding).  Wrapped rows have none.
        let text_col = if hit.index == 0 {
            (content_x as usize).saturating_sub(PREFIX_WIDTH as usize)
        } else {
            content_x as usize
        };
        let text_col = text_col.min(row_display_width);

        // Walk character widths to find which char the column hits.
        let mut accum = 0;
        let mut char_idx = row_char_start;
        for &w in &widths[row_char_start..row_char_end] {
            if accum + w > text_col {
                break;
            }
            accum += w;
            char_idx += 1;
        }

        let wraps_on = hit.index + 1 < layout.line_row_count(hit.line);
        if wraps_on && char_idx == row_char_end {
            char_idx = row_char_end.saturating_sub(1).max(row_char_start);
        }
        let char_idx = self
            .buffer
            .beside_markers_on_row(hit.line, char_idx, &hit.chars, wraps_on);
        Some((hit.line, char_idx))
    }
}

/// The first {rows} of {area}, and the rest.
fn split_rows(area: Rect, rows: u16) -> (Rect, Rect) {
    let top = Rect {
        height: rows,
        ..area
    };
    let rest = Rect {
        y: area.y + rows,
        height: area.height - rows,
        ..area
    };
    (top, rest)
}

fn random_placeholder_hint() -> &'static str {
    let idx = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as usize % PLACEHOLDER_SUGGESTIONS.len())
        .unwrap_or(0);
    PLACEHOLDER_SUGGESTIONS[idx]
}

fn effective_width(content_width: usize) -> usize {
    content_width.saturating_sub(PREFIX_WIDTH as usize)
}

/// Draws the rows of one line that are on screen. {cursor} is the caret's char
/// when this is the cursor line, and {selected} the chars the selection covers.
#[allow(clippy::too_many_arguments)]
fn wrap_line(
    chars: &[char],
    rows: &[Row],
    row_count: u32,
    cursor: Option<usize>,
    selected: Option<Range<usize>>,
    shell_spans: Option<&[Span<'static>]>,
    is_first_line: bool,
    ghost: Option<&str>,
) -> Vec<Line<'static>> {
    let selection_style = theme::current().item_selected;
    let selected = selected.as_ref();
    rows.iter()
        .map(|row| {
            let (start, end) = (row.chars.start, row.chars.end);
            let prefix_span = if row.index > 0 {
                Span::raw("")
            } else if is_first_line {
                super::chevron_span()
            } else {
                Span::raw(NEWLINE_PAD)
            };
            let mut spans = vec![prefix_span];

            let mut chunk_spans = if let Some(styled) = shell_spans {
                slice_styled_spans(styled, start, end)
            } else {
                let chunk_text: String = chars[start..end].iter().collect();
                vec![Span::raw(chunk_text)]
            };
            if let Some(selected) = selected {
                let from = selected.start.saturating_sub(start);
                let to = selected.end.saturating_sub(start).min(end - start);
                chunk_spans = paint_selection(chunk_spans, from..to, selection_style);
            }

            let cursor_at_end =
                |cursor_x| cursor_x == end && end == chars.len() && row.index + 1 == row_count;
            match (cursor, ghost) {
                (Some(cursor_x), Some(ghost)) if cursor_at_end(cursor_x) => {
                    spans.extend(chunk_spans);
                    spans.extend(ghost_spans(ghost));
                }
                (Some(cursor_x), _)
                    if cursor_x >= start && (cursor_x < end || cursor_at_end(cursor_x)) =>
                {
                    let local_cursor = cursor_x.saturating_sub(start);
                    spans.extend(overlay_cursor(chunk_spans, local_cursor));
                }
                _ => spans.extend(chunk_spans),
            }

            Line::from(spans)
        })
        .collect()
}

/// Restyles the chars of {range}, counted from the start of the row, splitting
/// spans at the boundaries so only the selected text changes.
fn paint_selection(
    spans: Vec<Span<'static>>,
    range: Range<usize>,
    style: Style,
) -> Vec<Span<'static>> {
    if range.is_empty() {
        return spans;
    }
    let mut out = Vec::with_capacity(spans.len() + 2);
    let mut pos = 0;
    for span in spans {
        let chars: Vec<char> = span.content.chars().collect();
        let end = pos + chars.len();
        let from = range.start.max(pos).min(end) - pos;
        let to = range.end.min(end).max(pos) - pos;
        if from >= to {
            out.push(span);
        } else {
            if from > 0 {
                out.push(Span::styled(
                    chars[..from].iter().collect::<String>(),
                    span.style,
                ));
            }
            out.push(Span::styled(
                chars[from..to].iter().collect::<String>(),
                span.style.patch(style),
            ));
            if to < chars.len() {
                out.push(Span::styled(
                    chars[to..].iter().collect::<String>(),
                    span.style,
                ));
            }
        }
        pos = end;
    }
    out
}

fn shell_highlight_spans(line: &str) -> Option<Vec<Span<'static>>> {
    if !highlight::is_ready() {
        return None;
    }
    let parsed = parse_shell_prefix(line)?;
    let prefix = &line[..parsed.prefix_len];
    let command = &line[parsed.prefix_len..];
    let shell_style = theme::current().shell_prefix;
    let mut spans = vec![Span::styled(prefix.to_owned(), shell_style)];
    let mut hl = makima_highlight::Highlighter::for_token("bash");
    for span in highlight::highlight_line(&mut hl, command) {
        spans.push(span);
    }
    Some(spans)
}

/// Spans covering `line` where each `@`-token gets the known/unknown style
/// and the gaps are raw. `None` when the line has no tokens. A tagged token is
/// known when its `prefix:value` label (prefix lowercased, as the expander
/// parser does) is in `labels`, a file reference (empty prefix) when `is_file`
/// says so. Styles are taken as arguments so the result is deterministic to
/// test.
fn at_token_spans(
    line: &str,
    is_file: impl Fn(&str) -> bool,
    labels: &HashSet<&str>,
    known_style: Style,
    unknown_style: Style,
) -> Option<Vec<Span<'static>>> {
    let tokens = makima_lua::parse_at_tokens(line);
    if tokens.is_empty() {
        return None;
    }
    let mut spans: Vec<Span<'static>> = Vec::with_capacity(tokens.len() * 2);
    let mut last = 0;
    for token in &tokens {
        if token.range.start > last {
            spans.push(Span::raw(line[last..token.range.start].to_string()));
        }
        let is_known = if token.prefix.is_empty() {
            is_file(&token.value)
        } else {
            labels.contains(format!("{}:{}", token.prefix, token.value).as_str())
        };
        let style = if is_known { known_style } else { unknown_style };
        spans.push(Span::styled(
            line[token.range.start..token.range.end].to_string(),
            style,
        ));
        last = token.range.end;
    }
    if last < line.len() {
        spans.push(Span::raw(line[last..].to_string()));
    }
    Some(spans)
}

/// Combine two span views of the same line: `at` styles win where they cover
/// the text, `base` wins elsewhere. Used to layer `@`-token highlights over
/// the shell highlight of the first line.
fn merge_styled_spans(
    base: Option<&[Span<'static>]>,
    at: Option<&[Span<'static>]>,
) -> Option<Vec<Span<'static>>> {
    match (base, at) {
        (None, None) => None,
        (None, at) => at.map(|s| s.to_vec()),
        (base, None) => base.map(|s| s.to_vec()),
        (Some(base), Some(at)) => Some(overlay_styled_spans(base, at)),
    }
}

/// Splits `base` spans at the `at` span boundaries and restyles the pieces
/// covered by `at` with the `at` style. `at` pieces with the default style are
/// transparent, so `base` shows through them.
fn overlay_styled_spans(base: &[Span<'static>], at: &[Span<'static>]) -> Vec<Span<'static>> {
    let mut at_ranges: Vec<(usize, usize, Style)> = Vec::with_capacity(at.len());
    let mut pos = 0;
    for span in at {
        let len = span.content.chars().count();
        at_ranges.push((pos, pos + len, span.style));
        pos += len;
    }
    let mut out: Vec<Span<'static>> = Vec::new();
    let mut pos = 0;
    for span in base {
        let len = span.content.chars().count();
        let chars: Vec<char> = span.content.chars().collect();
        let mut cuts: Vec<usize> = vec![0, len];
        for (s, e, _) in &at_ranges {
            if pos < *s && *s < pos + len {
                cuts.push(s - pos);
            }
            if pos < *e && *e < pos + len {
                cuts.push(*e - pos);
            }
        }
        cuts.sort_unstable();
        cuts.dedup();
        for w in cuts.windows(2) {
            let (lo, hi) = (w[0], w[1]);
            let piece: String = chars[lo..hi].iter().collect();
            let abs = pos + lo;
            let style = at_ranges
                .iter()
                .find(|(s, e, st)| abs >= *s && abs < *e && *st != Style::default())
                .map_or(span.style, |(_, _, st)| *st);
            out.push(Span::styled(piece, style));
        }
        pos += len;
    }
    out
}

fn slice_styled_spans(
    spans: &[Span<'static>],
    char_start: usize,
    char_end: usize,
) -> Vec<Span<'static>> {
    let mut result = Vec::new();
    let mut pos = 0;
    for span in spans {
        let span_len = span.content.chars().count();
        let span_end = pos + span_len;
        if span_end <= char_start || pos >= char_end {
            pos = span_end;
            continue;
        }
        let lo = char_start.saturating_sub(pos);
        let hi = (char_end - pos).min(span_len);
        let slice: String = span.content.chars().skip(lo).take(hi - lo).collect();
        if !slice.is_empty() {
            result.push(Span::styled(slice, span.style));
        }
        pos = span_end;
    }
    result
}

/// Hint text after the cursor, which sits on its first character.
fn ghost_spans(ghost: &str) -> [Span<'static>; 2] {
    let placeholder = theme::current().input_placeholder;
    let split = ghost.chars().next().map_or(0, char::len_utf8);
    let (first, rest) = ghost.split_at(split);
    [
        Span::styled(first.to_owned(), placeholder.patch(theme::cursor_style())),
        Span::styled(rest.to_owned(), placeholder),
    ]
}

fn overlay_cursor(spans: Vec<Span<'static>>, cursor_char_pos: usize) -> Vec<Span<'static>> {
    let mut result = Vec::new();
    let mut pos = 0;
    let mut cursor_placed = false;
    for span in spans {
        let span_len = span.content.chars().count();
        if !cursor_placed && cursor_char_pos >= pos && cursor_char_pos < pos + span_len {
            let local = cursor_char_pos - pos;
            let byte_pos = TextBuffer::char_to_byte(&span.content, local);
            let (before, after) = span.content.split_at(byte_pos);
            if !before.is_empty() {
                result.push(Span::styled(before.to_string(), span.style));
            }
            let mut cs = after.chars();
            let Some(cursor_char) = cs.next() else {
                break;
            };
            result.push(Span::styled(
                cursor_char.to_string(),
                span.style.patch(theme::cursor_style()),
            ));
            let rest: String = cs.collect();
            if !rest.is_empty() {
                result.push(Span::styled(rest.to_string(), span.style));
            }
            cursor_placed = true;
        } else {
            result.push(span);
        }
        pos += span_len;
    }
    if !cursor_placed {
        result.push(Span::styled(" ", theme::cursor_style()));
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::click::ClickTarget;
    use crate::components::scrollbar::SCROLLBAR_THUMB;
    use makima_lua::test_support::EventHandleTestExt;
    use makima_providers::ImageMediaType;
    use makima_storage::{StateDir, input_history};
    use ratatui::layout::Rect;
    use ratatui::style::Color;
    use std::time::{Duration, Instant};
    use test_case::test_case;

    const HISTORY_SIZE: usize = 100;
    const HANG_GUARD: Duration = Duration::from_secs(30);

    /// A port whose worker keeps its state in {dir}.
    fn worker_on(dir: &StateDir) -> LuaPort {
        let worker = LuaPort::disconnected_for_test();
        worker.sessions_for_test().keep_state_for_test(dir.clone());
        worker
    }

    fn replace_text(input: &mut InputBox, text: String) {
        let images = input.typed().images;
        input.replace(Submission { text, images });
    }

    /// Prompts submitted before the stored history loaded go after it, on
    /// screen and in the store, and shutdown waits for them.
    #[test]
    fn entries_submitted_before_the_history_loaded_are_stored_in_order() {
        const STORED: &str = "from an earlier run";
        const EARLY: [&str; 2] = ["submitted while it loaded", "and another"];
        let tmp = tempfile::tempdir().unwrap();
        let dir = StateDir::from_path(tmp.path().to_path_buf());
        input_history::store(&dir, STORED, HISTORY_SIZE).unwrap();
        let worker = worker_on(&dir);
        let loading = worker.input_history(HISTORY_SIZE);
        let (stored_tx, stored) = flume::bounded(1);
        let mut input = InputBox::new(InputHistory::new(Vec::new(), HISTORY_SIZE), 5, false);
        input.connect(worker.clone(), stored);
        for entry in EARLY {
            input.record_and_discard(entry.into());
        }
        assert!(worker.settle_saves(Instant::now() + HANG_GUARD));

        let loaded = smol::block_on(loading).unwrap();
        stored_tx
            .send(InputHistory::new(loaded, HISTORY_SIZE))
            .unwrap();
        input.poll_history();

        let expected = [STORED, EARLY[0], EARLY[1]];
        let kept = input_history::read(&dir, HISTORY_SIZE);
        let kept: Vec<_> = kept.iter().map(|entry| entry.text.as_str()).collect();
        assert_eq!(kept, expected);
        let shown: Vec<_> = (0..input.history.len())
            .filter_map(|index| input.history.get(index))
            .collect();
        assert_eq!(shown, expected);
    }

    /// A file that appears later is known after the next change of the text,
    /// so a frame that shows the same text asks the worker nothing.
    #[test]
    fn files_are_looked_up_once_per_change_of_the_text() {
        const FILE: &str = "probe.txt";
        let tmp = tempfile::tempdir().unwrap();
        let cwd = tmp.path().to_str().unwrap();
        let mut input = InputBox::new(InputHistory::default(), 5, false);
        let (_loading, stored) = flume::bounded(1);
        input.connect(LuaPort::disconnected_for_test(), stored);
        input.set_input(format!("read @{FILE}"));
        let look_up = |input: &mut InputBox| {
            let rows: Vec<Row> = input.layout(80).rows_from(&input.buffer, 0).collect();
            input.look_up_files(cwd, &rows);
            input.known_files.has(FILE)
        };
        assert!(!look_up(&mut input));
        std::fs::write(tmp.path().join(FILE), b"x").unwrap();

        assert!(!look_up(&mut input));
        input.buffer.move_to_end();
        input.buffer.push_char(' ');
        assert!(look_up(&mut input));
    }

    #[test]
    fn a_prompt_recalled_before_the_history_loaded_keeps_its_place() {
        const EARLY: &str = "early";
        const STORED: &str = "stored";
        let tmp = tempfile::tempdir().unwrap();
        let worker = worker_on(&StateDir::from_path(tmp.path().to_path_buf()));
        let (stored_tx, stored) = flume::bounded(1);
        let mut input = InputBox::new(InputHistory::default(), 5, false);
        input.connect(worker, stored);
        input.record_and_discard(EARLY.into());
        input.history_up();
        let mut loaded = InputHistory::default();
        let _ = loaded.push(STORED.into());
        stored_tx.send(loaded).unwrap();
        input.wait_for_history();

        assert_eq!(input.buffer.value(), EARLY);
        input.history_up();
        assert_eq!(input.buffer.value(), STORED);
        input.history_down();
        assert_eq!(input.buffer.value(), EARLY);
    }

    #[test_case(false; "text_only")]
    #[test_case(true; "with_image")]
    fn large_input_keeps_its_full_range(with_image: bool) {
        let count = usize::from(u16::MAX) + 2;
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        input.set_input("\n".repeat(count));
        input.buffer.move_to_end();
        if with_image {
            input.attach_image(test_image());
        }
        render_input(&mut input, 20, 6);
        let rows = count as u32 + 1;
        assert_eq!(input.content_len(), rows, "the chip is above the text");
        assert!(input.scrollbar_hit().is_some());
        assert_eq!(input.scroll_y(), rows - 4 + u32::from(with_image));
        assert_eq!(input.buffer.lines().len(), count + 1);
    }

    fn type_text(input: &mut InputBox, text: &str) {
        for c in text.chars() {
            input.buffer.push_char(c);
        }
    }

    fn submit_text(input: &mut InputBox, text: &str) {
        type_text(input, text);
        input.submit();
    }

    #[test]
    fn visual_navigation_preserves_column_and_history_boundaries() {
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        submit_text(&mut input, "history");
        input.set_input(
            "abcdefghi
x
abcdef"
                .into(),
        );
        input.last_width = 6;
        input.buffer.set_cursor(0, 2);
        let down = KeyEvent::new(KeyCode::Down, crossterm::event::KeyModifiers::NONE);
        let up = KeyEvent::new(KeyCode::Up, crossterm::event::KeyModifiers::NONE);
        input.handle_key(down);
        assert_eq!((input.buffer.y(), input.buffer.x()), (0, 7));
        input.handle_key(down);
        assert_eq!((input.buffer.y(), input.buffer.x()), (0, 9));
        input.handle_key(down);
        assert_eq!((input.buffer.y(), input.buffer.x()), (1, 1));
        input.handle_key(down);
        assert_eq!((input.buffer.y(), input.buffer.x()), (2, 2));
        input.handle_key(up);
        input.handle_key(up);
        input.handle_key(up);
        input.handle_key(up);
        assert_eq!((input.buffer.y(), input.buffer.x()), (0, 2));
        input.handle_key(up);
        assert_eq!(input.buffer.value(), "history");
    }

    #[test_case(KeyCode::Up, KeyModifiers::CONTROL; "ctrl_up")]
    #[test_case(KeyCode::Down, KeyModifiers::ALT; "alt_down")]
    fn modified_arrows_delegate_away_from_logical_boundaries(
        code: KeyCode,
        modifiers: KeyModifiers,
    ) {
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        submit_text(&mut input, "history");
        let text = "first\nabcdefghij\nlast";
        input.set_input(text.into());
        input.last_width = 6;
        input.buffer.set_cursor(1, 4);
        let mut expected = TextBuffer::new(text.into());
        expected.set_cursor(1, 4);
        let key = KeyEvent::new(code, modifiers);
        let result = expected.handle_key(key);
        let action = input.handle_key(key);
        assert!(matches!(
            (result, action),
            (EditResult::Changed, InputAction::PaletteSync(_))
                | (EditResult::Moved, InputAction::CursorMoved)
                | (EditResult::Ignored, InputAction::None)
        ));
        assert_eq!(input.buffer.value(), expected.value());
        assert_eq!(
            (input.buffer.y(), input.buffer.x()),
            (expected.y(), expected.x())
        );
        assert!(input.recalled.is_none());
    }

    #[test_case(KeyModifiers::CONTROL; "ctrl")]
    #[test_case(KeyModifiers::ALT; "alt")]
    fn modified_arrows_use_history_at_logical_boundaries(modifiers: KeyModifiers) {
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        submit_text(&mut input, "history");
        input.set_input("abcdefghij\nsecond".into());
        input.last_width = 6;
        input.buffer.set_cursor(0, 8);
        let up = KeyEvent::new(KeyCode::Up, modifiers);
        let down = KeyEvent::new(KeyCode::Down, modifiers);
        assert!(matches!(input.handle_key(up), InputAction::Recalled(value) if value == "history"));
        assert!(
            matches!(input.handle_key(down), InputAction::Recalled(value) if value == "abcdefghij\nsecond")
        );
        input.buffer.set_cursor(1, 0);
        assert!(
            matches!(input.handle_key(down), InputAction::Recalled(value) if value == "abcdefghij\nsecond")
        );
    }

    #[test]
    fn navigation_after_resize_uses_new_width_and_column() {
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        input.set_input("abcdefghijklmnop".into());
        input.buffer.set_cursor(0, 2);
        let down = KeyEvent::new(KeyCode::Down, crossterm::event::KeyModifiers::NONE);
        render_input(&mut input, 6, 8);
        input.handle_key(down);
        assert_eq!(input.buffer.x(), 7);
        render_input(&mut input, 8, 8);
        input.handle_key(down);
        assert_eq!(input.buffer.x(), 13);
    }

    #[test]
    fn navigation_and_selection_include_extra_cursor_row() {
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        submit_text(&mut input, "history");
        input.set_input("abcd\nnext".into());
        input.buffer.set_cursor(0, 4);
        render_input(&mut input, 6, 8);
        let breaks = input.line_breaks(6);
        assert!(!breaks.is_line_start(1));
        assert!(breaks.is_line_start(2));
        let up = KeyEvent::new(KeyCode::Up, crossterm::event::KeyModifiers::NONE);
        let down = KeyEvent::new(KeyCode::Down, crossterm::event::KeyModifiers::NONE);
        input.handle_key(up);
        assert_eq!((input.buffer.y(), input.buffer.x()), (0, 0));
        input.handle_key(down);
        assert_eq!((input.buffer.y(), input.buffer.x()), (0, 4));
        input.handle_key(down);
        assert_eq!((input.buffer.y(), input.buffer.x()), (1, 0));
        input.last_focused = false;
        let breaks = input.line_breaks(6);
        assert!(breaks.is_line_start(1));
    }

    fn shift(code: KeyCode) -> KeyEvent {
        KeyEvent::new(code, KeyModifiers::SHIFT)
    }

    const UNDO_BEFORE: &str = "first\\";

    #[test_case(|i| { i.handle_key(shift(KeyCode::Enter)); } ; "newline")]
    #[test_case(|i| { i.handle_key(KeyEvent::from(KeyCode::Enter)); } ; "backslash_newline")]
    #[test_case(|i| { i.handle_paste("two\nlines"); } ; "paste")]
    #[test_case(|i| i.edit_input("a longer\nedited prompt", 4) ; "external_editor")]
    fn undo_takes_back_one_input_edit(edit: fn(&mut InputBox)) {
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        input.set_input(UNDO_BEFORE.into());
        input.buffer.move_to_end();
        edit(&mut input);
        assert_ne!(input.buffer.value(), UNDO_BEFORE);

        let action = input.handle_key(key::UNDO.to_key_event());

        assert!(matches!(action, InputAction::PaletteSync(value) if value == UNDO_BEFORE));
        assert_eq!(input.buffer.value(), UNDO_BEFORE);
        assert_eq!(input.buffer.x(), UNDO_BEFORE.len());
    }

    #[test]
    fn undo_takes_back_an_attach_and_then_the_clear() {
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        input.attach_image(image("cleared"));
        input.clear();
        assert!(input.is_empty(), "an image without text is cleared too");
        input.attach_image(image("since"));

        assert_eq!(undo(&mut input), "");
        assert!(input.pending_images().is_empty());
        assert_eq!(undo(&mut input), "[Image 1]");
        assert_eq!(input.pending_images(), [image("cleared")]);
    }

    /// A prompt waits here while its agent wakes up, and is sent even when
    /// the input is cleared meanwhile.
    #[test]
    fn undo_does_not_bring_back_a_prompt_sent_after_its_clear() {
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        input.handle_paste("waiting");
        let sub = input.current_submission().unwrap();
        input.clear();

        input.accept_submission(&sub);
        input.handle_key(key::UNDO.to_key_event());

        assert!(input.is_empty());
    }

    #[test_case(|i| { i.submit(); } ; "sent")]
    #[test_case(InputBox::discard ; "discarded")]
    #[test_case(|i| i.set_input("other".into()) ; "replaced")]
    fn undo_never_reaches_past_a_replaced_input(replace: fn(&mut InputBox)) {
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        submit_text(&mut input, "older");
        input.handle_paste("one");
        input.handle_paste(" two");
        replace(&mut input);
        let replaced = input.buffer.value();

        let action = input.handle_key(key::UNDO.to_key_event());

        assert!(matches!(action, InputAction::None));
        assert_eq!(input.buffer.value(), replaced);
    }

    /// The recalled prompt goes alone, and what was typed before it returns
    /// as it was. An image without text was meant for the recalled prompt.
    #[test_case("typed", "earlier prompt", "typed [Image 1]", 1; "typed_draft")]
    #[test_case("", "earlier prompt [Image 1]", "", 0; "only_an_image")]
    fn sending_a_recall_brings_the_typed_draft_back(
        typed: &str,
        sent: &str,
        kept: &str,
        kept_images: usize,
    ) {
        const PROMPT: &str = "earlier prompt";
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        submit_text(&mut input, PROMPT);
        input.handle_paste(typed);
        input.attach_image(test_image());
        let cursor = input.buffer.cursor_byte_offset();
        input.history_up();

        let sub = input.submit().unwrap();

        assert_eq!(sub.text, sent);
        assert_eq!(sub.images.len(), 1 - kept_images);
        assert_eq!(input.buffer.value(), kept);
        if kept_images > 0 {
            assert_eq!(input.buffer.cursor_byte_offset(), cursor);
        }
        assert_eq!(input.take_pending_images().len(), kept_images);
        input.history_up();
        assert_eq!(input.buffer.value(), PROMPT, "the history keeps no markers");
    }

    /// A rewind can return the very prompt that was just recalled.
    #[test]
    fn returned_prompt_is_not_taken_for_a_recall() {
        const PROMPT: &str = "prompt";
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        submit_text(&mut input, PROMPT);
        input.history_up();
        assert_eq!(input.typed().text, "");

        replace_text(&mut input, PROMPT.into());

        assert_eq!(input.typed().text, PROMPT);
    }

    /// Up on the first row has nothing to move over, so Shift+Up must not fall
    /// through to the history and swap out the text being selected.
    #[test]
    fn shift_selects_before_history_and_esc_drops_it_first() {
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        submit_text(&mut input, "history");
        input.handle_paste("draft");

        assert!(matches!(
            input.handle_key(shift(KeyCode::Up)),
            InputAction::None
        ));
        assert_eq!(input.buffer.value(), "draft");

        input.handle_key(shift(KeyCode::Home));
        assert_eq!(input.buffer.selected_text().as_deref(), Some("draft"));

        let esc = KeyEvent::new(KeyCode::Esc, KeyModifiers::NONE);
        assert!(matches!(input.handle_key(esc), InputAction::None));
        assert!(!input.buffer.has_selection());
        assert!(matches!(input.handle_key(esc), InputAction::Passthrough(_)));
    }

    /// Shift+Down off the end of a full row lands on the cursor's extra row,
    /// which only exists because the layout counts it.
    #[test]
    fn shift_down_selects_the_extra_row_of_a_full_line() {
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        input.set_input("abcdefgh".into());
        input.last_width = 10;
        input.buffer.set_cursor(0, 2);

        input.handle_key(shift(KeyCode::Down));

        assert_eq!(input.buffer.selected_text().as_deref(), Some("cdefgh"));
        assert_eq!((input.buffer.y(), input.buffer.x()), (0, 8));
    }

    #[test_case(1..3; "before_later_spans")]
    #[test_case(3..5; "after_earlier_spans")]
    #[test_case(1..5; "across_spans")]
    fn selection_across_styled_spans(range: Range<usize>) {
        let spans = vec![Span::raw("a界"), Span::raw("bc"), Span::raw("de")];
        let selected = Style::new().bg(Color::Blue);
        let painted = paint_selection(spans, range.clone(), selected);
        let chars: Vec<_> = painted
            .iter()
            .flat_map(|span| span.content.chars().map(move |c| (c, span.style.bg)))
            .collect();
        assert_eq!(chars.iter().map(|(c, _)| c).collect::<String>(), "a界bcde");
        for (index, (_, bg)) in chars.iter().enumerate() {
            assert_eq!(*bg, range.contains(&index).then_some(Color::Blue));
        }
    }

    #[test]
    fn a_selection_paints_the_selected_chars_and_copies_them() {
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        type_text(&mut input, "hello world");
        input.buffer.set_cursor(0, 6);
        input.handle_key(shift(KeyCode::End));
        let terminal = render_input(&mut input, 20, 4);

        let selected = theme::current()
            .item_selected
            .bg
            .expect("themes give the selection a background");
        let cell = |col: u16| terminal.backend().buffer().cell((col, 1)).unwrap().bg;
        assert_eq!(cell(PREFIX_WIDTH + 6), selected);
        assert_eq!(cell(PREFIX_WIDTH + 10), selected);
        assert_ne!(cell(PREFIX_WIDTH + 5), selected);

        assert_eq!(input.take_selected_text().as_deref(), Some("world"));
        assert!(!input.buffer.has_selection());
    }

    #[test]
    fn wide_character_wrap_counts_and_cursor_boundary() {
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        input.set_input("a界界".into());
        input.buffer.set_cursor(0, 2);
        assert_eq!(input.visual_cursor_y(5), 1);
        assert_eq!(input.layout(5).total_rows(), 2);
        assert_eq!(input.height(5), 4);
        let chars: Vec<char> = "a界界".chars().collect();
        let rows: Vec<Row> = input.layout(5).rows_from(&input.buffer, 0).collect();
        let lines = wrap_line(&chars, &rows, 2, Some(2), None, None, true, None);
        let caret_spans: usize = lines
            .iter()
            .flat_map(|line| &line.spans)
            .filter(|span| span.style == theme::cursor_style())
            .count();
        assert_eq!(caret_spans, 1);
        input.last_width = 5;
        input.handle_key(KeyEvent::new(
            KeyCode::Up,
            crossterm::event::KeyModifiers::NONE,
        ));
        assert_eq!(input.buffer.x(), 0);
    }

    #[test]
    fn submit() {
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        assert!(input.submit().is_none());

        type_text(&mut input, " ");
        assert!(input.submit().is_none());

        type_text(&mut input, " x ");
        let sub = input.submit().unwrap();
        assert_eq!(sub.text, "x");
        assert!(sub.images.is_empty());
        assert_eq!(input.buffer.value(), "");

        type_text(&mut input, "line1");
        input.buffer.add_line();
        type_text(&mut input, "line2");
        assert_eq!(input.submit().unwrap().text, "line1\nline2");
    }

    #[test]
    fn backslash_continuation() {
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        type_text(&mut input, "hello\\");
        assert!(input.char_before_cursor_is_backslash());
        input.continue_line();
        assert_eq!(input.buffer.lines(), &["hello", ""]);

        let mut input = InputBox::new(InputHistory::default(), 20, false);
        type_text(&mut input, "asd\\asd");
        for _ in 0..3 {
            input.buffer.move_left();
        }
        assert!(input.char_before_cursor_is_backslash());
        input.continue_line();
        assert_eq!(input.buffer.lines(), &["asd", "asd"]);
    }

    const TEST_WIDTH: u16 = 80;

    #[test]
    fn height_capped_at_max() {
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        let base = input.height(TEST_WIDTH);
        for _ in 0..20 {
            input.buffer.add_line();
        }
        assert!(input.height(TEST_WIDTH) > base);
        assert!(input.height(TEST_WIDTH) <= 20 + 2);
    }

    #[test]
    fn height_respects_configured_max() {
        let mut input = InputBox::new(InputHistory::default(), 3, false);
        for _ in 0..10 {
            input.buffer.add_line();
        }
        assert_eq!(input.height(TEST_WIDTH), 3 + 2);
    }

    #[test]
    fn first_last_line() {
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        assert!(input.is_at_first_line());
        assert!(input.is_at_last_line());

        input.buffer.add_line();
        assert!(!input.is_at_first_line());
        assert!(input.is_at_last_line());

        input.buffer.move_up();
        assert!(input.is_at_first_line());
        assert!(!input.is_at_last_line());
    }

    #[test]
    fn key_history_roundtrip_and_boundaries() {
        use crossterm::event::KeyModifiers;

        let mut input = InputBox::new(InputHistory::default(), 20, false);
        let key = |code| KeyEvent::new(code, KeyModifiers::NONE);
        for code in [KeyCode::Up, KeyCode::Down] {
            assert!(matches!(
                input.handle_key(key(code)),
                InputAction::Recalled(_)
            ));
            assert_eq!(input.buffer.value(), "");
        }
        for text in ["first", "second"] {
            for c in text.chars() {
                input.handle_key(key(KeyCode::Char(c)));
            }
            let InputAction::Submit(sub) = input.handle_key(key(KeyCode::Enter)) else {
                panic!("expected submission");
            };
            assert_eq!(sub.text, text);
            input.accept_submission(&sub);
        }
        for c in "draft".chars() {
            input.handle_key(key(KeyCode::Char(c)));
        }
        for (code, expected) in [
            (KeyCode::Down, "draft"),
            (KeyCode::Up, "second"),
            (KeyCode::Up, "first"),
            (KeyCode::Up, "first"),
            (KeyCode::Down, "second"),
            (KeyCode::Down, "draft"),
            (KeyCode::Down, "draft"),
        ] {
            assert!(
                matches!(input.handle_key(key(code)), InputAction::Recalled(value) if value == expected)
            );
            assert_eq!(input.buffer.value(), expected);
        }
    }

    #[test]
    fn key_history_multiline_draft_roundtrip() {
        use crossterm::event::KeyModifiers;

        let mut input = InputBox::new(InputHistory::default(), 20, false);
        submit_text(&mut input, "previous");
        input.handle_paste("draft one\ndraft two");
        let up = KeyEvent::new(KeyCode::Up, KeyModifiers::NONE);
        let down = KeyEvent::new(KeyCode::Down, KeyModifiers::NONE);
        assert!(matches!(input.handle_key(up), InputAction::CursorMoved));
        assert_eq!(input.buffer.value(), "draft one\ndraft two");
        assert!(
            matches!(input.handle_key(up), InputAction::Recalled(value) if value == "previous")
        );
        assert!(
            matches!(input.handle_key(down), InputAction::Recalled(value) if value == "draft one\ndraft two")
        );
        assert!(matches!(input.handle_key(down), InputAction::CursorMoved));
        assert_eq!(input.buffer.value(), "draft one\ndraft two");
        assert!(
            matches!(input.handle_key(down), InputAction::Recalled(value) if value == "draft one\ndraft two")
        );
    }

    #[test]
    fn history() {
        let mut input = InputBox::new(InputHistory::default(), 20, false);

        input.history_up();
        input.history_down();
        assert_eq!(input.buffer.value(), "");

        submit_text(&mut input, "a");
        submit_text(&mut input, "b");
        type_text(&mut input, "draft");

        input.history_up();
        assert_eq!(input.buffer.value(), "b");
        input.history_up();
        assert_eq!(input.buffer.value(), "a");
        input.history_up();
        assert_eq!(input.buffer.value(), "a");

        input.history_down();
        assert_eq!(input.buffer.value(), "b");
        input.history_down();
        assert_eq!(input.buffer.value(), "draft");

        input.buffer.clear();
        type_text(&mut input, "line1");
        input.buffer.add_line();
        type_text(&mut input, "line2");
        assert!(input.is_at_last_line());
        input.history_up();
        input.history_down();
        assert_eq!(input.buffer.value(), "line1\nline2");
        assert!(input.is_at_first_line());

        input.submit();
        input.history_up();
        assert_eq!(input.buffer.value(), "line1\nline2");
        assert!(input.is_at_last_line());

        input.history_down();
        assert_eq!(input.buffer.value(), "");

        input.set_input("alpha\nbeta".into());
        input.submit();
        input.set_input("gamma\ndelta".into());
        input.submit();

        input.history_up();
        input.history_up();
        assert_eq!(input.buffer.value(), "alpha\nbeta");
        assert!(input.is_at_last_line());

        input.history_down();
        assert_eq!(input.buffer.value(), "gamma\ndelta");
        assert!(input.is_at_first_line());

        input.history_down();
        assert_eq!(input.buffer.value(), "");
    }

    /// Entries with the ids 1, 2 and so on.
    fn stored(texts: &[&str]) -> Vec<HistoryEntry> {
        (1..)
            .zip(texts)
            .map(|(id, text)| HistoryEntry {
                id,
                text: (*text).into(),
                sent_at_ms: None,
            })
            .collect()
    }

    #[test]
    fn recall_goes_to_an_entry_as_the_up_arrow_would() {
        const DRAFT: &str = "draft";
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        type_text(&mut input, DRAFT);
        input.attach_image(test_image());
        let stored = stored(&["a", "b", "c\nc"]);

        assert!(input.recall(2, &stored));
        assert_eq!(input.buffer.value(), "b");
        assert!(input.recall(3, &stored), "also from one entry to another");
        assert_eq!(input.buffer.value(), "c\nc");
        assert!(input.is_at_last_line());
        assert!(!input.recall(4, &stored));
        assert_eq!(input.buffer.value(), "c\nc");

        input.history_up();
        assert_eq!(input.buffer.value(), "b");
        input.history_down();
        input.history_down();
        assert_eq!(input.buffer.value(), format!("{DRAFT} [Image 1]"));
        assert_eq!(input.take_pending_images().len(), 1);
    }

    #[test_case(1, "b", "d" ; "older")]
    #[test_case(3, "b", "d" ; "shown")]
    #[test_case(4, "b", "draft" ; "newer")]
    fn forget_keeps_the_place_in_the_history(id: u64, older: &str, newer: &str) {
        for (step, expected) in [
            (InputBox::history_up as fn(&mut InputBox), older),
            (InputBox::history_down, newer),
        ] {
            let mut input = InputBox::new(InputHistory::default(), 20, false);
            type_text(&mut input, "draft");
            assert!(input.recall(3, &stored(&["a", "b", "c", "d"])));

            input.forget(id);

            assert_eq!(input.buffer.value(), "c");
            step(&mut input);
            assert_eq!(input.buffer.value(), expected);
        }
    }

    #[test_case(&[3], "b" ; "newest_entry")]
    #[test_case(&[1, 2, 3], "c" ; "every_entry")]
    fn undo_can_return_to_a_deleted_entry(deleted: &[u64], older: &str) {
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        assert!(input.recall(3, &stored(&["a", "b", "c"])));
        input.clear();
        for id in deleted {
            input.forget(*id);
        }

        input.handle_key(key::UNDO.to_key_event());

        assert_eq!(input.buffer.value(), "c");
        input.history_up();
        assert_eq!(input.buffer.value(), older);
    }

    fn undo(input: &mut InputBox) -> String {
        input.handle_key(key::UNDO.to_key_event());
        input.buffer.value()
    }

    #[test]
    fn undo_takes_back_one_recall_at_a_time() {
        const DRAFT: &str = "draft";
        const EDITED: &str = "b, edited";
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        input.handle_paste(DRAFT);
        assert!(input.recall(2, &stored(&["a", "b", "c"])));
        input.handle_paste(", edited");
        input.history_up();
        for _ in 0..3 {
            input.history_down();
        }
        assert_eq!(input.buffer.value(), DRAFT);

        for expected in ["c", "b", "a", EDITED] {
            assert_eq!(undo(&mut input), expected);
        }
        input.history_down();
        assert_eq!(input.buffer.value(), "c", "the place comes back too");
        for expected in [EDITED, "b", DRAFT, ""] {
            assert_eq!(undo(&mut input), expected);
        }
        input.history_up();
        input.history_down();
        assert_eq!(input.buffer.value(), "", "and so does the draft");
    }

    #[test]
    fn undo_takes_back_what_was_attached_to_a_recall_and_then_the_recall() {
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        submit_text(&mut input, "older");
        input.attach_image(image("first"));
        input.history_up();
        input.attach_image(image("second"));
        assert_eq!(input.buffer.value(), "older [Image 1] [Image 2]");

        assert_eq!(undo(&mut input), "older [Image 1]");
        assert_eq!(input.pending_images(), [image("first")]);
        assert_eq!(undo(&mut input), "[Image 1]");
        assert_eq!(input.pending_images(), [image("first")]);
        assert!(input.recalled.is_none());
    }

    const SENT: [&str; 3] = ["a", "b", "c"];

    fn image(name: &str) -> ImageSource {
        ImageSource::new(ImageMediaType::Png, name.into())
    }

    /// An input with a draft of three undo steps, the last of them an image,
    /// and the cursor inside the text.
    fn drafted() -> InputBox {
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        input.handle_paste("typed");
        input.handle_paste(" draft");
        input.attach_image(image("draft"));
        input.buffer.set_cursor_byte_offset("typed draf".len());
        input
    }

    /// Checks for the draft of [`drafted`] as it was, but for {images}, which
    /// have their markers at the end.
    fn assert_drafted(input: &mut InputBox, images: &[ImageSource]) {
        let text = with_all_markers("typed draft".into(), images.len());
        assert_eq!(input.buffer.value(), text);
        assert_eq!(input.buffer.cursor_byte_offset(), "typed draf".len());
        assert_eq!(input.pending_images(), images);
        assert_eq!(undo(input), "typed draft");
        assert!(input.pending_images().is_empty());
        assert_eq!(undo(input), "typed");
        assert_eq!(undo(input), "");
        assert!(matches!(
            input.handle_key(key::UNDO.to_key_event()),
            InputAction::None
        ));
    }

    #[test]
    fn images_attached_to_a_recall_go_along_up_the_history() {
        let mut input = drafted();
        assert!(input.recall(3, &stored(&SENT)));
        assert!(input.pending_images().is_empty());
        input.attach_image(image("since"));
        input.history_up();
        assert_eq!(input.buffer.value(), "b [Image 1]");

        assert_eq!(undo(&mut input), "c [Image 1]");
        assert_eq!(input.pending_images(), [image("since")]);
        assert_eq!(undo(&mut input), "c");
        undo(&mut input);

        assert_drafted(&mut input, &[image("draft")]);
    }

    /// Where the steps of the recall are gone, the image attached to it goes
    /// along to the draft.
    #[test_case(|_| (), 1 ; "undone")]
    #[test_case(|i| { i.history_down(); undo(i); }, 1 ; "down_and_undone")]
    #[test_case(|i| { i.clear(); undo(i); }, 1 ; "cleared_and_undone")]
    #[test_case(|i| i.forget(3), 1 ; "deleted")]
    #[test_case(|i| i.buffer.forget_undo(), 2 ; "undo_steps_forgotten")]
    #[test_case(|i| for _ in 0..100 { i.history_up(); i.history_down(); }, 2 ; "more_recalls_than_undo_steps")]
    #[test_case(|i| i.with_parked(&mut ParkedInput::new(Submission::empty()), |_| ()), 1 ; "parked")]
    fn undo_goes_back_to_the_draft_after(step: fn(&mut InputBox), images: usize) {
        let mut input = drafted();
        assert!(input.recall(3, &stored(&SENT)));
        input.attach_image(image("since"));

        step(&mut input);
        while input.recalled.is_some() {
            let action = input.handle_key(key::UNDO.to_key_event());
            assert!(matches!(action, InputAction::PaletteSync(_)));
        }

        assert_drafted(&mut input, &[image("draft"), image("since")][..images]);
    }

    #[test]
    fn down_to_the_draft_brings_its_images_and_can_be_undone() {
        let mut input = drafted();
        assert!(input.recall(3, &stored(&SENT)));
        input.handle_paste(", edited");
        input.attach_image(image("since"));

        input.history_down();

        assert_eq!(input.buffer.value(), "typed draft [Image 1] [Image 2]");
        let images = [image("draft"), image("since")];
        assert_eq!(input.pending_images(), images);
        assert_eq!(undo(&mut input), "c, edited [Image 1]");
        assert_eq!(undo(&mut input), "c, edited");
        assert_eq!(undo(&mut input), "c");
        undo(&mut input);
        assert_drafted(&mut input, &images[..1]);
    }

    #[test]
    fn an_image_attached_to_a_prompt_stays_with_it_through_down_and_undo() {
        let mut input = drafted();
        assert!(input.recall(3, &stored(&SENT)));
        input.attach_image(image("for the prompt"));

        input.history_down();
        assert_eq!(undo(&mut input), "c [Image 1]");

        assert_eq!(input.pending_images(), [image("for the prompt")]);
        input.handle_paste("!");
        let sent = input.submit().unwrap();
        assert_eq!(sent.text, "c [Image 1]!");
        assert_eq!(sent.images, [image("for the prompt")]);
    }

    #[test]
    fn undo_stops_at_an_edited_recall_whose_older_steps_are_gone() {
        const EDITS: usize = 100;
        let mut input = drafted();
        assert!(input.recall(3, &stored(&SENT)));
        for n in 0..EDITS {
            input.handle_paste(&format!(" word{n}"));
        }
        while let InputAction::PaletteSync(_) = input.handle_key(key::UNDO.to_key_event()) {}

        let left = input.buffer.value();
        assert!(left.starts_with("c word0"), "{left:?}");
        input.history_down();
        assert_eq!(input.buffer.value(), "typed draft [Image 1]");
        assert_eq!(undo(&mut input), left);
    }

    /// A rewind brings back a prompt sent earlier. It replaces the text of the
    /// draft, and no image belongs to that text.
    #[test_case(replace_text ; "in_front")]
    #[test_case(|i, draft| {
        let mut parked = ParkedInput::new(Submission::empty());
        i.swap(&mut parked);
        i.with_parked(&mut parked, |i| replace_text(i, draft));
        i.swap(&mut parked);
    } ; "in_another_chat")]
    fn a_rewind_keeps_the_images_of_a_covered_draft(rewind: fn(&mut InputBox, String)) {
        const REWOUND: &str = "rewound";
        let mut input = drafted();
        assert!(input.recall(3, &stored(&SENT)));
        input.attach_image(image("since"));

        rewind(&mut input, REWOUND.into());

        let text = with_all_markers(REWOUND.into(), 2);
        assert_eq!(input.buffer.value(), text);
        assert_eq!(input.pending_images(), [image("draft"), image("since")]);
        assert_eq!(undo(&mut input), text);
    }

    /// What is typed is kept with the session, and a recalled prompt is not
    /// typed until it is edited.
    #[test]
    fn what_is_typed_is_the_draft_under_an_untouched_recall() {
        let mut input = drafted();
        assert!(input.recall(3, &stored(&SENT)));
        input.attach_image(image("since"));
        let mut other = ParkedInput::new(Submission::empty());
        let seen = |typed: Submission| (typed.text, typed.images);
        let draft = || {
            let images = vec![image("draft"), image("since")];
            ("typed draft [Image 1] [Image 2]".to_owned(), images)
        };

        assert_eq!(seen(input.typed()), draft());
        assert_eq!(input.draft_lines(), ["typed draft [Image 1]"]);
        input.swap(&mut other);
        assert_eq!(seen(other.typed()), draft());
        input.swap(&mut other);

        input.handle_paste("!");
        let edited = ("c [Image 1]!".into(), vec![image("since")]);
        assert_eq!(seen(input.typed()), edited);
    }

    /// A draft from another client replaces the recall and what it covers.
    #[test]
    fn a_replaced_input_is_no_recall() {
        const DRAFT: &str = "c";
        let mut input = drafted();
        assert!(input.recall(3, &stored(&SENT)));

        input.replace(Submission {
            text: DRAFT.into(),
            images: Vec::new(),
        });

        assert_eq!(input.typed().text, DRAFT);
        assert!(input.typed().images.is_empty());
    }

    #[test]
    fn a_draft_comes_back_without_its_selection() {
        let mut input = drafted();
        input.handle_key(shift(KeyCode::Home));
        assert!(input.buffer.has_selection());
        assert!(input.recall(3, &stored(&SENT)));

        undo(&mut input);

        assert!(!input.buffer.has_selection());
    }

    fn parked(text: &str) -> ParkedInput {
        ParkedInput::new(Submission {
            text: text.into(),
            images: Vec::new(),
        })
    }

    fn switch_chats_and_back(input: &mut InputBox) {
        let mut other = parked("other");
        input.swap(&mut other);
        input.swap(&mut other);
    }

    #[test_case(switch_chats_and_back ; "chat_switch")]
    #[test_case(|i| { i.history_up(); i.scroll_to_line(0); i.submit(); } ; "sent_recall")]
    fn the_cursor_is_on_screen_after(change: fn(&mut InputBox)) {
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        submit_text(&mut input, "sent");
        input.handle_paste(&"line\n".repeat(30));
        let _ = render_input(&mut input, 40, 6);
        let bottom = input.scroll_y();
        input.scroll_to_line(0);

        change(&mut input);

        let _ = render_input(&mut input, 40, 6);
        assert_eq!((input.scroll_y(), bottom > 0), (bottom, true));
    }

    #[test]
    fn a_chat_switch_forgets_the_column_the_arrows_kept() {
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        input.handle_paste("abcdef\nx\nabcdef");
        input.last_width = 40;
        input.handle_key(KeyEvent::from(KeyCode::Up));
        assert_eq!(input.buffer.x(), 1);

        switch_chats_and_back(&mut input);
        input.handle_key(KeyEvent::from(KeyCode::Up));

        assert_eq!((input.buffer.y(), input.buffer.x()), (0, 1));
    }

    #[test_case(false ; "listed")]
    #[test_case(true ; "deleted")]
    fn a_picked_prompt_is_sent_from_over_the_draft(deleted: bool) {
        let mut input = drafted();
        assert!(input.recall(2, &stored(&SENT)));
        input.attach_image(image("since"));
        if deleted {
            input.forget(2);
        }
        assert_eq!(input.typed().text, "typed draft [Image 1] [Image 2]");

        let sub = input.submit().unwrap();

        assert_eq!(sub.text, "b [Image 1]");
        assert_eq!(sub.images, [image("since")]);
        assert_drafted(&mut input, &[image("draft")]);
    }

    #[test]
    fn an_edited_recall_is_sent_in_place_of_the_draft() {
        let mut input = drafted();
        assert!(input.recall(3, &stored(&SENT)));
        input.handle_paste("!");
        assert_eq!(input.typed().text, "c!");

        assert_eq!(input.submit().unwrap().text, "c!");

        assert!(input.is_empty());
        assert_eq!(undo(&mut input), "");
        assert!(input.is_empty());
    }

    #[test]
    fn a_change_to_a_parked_input_leaves_the_one_in_front_in_place() {
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        input.handle_paste(&"line\n".repeat(30));
        let _ = render_input(&mut input, 40, 6);
        input.scroll_to_line(3);
        let mut parked = parked("sent");

        input.with_parked(&mut parked, InputBox::discard);

        assert_eq!(parked.typed().text, "");
        let _ = render_input(&mut input, 40, 6);
        assert_eq!(input.scroll_y(), 3);
    }

    /// The second listing has a prompt more and lacks the oldest one.
    #[test]
    fn undo_of_a_recall_finds_the_place_in_a_newer_listing() {
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        let listed = stored(&["a", "b", "c", "d"]);
        assert!(input.recall(2, &listed[..3]));
        assert!(input.recall(4, &listed[1..]));

        assert_eq!(undo(&mut input), "b");

        input.history_down();
        assert_eq!(input.buffer.value(), "c");
    }

    #[test]
    fn cursor_adds_extra_wrap_row_at_boundary() {
        let width: u16 = 12;
        let ew = effective_width(width as usize);

        let mut at_boundary = InputBox::new(InputHistory::default(), 20, false);
        type_text(&mut at_boundary, &"x".repeat(ew));

        let mut before_boundary = InputBox::new(InputHistory::default(), 20, false);
        type_text(&mut before_boundary, &"x".repeat(ew - 1));

        assert_eq!(
            at_boundary.height(width),
            before_boundary.height(width) + 1,
            "cursor at boundary should cause one extra visual line"
        );
    }

    fn render_input_with(
        input: &mut InputBox,
        width: u16,
        height: u16,
        streaming: bool,
        border_style: Style,
    ) -> ratatui::Terminal<ratatui::backend::TestBackend> {
        let backend = ratatui::backend::TestBackend::new(width, height);
        let mut terminal = ratatui::Terminal::new(backend).unwrap();
        terminal
            .draw(|frame| {
                let area = Rect::new(0, 0, width, height);
                input.view(
                    frame,
                    area,
                    if streaming {
                        Placeholder::Queue
                    } else {
                        Placeholder::Suggestion
                    },
                    border_style,
                    true,
                    None,
                    "",
                    None,
                );
            })
            .unwrap();
        terminal
    }

    fn render_input(
        input: &mut InputBox,
        width: u16,
        height: u16,
    ) -> ratatui::Terminal<ratatui::backend::TestBackend> {
        render_input_with(
            input,
            width,
            height,
            false,
            Style::new().fg(theme::current().mode_build),
        )
    }

    fn has_scrollbar_thumb(terminal: &ratatui::Terminal<ratatui::backend::TestBackend>) -> bool {
        let buf = terminal.backend().buffer();
        (0..buf.area.height).any(|y| {
            buf.cell((buf.area.width - 1, y))
                .is_some_and(|c| c.symbol() == SCROLLBAR_THUMB)
        })
    }

    #[test_case(20, true  ; "visible_when_content_overflows")]
    #[test_case(0,  false ; "hidden_when_content_fits")]
    fn scrollbar_visibility(extra_lines: usize, expect_visible: bool) {
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        for _ in 0..extra_lines {
            input.buffer.add_line();
        }
        let terminal = render_input(&mut input, 40, 20 + 2);
        assert_eq!(has_scrollbar_thumb(&terminal), expect_visible);
    }

    #[test_case(false; "wheel")]
    #[test_case(true; "absolute")]
    fn manual_viewport_survives_render_until_keyboard_navigation(absolute: bool) {
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        input.set_input(
            (0..30)
                .map(|i| format!("line {i:02}"))
                .collect::<Vec<_>>()
                .join("\n"),
        );
        input.buffer.move_to_end();
        let _ = render_input(&mut input, 40, 6);
        assert!(input.scroll_y() > 0);
        if absolute {
            input.scroll_to_line(0);
        } else {
            input.scroll(i32::MAX);
        }
        let terminal = render_input(&mut input, 40, 6);
        assert_eq!(input.scroll_y(), 0);
        assert!(rendered_row(&terminal, 1).contains("line 00"));
        input.scroll_to_line(u32::MAX);
        let _ = render_input(&mut input, 40, 10);
        assert_eq!(input.scroll_y(), input.max_scroll());
        input.scroll_to_line(0);
        input.handle_key(KeyEvent::new(KeyCode::Left, KeyModifiers::NONE));
        let _ = render_input(&mut input, 40, 6);
        assert!(input.scroll_y() > 0);
    }

    #[test]
    fn recall_shows_the_cursor_in_a_scrolled_input() {
        let text = "line\n".repeat(30);
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        input.set_input(text.clone());
        let _ = render_input(&mut input, 40, 6);
        input.scroll_to_line(0);

        assert!(input.recall(1, &stored(&[&text])));

        let _ = render_input(&mut input, 40, 6);
        assert!(input.scroll_y() > 0);
        assert_eq!(input.scroll_y(), input.max_scroll());
    }

    /// A row of chips stands above the text and takes one of its rows.
    #[test_case(false; "text")]
    #[test_case(true; "image")]
    fn scrolled_view_renders_visible_rows_and_clamps_before_render(with_image: bool) {
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        input.set_input("zero\none\ntwo\nthree\nfour\nfive".into());
        input.buffer.move_to_end();
        if with_image {
            input.attach_image(test_image());
        }
        let top = 1 + u16::from(with_image);
        let visible = 3 - usize::from(with_image);
        let shown = |terminal: &ratatui::Terminal<ratatui::backend::TestBackend>, rows: &[&str]| {
            for (row, text) in rows.iter().enumerate() {
                let found = rendered_row(terminal, row as u16 + top);
                assert!(found.contains(text), "{found:?} lacks {text:?}");
            }
        };
        let terminal = render_input(&mut input, 30, 5);
        shown(&terminal, &["three", "four", "five"][3 - visible..]);
        input.scroll_to_line(1);
        let terminal = render_input(&mut input, 30, 5);
        shown(&terminal, &["one", "two", "three"][..visible]);
        input.set_input("short\ntail".into());
        let terminal = render_input(&mut input, 30, 5);
        assert_eq!(input.scroll_y(), 0);
        assert!(rendered_row(&terminal, top).contains("short"));
    }

    #[test]
    fn caret_paints_with_the_theme_cursor_style() {
        let _guard = crate::theme::theme_test_guard();
        let previous = crate::theme::cursor_focused();
        crate::theme::set_cursor_focused(true);
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        type_text(&mut input, "abc");
        input.buffer.set_cursor(0, 1);
        let terminal = render_input(&mut input, 20, 4);
        crate::theme::set_cursor_focused(previous);

        let t = theme::current();
        assert_eq!(t.cursor.fg, Some(t.background));
        assert_eq!(t.cursor.bg, Some(t.foreground));
        assert!(!t.cursor.add_modifier.contains(Modifier::REVERSED));
        let cell = terminal.backend().buffer().cell((3, 1)).unwrap();
        assert_eq!(cell.symbol(), "b");
        assert_eq!(cell.fg, t.background);
        assert_eq!(cell.bg, t.foreground);
        assert!(!cell.modifier.contains(Modifier::REVERSED));
    }

    #[test]
    fn caret_recolors_when_terminal_focus_is_lost() {
        let _guard = crate::theme::theme_test_guard();
        let previous = crate::theme::cursor_focused();
        crate::theme::set_cursor_focused(false);
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        type_text(&mut input, "abc");
        input.buffer.set_cursor(0, 1);
        let terminal = render_input(&mut input, 20, 4);
        crate::theme::set_cursor_focused(previous);

        let t = theme::current();
        assert_eq!(t.cursor_unfocused, t.cursor);
        let cell = terminal.backend().buffer().cell((3, 1)).unwrap();
        assert_eq!(cell.symbol(), "b");
        assert_eq!(cell.fg, t.cursor_unfocused.fg.unwrap_or(t.foreground));
        assert_eq!(cell.bg, t.cursor_unfocused.bg.unwrap_or(Color::Reset));
    }

    #[test]
    fn newline_only_buffer_renders_without_placeholder() {
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        input.set_input("\n\n".into());
        input.buffer.move_to_end();
        let terminal = render_input(&mut input, 30, 6);
        assert!(!rendered_row(&terminal, 1).contains("Ask makima"));
        let cursor = terminal.backend().buffer().cell((2, 3)).unwrap();
        let t = theme::current();
        assert_eq!(cursor.fg, t.cursor.fg.unwrap_or(t.foreground));
        assert_eq!(cursor.bg, t.cursor.bg.unwrap_or(Color::Reset));
    }

    #[test]
    fn scroll_clamped_on_content_shrink() {
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        for _ in 0..20 {
            input.buffer.add_line();
        }
        let area_height = 5_u16;
        let _ = render_input(&mut input, 40, area_height);
        let scroll_before = input.scroll_y;
        assert!(scroll_before > 0);

        input.buffer = TextBuffer::new("short".into());
        let _ = render_input(&mut input, 40, area_height);
        assert_eq!(input.scroll_y, 0);
    }

    #[test_case("●\\", true  ; "after_multibyte")]
    #[test_case("●", false   ; "inside_multibyte_would_be_false")]
    fn char_before_cursor_backslash(input: &str, expected: bool) {
        let mut input_box = InputBox::new(InputHistory::default(), 20, false);
        type_text(&mut input_box, input);
        assert_eq!(input_box.char_before_cursor_is_backslash(), expected);
    }

    fn rendered_row(
        terminal: &ratatui::Terminal<ratatui::backend::TestBackend>,
        row: u16,
    ) -> String {
        let buf = terminal.backend().buffer();
        (0..buf.area.width)
            .map(|col| buf.cell((col, row)).unwrap().symbol().to_string())
            .collect::<String>()
            .trim_end()
            .to_string()
    }

    #[test]
    fn prefix_on_single_line() {
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        type_text(&mut input, "hello");
        let terminal = render_input(&mut input, 20, 4);
        let row = rendered_row(&terminal, 1);
        assert!(row.starts_with(CHEVRON), "row: {row:?}");
        assert!(row.contains("hello"));
    }

    #[test]
    fn prefix_on_multiline() {
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        type_text(&mut input, "aaa");
        input.buffer.add_line();
        type_text(&mut input, "bbb");
        let terminal = render_input(&mut input, 20, 5);
        let row0 = rendered_row(&terminal, 1);
        let row1 = rendered_row(&terminal, 2);
        assert!(row0.starts_with(CHEVRON), "row0: {row0:?}");
        assert!(row1.starts_with(NEWLINE_PAD), "row1: {row1:?}");
    }

    #[test]
    fn wrapped_line_gets_no_padding() {
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        let ew = effective_width(14);
        type_text(&mut input, &"x".repeat(ew + 3));
        let terminal = render_input(&mut input, 14, 5);
        let row0 = rendered_row(&terminal, 1);
        let row1 = rendered_row(&terminal, 2);
        assert!(row0.starts_with(CHEVRON), "row0: {row0:?}");
        assert!(
            !row1.starts_with(CHEVRON) && !row1.starts_with(NEWLINE_PAD),
            "wrapped row should have no padding: {row1:?}"
        );
        assert!(
            row1.starts_with("x"),
            "wrapped row should start with content: {row1:?}"
        );
    }

    #[test]
    fn copy_text_includes_prefix() {
        let input = InputBox::new(InputHistory::default(), 20, false);
        assert_eq!(input.copy_text(), CHEVRON);

        let mut input = InputBox::new(InputHistory::default(), 20, false);
        type_text(&mut input, "line1");
        input.buffer.add_line();
        type_text(&mut input, "line2");
        assert_eq!(input.copy_text(), "❯ line1\n  line2");
    }

    #[test_case(false, "/cd [path]" ; "cursor_at_end")]
    #[test_case(true, "/cd" ; "cursor_inside")]
    fn ghost_follows_the_cursor_at_end(move_left: bool, expected: &str) {
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        input.set_input("/cd".into());
        input.buffer.move_end();
        if move_left {
            input.buffer.move_left();
        }
        let backend = ratatui::backend::TestBackend::new(40, 4);
        let mut terminal = ratatui::Terminal::new(backend).unwrap();
        terminal
            .draw(|frame| {
                input.view(
                    frame,
                    Rect::new(0, 0, 40, 4),
                    Placeholder::Blank,
                    Style::new(),
                    true,
                    None,
                    "",
                    Some(" [path]"),
                );
            })
            .unwrap();
        let row = rendered_row(&terminal, 1);
        assert_eq!(row.trim_start_matches(CHEVRON).trim(), expected);
    }

    #[test]
    fn placeholder_has_prefix() {
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        let terminal = render_input(&mut input, 40, 4);
        let row = rendered_row(&terminal, 1);
        assert!(row.starts_with(CHEVRON), "placeholder row: {row:?}");
    }

    fn test_image() -> ImageSource {
        use makima_providers::ImageMediaType;
        use std::sync::Arc;
        ImageSource::new(ImageMediaType::Png, Arc::from("dGVzdA=="))
    }

    #[test]
    fn submit_with_images() {
        let mut input = InputBox::new(InputHistory::default(), 20, false);

        input.attach_image(test_image());
        let sub = input.submit().unwrap();
        assert_eq!(sub.text, "[Image 1]");
        assert_eq!(sub.images.len(), 1);
        assert!(input.submit().is_none(), "images cleared after submit");

        type_text(&mut input, "describe this");
        input.attach_image(test_image());
        let sub = input.submit().unwrap();
        assert_eq!(sub.text, "describe this [Image 1]");
        assert_eq!(sub.images.len(), 1);
    }

    #[test]
    fn height_accounts_for_pending_images() {
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        let base_height = input.height(TEST_WIDTH);
        input.attach_image(test_image());
        assert_eq!(input.height(TEST_WIDTH), base_height + 1);
    }

    #[test_case("read", "src/main.rs", " src/main.rs" ; "leading_after_ascii")]
    #[test_case("打开", "src/main.rs", " src/main.rs" ; "leading_after_unicode")]
    #[test_case("", "src/main.rs", "src/main.rs" ; "no_leading_at_start")]
    #[test_case("read ", "src/main.rs", "src/main.rs" ; "no_leading_after_space")]
    #[test_case("--file=", "src/main.rs", "src/main.rs" ; "no_leading_after_equals")]
    #[test_case("/", "src/main.rs", "src/main.rs" ; "no_leading_after_slash")]
    #[test_case("\"", "src/main.rs", "src/main.rs" ; "no_leading_after_quote")]
    #[test_case("'", "src/main.rs", "src/main.rs" ; "no_leading_after_squote")]
    #[test_case("foo_", "src/main.rs", " src/main.rs" ; "leading_after_underscore")]
    #[test_case("$(cmd)", "src/main.rs", " src/main.rs" ; "leading_after_closing_paren")]
    #[test_case("arr[0]", "src/main.rs", " src/main.rs" ; "leading_after_closing_bracket")]
    fn paste_with_spaces_leading(before: &str, paste: &str, expected_suffix: &str) {
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        type_text(&mut input, before);
        input.handle_paste_with_spaces(paste);
        assert_eq!(input.buffer.value(), format!("{before}{expected_suffix}"));
    }

    #[test_case("file", 0, "/tmp/foo", "/tmp/foo file" ; "trailing_before_ascii")]
    #[test_case("を読む", 0, "/tmp/foo", "/tmp/foo を読む" ; "trailing_before_unicode")]
    #[test_case("foobar", 3, "src/main.rs", "foo src/main.rs bar" ; "both_sides_mid_word")]
    #[test_case("in  between", 3, "file.rs", "in file.rs between" ; "neither_side_between_spaces")]
    #[test_case("read ''", 6, "src/main.rs", "read 'src/main.rs'" ; "neither_side_between_quotes")]
    #[test_case("", 0, "file.rs", "file.rs" ; "empty_line")]
    #[test_case("read", 4, " file.rs", "read file.rs" ; "text_has_leading_space")]
    #[test_case("file", 0, "src/main.rs ", "src/main.rs file" ; "text_has_trailing_space")]
    #[test_case("read", 4, "file.rs", "read file.rs" ; "cursor_at_end_no_trailing")]
    #[test_case("first\nread", 10, "file.rs", "first\nread file.rs" ; "multiline_buffer_cursor_on_second_line")]
    #[test_case("[x]", 0, "/tmp/foo", "/tmp/foo[x]" ; "no_trailing_before_a_bracket")]
    fn paste_with_spaces_at_cursor(before: &str, cursor_at: usize, paste: &str, expected: &str) {
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        input.handle_paste(before);
        let back = before.chars().count() - cursor_at;
        for _ in 0..back {
            input.buffer.move_left();
        }
        input.handle_paste_with_spaces(paste);
        assert_eq!(input.buffer.value(), expected);
    }

    // ew = area.width - PREFIX_WIDTH (2); with width 10, row_width is 8.
    fn area(width: u16) -> Rect {
        Rect::new(0, 0, width, 10)
    }

    fn single_line(text: &str) -> InputBox {
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        type_text(&mut input, text);
        input
    }

    /// `ab [Image 1] cd`, the marker at chars 3 to 12.
    fn text_with_a_marker() -> InputBox {
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        input.set_input("ab ".into());
        input.buffer.move_to_end();
        input.attach_image(image("first"));
        type_text(&mut input, " cd");
        input
    }

    #[test_case(PREFIX_WIDTH + 5, 3 ; "near_its_start")]
    #[test_case(PREFIX_WIDTH + 10, 12 ; "near_its_end")]
    fn a_click_inside_a_marker_lands_at_its_nearer_end(col: u16, expected: usize) {
        let mut input = text_with_a_marker();
        input.handle_click(area(40), 0, col, true);
        assert_eq!(input.buffer.x(), expected);
    }

    #[test_case(5, "ab [Image 2] [Image 1] cd" ; "inside_a_marker")]
    #[test_case(3, "ab [Image 2] [Image 1] cd" ; "right_before_a_marker")]
    fn an_image_pasted_at_a_marker_goes_beside_it(x: usize, expected: &str) {
        let mut input = text_with_a_marker();
        input.buffer.set_cursor(0, x);
        input.attach_image(image("second"));
        assert_eq!(input.buffer.value(), expected);
        assert_eq!(input.pending_images().len(), 2);
    }

    /// At width 20 the rows are `aaaaaaaa [Image 1]` and ` and more text ok`.
    fn a_marker_that_ends_a_row() -> InputBox {
        const TEXT: &str = "aaaaaaaa [Image 1] and more text ok";
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        input.buffer = TextBuffer::with_images(TEXT.into(), vec![image("first")]);
        input.buffer.move_to_end();
        render_input(&mut input, 20, 6);
        input
    }

    #[test]
    fn up_goes_past_a_marker_that_ends_a_row() {
        let mut input = a_marker_that_ends_a_row();
        assert!(input.move_row(false));
        assert_eq!(input.buffer.x(), "aaaaaaaa ".len());
        assert!(!input.move_row(false), "the first row is reached");
    }

    /// At width 10 the marker is cut: `[Image 1` and `] cdefgh`.
    #[test]
    fn up_leaves_a_marker_wider_than_its_row() {
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        input.buffer = TextBuffer::with_images("[Image 1] cdefgh".into(), vec![image("first")]);
        input.buffer.set_cursor(0, 15);
        render_input(&mut input, 10, 6);
        assert!(input.move_row(false));
        assert_eq!(input.buffer.x(), 0);
        assert!(!input.move_row(false), "the first row is reached");
    }

    #[test]
    fn a_click_on_a_marker_that_ends_a_row_stays_on_the_row() {
        let mut input = a_marker_that_ends_a_row();
        input.handle_click(area(20), 0, PREFIX_WIDTH + 16, true);
        assert_eq!((input.buffer.y(), input.buffer.x()), (0, "aaaaaaaa ".len()));
    }

    #[test]
    fn a_copy_keeps_the_space_before_a_marker_that_wrapped() {
        let input = a_marker_that_ends_a_row();
        let breaks = input.line_breaks(20);
        assert!(!breaks.needs_space(1), "the row wraps after a letter");
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        let text = "a prompt that is [Image 1]";
        input.buffer = TextBuffer::with_images(text.into(), vec![image("first")]);
        let breaks = input.line_breaks(20);
        assert!(breaks.needs_space(1));
    }

    #[test_case(Selected::Backwards ; "selected_backwards")]
    #[test_case(Selected::Forwards ; "selected_forwards")]
    fn an_image_pasted_over_a_selected_marker_takes_its_place(selected: Selected) {
        let mut input = text_with_a_marker();
        let (from, to) = match selected {
            Selected::Backwards => (12, 3),
            Selected::Forwards => (3, 12),
        };
        input.buffer.set_cursor(0, from);
        input.buffer.set_cursor_extending(0, to);
        input.attach_image(image("second"));
        assert_eq!(input.buffer.value(), "ab [Image 1] cd");
        assert_eq!(input.pending_images(), [image("second")]);
    }

    enum Selected {
        Backwards,
        Forwards,
    }

    #[test]
    fn a_marker_wraps_as_one_word() {
        const WIDTH: u16 = 30;
        const HEIGHT: u16 = 6;
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        input.set_input("a prompt that is long ".into());
        input.buffer.move_to_end();
        input.attach_image(image("first"));
        let terminal = render_input(&mut input, WIDTH, HEIGHT);
        let rows: Vec<String> = (0..HEIGHT)
            .map(|row| rendered_row(&terminal, row))
            .collect();
        assert!(
            rows.iter().any(|row| row.contains("[Image 1]")),
            "rows: {rows:?}"
        );
    }

    #[test_case("abc", (0, 0) => Some((0, 0)); "click in chevron prefix of first row")]
    #[test_case("abc", (0, 1) => Some((0, 0)); "click on trailing part of prefix")]
    #[test_case("abc", (0, 2) => Some((0, 0)); "click on first text column")]
    #[test_case("abc", (0, 9) => Some((0, 3)); "click past end of line clamps to line end")]
    #[test_case("abc", (1, 0) => None; "click below content returns None")]
    fn click_position_prefix_and_clamp(
        text: &str,
        (row, col): (u16, u16),
    ) -> Option<(usize, usize)> {
        single_line(text).click_position(area(10), row, col, true)
    }

    #[test_case((1, 0) => Some((1, 0)); "second line col 0 is its start")]
    #[test_case((1, 1) => Some((1, 0)); "second line prefix occupies its first two cols")]
    #[test_case((1, 3) => Some((1, 1)); "second line text starts after the prefix")]
    #[test_case((1, 4) => Some((1, 2)); "second line maps last column")]
    fn click_position_second_line_prefix((row, col): (u16, u16)) -> Option<(usize, usize)> {
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        type_text(&mut input, "abc");
        input.buffer.add_line();
        type_text(&mut input, "def");
        input.click_position(area(10), row, col, true)
    }

    #[test_case((1, 0) => Some((0, 8)); "continuation row first col maps to wrapped chunk start")]
    #[test_case((1, 1) => Some((0, 9)); "continuation row has no prefix offset")]
    fn click_position_wrapped_line_has_no_prefix((row, col): (u16, u16)) -> Option<(usize, usize)> {
        // width 10 -> ew 8 -> "abcdefghij" wraps as [0,8) then [8,10).
        single_line("abcdefghij").click_position(area(10), row, col, true)
    }

    #[test_case((0, 4) => Some((0, 1)); "early wrapped row blank cell stays on row")]
    #[test_case((1, 0) => Some((0, 2)); "continuation begins at wide character")]
    #[test_case((1, 4) => Some((0, 3)); "last row allows line end")]
    fn click_position_wide_character_early_wrap((row, col): (u16, u16)) -> Option<(usize, usize)> {
        single_line("ab界").click_position(area(5), row, col, true)
    }

    #[test_case(true, (1, 2) => Some((0, 8)); "focused full cursor line gets an extra row")]
    #[test_case(false, (1, 2) => Some((1, 0)); "unfocused full cursor line has no extra row")]
    fn click_position_cursor_extra_row(
        focused: bool,
        (row, col): (u16, u16),
    ) -> Option<(usize, usize)> {
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        type_text(&mut input, "abcdefgh");
        input.buffer.add_line();
        type_text(&mut input, "xy");
        input.buffer.set_cursor(0, 8);
        input.click_position(area(10), row, col, focused)
    }

    /// At width 10 the middle line wraps as `abcdefgh`, `ijklmnop`, `qrst`, so
    /// the rows are `top`, those three, then the last line.
    const WRAPPED_MIDDLE: &str = "top\nabcdefghijklmnopqrst\n界nd";
    const WRAPPED_WIDTH: u16 = 10;
    /// The row of `ijklmnop`, the middle of the wrapped line.
    const WRAPPED_SCROLL: u32 = 2;

    /// Renders {WRAPPED_MIDDLE} once so the scroll range is known, then scrolls
    /// into the middle of the wrapped line.
    fn scrolled_into_wrap(
        input: &mut InputBox,
        height: u16,
    ) -> ratatui::Terminal<ratatui::backend::TestBackend> {
        render_input(input, WRAPPED_WIDTH, height);
        input.scroll_to_line(WRAPPED_SCROLL);
        render_input(input, WRAPPED_WIDTH, height)
    }

    fn wrapped_middle() -> InputBox {
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        input.set_input(WRAPPED_MIDDLE.into());
        input
    }

    #[test]
    fn scrolled_view_starts_mid_wrapped_line() {
        let mut input = wrapped_middle();
        let terminal = scrolled_into_wrap(&mut input, 5);

        assert_eq!(input.scroll_y(), WRAPPED_SCROLL);
        assert!(rendered_row(&terminal, 1).starts_with("ijklmnop"));
        assert!(rendered_row(&terminal, 2).starts_with("qrst"));
        let wide = terminal.backend().buffer().cell((PREFIX_WIDTH, 3)).unwrap();
        assert_eq!(wide.symbol(), "界");
        assert!(rendered_row(&terminal, 3).contains(" nd"));
    }

    #[test]
    fn selection_paints_across_wrapped_rows_and_lines() {
        let mut input = wrapped_middle();
        input.buffer.set_cursor(1, 10);
        input.buffer.set_cursor_extending(2, 1);
        let terminal = scrolled_into_wrap(&mut input, 5);

        let selected = theme::current()
            .item_selected
            .bg
            .expect("themes give the selection a background");
        let painted = |row: u16| -> Vec<u16> {
            let buf = terminal.backend().buffer();
            (0..WRAPPED_WIDTH - 1)
                .filter(|&col| buf.cell((col, row)).unwrap().bg == selected)
                .collect()
        };
        assert_eq!(painted(1), (2..8).collect::<Vec<_>>(), "k to p");
        assert_eq!(painted(2), (0..4).collect::<Vec<_>>(), "all of qrst");
        // A wide char lives in its first cell; the terminal paints it across
        // both.
        assert_eq!(painted(3), vec![PREFIX_WIDTH], "界 and not the n after it");
        assert_eq!(
            input.buffer.selected_text().as_deref(),
            Some("klmnopqrst\n界")
        );
    }

    #[test_case((0, 0) => Some((1, 8)); "continuation row starts at col 0")]
    #[test_case((0, 3) => Some((1, 11)); "continuation row has no prefix")]
    #[test_case((0, 9) => Some((1, 15)); "past a wrapped row stays on it")]
    #[test_case((1, 1) => Some((1, 17)); "last row of the line")]
    #[test_case((1, 9) => Some((1, 20)); "past the last row reaches line end")]
    #[test_case((2, 4) => Some((2, 1)); "line below after a wide char")]
    fn click_position_in_scrolled_wrapped_rows((row, col): (u16, u16)) -> Option<(usize, usize)> {
        let mut input = wrapped_middle();
        scrolled_into_wrap(&mut input, 5);
        input.click_position(area(WRAPPED_WIDTH), row, col, true)
    }

    #[test]
    fn paste_replaces_selection() {
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        type_text(&mut input, "hello world");
        input.buffer.set_cursor(0, 6);
        input.handle_key(shift(KeyCode::End));

        input.handle_paste("there\nfriend");

        assert_eq!(input.buffer.value(), "hello there\nfriend");
        assert_eq!((input.buffer.y(), input.buffer.x()), (1, 6));
        assert!(!input.buffer.has_selection());
        let terminal = render_input(&mut input, 30, 5);
        assert!(rendered_row(&terminal, 1).contains("hello there"));
        assert!(rendered_row(&terminal, 2).contains("friend"));
    }

    /// The caret's extra row past a full line only exists while the input is
    /// focused, and the height follows it.
    #[test]
    fn height_drops_the_cursor_row_when_unfocused() {
        let width: u16 = 12;
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        type_text(&mut input, &"x".repeat(effective_width(width as usize)));
        let focused = input.height(width);

        input.last_focused = false;

        assert_eq!(input.height(width), focused - 1);
    }

    const AT_KNOWN_STYLE: Style = Style::new().fg(Color::Cyan);
    const AT_UNKNOWN_STYLE: Style = Style::new().fg(Color::Red);

    fn labels_for<'a>(names: &'a [&'a str]) -> HashSet<&'a str> {
        names.iter().copied().collect()
    }

    fn exists(cwd: &str, path: &str) -> bool {
        LuaPort::disconnected_for_test().files_exist(cwd, vec![path.to_owned()]) == Ok(vec![true])
    }

    #[test]
    fn at_token_spans_none_when_no_tokens() {
        let labels = labels_for(&["skill:committing"]);
        for line in ["hello world", "foo@bar", "@skill:"] {
            assert!(
                at_token_spans(line, |_| false, &labels, AT_KNOWN_STYLE, AT_UNKNOWN_STYLE)
                    .is_none(),
                "{line}"
            );
        }
    }

    #[test]
    fn at_token_spans_styles_known_vs_unknown() {
        let labels = labels_for(&["skill:committing"]);
        let spans = at_token_spans(
            "use @skill:committing and @model:foo",
            |_| false,
            &labels,
            AT_KNOWN_STYLE,
            AT_UNKNOWN_STYLE,
        )
        .unwrap();
        assert_eq!(spans.len(), 4);
        assert_eq!(spans[0].content, "use ");
        assert_eq!(spans[0].style, Style::default());
        assert_eq!(spans[1].content, "@skill:committing");
        assert_eq!(spans[1].style, AT_KNOWN_STYLE);
        assert_eq!(spans[2].content, " and ");
        assert_eq!(spans[2].style, Style::default());
        assert_eq!(spans[3].content, "@model:foo");
        assert_eq!(spans[3].style, AT_UNKNOWN_STYLE);
    }

    #[test]
    fn at_token_spans_no_leading_gap_when_token_first() {
        let labels = labels_for(&["skill:committing"]);
        let spans = at_token_spans(
            "@skill:committing now",
            |_| false,
            &labels,
            AT_KNOWN_STYLE,
            AT_UNKNOWN_STYLE,
        )
        .unwrap();
        assert_eq!(spans.len(), 2);
        assert_eq!(spans[0].content, "@skill:committing");
        assert_eq!(spans[0].style, AT_KNOWN_STYLE);
        assert_eq!(spans[1].content, " now");
    }

    #[test]
    fn at_token_spans_matches_lowercased_prefix() {
        let labels = labels_for(&["skill:committing"]);
        let spans = at_token_spans(
            "@SKILL:committing",
            |_| false,
            &labels,
            AT_KNOWN_STYLE,
            AT_UNKNOWN_STYLE,
        )
        .unwrap();
        assert_eq!(spans.len(), 1);
        assert_eq!(spans[0].content, "@SKILL:committing");
        assert_eq!(spans[0].style, AT_KNOWN_STYLE);
    }

    #[test]
    fn at_token_spans_file_ref_by_existence() {
        let tmp = tempfile::tempdir().unwrap();
        let probe = tmp.path().join("probe.txt");
        std::fs::write(&probe, b"x").unwrap();
        let labels = labels_for(&[]);
        let cwd = tmp.path().to_str().unwrap();
        let line = format!("read @{} and @nope/missing.rs", probe.display());
        let spans = at_token_spans(
            &line,
            |path| exists(cwd, path),
            &labels,
            AT_KNOWN_STYLE,
            AT_UNKNOWN_STYLE,
        )
        .unwrap();
        assert_eq!(spans.len(), 4);
        assert_eq!(spans[1].content, format!("@{}", probe.display()));
        assert_eq!(spans[1].style, AT_KNOWN_STYLE);
        assert_eq!(spans[3].content, "@nope/missing.rs");
        assert_eq!(spans[3].style, AT_UNKNOWN_STYLE);
    }

    #[test]
    fn at_token_spans_cover_quotes_but_exclude_punctuation() {
        let labels = labels_for(&["skill:release review"]);
        let spans = at_token_spans(
            "use @skill:\"release review\", next",
            |_| false,
            &labels,
            AT_KNOWN_STYLE,
            AT_UNKNOWN_STYLE,
        )
        .unwrap();
        assert_eq!(spans.len(), 3);
        assert_eq!(spans[0].content, "use ");
        assert_eq!(spans[1].content, "@skill:\"release review\"");
        assert_eq!(spans[1].style, AT_KNOWN_STYLE);
        assert_eq!(spans[2].content, ", next");
        assert_eq!(spans[2].style, Style::default());
    }

    #[test]
    fn at_token_spans_resolve_quoted_file_value() {
        let tmp = tempfile::tempdir().unwrap();
        std::fs::write(tmp.path().join("release notes.md"), b"x").unwrap();
        let cwd = tmp.path().to_str().unwrap();
        let labels = labels_for(&[]);
        let spans = at_token_spans(
            "read @\"release notes.md\".",
            |path| exists(cwd, path),
            &labels,
            AT_KNOWN_STYLE,
            AT_UNKNOWN_STYLE,
        )
        .unwrap();
        assert_eq!(spans.len(), 3);
        assert_eq!(spans[1].content, "@\"release notes.md\"");
        assert_eq!(spans[1].style, AT_KNOWN_STYLE);
        assert_eq!(spans[2].content, ".");
        assert_eq!(spans[2].style, Style::default());
    }

    #[test]
    fn at_token_spans_exclude_unquoted_sentence_punctuation() {
        let labels = labels_for(&["skill:committing"]);
        let spans = at_token_spans(
            "use @skill:committing, next",
            |_| false,
            &labels,
            AT_KNOWN_STYLE,
            AT_UNKNOWN_STYLE,
        )
        .unwrap();
        assert_eq!(spans.len(), 3);
        assert_eq!(spans[1].content, "@skill:committing");
        assert_eq!(spans[1].style, AT_KNOWN_STYLE);
        assert_eq!(spans[2].content, ", next");
    }

    #[test]
    fn merge_styled_spans_cases() {
        let base = vec![Span::styled("ab", Style::default())];
        let at = vec![Span::styled("ab", AT_KNOWN_STYLE)];
        assert!(merge_styled_spans(None, None).is_none());
        assert_eq!(merge_styled_spans(Some(&base), None), Some(base.clone()));
        assert_eq!(merge_styled_spans(None, Some(&at)), Some(at.clone()));
        assert_eq!(merge_styled_spans(Some(&base), Some(&at)), Some(at.clone()));
    }

    #[test]
    fn overlay_styled_spans_at_wins_where_covered() {
        let base = vec![Span::styled("hello @skill:x now", AT_UNKNOWN_STYLE)];
        let at = vec![
            Span::raw("hello "),
            Span::styled("@skill:x", AT_KNOWN_STYLE),
            Span::raw(" now"),
        ];
        assert_eq!(
            overlay_styled_spans(&base, &at),
            vec![
                Span::styled("hello ", AT_UNKNOWN_STYLE),
                Span::styled("@skill:x", AT_KNOWN_STYLE),
                Span::styled(" now", AT_UNKNOWN_STYLE),
            ]
        );
    }

    #[test]
    fn overlay_styled_spans_splits_base_at_boundaries() {
        let base = vec![
            Span::styled("abcd", AT_UNKNOWN_STYLE),
            Span::styled("efgh", AT_UNKNOWN_STYLE),
        ];
        let at = vec![
            Span::raw("ab"),
            Span::styled("cdef", AT_KNOWN_STYLE),
            Span::raw("gh"),
        ];
        assert_eq!(
            overlay_styled_spans(&base, &at),
            vec![
                Span::styled("ab", AT_UNKNOWN_STYLE),
                Span::styled("cd", AT_KNOWN_STYLE),
                Span::styled("ef", AT_KNOWN_STYLE),
                Span::styled("gh", AT_UNKNOWN_STYLE),
            ]
        );
    }

    fn png(width: u32, height: u32) -> ImageSource {
        use base64::Engine;
        use base64::engine::general_purpose::STANDARD;
        let mut bytes = std::io::Cursor::new(Vec::new());
        image::DynamicImage::new_rgba8(width, height)
            .write_to(&mut bytes, image::ImageFormat::Png)
            .unwrap();
        let data = STANDARD.encode(bytes.get_ref());
        ImageSource::new(ImageMediaType::Png, data.into())
    }

    fn pasted(source: ImageSource, name: &str) -> Pasted {
        Pasted {
            source,
            name: name.into(),
            replaces: None,
        }
    }

    fn alt(code: KeyCode) -> KeyEvent {
        KeyEvent::new(code, KeyModifiers::ALT)
    }

    #[test]
    fn attaching_puts_the_marker_at_the_cursor() {
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        input.set_input("lookhere".into());
        input.buffer.set_cursor(0, 4);
        input.attach_image(image("shot"));
        assert_eq!(input.buffer.value(), "look [Image 1] here");
        input.buffer.move_to_end();
        input.attach_image(image("second"));
        assert_eq!(input.buffer.value(), "look [Image 1] here [Image 2]");
        assert_eq!(input.typed().images, [image("shot"), image("second")]);
    }

    #[test]
    fn chips_stand_above_the_text_in_place_of_a_count() {
        use base64::Engine;
        use base64::engine::general_purpose::STANDARD;
        const WIDTH: u16 = 60;
        let source = png(4, 6);
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        assert!(input.attach_pasted(pasted(source.clone(), "shot.png")));
        assert_eq!(input.height(WIDTH), 4, "the chip, the text and the borders");

        let terminal = render_input(&mut input, WIDTH, 4);

        let bytes = STANDARD.decode(source.data.as_bytes()).unwrap().len();
        let label = format!(
            "[1 shot.png 4×6 {} ",
            crate::size::format_size(bytes as u64)
        );
        assert_eq!(rendered_row(&terminal, 1), format!("{label}×]"));
        assert_eq!(rendered_row(&terminal, 2), format!("{CHEVRON}[Image 1]"));
        let hits = input.image_hits();
        let remove = hits
            .iter()
            .find(|hit| hit.target == ClickTarget::PromptImageRemove(0));
        let remove = remove.expect("the × takes a click");
        assert_eq!(
            (remove.rect.x, remove.rect.y),
            (label.chars().count() as u16, 1)
        );
        let open = hits
            .iter()
            .find(|hit| hit.target == ClickTarget::PromptImage(0));
        assert_eq!(open.map(|hit| hit.rect.x), Some(0));
    }

    #[test]
    fn what_is_read_from_the_web_spins_among_the_chips() {
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        input.set_loading(vec!["shot.png".into()]);
        let terminal = render_input(&mut input, 40, 4);
        let row = rendered_row(&terminal, 1);
        assert!(
            row.starts_with('[') && row.ends_with(" shot.png]"),
            "{row:?}"
        );
        assert!(input.image_hits().is_empty(), "nothing to open yet");
    }

    #[test]
    fn alt_arrows_at_the_end_go_over_the_images_and_delete_takes_one() {
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        input.set_input("see".into());
        input.buffer.move_to_end();
        input.attach_image(image("first"));
        input.attach_image(image("second"));
        let steps = [
            (KeyCode::Left, Some(1)),
            (KeyCode::Left, Some(0)),
            (KeyCode::Left, Some(0)),
            (KeyCode::Right, Some(1)),
            (KeyCode::Right, None),
            (KeyCode::Left, Some(1)),
        ];
        for (code, focus) in steps {
            input.handle_key(alt(code));
            assert_eq!(input.focused_image(), focus, "{code:?}");
        }
        input.handle_key(KeyEvent::new(KeyCode::Delete, KeyModifiers::NONE));
        assert_eq!(input.buffer.value(), "see [Image 1]");
        assert_eq!(input.pending_images(), [image("first")]);
        assert_eq!(input.focused_image(), None);
    }

    #[test]
    fn alt_arrows_in_the_text_move_by_words() {
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        input.attach_image(image("first"));
        input.buffer.set_cursor(0, 0);
        input.handle_key(alt(KeyCode::Right));
        assert_eq!(input.focused_image(), None);
        assert_eq!(input.buffer.x(), "[Image 1]".len());
    }

    #[test]
    fn images_alone_go_with_the_prompt_of_the_history() {
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        submit_text(&mut input, "older");
        submit_text(&mut input, "newer");
        input.attach_image(image("shot"));
        input.history_up();
        assert_eq!(input.buffer.value(), "newer [Image 1]");
        input.history_up();
        assert_eq!(input.buffer.value(), "older [Image 1]");
        assert_eq!(input.pending_images(), [image("shot")]);
        let typed = input.typed();
        assert_eq!(
            (typed.text.as_str(), typed.images),
            ("[Image 1]", vec![image("shot")])
        );
        input.history_down();
        input.history_down();
        assert_eq!(input.buffer.value(), "[Image 1]");
        assert_eq!(input.pending_images(), [image("shot")]);
    }

    #[test]
    fn a_draft_with_text_keeps_its_images_under_the_history() {
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        submit_text(&mut input, "older");
        input.set_input("mine".into());
        input.buffer.move_to_end();
        input.attach_image(image("shot"));
        input.history_up();
        assert_eq!(input.buffer.value(), "older");
        assert!(input.pending_images().is_empty());
        input.history_down();
        assert_eq!(input.buffer.value(), "mine [Image 1]");
        assert_eq!(input.pending_images(), [image("shot")]);
    }

    #[test]
    fn what_was_stopped_counts_its_markers_on_from_those_typed() {
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        input.set_input("a".into());
        input.buffer.move_to_end();
        input.attach_image(image("typed"));
        input.put_stopped(Submission {
            text: "b [Image 1]".into(),
            images: vec![image("stopped")],
        });
        assert_eq!(input.buffer.value(), "a [Image 1]\nb [Image 2]");
        assert_eq!(input.pending_images(), [image("typed"), image("stopped")]);
    }

    #[test]
    fn stopped_images_without_text_go_behind_what_is_typed() {
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        input.set_input("a".into());
        input.put_stopped(Submission {
            text: String::new(),
            images: vec![image("stopped")],
        });
        assert_eq!(input.buffer.value(), "a [Image 1]");
    }

    #[test]
    fn the_focus_on_an_image_goes_with_a_click_or_another_chat() {
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        input.set_input("ab".into());
        input.buffer.move_to_end();
        input.attach_image(image("first"));
        input.handle_key(alt(KeyCode::Left));
        assert_eq!(input.focused_image(), Some(0));
        let mut other = ParkedInput::new(Submission::empty());
        input.swap(&mut other);
        assert_eq!(input.focused_image(), None);
        input.swap(&mut other);
        input.handle_key(alt(KeyCode::Left));
        input.handle_click(Rect::new(0, 1, 40, 1), 1, 2, true);
        assert_eq!(input.focused_image(), None);
        input.handle_key(KeyEvent::new(KeyCode::Delete, KeyModifiers::NONE));
        assert_eq!(
            input.pending_images().len(),
            1,
            "Delete is for the text again"
        );
    }

    #[test]
    fn the_images_leave_a_row_for_the_text() {
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        input.set_input("typed".into());
        input.attach_image(image("first"));
        let terminal = render_input(&mut input, 40, 3);
        assert!(rendered_row(&terminal, 1).contains("typed"));
        assert_eq!(input.strip_rows(40, 3), 0);
        assert_eq!(input.strip_rows(40, 4), 1);
    }

    #[test]
    fn a_long_name_is_cut_so_the_cross_stays_on_screen() {
        const WIDTH: u16 = 30;
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        let name = "a".repeat(80) + ".png";
        assert!(input.attach_pasted(pasted(image("long"), &name)));
        let terminal = render_input(&mut input, WIDTH, 4);
        let row = rendered_row(&terminal, 1);
        assert!(row.contains('…') && row.ends_with("×]"), "{row:?}");
        let hits = input.image_hits();
        let cross = hits
            .iter()
            .find(|hit| hit.target == ClickTarget::PromptImageRemove(0));
        assert!(cross.is_some_and(|hit| hit.rect.right() <= WIDTH));
    }

    /// Sent without an image, the marker is text, and the history keeps it.
    #[test]
    fn a_recalled_prompt_keeps_a_marker_that_is_text() {
        const PROMPT: &str = "fix the [Image 1] parser";
        let mut input = InputBox::new(InputHistory::default(), 20, false);
        submit_text(&mut input, PROMPT);
        input.set_input("draft".into());
        input.history_up();
        assert_eq!(input.buffer.value(), PROMPT);
        assert_eq!(input.submit().map(|sub| sub.text).as_deref(), Some(PROMPT));
        assert_eq!(
            input.buffer.value(),
            "draft",
            "the draft under it comes back"
        );
    }
}
