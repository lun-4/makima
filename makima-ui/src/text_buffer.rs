use std::collections::VecDeque;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use makima_providers::ImageSource;
use makima_storage::input_history::Prompt;

use crate::highlight::TAB_SPACES;

pub mod layout;
pub mod markers;

use markers::{marker, markers, remove_markers, replace_markers, with_all_markers};

/// How many line changes a reader can catch up from before it must rebuild.
const CHANGE_LOG: usize = 64;

/// How many steps [`TextBuffer::undo`] can take back.
const MAX_UNDO: usize = 64;

/// Hands every buffer a version base no earlier one used, so a reader tells a
/// replaced buffer from the one it was tracking.
static NEXT_GENERATION: AtomicU64 = AtomicU64::new(0);

pub fn is_newline_key(key: &KeyEvent) -> bool {
    (matches!(key.code, KeyCode::Enter)
        && key.modifiers.intersects(
            KeyModifiers::SHIFT
                .union(KeyModifiers::CONTROL)
                .union(KeyModifiers::ALT),
        ))
        || (key.code == KeyCode::Char('j') && key.modifiers == KeyModifiers::CONTROL)
}

fn split_lines(text: &str) -> Vec<String> {
    text.split('\n').map(str::to_string).collect()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EditResult {
    Ignored,
    Moved,
    Changed,
}

/// Decides whether an edit extends the last undo step. {space} tells whether
/// the char typed or deleted is whitespace, so a step holds one word and the
/// spaces next to it.
#[derive(Clone, Copy)]
pub enum EditKind {
    Typing {
        space: bool,
    },
    Deleting {
        space: bool,
    },
    /// Always a step of its own.
    Single,
}

/// A prompt of the history in the input, over the draft typed before it.
pub struct Recall {
    pub prompt: Arc<Prompt>,
    pub draft: TextBuffer,
}

impl Recall {
    /// Whether `buffer`, which covers the draft, still has the prompt as it was
    /// sent.
    pub fn is_untouched_in(&self, buffer: &TextBuffer) -> bool {
        let text = self.prompt.text();
        match buffer.images().len() {
            0 => buffer.holds(text),
            count => buffer.holds(&with_all_markers(text.to_owned(), count)),
        }
    }
}

/// What a step took out of the chat input besides text. Undo hands it back.
pub enum Replaced {
    Cleared(Option<Recall>),
    /// The prompt shown before another one.
    Prompt(Arc<Prompt>),
    /// The prompt that covered the draft, with its edits and undo steps.
    Cover {
        prompt: Arc<Prompt>,
        buffer: TextBuffer,
    },
}

/// The text, images and cursor from before an edit.
struct UndoStep {
    lines: Vec<String>,
    images: Vec<ImageSource>,
    cursor: (usize, usize),
    replaced: Option<Replaced>,
}

/// Text with the images that its `[Image N]` markers stand for. An edit that
/// takes the last marker of an image takes the image, and the markers of
/// those after it count down, so they always go from 1 to the number of
/// images. Undo brings both back together.
pub struct TextBuffer {
    lines: Vec<String>,
    images: Vec<ImageSource>,
    raw_x: usize,
    cursor_y: usize,
    version: u64,
    generation: u64,
    changes: VecDeque<LineChange>,
    /// The end of the selection the cursor is not on, in (line, char) form.
    /// `None` when nothing is selected.
    anchor: Option<(usize, usize)>,
    undo: VecDeque<UndoStep>,
    /// The last edit, until the cursor moves away from it.
    last_edit: Option<EditKind>,
}

/// Lines `first` through the last line that changed hold new text, and `below`
/// lines after them are untouched, so a reader maps the span back to its old
/// line indices by counting up from the bottom.
#[derive(Clone)]
pub struct LineChange {
    version: u64,
    pub first: usize,
    pub below: usize,
}

impl TextBuffer {
    pub fn new(input: String) -> Self {
        Self {
            lines: split_lines(&input),
            images: Vec::new(),
            raw_x: 0,
            cursor_y: 0,
            version: 0,
            generation: NEXT_GENERATION.fetch_add(1, Ordering::Relaxed),
            changes: VecDeque::new(),
            anchor: None,
            undo: VecDeque::new(),
            last_edit: None,
        }
    }

    /// {text} with {images}, and a marker at the end for each image that it
    /// has none for.
    pub fn with_images(text: String, images: Vec<ImageSource>) -> Self {
        let mut buffer = Self::new(with_all_markers(text, images.len()));
        buffer.images = images;
        buffer
    }

    pub fn images(&self) -> &[ImageSource] {
        &self.images
    }

    /// Inserts {text}, which holds the marker of {source}, as one undo step.
    pub fn attach_image(&mut self, source: ImageSource, text: &str) {
        self.edit(EditKind::Single, |buf| {
            buf.images.push(source);
            buf.insert_text(text);
        });
    }

    /// The marker of the next image that is attached.
    pub fn next_marker(&self) -> String {
        marker(self.images.len() + 1)
    }

    /// Takes the images whose index {gone} names, and their markers, as one
    /// undo step.
    pub fn remove_images(&mut self, gone: impl Fn(usize) -> bool) {
        self.edit(EditKind::Single, |buf| buf.strip_markers(gone));
    }

    /// Takes the images from {index} on, and their markers, with no undo step.
    pub fn drop_images_from(&mut self, index: usize) {
        self.strip_markers(|it| it >= index);
        self.settle_images();
    }

    /// Adds {images} and their markers at the end, with no undo step.
    pub fn join_images(&mut self, images: &[ImageSource]) {
        if images.is_empty() {
            return;
        }
        let cursor = self.cursor_byte_offset();
        self.images.extend_from_slice(images);
        let text = with_all_markers(self.value(), self.images.len());
        self.replace_text(&text, cursor);
    }

    fn strip_markers(&mut self, gone: impl Fn(usize) -> bool) {
        let text = self.value();
        let cursor = self.cursor_byte_offset();
        let (left, cursor) = remove_markers(&text, self.images.len(), cursor, |n| gone(n - 1));
        if left != text {
            self.replace_text(&left, cursor);
        }
    }

    /// Puts the marker of {source} in the place of the first {found}, as one
    /// undo step, or gives `false` when the text has no {found}. An image that
    /// is attached already keeps its number.
    pub fn replace_with_image(&mut self, found: &str, source: ImageSource) -> bool {
        let text = self.value();
        let Some(start) = text.find(found) else {
            return false;
        };
        let cursor = self.cursor_byte_offset();
        let attached = self.images.iter().position(|image| *image == source);
        let new_marker = marker(attached.unwrap_or(self.images.len()) + 1);
        let cursor = match cursor {
            at if at <= start => at,
            at if at < start + found.len() => start + new_marker.len(),
            at => at - found.len() + new_marker.len(),
        };
        let mut replaced = text;
        replaced.replace_range(start..start + found.len(), &new_marker);
        self.edit(EditKind::Single, |buf| {
            if attached.is_none() {
                buf.images.push(source);
            }
            buf.replace_text(&replaced, cursor);
        });
        true
    }

    /// Drops the images whose markers are gone, and counts the markers of
    /// those after them down.
    fn settle_images(&mut self) {
        if self.images.is_empty() {
            return;
        }
        let mut has = vec![false; self.images.len()];
        for line in &self.lines {
            for (_, number) in markers(line, has.len()) {
                has[number - 1] = true;
            }
        }
        if has.iter().all(|&kept| kept) {
            return;
        }
        let mut kept = has.iter();
        self.images.retain(|_| *kept.next().unwrap_or(&false));
        let numbers: Vec<usize> = has
            .iter()
            .scan(0, |count, &kept| {
                *count += usize::from(kept);
                Some(*count)
            })
            .collect();
        self.rewrite_markers(has.len(), |n| marker(numbers[n - 1]));
    }

    fn rewrite_markers(&mut self, count: usize, by: impl FnMut(usize) -> String) {
        let text = self.value();
        let (rewritten, cursor) = replace_markers(&text, count, self.cursor_byte_offset(), by);
        if rewritten != text {
            self.replace_text(&rewritten, cursor);
        }
    }

    /// {cut} of the cursor's line, widened over each marker that it would cut
    /// in two, so a marker goes as a whole.
    fn over_markers(&self, cut: Range<usize>) -> Range<usize> {
        let line = self.current_line();
        markers(line, self.images.len()).fold(cut, |cut, (marker, _)| {
            let overlaps = marker.start < cut.end && cut.start < marker.end;
            match overlaps {
                true => cut.start.min(marker.start)..cut.end.max(marker.end),
                false => cut,
            }
        })
    }

    /// The bytes of the marker on the cursor's line that char {x} is part of.
    fn marker_around(&self, x: usize) -> Option<Range<usize>> {
        if self.images.is_empty() {
            return None;
        }
        let line = self.current_line();
        let char = Self::char_to_byte(line, x)..Self::char_to_byte(line, x + 1);
        let around = self.over_markers(char.clone());
        (around != char).then_some(around)
    }

    /// The chars of the marker on line {y} that char {x} lies inside of, where
    /// no cursor may rest.
    fn marker_over(&self, y: usize, x: usize) -> Option<Range<usize>> {
        if self.images.is_empty() {
            return None;
        }
        let line = &self.lines[y];
        let at = Self::char_to_byte(line, x);
        let (bytes, _) = markers(line, self.images.len())
            .find(|(bytes, _)| bytes.start < at && at < bytes.end)?;
        let start = Self::byte_to_char(line, bytes.start);
        Some(start..start + bytes.len())
    }

    /// Char {x} of line {y}, or the nearer end of the marker it lies inside of.
    fn beside_markers(&self, y: usize, x: usize) -> usize {
        self.marker_over(y, x)
            .map_or(x, |marker| match x - marker.start <= marker.end - x {
                true => marker.start,
                false => marker.end,
            })
    }

    /// Char {x} of line {y}, or the nearer end of the marker it lies inside of
    /// that is on the drawn row {row}, else its other end. Where the row
    /// {wraps_on}, its end is the start of the next row.
    pub fn beside_markers_on_row(
        &self,
        y: usize,
        x: usize,
        row: &Range<usize>,
        wraps_on: bool,
    ) -> usize {
        let Some(marker) = self.marker_over(y, x) else {
            return x;
        };
        let is_on_row = |edge: usize| row.contains(&edge) || (!wraps_on && edge == row.end);
        match self.beside_markers(y, x) {
            nearer if is_on_row(nearer) => nearer,
            nearer if nearer == marker.start => marker.end,
            _ => marker.start,
        }
    }

    /// Char {x} of the cursor's line, or the end of the marker it lies inside
    /// of that a motion {forward} reaches first.
    fn past_marker(&self, x: usize, forward: bool) -> usize {
        self.marker_over(self.cursor_y, x)
            .map_or(x, |marker| match forward {
                true => marker.end,
                false => marker.start,
            })
    }

    /// Moves whenever the text does, so a reader tells a stale layout from a
    /// current one without comparing the text.
    pub fn version(&self) -> u64 {
        self.version
    }

    /// Distinguishes this buffer from another that starts its version at the
    /// same place, which a reader sees whenever the input is replaced.
    pub fn generation(&self) -> u64 {
        self.generation
    }

    /// The line changes made since `version`, `None` once the log has moved
    /// past them and the reader has to rebuild.
    pub fn changes_since(&self, version: u64) -> Option<impl Iterator<Item = LineChange> + '_> {
        let oldest = self.changes.front()?.version;
        (oldest <= version + 1).then(|| {
            self.changes
                .iter()
                .filter(move |change| change.version > version)
                .cloned()
        })
    }

    /// Lines `first..=last` of the new text changed, whether or not lines came
    /// or went among them.
    fn touch_span(&mut self, first: usize, last: usize) {
        let below = self.lines.len() - 1 - last;
        self.version += 1;
        if self.changes.len() == CHANGE_LOG {
            self.changes.pop_front();
        }
        self.changes.push_back(LineChange {
            version: self.version,
            first,
            below,
        });
    }

    fn touch_line(&mut self, line: usize) {
        self.touch_span(line, line);
    }

    fn replace_lines(&mut self, lines: Vec<String>) {
        self.lines = lines;
        self.touch_span(0, self.lines.len() - 1);
    }

    /// Swaps the whole text and places the cursor at byte `cursor` of it.
    pub fn replace_text(&mut self, text: &str, cursor: usize) {
        self.replace_lines(split_lines(text));
        self.set_cursor_byte_offset(cursor);
    }

    /// Runs `apply` as one undo step, or as part of the last step when it goes
    /// on typing or deleting the same word. An edit that changes nothing adds
    /// no step.
    pub fn edit(&mut self, kind: EditKind, apply: impl FnOnce(&mut Self)) {
        let before = (!self.extends_last_step(kind)).then(|| self.undo_step(None));
        apply(self);
        self.settle_images();
        if let Some(step) = before {
            if step.lines == self.lines && step.images == self.images {
                return;
            }
            self.push_undo(step);
        }
        self.last_edit = Some(kind);
    }

    /// Swaps the whole text as one undo step, which keeps `replaced` for
    /// [`Self::undo`].
    pub fn replace_undoable(&mut self, text: &str, replaced: Replaced) {
        self.push_undo(self.undo_step(Some(replaced)));
        self.replace_text(text, 0);
        self.settle_images();
    }

    fn undo_step(&self, replaced: Option<Replaced>) -> UndoStep {
        UndoStep {
            lines: self.lines.clone(),
            images: self.images.clone(),
            cursor: self.position(),
            replaced,
        }
    }

    fn push_undo(&mut self, step: UndoStep) {
        if self.undo.len() == MAX_UNDO {
            self.undo.pop_front();
        }
        self.undo.push_back(step);
    }

    fn extends_last_step(&self, kind: EditKind) -> bool {
        match (self.last_edit, kind) {
            (Some(EditKind::Typing { space: last }), EditKind::Typing { space }) => space || !last,
            (Some(EditKind::Deleting { space: last }), EditKind::Deleting { space }) => {
                last || !space
            }
            _ => false,
        }
    }

    /// The kind of deleting char `x` of the cursor's line, where `None` and
    /// past the end stand for a line break.
    fn deleting(&self, x: Option<usize>) -> EditKind {
        if self.has_selection() {
            return EditKind::Single;
        }
        let deleted = x.and_then(|x| self.current_line().chars().nth(x));
        EditKind::Deleting {
            space: deleted.is_none_or(char::is_whitespace),
        }
    }

    /// Takes back the last step, `None` when there is none. The inner value is
    /// what [`Self::replace_undoable`] kept in that step.
    pub fn undo(&mut self) -> Option<Option<Replaced>> {
        let UndoStep {
            lines,
            images,
            cursor: (y, x),
            replaced,
        } = self.undo.pop_back()?;
        self.replace_lines(lines);
        self.images = images;
        self.set_cursor(y, x);
        Some(replaced)
    }

    pub fn forget_undo(&mut self) {
        self.undo.clear();
        self.last_edit = None;
    }

    /// Whether `text` is what [`Self::value`] would build.
    pub fn holds(&self, text: &str) -> bool {
        text.split('\n').eq(self.lines.iter().map(String::as_str))
    }

    pub fn value(&self) -> String {
        self.lines.join("\n")
    }

    pub fn lines(&self) -> &[String] {
        &self.lines
    }

    pub fn x(&self) -> usize {
        self.beside_markers(self.cursor_y, self.raw_x.min(self.current_line_len()))
    }

    pub fn y(&self) -> usize {
        self.cursor_y
    }

    pub fn line_count(&self) -> usize {
        self.lines.len()
    }

    pub fn line(&self, y: usize) -> &str {
        &self.lines[y]
    }

    pub fn is_empty(&self) -> bool {
        self.lines.len() == 1 && self.lines[0].is_empty()
    }

    fn position(&self) -> (usize, usize) {
        (self.cursor_y, self.x())
    }

    fn clamped(&self, (line, x): (usize, usize)) -> (usize, usize) {
        let line = line.min(self.lines.len() - 1);
        (
            line,
            self.beside_markers(line, x.min(self.lines[line].chars().count())),
        )
    }

    /// The ordered ends of the selection, `None` when it is empty.
    pub fn selection(&self) -> Option<((usize, usize), (usize, usize))> {
        let anchor = self.clamped(self.anchor?);
        let cursor = self.position();
        (anchor != cursor).then(|| {
            if anchor < cursor {
                (anchor, cursor)
            } else {
                (cursor, anchor)
            }
        })
    }

    pub fn has_selection(&self) -> bool {
        self.selection().is_some()
    }

    /// The chars of line `y` inside the selection, for drawing it.
    pub fn selection_on_line(&self, y: usize, len: usize) -> Option<Range<usize>> {
        let (start, end) = self.selection()?;
        if y < start.0 || y > end.0 {
            return None;
        }
        let from = if y == start.0 { start.1 } else { 0 };
        let to = if y == end.0 { end.1 } else { len };
        (from < to).then_some(from..to)
    }

    /// The selected text, lines joined the way [`Self::value`] joins them.
    pub fn selected_text(&self) -> Option<String> {
        let (start, end) = self.selection()?;
        let mut text = String::new();
        for (y, line) in self.lines.iter().enumerate().take(end.0 + 1).skip(start.0) {
            if y > start.0 {
                text.push('\n');
            }
            let from = if y == start.0 { start.1 } else { 0 };
            let to = if y == end.0 {
                end.1
            } else {
                line.chars().count()
            };
            text.extend(line.chars().skip(from).take(to - from));
        }
        Some(text)
    }

    /// Drops the selection, reporting whether there was one to drop.
    pub fn deselect(&mut self) -> bool {
        let had = self.has_selection();
        self.anchor = None;
        had
    }

    /// Deletes the selected text and parks the cursor where it was, reporting
    /// whether it deleted anything.
    fn delete_selection(&mut self) -> bool {
        let Some((start, end)) = self.selection() else {
            self.anchor = None;
            return false;
        };
        self.anchor = None;
        let tail: String = self.lines[end.0].chars().skip(end.1).collect();
        let head = Self::char_to_byte(&self.lines[start.0], start.1);
        self.lines[start.0].truncate(head);
        self.lines[start.0].push_str(&tail);
        self.lines.drain(start.0 + 1..=end.0);
        self.cursor_y = start.0;
        self.raw_x = start.1;
        self.touch_line(start.0);
        true
    }

    pub fn cursor_byte_offset(&self) -> usize {
        self.lines[..self.cursor_y]
            .iter()
            .map(|line| line.len() + 1)
            .sum::<usize>()
            + self.byte_x()
    }

    pub fn set_cursor_byte_offset(&mut self, offset: usize) {
        let mut remaining = offset.min(self.value().len());
        let mut line = 0;
        while line + 1 < self.lines.len() && remaining > self.lines[line].len() {
            remaining -= self.lines[line].len() + 1;
            line += 1;
        }
        self.set_cursor(line, Self::byte_to_char(&self.lines[line], remaining));
    }

    fn current_line(&self) -> &str {
        &self.lines[self.cursor_y]
    }

    fn current_line_len(&self) -> usize {
        self.current_line().chars().count()
    }

    pub fn char_to_byte(s: &str, char_idx: usize) -> usize {
        s.char_indices()
            .nth(char_idx)
            .map_or(s.len(), |(byte_idx, _)| byte_idx)
    }

    fn byte_x(&self) -> usize {
        Self::char_to_byte(self.current_line(), self.x())
    }

    pub fn push_char(&mut self, c: char) {
        self.delete_selection();
        let x = self.x();
        let bx = Self::char_to_byte(self.current_line(), x);
        self.lines[self.cursor_y].insert(bx, c);
        self.raw_x = x + 1;
        self.touch_line(self.cursor_y);
    }

    pub fn insert_text(&mut self, text: &str) {
        self.delete_selection();
        let first = self.cursor_y;
        let sanitized = text.replace('\t', TAB_SPACES);
        for (i, chunk) in sanitized.split('\n').enumerate() {
            if i > 0 {
                self.split_line();
            }
            if !chunk.is_empty() {
                let x = self.x();
                let bx = Self::char_to_byte(self.current_line(), x);
                self.lines[self.cursor_y].insert_str(bx, chunk);
                self.raw_x = x + chunk.chars().count();
            }
        }
        self.touch_span(first, self.cursor_y);
    }

    pub fn byte_to_char(s: &str, byte_idx: usize) -> usize {
        s.char_indices().take_while(|(b, _)| *b < byte_idx).count()
    }

    /// Replaces the byte range `[start, end)` on the cursor's line and places
    /// the cursor just after the inserted text.
    pub fn replace_range_on_current_line(&mut self, start: usize, end: usize, replacement: &str) {
        self.anchor = None;
        let line = &mut self.lines[self.cursor_y];
        line.replace_range(start..end, replacement);
        let start_chars = Self::byte_to_char(&self.lines[self.cursor_y], start);
        self.raw_x = start_chars + replacement.chars().count();
        self.touch_line(self.cursor_y);
    }

    pub fn add_line(&mut self) {
        self.delete_selection();
        let first = self.cursor_y;
        self.split_line();
        self.touch_span(first, self.cursor_y);
    }

    fn split_line(&mut self) {
        let bx = self.byte_x();
        let (left, right) = self.lines[self.cursor_y].split_at(bx);
        let (left, right) = (left.to_string(), right.to_string());
        self.lines[self.cursor_y] = left;
        self.lines.insert(self.cursor_y + 1, right);
        self.raw_x = 0;
        self.cursor_y += 1;
    }

    pub fn remove_char(&mut self) {
        if self.delete_selection() {
            return;
        }
        let x = self.x();
        if let Some(marker) = x
            .checked_sub(1)
            .and_then(|before| self.marker_around(before))
        {
            self.lines[self.cursor_y].replace_range(marker.clone(), "");
            self.raw_x = Self::byte_to_char(self.current_line(), marker.start);
            self.touch_line(self.cursor_y);
        } else if x == 0 {
            self.merge_with_previous_line();
        } else {
            let bx = Self::char_to_byte(self.current_line(), x - 1);
            self.lines[self.cursor_y].remove(bx);
            self.raw_x = x - 1;
            self.touch_line(self.cursor_y);
        }
    }

    pub fn delete_char(&mut self) {
        if self.delete_selection() {
            return;
        }
        let x = self.x();
        if let Some(marker) = self
            .marker_around(x)
            .filter(|_| x < self.current_line_len())
        {
            self.raw_x = Self::byte_to_char(self.current_line(), marker.start);
            self.lines[self.cursor_y].replace_range(marker, "");
            self.touch_line(self.cursor_y);
        } else if x == self.current_line_len() {
            self.merge_with_next_line();
        } else {
            let bx = self.byte_x();
            self.lines[self.cursor_y].remove(bx);
            self.touch_line(self.cursor_y);
        }
    }

    fn wrap_to_prev_line(&mut self) -> bool {
        if self.cursor_y > 0 {
            self.cursor_y -= 1;
            self.raw_x = self.current_line_len();
            true
        } else {
            false
        }
    }

    fn wrap_to_next_line(&mut self) -> bool {
        if self.cursor_y < self.lines.len().saturating_sub(1) {
            self.cursor_y += 1;
            self.raw_x = 0;
            true
        } else {
            false
        }
    }

    fn find_prev_word_boundary(&self, char_x: usize) -> usize {
        let chars: Vec<char> = self.current_line().chars().collect();
        let mut i = char_x;
        while i > 0 && chars[i - 1].is_ascii_whitespace() {
            i -= 1;
        }
        while i > 0 && !chars[i - 1].is_ascii_whitespace() {
            i -= 1;
        }
        i
    }

    fn find_next_word_boundary(&self, char_x: usize) -> usize {
        let chars: Vec<char> = self.current_line().chars().collect();
        let len = chars.len();
        let mut i = char_x;
        while i < len && chars[i].is_ascii_whitespace() {
            i += 1;
        }
        while i < len && !chars[i].is_ascii_whitespace() {
            i += 1;
        }
        i
    }

    pub fn delete_word_after_cursor(&mut self) {
        if self.delete_selection() {
            return;
        }
        let x = self.x();
        if x == self.current_line_len() {
            self.merge_with_next_line();
            return;
        }
        let new_x = self.find_next_word_boundary(x);
        let byte_start = Self::char_to_byte(self.current_line(), x);
        let byte_end = Self::char_to_byte(self.current_line(), new_x);
        let cut = self.over_markers(byte_start..byte_end);
        self.raw_x = Self::byte_to_char(self.current_line(), cut.start);
        self.lines[self.cursor_y].replace_range(cut, "");
        self.touch_line(self.cursor_y);
    }

    pub fn kill_to_end_of_line(&mut self) {
        if self.delete_selection() {
            return;
        }
        let bx = self.byte_x();
        self.lines[self.cursor_y].truncate(bx);
        self.touch_line(self.cursor_y);
    }

    pub fn remove_word_before_cursor(&mut self) {
        if self.delete_selection() {
            return;
        }
        let x = self.x();
        if x == 0 {
            self.merge_with_previous_line();
            return;
        }
        let new_x = self.find_prev_word_boundary(x);
        let line = self.current_line();
        let byte_start = Self::char_to_byte(line, new_x);
        let byte_end = Self::char_to_byte(line, x);
        let cut = self.over_markers(byte_start..byte_end);
        self.raw_x = Self::byte_to_char(self.current_line(), cut.start);
        self.lines[self.cursor_y].replace_range(cut, "");
        self.touch_line(self.cursor_y);
    }

    pub fn move_word_left(&mut self) {
        let x = self.x();
        if x == 0 {
            self.wrap_to_prev_line();
            return;
        }
        self.raw_x = self.past_marker(self.find_prev_word_boundary(x), false);
    }

    pub fn move_word_right(&mut self) {
        let x = self.x();
        if x == self.current_line_len() {
            self.wrap_to_next_line();
            return;
        }
        self.raw_x = self.past_marker(self.find_next_word_boundary(x), true);
    }

    pub fn move_left(&mut self) {
        let x = self.x();
        if x > 0 {
            self.raw_x = self.past_marker(x - 1, false);
        } else {
            self.wrap_to_prev_line();
        }
    }

    pub fn move_right(&mut self) {
        let x = self.x();
        if x < self.current_line_len() {
            self.raw_x = self.past_marker(x + 1, true);
        } else {
            self.wrap_to_next_line();
        }
    }

    pub fn move_up(&mut self) {
        if self.cursor_y > 0 {
            self.cursor_y -= 1;
        }
    }

    pub fn move_down(&mut self) {
        if self.cursor_y < self.lines.len().saturating_sub(1) {
            self.cursor_y += 1;
        }
    }

    pub fn move_home(&mut self) {
        self.raw_x = 0;
    }

    pub fn move_end(&mut self) {
        self.raw_x = self.current_line_len();
    }

    /// Starts over with no text and no undo history.
    pub fn clear(&mut self) {
        *self = Self::new(String::new());
    }

    pub fn set_cursor(&mut self, y: usize, x: usize) {
        self.anchor = None;
        self.move_cursor(y, x);
    }

    /// Places the cursor and keeps the anchor, so the motion selects.
    pub fn set_cursor_extending(&mut self, y: usize, x: usize) {
        self.anchor.get_or_insert(self.position());
        self.move_cursor(y, x);
    }

    fn move_cursor(&mut self, y: usize, x: usize) {
        self.last_edit = None;
        self.cursor_y = y.min(self.lines.len().saturating_sub(1));
        self.raw_x = x.min(self.current_line_len());
    }

    pub fn move_to_end(&mut self) {
        self.cursor_y = self.lines.len().saturating_sub(1);
        self.raw_x = self.current_line_len();
    }

    fn merge_with_next_line(&mut self) {
        if self.cursor_y + 1 < self.lines.len() {
            let next = self.lines.remove(self.cursor_y + 1);
            self.lines[self.cursor_y].push_str(&next);
            self.touch_line(self.cursor_y);
        }
    }

    fn merge_with_previous_line(&mut self) {
        if self.cursor_y == 0 {
            return;
        }
        self.cursor_y -= 1;
        self.raw_x = self.current_line_len();
        self.merge_with_next_line();
    }

    pub fn kill_to_start_of_line(&mut self) {
        if self.delete_selection() {
            return;
        }
        let byte_x = Self::char_to_byte(&self.lines[self.cursor_y], self.x());
        self.lines[self.cursor_y].drain(..byte_x);
        self.raw_x = 0;
        self.touch_line(self.cursor_y);
    }

    pub fn handle_key(&mut self, key: KeyEvent) -> EditResult {
        let extend = key.modifiers.contains(KeyModifiers::SHIFT);
        let before = self.position();
        let result = self.apply_key(key);
        if result == EditResult::Moved {
            self.last_edit = None;
            if extend {
                self.anchor.get_or_insert(before);
            } else {
                self.anchor = None;
            }
        }
        result
    }

    fn apply_key(&mut self, key: KeyEvent) -> EditResult {
        let m = key.modifiers;
        let ctrl = m.contains(KeyModifiers::CONTROL) && !m.contains(KeyModifiers::ALT);
        let alt = m.contains(KeyModifiers::ALT) && !m.contains(KeyModifiers::CONTROL);
        let sup = m.contains(KeyModifiers::SUPER);

        if ctrl {
            return match key.code {
                KeyCode::Left => {
                    self.move_word_left();
                    EditResult::Moved
                }
                KeyCode::Right => {
                    self.move_word_right();
                    EditResult::Moved
                }
                KeyCode::Backspace | KeyCode::Char('w') => {
                    self.edit(EditKind::Single, Self::remove_word_before_cursor);
                    EditResult::Changed
                }
                KeyCode::Delete => {
                    self.edit(EditKind::Single, Self::delete_word_after_cursor);
                    EditResult::Changed
                }
                KeyCode::Char('k') => {
                    self.edit(EditKind::Single, Self::kill_to_end_of_line);
                    EditResult::Changed
                }
                KeyCode::Char('a') => {
                    self.move_home();
                    EditResult::Moved
                }
                KeyCode::Char('e') => {
                    self.move_end();
                    EditResult::Moved
                }
                _ => EditResult::Ignored,
            };
        }

        if alt {
            return match key.code {
                KeyCode::Left | KeyCode::Char('b') => {
                    self.move_word_left();
                    EditResult::Moved
                }
                KeyCode::Right | KeyCode::Char('f') => {
                    self.move_word_right();
                    EditResult::Moved
                }
                KeyCode::Backspace => {
                    self.edit(EditKind::Single, Self::remove_word_before_cursor);
                    EditResult::Changed
                }
                KeyCode::Delete | KeyCode::Char('d') => {
                    self.edit(EditKind::Single, Self::delete_word_after_cursor);
                    EditResult::Changed
                }
                _ => EditResult::Ignored,
            };
        }

        if sup {
            return match key.code {
                KeyCode::Left => {
                    self.move_home();
                    EditResult::Moved
                }
                KeyCode::Right => {
                    self.move_end();
                    EditResult::Moved
                }
                KeyCode::Backspace => {
                    self.edit(EditKind::Single, Self::kill_to_start_of_line);
                    EditResult::Changed
                }
                _ => EditResult::Ignored,
            };
        }

        match key.code {
            KeyCode::Char(c) => {
                let space = c.is_whitespace();
                self.edit(EditKind::Typing { space }, |buf| buf.push_char(c));
                EditResult::Changed
            }
            KeyCode::Backspace => {
                self.edit(self.deleting(self.x().checked_sub(1)), Self::remove_char);
                EditResult::Changed
            }
            KeyCode::Delete => {
                self.edit(self.deleting(Some(self.x())), Self::delete_char);
                EditResult::Changed
            }
            KeyCode::Left => {
                self.move_left();
                EditResult::Moved
            }
            KeyCode::Right => {
                self.move_right();
                EditResult::Moved
            }
            KeyCode::Home => {
                self.move_home();
                EditResult::Moved
            }
            KeyCode::End => {
                self.move_end();
                EditResult::Moved
            }
            KeyCode::Up => {
                self.move_up();
                EditResult::Moved
            }
            KeyCode::Down => {
                self.move_down();
                EditResult::Moved
            }
            _ => EditResult::Ignored,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{EditKind, EditResult, MAX_UNDO, TextBuffer};
    use crossterm::event::{KeyCode, KeyEvent, KeyEventKind, KeyEventState, KeyModifiers};
    use makima_providers::{ImageMediaType, ImageSource};
    use std::iter;
    use test_case::test_case;

    fn key(code: KeyCode, modifiers: KeyModifiers) -> KeyEvent {
        KeyEvent {
            code,
            modifiers,
            kind: KeyEventKind::Press,
            state: KeyEventState::NONE,
        }
    }

    #[test_case("", true; "empty")]
    #[test_case("\n", false; "newline")]
    #[test_case("\n\n", false; "multiple_newlines")]
    #[test_case("a", false; "text")]
    fn emptiness_matches_buffer_value(value: &str, expected: bool) {
        let mut buf = TextBuffer::new(value.into());
        assert_eq!(buf.is_empty(), expected);
        buf.clear();
        assert!(buf.is_empty());
        buf.add_line();
        assert!(!buf.is_empty());
        buf.remove_char();
        assert!(buf.is_empty());
    }

    #[test]
    fn insert_at_middle() {
        let mut buf = TextBuffer::new(String::new());
        buf.push_char('a');
        buf.push_char('c');
        buf.set_cursor(0, 1);
        buf.push_char('b');
        assert_eq!(buf.value(), "abc");
    }

    #[test]
    fn split_then_merge_is_identity() {
        let mut buf = TextBuffer::new("abcd".into());
        buf.set_cursor(0, 2);
        buf.add_line();
        assert_eq!(buf.lines(), &["ab", "cd"]);

        buf.remove_char();
        assert_eq!(buf.value(), "abcd");
    }

    #[test]
    fn delete_char_merges_lines() {
        let mut buf = TextBuffer::new("ab\ncd".into());
        buf.set_cursor(0, 2);
        buf.delete_char();
        assert_eq!(buf.value(), "abcd");
    }

    #[test]
    fn cursor_wraps_across_lines() {
        let mut buf = TextBuffer::new("ab\ncd".into());
        buf.set_cursor(0, 2);
        buf.move_right();
        assert_eq!((buf.y(), buf.x()), (1, 0));

        buf.move_left();
        assert_eq!((buf.y(), buf.x()), (0, 2));
    }

    #[test]
    fn insert_text_multiline() {
        let mut buf = TextBuffer::new(String::new());
        buf.insert_text("line1\nline2\nline3");
        assert_eq!(buf.lines(), &["line1", "line2", "line3"]);
        assert_eq!(buf.y(), 2);
        assert_eq!(buf.x(), 5);
    }

    #[test]
    fn insert_text_at_cursor_middle() {
        let mut buf = TextBuffer::new("abcd".into());
        buf.set_cursor(0, 2);
        buf.insert_text("X\nY");
        assert_eq!(buf.lines(), &["abX", "Ycd"]);
    }

    #[test]
    fn insert_text_replaces_tabs_with_spaces() {
        let mut buf = TextBuffer::new(String::new());
        buf.insert_text("\tindented\n\t\tdouble");
        assert_eq!(buf.lines(), &["  indented", "    double"]);
    }

    #[test]
    fn remove_word() {
        let mut buf = TextBuffer::new("hello world".into());
        buf.set_cursor(0, 11);
        buf.remove_word_before_cursor();
        assert_eq!(buf.value(), "hello ");

        buf.remove_word_before_cursor();
        assert_eq!(buf.value(), "");

        let mut buf = TextBuffer::new("ab\ncd".into());
        buf.set_cursor(1, 0);
        buf.remove_word_before_cursor();
        assert_eq!(buf.value(), "abcd");

        let mut buf = TextBuffer::new("hello ●●●".into());
        buf.move_to_end();
        buf.remove_word_before_cursor();
        assert_eq!(buf.value(), "hello ");
    }

    #[test]
    fn move_word_left() {
        let mut buf = TextBuffer::new("hello world".into());
        buf.move_to_end();
        buf.move_word_left();
        assert_eq!(buf.x(), 6);
        buf.move_word_left();
        assert_eq!(buf.x(), 0);

        let mut buf = TextBuffer::new("  hello".into());
        buf.move_to_end();
        buf.move_word_left();
        assert_eq!(buf.x(), 2);

        let mut buf = TextBuffer::new("ab\ncd".into());
        buf.set_cursor(1, 0);
        buf.move_word_left();
        assert_eq!((buf.y(), buf.x()), (0, 2));
    }

    #[test]
    fn move_word_right() {
        let mut buf = TextBuffer::new("hello world".into());
        buf.move_word_right();
        assert_eq!(buf.x(), 5);
        buf.move_word_right();
        assert_eq!(buf.x(), 11);

        let mut buf = TextBuffer::new("hello  ".into());
        buf.move_word_right();
        assert_eq!(buf.x(), 5);

        let mut buf = TextBuffer::new("ab\ncd".into());
        buf.set_cursor(0, 2);
        buf.move_word_right();
        assert_eq!((buf.y(), buf.x()), (1, 0));
    }

    #[test]
    fn multibyte_operations() {
        let mut buf = TextBuffer::new(String::new());
        buf.push_char('a');
        buf.push_char('●');
        buf.push_char('b');
        assert_eq!(buf.value(), "a●b");

        buf.remove_char();
        assert_eq!(buf.value(), "a●");
        buf.remove_char();
        assert_eq!(buf.value(), "a");

        let mut buf = TextBuffer::new("a●b".into());
        buf.move_to_end();
        buf.move_left();
        assert_eq!(buf.x(), 2);
        buf.move_left();
        assert_eq!(buf.x(), 1);
        buf.move_right();
        assert_eq!(buf.x(), 2);

        let mut buf = TextBuffer::new("a●b".into());
        buf.set_cursor(0, 1);
        buf.delete_char();
        assert_eq!(buf.value(), "ab");

        let mut buf = TextBuffer::new("a●b".into());
        buf.set_cursor(0, 2);
        buf.add_line();
        assert_eq!(buf.lines(), &["a●", "b"]);

        let mut buf = TextBuffer::new("a●b".into());
        buf.set_cursor(0, 2);
        buf.insert_text("X");
        assert_eq!(buf.value(), "a●Xb");
    }

    #[test]
    fn absolute_byte_offset_restores_multiline_utf8_cursor() {
        let mut buf = TextBuffer::new("first\nαβ target\nlast".into());
        let offset = "first\nαβ ".len();

        buf.set_cursor_byte_offset(offset);

        assert_eq!((buf.y(), buf.x()), (1, 3));
        assert_eq!(buf.cursor_byte_offset(), offset);
    }

    #[test]
    fn sticky_x_with_multibyte() {
        let mut buf = TextBuffer::new("a●cd\nhi\na●cd".into());
        buf.set_cursor(0, 4);
        buf.move_down();
        assert_eq!(buf.x(), 2);
        buf.move_down();
        assert_eq!(buf.x(), 4);
    }

    #[test]
    fn delete_word_after_cursor() {
        let mut buf = TextBuffer::new("hello world".into());
        buf.delete_word_after_cursor();
        assert_eq!(buf.value(), " world");

        let mut buf = TextBuffer::new("hello world".into());
        buf.set_cursor(0, 6);
        buf.delete_word_after_cursor();
        assert_eq!(buf.value(), "hello ");

        let mut buf = TextBuffer::new("ab\ncd".into());
        buf.set_cursor(0, 2);
        buf.delete_word_after_cursor();
        assert_eq!(buf.value(), "abcd");

        let mut buf = TextBuffer::new("end".into());
        buf.set_cursor(0, 3);
        buf.delete_word_after_cursor();
        assert_eq!(buf.value(), "end");
    }

    #[test]
    fn kill_to_end_of_line() {
        let mut buf = TextBuffer::new("hello world".into());
        buf.set_cursor(0, 5);
        buf.kill_to_end_of_line();
        assert_eq!(buf.value(), "hello");

        let mut buf = TextBuffer::new("ab\ncd".into());
        buf.kill_to_end_of_line();
        assert_eq!(buf.lines(), &["", "cd"]);

        let mut buf = TextBuffer::new("●text".into());
        buf.set_cursor(0, 1);
        buf.kill_to_end_of_line();
        assert_eq!(buf.value(), "●");
    }

    fn plain(code: KeyCode) -> KeyEvent {
        key(code, KeyModifiers::NONE)
    }

    fn ctrl(code: KeyCode) -> KeyEvent {
        key(code, KeyModifiers::CONTROL)
    }

    fn alt(code: KeyCode) -> KeyEvent {
        key(code, KeyModifiers::ALT)
    }

    fn super_key(code: KeyCode) -> KeyEvent {
        key(code, KeyModifiers::SUPER)
    }

    #[test_case(plain(KeyCode::Char('a')),      EditResult::Changed ; "plain_changed")]
    #[test_case(plain(KeyCode::Left),            EditResult::Moved   ; "plain_moved")]
    #[test_case(plain(KeyCode::F(1)),            EditResult::Ignored ; "plain_ignored")]
    #[test_case(ctrl(KeyCode::Char('e')),        EditResult::Moved   ; "ctrl_e_moved")]
    #[test_case(ctrl(KeyCode::Char('k')),        EditResult::Changed ; "ctrl_changed")]
    #[test_case(ctrl(KeyCode::Char('a')),        EditResult::Moved   ; "ctrl_moved")]
    #[test_case(ctrl(KeyCode::Char('z')),        EditResult::Ignored ; "ctrl_ignored")]
    #[test_case(alt(KeyCode::Backspace),         EditResult::Changed ; "alt_changed")]
    #[test_case(alt(KeyCode::Left),              EditResult::Moved   ; "alt_moved")]
    #[test_case(alt(KeyCode::Char('z')),         EditResult::Ignored ; "alt_ignored")]
    #[test_case(super_key(KeyCode::Backspace),   EditResult::Changed ; "super_changed")]
    #[test_case(super_key(KeyCode::Left),        EditResult::Moved   ; "super_moved")]
    #[test_case(super_key(KeyCode::Char('z')),   EditResult::Ignored ; "super_ignored")]
    #[test_case(plain(KeyCode::Up),              EditResult::Moved   ; "plain_up")]
    #[test_case(plain(KeyCode::Down),            EditResult::Moved   ; "plain_down")]
    fn handle_key_returns_correct_result(key: KeyEvent, expected: EditResult) {
        let mut buf = TextBuffer::new("hello world".into());
        buf.set_cursor(0, 5);
        assert_eq!(buf.handle_key(key), expected);
    }

    fn shift(code: KeyCode) -> KeyEvent {
        key(code, KeyModifiers::SHIFT)
    }

    #[test]
    fn shift_motions_select_and_plain_motions_drop_it() {
        let mut buf = TextBuffer::new("hello world".into());
        buf.set_cursor(0, 5);
        assert_eq!(buf.handle_key(shift(KeyCode::Left)), EditResult::Moved);
        assert_eq!(buf.handle_key(shift(KeyCode::Left)), EditResult::Moved);
        assert_eq!(buf.selected_text().as_deref(), Some("lo"));
        assert_eq!(buf.selection_on_line(0, 11), Some(3..5));

        assert_eq!(buf.handle_key(plain(KeyCode::Left)), EditResult::Moved);
        assert_eq!(buf.selected_text(), None);
    }

    #[test]
    fn shift_selects_across_lines_and_joins_them_with_newlines() {
        let mut buf = TextBuffer::new("one\ntwo\nthree".into());
        buf.set_cursor(0, 1);
        buf.handle_key(shift(KeyCode::Down));
        buf.handle_key(shift(KeyCode::End));

        assert_eq!(buf.selected_text().as_deref(), Some("ne\ntwo"));
        assert_eq!(buf.selection_on_line(0, 3), Some(1..3));
        assert_eq!(buf.selection_on_line(1, 3), Some(0..3));
        assert_eq!(buf.selection_on_line(2, 5), None);
    }

    #[test]
    fn selection_counts_chars_not_bytes() {
        let mut buf = TextBuffer::new("a界z".into());
        buf.set_cursor(0, 1);
        buf.handle_key(shift(KeyCode::Right));
        assert_eq!(buf.selected_text().as_deref(), Some("界"));
    }

    #[test_case(KeyModifiers::CONTROL ; "ctrl")]
    #[test_case(KeyModifiers::ALT ; "alt")]
    fn ctrl_shift_word_motion_selects_a_word(word: KeyModifiers) {
        let mut buf = TextBuffer::new("hello big world".into());
        buf.move_end();
        let select_word = key(KeyCode::Left, word | KeyModifiers::SHIFT);

        assert_eq!(buf.handle_key(select_word), EditResult::Moved);
        assert_eq!(buf.selected_text().as_deref(), Some("world"));
        buf.handle_key(select_word);
        assert_eq!(buf.selected_text().as_deref(), Some("big world"));
        buf.handle_key(key(KeyCode::Right, word | KeyModifiers::SHIFT));
        assert_eq!(buf.selected_text().as_deref(), Some(" world"));
    }

    /// Selects chars 3..5 of `hello world`, the `lo`.
    fn with_selection() -> TextBuffer {
        let mut buf = TextBuffer::new("hello world".into());
        buf.set_cursor(0, 5);
        buf.handle_key(shift(KeyCode::Left));
        buf.handle_key(shift(KeyCode::Left));
        assert_eq!(buf.selected_text().as_deref(), Some("lo"));
        buf
    }

    #[test]
    fn typing_replaces_the_selection() {
        let mut buf = with_selection();
        buf.push_char('X');
        assert_eq!(buf.value(), "helX world");
        assert_eq!((buf.y(), buf.x()), (0, 4));
        assert!(!buf.has_selection());
    }

    #[test_case(TextBuffer::remove_char, "hel world" ; "backspace")]
    #[test_case(TextBuffer::delete_char, "hel world" ; "delete")]
    #[test_case(|b| b.remove_word_before_cursor(), "hel world" ; "word_before")]
    #[test_case(|b| b.delete_word_after_cursor(), "hel world" ; "word_after")]
    fn deleting_keys_take_only_the_selection(edit: fn(&mut TextBuffer), expected: &str) {
        let mut buf = with_selection();
        edit(&mut buf);
        assert_eq!(buf.value(), expected);
        assert!(!buf.has_selection());
    }

    #[test]
    fn deleting_across_lines_takes_the_line_break_with_it() {
        let mut buf = TextBuffer::new("ab\ncd".into());
        buf.set_cursor(0, 1);
        buf.handle_key(shift(KeyCode::Down));
        buf.remove_char();
        assert_eq!(buf.value(), "ad");
        assert_eq!((buf.y(), buf.x()), (0, 1));
    }

    #[test]
    fn insert_text_and_kills_take_the_selection_first() {
        let mut buf = TextBuffer::new("hello world".into());
        buf.set_cursor(0, 5);
        buf.handle_key(shift(KeyCode::End));
        buf.insert_text("!");
        assert_eq!(buf.value(), "hello!");

        buf.set_cursor(0, 0);
        buf.handle_key(shift(KeyCode::End));
        buf.kill_to_end_of_line();
        assert_eq!(buf.value(), "");
    }

    #[test]
    fn deselect_reports_whether_a_selection_was_there() {
        let mut buf = TextBuffer::new("abc".into());
        buf.set_cursor(0, 1);
        buf.handle_key(shift(KeyCode::Right));
        buf.handle_key(shift(KeyCode::Left));
        assert!(!buf.has_selection());
        assert!(!buf.deselect());

        buf.handle_key(shift(KeyCode::Right));
        assert!(buf.has_selection());
        assert!(buf.deselect());
        assert!(!buf.has_selection());
    }

    fn press(buf: &mut TextBuffer, code: KeyCode, times: usize) {
        for _ in 0..times {
            buf.handle_key(plain(code));
        }
    }

    fn type_keys(buf: &mut TextBuffer, text: &str) {
        for c in text.chars() {
            press(buf, KeyCode::Char(c), 1);
        }
    }

    /// The text after each undo, until there is nothing left to undo.
    fn undo_all(buf: &mut TextBuffer) -> Vec<String> {
        iter::from_fn(|| buf.undo().map(|_| buf.value())).collect()
    }

    #[test_case("hello", &[""] ; "one_word")]
    #[test_case("hello big world", &["hello big ", "hello ", ""] ; "words")]
    #[test_case("  a   b", &["  a   ", "  ", ""] ; "runs_of_spaces")]
    fn typing_undoes_word_by_word(text: &str, expected: &[&str]) {
        let mut buf = TextBuffer::new(String::new());
        type_keys(&mut buf, text);
        assert_eq!(undo_all(&mut buf), expected);
    }

    #[test_case("one  two", KeyCode::Backspace, &["one  ", "one  two"] ; "backspace")]
    #[test_case("ab\ncd", KeyCode::Backspace, &["ab\n", "ab\ncd"] ; "backspace_over_a_line_break")]
    #[test_case("one  two", KeyCode::Delete, &["  two", "one  two"] ; "delete")]
    #[test_case("ab\ncd", KeyCode::Delete, &["\ncd", "ab\ncd"] ; "delete_over_a_line_break")]
    fn deleting_undoes_word_by_word(text: &str, code: KeyCode, expected: &[&str]) {
        let mut buf = TextBuffer::new(text.into());
        if code == KeyCode::Backspace {
            buf.move_to_end();
        }
        press(&mut buf, code, text.len() + 1);
        assert!(buf.is_empty());
        assert_eq!(undo_all(&mut buf), expected);
    }

    #[test_case(ctrl(KeyCode::Char('w')) ; "ctrl_w")]
    #[test_case(ctrl(KeyCode::Delete) ; "ctrl_delete")]
    #[test_case(ctrl(KeyCode::Char('k')) ; "ctrl_k")]
    #[test_case(alt(KeyCode::Backspace) ; "alt_backspace")]
    #[test_case(alt(KeyCode::Char('d')) ; "alt_d")]
    #[test_case(super_key(KeyCode::Backspace) ; "super_backspace")]
    fn deleting_a_word_or_line_undoes_in_one_step(key: KeyEvent) {
        const TEXT: &str = "one two\nthree four five";
        const CURSOR: (usize, usize) = (1, 8);
        let mut buf = TextBuffer::new(TEXT.into());
        buf.set_cursor(CURSOR.0, CURSOR.1);
        buf.handle_key(key);
        assert_ne!(buf.value(), TEXT);

        assert!(buf.undo().is_some());
        assert_eq!(buf.value(), TEXT);
        assert_eq!((buf.y(), buf.x()), CURSOR);
        assert!(buf.undo().is_none());
    }

    #[test_case(|b| press(b, KeyCode::Left, 1) ; "elsewhere")]
    #[test_case(|b| { press(b, KeyCode::Home, 1); press(b, KeyCode::End, 1); } ; "there_and_back")]
    #[test_case(|b| b.set_cursor(0, 2) ; "click")]
    fn moving_the_cursor_starts_a_new_undo_step(motion: fn(&mut TextBuffer)) {
        let mut buf = TextBuffer::new(String::new());
        type_keys(&mut buf, "ab");
        motion(&mut buf);
        type_keys(&mut buf, "x");
        assert_eq!(undo_all(&mut buf), ["ab", ""]);
    }

    #[test]
    fn replacing_a_selection_starts_a_new_undo_step() {
        let mut buf = TextBuffer::new(String::new());
        type_keys(&mut buf, "hello");
        buf.set_cursor(0, 3);
        buf.set_cursor_extending(0, 5);
        type_keys(&mut buf, "XY");
        assert_eq!(buf.value(), "helXY");
        assert_eq!(undo_all(&mut buf), ["hello", ""]);
    }

    #[test]
    fn deleting_a_selection_undoes_apart_from_the_backspaces_around_it() {
        let mut buf = TextBuffer::new("hello!".into());
        buf.move_to_end();
        press(&mut buf, KeyCode::Backspace, 1);
        buf.set_cursor(0, 3);
        buf.set_cursor_extending(0, 5);
        press(&mut buf, KeyCode::Backspace, 2);
        assert_eq!(buf.value(), "he");
        assert_eq!(undo_all(&mut buf), ["hel", "hello", "hello!"]);
    }

    #[test]
    fn undo_drops_the_selection() {
        let mut buf = TextBuffer::new(String::new());
        type_keys(&mut buf, "one two");
        buf.handle_key(shift(KeyCode::Home));
        assert!(buf.undo().is_some());
        assert!(!buf.has_selection());
        assert_eq!((buf.y(), buf.x()), (0, 4));
    }

    #[test]
    fn an_edit_that_changes_nothing_leaves_no_undo_step() {
        let mut buf = TextBuffer::new("word".into());
        buf.handle_key(ctrl(KeyCode::Char('w')));
        press(&mut buf, KeyCode::Backspace, 1);
        assert!(buf.undo().is_none());
    }

    #[test]
    fn undo_history_drops_its_oldest_steps() {
        const EXTRA: usize = 3;
        let mut buf = TextBuffer::new(String::new());
        for _ in 0..MAX_UNDO + EXTRA {
            buf.edit(EditKind::Single, |buf| buf.insert_text("a"));
        }
        let undone = undo_all(&mut buf);
        assert_eq!(undone.len(), MAX_UNDO);
        assert_eq!(buf.value(), "a".repeat(EXTRA));
    }

    /// Windows without kitty key mode reports Ctrl+Backspace as Ctrl+H, which
    /// the app maps to help; with it the parser produces Backspace+Ctrl.
    #[test]
    fn ctrl_backspace_deletes_a_word() {
        let mut buf = TextBuffer::new("hello world".into());
        buf.set_cursor(0, 11);
        assert_eq!(
            buf.handle_key(ctrl(KeyCode::Backspace)),
            EditResult::Changed
        );
        assert_eq!(buf.value(), "hello ");
    }

    #[test]
    fn kill_to_start_of_line() {
        let mut buf = TextBuffer::new("●hello world".into());
        buf.set_cursor(0, 1);
        buf.kill_to_start_of_line();
        assert_eq!(buf.value(), "hello world");
        assert_eq!(buf.x(), 0);
    }

    fn image(name: &str) -> ImageSource {
        ImageSource::new(ImageMediaType::Png, name.into())
    }

    /// Two images, the cursor behind the marker of the first.
    fn two_images() -> TextBuffer {
        let images = vec![image("first"), image("second")];
        let mut buf = TextBuffer::with_images("a [Image 1] b [Image 2]".into(), images);
        buf.set_cursor(0, 11);
        buf
    }

    #[test_case(KeyCode::Backspace, 11 ; "backspace_behind_it")]
    #[test_case(KeyCode::Delete, 2 ; "delete_before_it")]
    fn a_marker_goes_as_a_whole_with_its_image(code: KeyCode, x: usize) {
        let mut buf = two_images();
        buf.set_cursor(0, x);
        buf.handle_key(plain(code));
        assert_eq!(buf.value(), "a  b [Image 1]");
        assert_eq!(buf.images(), [image("second")]);
        assert_eq!(buf.x(), 2);
    }

    #[test]
    fn undo_brings_back_the_marker_and_the_image() {
        let mut buf = two_images();
        buf.handle_key(plain(KeyCode::Backspace));
        buf.undo();
        assert_eq!(buf.value(), "a [Image 1] b [Image 2]");
        assert_eq!(buf.images(), [image("first"), image("second")]);
    }

    #[test_case(0, 5, 2 ; "near_its_start")]
    #[test_case(0, 8, 11 ; "near_its_end")]
    #[test_case(1, 6, 2 ; "from_the_line_above")]
    fn the_cursor_never_rests_inside_a_marker(y: usize, x: usize, expected: usize) {
        let images = vec![image("first"), image("second")];
        let text = "a [Image 1] b [Image 2]\nsome words";
        let mut buf = TextBuffer::with_images(text.into(), images);
        buf.set_cursor(y, x);
        buf.move_up();
        assert_eq!((buf.y(), buf.x()), (0, expected));
    }

    #[test_case(plain(KeyCode::Right), 2, 11 ; "right_over_it")]
    #[test_case(plain(KeyCode::Left), 11, 2 ; "left_over_it")]
    #[test_case(ctrl(KeyCode::Right), 2, 11 ; "word_right_over_it")]
    #[test_case(alt(KeyCode::Left), 12, 2 ; "word_left_over_it")]
    fn a_motion_steps_over_a_marker_as_a_whole(key: KeyEvent, from: usize, to: usize) {
        let mut buf = two_images();
        buf.set_cursor(0, from);
        buf.handle_key(key);
        assert_eq!(buf.x(), to);
    }

    #[test_case(5, "a x[Image 1] b [Image 2]" ; "near_its_start")]
    #[test_case(8, "a [Image 1]x b [Image 2]" ; "near_its_end")]
    fn typing_where_a_marker_is_goes_beside_it(x: usize, expected: &str) {
        let mut buf = two_images();
        buf.set_cursor(0, x);
        buf.handle_key(plain(KeyCode::Char('x')));
        assert_eq!(buf.value(), expected);
        assert_eq!(buf.images(), [image("first"), image("second")]);
    }

    #[test]
    fn typing_that_completes_a_marker_leaves_the_cursor_behind_it() {
        let mut buf = TextBuffer::with_images("[Imag 1] cd [Image 1]".into(), vec![image("only")]);
        buf.set_cursor(0, "[Imag".len());
        buf.handle_key(plain(KeyCode::Char('e')));
        assert_eq!(buf.value(), "[Image 1] cd [Image 1]");
        assert_eq!(buf.x(), "[Image 1]".len());
    }

    #[test]
    fn a_selection_takes_a_marker_whole_or_not_at_all() {
        let mut buf = two_images();
        buf.set_cursor(0, 0);
        buf.set_cursor_extending(0, 5);
        buf.handle_key(plain(KeyCode::Backspace));
        assert_eq!(buf.value(), "[Image 1] b [Image 2]");
        assert_eq!(buf.images().len(), 2);
    }

    #[test]
    fn a_removed_image_takes_all_its_markers() {
        let images = vec![image("first"), image("second")];
        let text = "[Image 2] x [Image 1] y [Image 2]";
        let mut buf = TextBuffer::with_images(text.into(), images);
        buf.remove_images(|index| index == 1);
        assert_eq!(buf.value(), "x [Image 1] y");
        assert_eq!(buf.images(), [image("first")]);
    }

    #[test]
    fn the_markers_of_later_images_count_down_and_keep_the_cursor() {
        let images = (1..=10).map(|n| image(&n.to_string())).collect();
        let text: Vec<String> = (1..=10).map(|n| format!("[Image {n}]")).collect();
        let mut buf = TextBuffer::with_images(text.join(""), images);
        buf.move_to_end();
        buf.remove_images(|index| index == 0);
        let expected: Vec<String> = (1..=9).map(|n| format!("[Image {n}]")).collect();
        assert_eq!(buf.value(), expected.join(""));
        assert_eq!(buf.images().len(), 9);
        assert_eq!(buf.cursor_byte_offset(), buf.value().len());
    }

    #[test_case(0, 0 ; "cursor_before")]
    #[test_case(12, 13 ; "cursor_inside")]
    #[test_case(27, 14 ; "cursor_after")]
    fn a_link_makes_way_for_the_marker_of_its_image(cursor: usize, expected: usize) {
        const LINK: &str = "![](https://a.b/c.png)";
        let mut buf = TextBuffer::new(format!("see {LINK} x"));
        buf.set_cursor_byte_offset(cursor);
        assert!(buf.replace_with_image(LINK, image("web")));
        assert_eq!(buf.value(), "see [Image 1] x");
        assert_eq!(buf.images(), [image("web")]);
        assert_eq!(buf.cursor_byte_offset(), expected);
        assert!(!buf.replace_with_image(LINK, image("gone")));
    }

    #[test]
    fn text_from_elsewhere_gets_the_markers_it_lacks() {
        let buf = TextBuffer::with_images("caption".into(), vec![image("only")]);
        assert_eq!(buf.value(), "caption [Image 1]");
    }

    #[test_case(ctrl(KeyCode::Char('w')), 14, "a b" ; "word_before")]
    #[test_case(ctrl(KeyCode::Delete), 4, "a b" ; "word_after")]
    #[test_case(alt(KeyCode::Backspace), 10, "a b" ; "word_before_from_inside")]
    fn a_word_delete_takes_a_marker_as_a_whole(key: KeyEvent, x: usize, left: &str) {
        let mut buf = TextBuffer::with_images("a b [Image 1]".into(), vec![image("only")]);
        buf.set_cursor(0, x.min(13));
        buf.handle_key(key);
        assert_eq!(buf.value().trim_end(), left);
        assert!(buf.images().is_empty());
    }

    #[test]
    fn an_image_that_takes_the_place_of_another_is_an_undo_step() {
        let mut buf = TextBuffer::with_images("[Image 1]".into(), vec![image("old")]);
        buf.set_cursor_extending(0, 9);
        let marker = buf.next_marker();
        buf.attach_image(image("new"), &marker);
        assert_eq!(buf.value(), "[Image 1]");
        assert_eq!(buf.images(), [image("new")]);
        buf.undo();
        assert_eq!(buf.images(), [image("old")]);
    }
}
