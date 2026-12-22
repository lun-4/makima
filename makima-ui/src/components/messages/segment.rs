use std::ops::Range;
use std::sync::Arc;

use crate::render_worker::RenderWorker;
use crate::repaint::Dirty;
use crate::terminal_image::InlineImage;
use crate::wrap;
use makima_providers::ImageSource;

use super::super::ToolStatus;
use super::super::code_view::SectionFlags;
use super::super::tool_display::{HighlightRequest, ToolLines};
use ratatui::text::{Line, Span};
use std::cell::Cell;

/// Names a row for as long as its message is shown. Rows come and go around it,
/// so an index into them does not.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum RowName {
    /// A message that is not a call, by its index.
    Message(usize),
    /// A call, by its id.
    Call(String),
    /// The instruction files that a call loaded.
    Instructions(String),
}

#[derive(Clone, Copy, Default)]
struct CachedHeight {
    at_width: u16,
    height: u32,
}

#[derive(Default, PartialEq, Eq)]
struct HighlightKey {
    has_output: bool,
    theme_gen: u64,
}

impl HighlightKey {
    /// The caller passes the generation rather than the key reading a global:
    /// the panel holds the provider that owns it, and a missed call site would
    /// silently splice old-palette lines back in.
    fn from_request(hl: Option<&HighlightRequest>, theme_gen: u64) -> Self {
        Self {
            has_output: hl.is_some_and(|h| h.output.is_some()),
            theme_gen,
        }
    }
}

#[derive(Default)]
pub(super) struct Segment {
    lines: Vec<Line<'static>>,
    pub images: Vec<InlineImage>,
    /// `None` for the blank row between two others.
    pub name: Option<RowName>,
    /// The message this row belongs to.
    pub owner: usize,
    /// Columns this row starts right of the outermost ones.
    pub indent: u16,
    pub truncation: SectionFlags,
    cached_height: Cell<Option<CachedHeight>>,
    pending_highlight: Option<u64>,
    highlight_range: Option<(usize, usize)>,
    highlight_key: HighlightKey,
    pub spinner_lines: Vec<(usize, usize)>,
    pub child_labels: Vec<(usize, usize)>,
    snapshot_base: Option<usize>,
    /// Set for tool calls, whose label chip shows it.
    pub status: Option<ToolStatus>,
    /// Lines were laid out at a width or theme that is no longer current.
    /// Cleared by `set_lines` (whole vector replaced) and up front by
    /// `reflow_segment`; partial splices (`apply_highlight_result`) leave it
    /// set so the segment still reflows later.
    pub(super) stale: bool,
    /// The width a message was laid out for. Copying lays it out again to find the
    /// source of each line, which is far less to keep than the sources themselves.
    pub(super) layout_width: u16,
}

impl Segment {
    pub fn new(name: RowName, owner: usize) -> Self {
        Self {
            name: Some(name),
            owner,
            ..Self::default()
        }
    }

    /// A row that shows {lines}, whatever they come from.
    #[cfg(test)]
    pub fn drawn(name: Option<RowName>, lines: Vec<Line<'static>>) -> Self {
        Self {
            name,
            lines,
            ..Self::default()
        }
    }

    pub fn spacer(owner: usize) -> Self {
        Self {
            lines: vec![Line::default()],
            owner,
            ..Self::default()
        }
    }

    /// The columns the text of this row wraps to in a transcript {width} wide.
    pub fn text_width(&self, width: u16) -> u16 {
        width.saturating_sub(self.indent)
    }

    pub fn lines(&self) -> &[Line<'static>] {
        &self.lines
    }

    pub fn set_lines(&mut self, lines: Vec<Line<'static>>) {
        self.lines = lines;
        self.stale = false;
        self.invalidate_height();
    }

    pub fn set_message_lines(&mut self, lines: Vec<Line<'static>>, width: u16) {
        self.set_lines(lines);
        self.layout_width = width;
    }

    /// Height in the document layout. While `stale` is set this is the height
    /// measured at an older width, which is what keeps a resize off the
    /// O(transcript) path: re-measuring means re-wrapping every line.
    ///
    /// Render, `segment_at_row` and the scrollbar all read this same number so
    /// the layout stays self consistent, and `reflow_viewport` keeps every
    /// segment the viewport can reach fresh. A caller that re-wraps the lines
    /// itself has to use `drawn_height`, or it disagrees with the layout by
    /// however much the width moved.
    pub fn height(&self, width: u16) -> u32 {
        self.images
            .iter()
            .fold(self.text_height(width), |height, image| {
                height.saturating_add(image.height().into())
            })
    }

    pub fn set_images(
        &mut self,
        sources: impl Iterator<Item = (ImageSource, Option<&'static str>)>,
    ) {
        let mut previous = std::mem::take(&mut self.images).into_iter();
        self.images = sources
            .map(|(source, fallback)| {
                previous
                    .next()
                    .filter(|image| Arc::ptr_eq(&image.source().data, &source.data))
                    .unwrap_or_else(|| InlineImage::new(source, fallback))
            })
            .collect();
    }

    pub fn poll_images(&mut self) -> Dirty {
        Dirty::any(self.images.iter_mut().map(InlineImage::poll))
    }

    pub fn release_images(&mut self) {
        for image in &mut self.images {
            image.release();
        }
    }

    pub fn text_height(&self, width: u16) -> u32 {
        if let Some(c) = self.cached_height.get()
            && (c.at_width == width || self.stale)
        {
            return c.height;
        }
        let h = wrap::total_rows(&self.lines, self.text_width(width));
        self.cached_height.set(Some(CachedHeight {
            at_width: width,
            height: h,
        }));
        h
    }

    /// Rows the lines really take at `width`, ignoring the cache. Same as
    /// `height` for any segment that is not stale.
    pub fn drawn_height(&self, width: u16) -> u32 {
        wrap::total_rows(&self.lines, self.text_width(width))
    }

    /// Maps a display row (after wrapping) back to the source line index.
    pub fn source_line_at(&self, rel_row: u32, width: u16) -> Option<usize> {
        self.rows_from(rel_row, width).line()
    }

    /// The line drawn at a display row, and the bytes of it in one cell of that row.
    pub fn grapheme_at(&self, row: u32, col: u16, width: u16) -> Option<(usize, Range<usize>)> {
        let walk = self.rows_from(row, width);
        let line = walk.line()?;
        let grapheme = wrap::grapheme_at(
            &self.lines[line],
            self.text_width(width),
            row - walk.row,
            col,
        );
        Some((line, grapheme))
    }

    /// A cursor parked on the source line that covers display row `start_row`.
    pub fn rows_from(&self, start_row: u32, width: u16) -> RowWalk<'_> {
        RowWalk::new(&self.lines, start_row, self.text_width(width))
    }

    /// Maps a source line to a 1-based row in the tool's live buffer, or 0
    /// for lines outside it (header etc.). The Lua click-row contract is
    /// computed here and nowhere else, from the base recorded when the
    /// buffer snapshot was laid out.
    pub fn buf_row(&self, source_line: usize) -> usize {
        match self.snapshot_base {
            Some(base) if source_line >= base => source_line - base + 1,
            _ => 0,
        }
    }

    fn invalidate_height(&self) {
        self.cached_height.set(None);
    }

    pub fn update_spinners(&mut self, span: &Span<'static>) {
        for &(line_idx, span_idx) in &self.spinner_lines {
            if let Some(line) = self.lines.get_mut(line_idx)
                && line.spans.len() > span_idx
            {
                line.spans[span_idx] = span.clone();
            }
        }
    }

    fn reuse_highlight(
        &self,
        key: &HighlightKey,
        new_range: (usize, usize),
    ) -> Option<Vec<Line<'static>>> {
        if self.pending_highlight.is_some() || self.highlight_key != *key {
            return None;
        }
        let (s, e) = self.highlight_range?;
        if s > e || e > self.lines.len() {
            return None;
        }
        if (e - s) != (new_range.1 - new_range.0) {
            return None;
        }
        Some(self.lines[s..e].to_vec())
    }

    pub fn apply_highlight(&mut self, tl: ToolLines, worker: &RenderWorker, theme_gen: u64) {
        self.pending_highlight = tl.send_highlight(worker);
        self.highlight_range = tl.highlight.as_ref().map(|h| h.range);
        self.highlight_key = HighlightKey::from_request(tl.highlight.as_ref(), theme_gen);
        self.spinner_lines = tl.spinner_lines;
        self.child_labels = tl.child_labels;
        self.snapshot_base = tl.snapshot_base;
        self.status = Some(tl.status);
        self.truncation = tl.truncation;
        self.set_lines(tl.lines);
    }

    pub fn update_with_reuse(&mut self, mut tl: ToolLines, worker: &RenderWorker, theme_gen: u64) {
        let key = HighlightKey::from_request(tl.highlight.as_ref(), theme_gen);
        let reused = tl.highlight.as_ref().and_then(|req| {
            let hl_lines = self.reuse_highlight(&key, req.range)?;
            let (s, _) = req.range;
            let new_end = s + hl_lines.len();
            tl.lines.splice(s..req.range.1, hl_lines);
            Some((s, new_end))
        });
        self.truncation = tl.truncation;
        if let Some((s, e)) = reused {
            self.set_lines(tl.lines);
            self.highlight_range = Some((s, e));
            self.pending_highlight = None;
            self.spinner_lines = tl.spinner_lines;
            self.child_labels = tl.child_labels;
            self.snapshot_base = tl.snapshot_base;
            self.status = Some(tl.status);
        } else {
            self.apply_highlight(tl, worker, theme_gen);
        }
    }

    pub fn matches_pending_highlight(&self, id: u64) -> bool {
        self.pending_highlight == Some(id)
    }

    pub fn apply_highlight_result(&mut self, lines: Vec<Line<'static>>) {
        if let Some((start, end)) = self.highlight_range {
            let new_end = start + lines.len();
            self.lines.splice(start..end, lines);
            self.highlight_range = Some((start, new_end));
            self.shift_after(end, new_end as isize - end as isize);
            self.invalidate_height();
        }
        self.pending_highlight = None;
    }

    /// Keeps recorded line positions (spinners, child labels, buffer base) in step when
    /// a splice changes the number of lines before them.
    fn shift_after(&mut self, from: usize, delta: isize) {
        if delta == 0 {
            return;
        }
        let shift = |v: &mut usize| {
            if *v >= from {
                *v = v.saturating_add_signed(delta);
            }
        };
        for (line, _) in self.spinner_lines.iter_mut().chain(&mut self.child_labels) {
            shift(line);
        }
        if let Some(base) = &mut self.snapshot_base {
            shift(base);
        }
    }
}

/// Cursor over a segment's display rows. It only moves forward and measures
/// each source line once, so re-rendering a tall segment in pieces costs one
/// measure of it, not one per piece.
pub struct RowWalk<'a> {
    lines: &'a [Line<'static>],
    measure: wrap::Measure,
    next_line: usize,
    /// Display row the line at `next_line` starts on.
    row: u32,
}

impl<'a> RowWalk<'a> {
    /// A cursor parked on the line of {lines} that covers display row
    /// {start_row}.
    pub fn new(lines: &'a [Line<'static>], start_row: u32, width: u16) -> Self {
        let mut walk = Self {
            lines,
            measure: wrap::Measure::new(width),
            next_line: 0,
            row: 0,
        };
        walk.seek(start_row);
        walk
    }

    /// The source line the cursor sits on, or `None` past the last row.
    pub fn line(&self) -> Option<usize> {
        (self.next_line < self.lines.len()).then_some(self.next_line)
    }

    /// The next source lines, covering `max_rows` display rows or the single
    /// line that overshoots them, and the rows they cover. Wrapping is per
    /// source line, so drawing this slice at `rows.start` draws exactly what
    /// the whole segment would draw there.
    ///
    /// While a line is left one is always taken, so a loop over this moves and
    /// ends even at `max_rows` of zero.
    pub fn next_chunk(&mut self, max_rows: u32) -> Option<(&'a [Line<'static>], Range<u32>)> {
        let (start, top) = (self.next_line, self.row);
        while let Some(line) = self.lines.get(self.next_line) {
            self.next_line += 1;
            self.row = self.row.saturating_add(self.measure.rows(line));
            if self.row - top >= max_rows {
                break;
            }
        }
        (self.next_line > start).then(|| (&self.lines[start..self.next_line], top..self.row))
    }

    /// The lines that cover the display rows {rows}, which start on the line
    /// the cursor sits on, and how many rows of the first line lie above them.
    pub fn next_chunk_covering(&mut self, rows: Range<u32>) -> Option<(&'a [Line<'static>], u32)> {
        let (lines, drawn) = self.next_chunk(rows.end - self.row)?;
        Some((lines, rows.start - drawn.start))
    }

    /// Backs up to the start of the line covering `target`, or off the end.
    fn seek(&mut self, target: u32) {
        while let Some(line) = self.lines.get(self.next_line) {
            let end = self.row.saturating_add(self.measure.rows(line));
            if end > target {
                break;
            }
            self.next_line += 1;
            self.row = end;
        }
    }
}

/// A place in the transcript that stays put while rows around it change.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Anchor {
    pub row: RowName,
    /// Rows below the top of the named row. Negative on the blank row above it.
    pub offset: i64,
}

pub(super) struct SegmentCache {
    segments: Vec<Segment>,
    msg_count: usize,
}

impl SegmentCache {
    pub fn new() -> Self {
        Self {
            segments: Vec::new(),
            msg_count: 0,
        }
    }

    pub fn clear(&mut self) {
        self.segments.clear();
        self.msg_count = 0;
    }

    #[cfg(test)]
    pub fn push(&mut self, seg: Segment) {
        self.segments.push(seg);
    }

    /// Where the rows of message {owner} are, the blank one above it included.
    pub fn rows_of(&self, owner: usize) -> Range<usize> {
        let start = self.segments.partition_point(|seg| seg.owner < owner);
        let end = self.segments.partition_point(|seg| seg.owner <= owner);
        start..end
    }

    pub fn take(&mut self, rows: Range<usize>) -> Vec<Segment> {
        self.segments.drain(rows).collect()
    }

    pub fn insert_all(&mut self, at: usize, segments: Vec<Segment>) {
        self.segments.splice(at..at, segments);
    }

    pub fn needs_rebuild(&self, msg_len: usize) -> bool {
        self.msg_count != msg_len
    }

    pub fn mark_built(&mut self, count: usize) {
        self.msg_count = count;
    }

    pub fn msg_count(&self) -> usize {
        self.msg_count
    }

    pub fn total_height(&self, width: u16) -> u32 {
        self.segments.iter().map(|s| s.height(width)).sum()
    }

    pub fn segment_at_row(&self, doc_row: u32, width: u16) -> Option<(usize, &Segment, u32)> {
        let mut cumulative: u32 = 0;
        for (i, seg) in self.segments.iter().enumerate() {
            let seg_start = cumulative;
            cumulative += seg.height(width);
            if doc_row < cumulative {
                return Some((i, seg, seg_start));
            }
        }
        None
    }

    /// The row at or below {doc_row} that has a name, and how far {doc_row} is
    /// from its top. It finds its place again after other rows changed, which a
    /// bare document-line offset does not.
    pub fn anchor_at(&self, doc_row: u32, width: u16) -> Option<Anchor> {
        let (index, _, mut start) = self.segment_at_row(doc_row, width)?;
        for seg in &self.segments[index..] {
            if let Some(name) = &seg.name {
                return Some(Anchor {
                    row: name.clone(),
                    offset: i64::from(doc_row) - i64::from(start),
                });
            }
            start = start.saturating_add(seg.height(width));
        }
        None
    }

    /// Where {anchor} sits now, clamped in case its row shrank. `None` if the row
    /// is gone.
    pub fn anchor_offset(&self, anchor: &Anchor, width: u16) -> Option<u32> {
        let index = self.find(&anchor.row)?;
        let last_row = self.segments[index].height(width).saturating_sub(1);
        let top = i64::from(self.top_of(index, width));
        let offset = anchor.offset.min(last_row.into());
        Some(u32::try_from(top + offset).unwrap_or(0))
    }

    /// The document row that the segment at {index} starts on.
    pub fn top_of(&self, index: usize, width: u16) -> u32 {
        self.segments[..index].iter().map(|s| s.height(width)).sum()
    }

    pub fn segments(&self) -> &[Segment] {
        &self.segments
    }

    pub fn segments_mut(&mut self) -> &mut [Segment] {
        &mut self.segments
    }

    pub fn get(&self, idx: usize) -> Option<&Segment> {
        self.segments.get(idx)
    }

    pub fn get_mut(&mut self, idx: usize) -> Option<&mut Segment> {
        self.segments.get_mut(idx)
    }

    pub fn find(&self, name: &RowName) -> Option<usize> {
        self.segments
            .iter()
            .rposition(|seg| seg.name.as_ref() == Some(name))
    }

    pub fn len(&self) -> usize {
        self.segments.len()
    }

    pub fn mark_all_width_stale(&mut self) {
        for seg in &mut self.segments {
            seg.stale = true;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::theme;
    use crate::theme::ThemesProvider;
    use test_case::test_case;

    const OTHER_THEME: &str = "dracula";

    fn seg_with_base(line_count: usize, base: Option<usize>) -> Segment {
        Segment {
            lines: (0..line_count)
                .map(|i| Line::raw(format!("l{i}")))
                .collect(),
            snapshot_base: base,
            ..Segment::default()
        }
    }

    #[test_case(Some(1), 0, 0 ; "header_maps_to_zero")]
    #[test_case(Some(1), 1, 1 ; "first_snapshot_line_is_row_one")]
    #[test_case(Some(1), 4, 4 ; "later_line_offsets_from_base")]
    #[test_case(Some(3), 2, 0 ; "pre_snapshot_line_maps_outside_the_buf")]
    #[test_case(Some(3), 5, 3 ; "later_base_shifts_rows")]
    #[test_case(None, 2, 0 ; "zero_without_snapshot")]
    fn buf_row_maps_source_lines_through_snapshot_base(
        base: Option<usize>,
        source_line: usize,
        expected: usize,
    ) {
        let seg = seg_with_base(6, base);
        assert_eq!(seg.buf_row(source_line), expected);
    }

    #[test]
    fn reuse_highlight_keys_on_theme_not_width() {
        use crate::components::code_view::RenderLimits;
        use makima_agent::ToolOutput;
        use std::sync::Arc;

        let _guard = theme::theme_test_guard();
        let p = theme::InMemoryThemesProvider::bundled();
        let output = Arc::new(ToolOutput::ReadCode {
            path: "f.rs".into(),
            start_line: 1,
            lines: vec!["fn main() {}".into()],
            total_lines: 1,
            instructions: None,
        });
        let key = || {
            HighlightKey::from_request(
                Some(&HighlightRequest {
                    range: (1, 3),
                    input: None,
                    output: Some(Arc::clone(&output)),
                    limits: RenderLimits {
                        script: 0,
                        output: 0,
                    },
                }),
                p.generation(),
            )
        };
        let seg = Segment {
            highlight_key: key(),
            highlight_range: Some((1, 3)),
            lines: vec![
                Line::raw("h"),
                Line::raw("a"),
                Line::raw("b"),
                Line::raw("t"),
            ],
            ..Segment::default()
        };

        // Highlighted lines are source lines, not wrapped rows (the worker
        // job carries no width), so the key deliberately omits width.
        assert!(
            seg.reuse_highlight(&key(), (1, 3)).is_some(),
            "reuse must fire across a width change; highlight lines are width-independent"
        );

        p.install(OTHER_THEME).unwrap();
        assert!(
            seg.reuse_highlight(&key(), (1, 3)).is_none(),
            "theme mismatch must force a fresh highlight, not splice old-palette lines"
        );
    }

    fn rows(rows: &[(Option<RowName>, u32)]) -> SegmentCache {
        let mut cache = SegmentCache::new();
        for (name, height) in rows {
            let lines = (0..*height).map(|_| Line::raw("row")).collect();
            cache.push(Segment::drawn(name.clone(), lines));
        }
        cache
    }

    #[test_case(0, 1 ; "first_row")]
    #[test_case(2, 5 ; "blank_row_goes_with_the_one_below")]
    #[test_case(4, 7 ; "inside_a_row")]
    #[test_case(5, 7 ; "row_that_shrank")]
    fn an_anchor_finds_its_row_after_others_changed(doc_row: u32, expected: u32) {
        const WIDTH: u16 = 80;
        let first = || Some(RowName::Message(0));
        let second = || Some(RowName::Call("second".into()));
        let before = rows(&[(first(), 2), (None, 1), (second(), 3)]);
        let after = rows(&[
            (None, 1),
            (first(), 2),
            (None, 1),
            (Some(RowName::Call("new".into())), 1),
            (None, 1),
            (second(), 2),
        ]);
        let anchor = before.anchor_at(doc_row, WIDTH).unwrap();
        assert_eq!(after.anchor_offset(&anchor, WIDTH), Some(expected));
    }

    #[test]
    fn an_indented_row_wraps_to_what_is_left_of_the_width() {
        let mut row = Segment::drawn(None, vec![Line::raw("abcdef")]);
        assert_eq!(row.height(6), 1);
        row.indent = 2;
        row.invalidate_height();
        assert_eq!(row.height(6), 2);
        assert_eq!(row.source_line_at(1, 6), Some(0));
        assert_eq!(row.source_line_at(2, 6), None);
    }

    #[test_case(4, 6 ; "splice_grows")]
    #[test_case(1, 3 ; "splice_shrinks")]
    fn highlight_splice_shifts_spinners_and_base(replacement_lines: usize, expected_base: usize) {
        let mut seg = seg_with_base(8, Some(4));
        seg.highlight_range = Some((1, 3));
        seg.spinner_lines = vec![(0, 0), (5, 1)];
        seg.child_labels = vec![(5, 1)];
        seg.apply_highlight_result((0..replacement_lines).map(|_| Line::raw("hl")).collect());
        let delta = expected_base as isize - 4;
        assert_eq!(seg.snapshot_base, Some(expected_base));
        assert_eq!(
            seg.spinner_lines,
            vec![(0, 0), (5usize.saturating_add_signed(delta), 1)],
            "positions before the splice stay, after it shift by the delta"
        );
        assert_eq!(
            seg.child_labels,
            vec![(5usize.saturating_add_signed(delta), 1)]
        );
    }
}
