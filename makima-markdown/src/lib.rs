//! Markdown parser and width-aware renderer.
//!
//! `pulldown-cmark` parses, and [`parse`] turns its events into a tree of [`Block`]s.
//! The tree holds byte ranges of the parsed text instead of copies of it, so every
//! span can be traced back to its source.
//!
//! A span has two orthogonal axes: `SpanKind` (text vs code) and `Emphasis` (bold,
//! italic, strike). They compose freely, so `***x***` is bold+italic, and code inside
//! bold keeps both.

mod copy;
mod mask;
mod nested;
mod parse;
pub mod render;
pub mod table;
#[cfg(test)]
mod test_documents;
mod url;

use std::ops::Range;

pub use copy::{Position, Selection, starts_with_text};
pub use parse::{block_starts, parse};

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Emphasis {
    pub bold: bool,
    pub italic: bool,
    pub strike: bool,
    pub underline: bool,
}

impl Emphasis {
    pub const BOLD: Self = Self {
        bold: true,
        italic: false,
        strike: false,
        underline: false,
    };
    pub const ITALIC: Self = Self {
        bold: false,
        italic: true,
        strike: false,
        underline: false,
    };
    pub const STRIKE: Self = Self {
        bold: false,
        italic: false,
        strike: true,
        underline: false,
    };
    pub const UNDERLINE: Self = Self {
        bold: false,
        italic: false,
        strike: false,
        underline: true,
    };

    pub fn merge(self, other: Self) -> Self {
        Self {
            bold: self.bold || other.bold,
            italic: self.italic || other.italic,
            strike: self.strike || other.strike,
            underline: self.underline || other.underline,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SpanKind {
    Text,
    Code,
    Checkbox {
        checked: bool,
    },
    /// The text of a link, or a bare URL.
    Link,
    /// The URL of a link with the parentheses around it.
    LinkTarget,
}

/// Text to draw in one style: `range` of the source, without its delimiters.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct InlineSpan {
    pub range: Range<usize>,
    pub kind: SpanKind,
    pub emphasis: Emphasis,
}

/// `range` is the source of the line with its delimiters, and without what its containers
/// put in front of it.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct InlineLine {
    pub range: Range<usize>,
    pub spans: Vec<InlineSpan>,
}

/// More than one line only where the source has a `<br>`.
pub type Cell = Vec<InlineLine>;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Row {
    pub range: Range<usize>,
    pub cells: Vec<Cell>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Marker {
    /// Blanks in front of the list, beyond what its container asks for.
    pub indent: usize,
    /// The number to show, which can differ from the one in the source.
    pub number: Option<u64>,
    pub range: Range<usize>,
}

impl Marker {
    /// The marker with the blank that follows it. `bullet` is used for unordered items.
    pub(crate) fn text(&self, source: &str, bullet: &str) -> String {
        let indent = " ".repeat(self.indent);
        match self.number {
            Some(number) => {
                let delimiter = &source[self.range.end - 1..self.range.end];
                format!("{indent}{number}{delimiter} ")
            }
            None => format!("{indent}{bullet} "),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Block {
    /// One line of a paragraph, as broken in the source. Without spans for a blank line.
    Line(InlineLine),
    Heading {
        level: usize,
        line: InlineLine,
    },
    Rule(Range<usize>),
    Code {
        /// The opening fence with its language. Indented code has none.
        fence: Option<Range<usize>>,
        /// In a list or quote, every line is a piece of its own.
        code: Vec<Range<usize>>,
    },
    Table {
        /// The row of dashes below the header.
        separator: Range<usize>,
        rows: Vec<Row>,
        header_end: usize,
    },
    Quote(Vec<Block>),
    Item {
        marker: Marker,
        blocks: Vec<Block>,
    },
}

/// Fence characters in front of the language.
pub(crate) fn split_fence(fence: &str) -> (&str, &str) {
    let lang = fence.trim_start_matches(['`', '~']);
    (&fence[..fence.len() - lang.len()], lang.trim())
}

/// The lines of a code block, without their line ends.
pub(crate) fn code_lines(text: &str, code: &[Range<usize>]) -> Vec<Range<usize>> {
    let mut lines: Vec<Range<usize>> = Vec::new();
    let mut continues = false;
    for piece in code {
        let mut start = piece.start;
        for line in text[piece.clone()].split_inclusive('\n') {
            let end = start + line.trim_end_matches('\n').len();
            match lines.last_mut() {
                Some(last) if continues => last.end = end.max(last.end),
                _ => lines.push(start..end),
            }
            start += line.len();
            continues = !line.ends_with('\n');
        }
    }
    lines
}
