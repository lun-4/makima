//! Markdown parser and width-aware renderer.
//!
//! `pulldown-cmark` parses, and [`parse`] turns its events into a tree of [`Block`]s.
//! The tree holds byte ranges of the parsed text instead of copies of it, so every
//! span can be traced back to its source.
//!
//! A span has two orthogonal axes: `SpanKind` (text vs code) and `Emphasis` (bold,
//! italic, strike). They compose freely, so `***x***` is bold+italic, and code inside
//! bold keeps both.

mod mask;
mod parse;
pub mod render;

use std::ops::Range;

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
    Checkbox { checked: bool },
}

/// Text to draw in one style: `range` of the source, without its delimiters.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct InlineSpan {
    pub range: Range<usize>,
    pub kind: SpanKind,
    pub emphasis: Emphasis,
}

pub type InlineLine = Vec<InlineSpan>;

/// More than one line only where the source has a `<br>`.
pub type Cell = Vec<InlineLine>;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Block {
    /// One line of a paragraph, as broken in the source. Empty for a blank line.
    Line(InlineLine),
    Heading(InlineLine),
    Rule,
    Code {
        lang: String,
        /// In a list or quote, every line is a piece of its own.
        code: Vec<Range<usize>>,
    },
    Table {
        rows: Vec<Vec<Cell>>,
        header_end: usize,
    },
    Quote(Vec<Block>),
    Item {
        /// Drawn in front of the first line, with the indentation of the list.
        marker: String,
        blocks: Vec<Block>,
    },
}
