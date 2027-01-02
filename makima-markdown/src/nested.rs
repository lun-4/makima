//! A code block tagged `markdown` or `md` is drawn as a document of its own. Its text is
//! the code, whose pieces lie apart in a list or quote, so every place in it has to be
//! told where it is in the text around it.

use std::ops::Range;

use crate::render::Source;
use crate::split_fence;

const MARKDOWN_LANGUAGES: [&str; 2] = ["markdown", "md"];
/// Each document is parsed and drawn in a frame of its own, and a fence with a language
/// cannot close a block, so a long run of them must not set the stack depth.
pub(crate) const MAX_DOCUMENTS: usize = 4;

/// Whether a code block with `fence` is drawn as a document, inside `documents` others.
pub(crate) fn holds_document(fence: &str, documents: usize) -> bool {
    documents < MAX_DOCUMENTS && is_markdown(fence)
}

/// Whether the fence of a code block says that it holds Markdown.
fn is_markdown(fence: &str) -> bool {
    let language = split_fence(fence).1.split_whitespace().next();
    language.is_some_and(|language| {
        MARKDOWN_LANGUAGES
            .iter()
            .any(|markdown| language.eq_ignore_ascii_case(markdown))
    })
}

pub(crate) struct Nested {
    pub(crate) text: String,
    /// Where each piece of the code starts in `text`, and where it is in the text around it.
    pieces: Vec<(usize, Range<usize>)>,
}

impl Nested {
    pub(crate) fn new(outer: &str, code: &[Range<usize>]) -> Self {
        let mut text = String::new();
        let mut pieces = Vec::with_capacity(code.len());
        for piece in code {
            pieces.push((text.len(), piece.clone()));
            text.push_str(&outer[piece.clone()]);
        }
        Self { text, pieces }
    }

    /// The place in the text around for `at` in `text`. An end at the end of a piece
    /// stays in that piece, and does not move to the start of the next.
    fn outer(&self, at: usize, is_end: bool) -> usize {
        let after = self.pieces.partition_point(
            |(start, _)| {
                if is_end { *start < at } else { *start <= at }
            },
        );
        match after.checked_sub(1).map(|piece| &self.pieces[piece]) {
            Some((start, outer)) => outer.start + (at - start),
            None => self.pieces.first().map_or(0, |(_, outer)| outer.start),
        }
    }

    pub(crate) fn outer_source(&self, source: &Source) -> Source {
        match source {
            Source::None => Source::None,
            Source::Text(range) => {
                let start = self.outer(range.start, false);
                let end = if range.is_empty() {
                    start
                } else {
                    self.outer(range.end, true)
                };
                Source::Text(start..end)
            }
            Source::Marker { depth, start } => Source::Marker {
                depth: *depth,
                start: start.map(|start| self.outer(start, false)),
            },
        }
    }

    /// The place in `text` for `at` in the text around it, or the nearest one.
    pub(crate) fn inner(&self, at: usize) -> usize {
        self.pieces
            .iter()
            .find(|(_, outer)| at <= outer.end)
            .map_or(self.text.len(), |(start, outer)| {
                start + at.saturating_sub(outer.start)
            })
    }

    pub(crate) fn inner_range(&self, range: &Range<usize>) -> Range<usize> {
        self.inner(range.start)..self.inner(range.end)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use test_case::test_case;

    const IN_A_LIST: &str = "- ```md\n  a\n  bc\n  ```";

    fn in_a_list() -> Nested {
        let a = IN_A_LIST.find('a').unwrap();
        let b = IN_A_LIST.find('b').unwrap();
        Nested::new(IN_A_LIST, &[a..a + 2, b..b + 3])
    }

    #[test_case("```md", true; "md")]
    #[test_case("~~~ Markdown title", true; "markdown_with_more_info")]
    #[test_case("```mdx", false; "other_language")]
    #[test_case("```", false; "no_language")]
    fn markdown_fences(fence: &str, expected: bool) {
        assert_eq!(is_markdown(fence), expected);
    }

    #[test]
    fn places_go_there_and_back() {
        let nested = in_a_list();
        assert_eq!(nested.text, "a\nbc\n");
        for (at, _) in nested.text.char_indices() {
            assert_eq!(nested.inner(nested.outer(at, false)), at);
        }
    }

    #[test_case(0..2, "a\n"; "first_piece")]
    #[test_case(2..4, "bc"; "second_piece")]
    #[test_case(1..2, "\n"; "end_of_a_piece")]
    fn sources_point_at_the_same_text(inner: Range<usize>, expected: &str) {
        let nested = in_a_list();
        assert_eq!(&nested.text[inner.clone()], expected);
        let Source::Text(outer) = nested.outer_source(&Source::Text(inner)) else {
            panic!("a text source stays one");
        };
        assert_eq!(&IN_A_LIST[outer], expected);
    }
}
