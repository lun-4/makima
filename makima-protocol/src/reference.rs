//! `@prefix:value` references that plugins offer and expand. Plain `@path`
//! references are [`files`](crate::files).

use std::ops::Range;

use makima_domain::ModelId;
use serde::{Deserialize, Serialize};

use crate::buffer::Span;
use crate::key::is_false;

/// A plugin refused the text; the error message is for the user.
pub const EXPANSION_REFUSED_CODE: i64 = -32017;

/// Where the user types the text that holds the references. A plugin may
/// offer or expand its references in some of them only.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InputSurface {
    /// The field where messages are written.
    #[default]
    Prompt,
    /// An answer of the user's own, or the feedback, in a form that the question tool shows.
    Question,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReferenceListParams {
    pub mode: String,
    pub models: Vec<ModelId>,
    #[serde(default)]
    pub surface: InputSurface,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReferenceList {
    pub items: Vec<ReferenceItem>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReferenceItem {
    pub label: String,
    /// Names the item's look in the client's theme.
    pub kind: String,
    /// Replaces the whole token, `@` included.
    pub insertion: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExpandParams {
    pub text: String,
    #[serde(default)]
    pub surface: InputSurface,
}

/// A refusal is an error response with [`EXPANSION_REFUSED_CODE`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Expansion {
    pub text: String,
}

/// An intent token such as `<skill:rev>`, which an expander leaves in the text of a message.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct IntentToken {
    pub prefix: String,
    pub value: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RenderParams {
    pub tokens: Vec<IntentToken>,
}

/// One for each token that was asked for, in its order.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Renderings {
    pub renderings: Vec<Option<Rendering>>,
}

/// How a plugin draws a token. Without one, or when its renderer fails, the token stays as it is.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Rendering {
    /// In place of the token where there is only text: a title, a search, the queue.
    pub text: String,
    pub spans: Vec<Span>,
    /// Each span is a part of a chip, filled with the color of its style.
    #[serde(default, skip_serializing_if = "is_false")]
    pub chip: bool,
}

/// The intent tokens in {text}, each with its byte range, `<` and `>` included. A prefix starts with
/// an ASCII letter and has letters, digits, `_` and `-`; the value has no `<`, `>` or line break.
pub fn intent_tokens(text: &str) -> impl Iterator<Item = (Range<usize>, IntentToken)> + '_ {
    let is_prefix = |c: char| c.is_ascii_alphanumeric() || c == '_' || c == '-';
    text.match_indices('<').filter_map(move |(start, _)| {
        let rest = &text[start + 1..];
        let prefix_len = rest.find(|c| !is_prefix(c)).unwrap_or(rest.len());
        let prefix = &rest[..prefix_len];
        let value = rest[prefix_len..].strip_prefix(':')?;
        let close = value.find(['>', '<', '\n'])?;
        let is_token = prefix.starts_with(|c: char| c.is_ascii_alphabetic())
            && close > 0
            && value[close..].starts_with('>');
        is_token.then(|| {
            let end = start + 1 + prefix_len + 1 + close + 1;
            let token = IntentToken {
                prefix: prefix.to_owned(),
                value: value[..close].to_owned(),
            };
            (start..end, token)
        })
    })
}

#[cfg(test)]
mod tests {
    use test_case::test_case;

    use super::*;

    #[test_case("<skill:rev> do x", &[(0..11, "skill", "rev")] ; "at_the_start")]
    #[test_case("use <model:zai/glm-5>.", &[(4..21, "model", "zai/glm-5")] ; "inside_a_sentence")]
    #[test_case("<a:b><c:d>", &[(0..5, "a", "b"), (5..10, "c", "d")] ; "side_by_side")]
    #[test_case("<skill:>", &[] ; "empty_value")]
    #[test_case("<:rev>", &[] ; "empty_prefix")]
    #[test_case("<1a:rev>", &[] ; "prefix_starts_with_a_digit")]
    #[test_case("<sk ill:rev>", &[] ; "blank_in_the_prefix")]
    #[test_case("<skill:rev\n>", &[] ; "line_break_in_the_value")]
    #[test_case("<skill:<model:m>", &[(7..16, "model", "m")] ; "unclosed_before_another")]
    #[test_case("Vec<u8> and a < b", &[] ; "no_colon")]
    fn finds_intent_tokens(text: &str, expected: &[(Range<usize>, &str, &str)]) {
        let found: Vec<_> = intent_tokens(text)
            .map(|(range, token)| (range, token.prefix, token.value))
            .collect();
        let expected: Vec<_> = expected
            .iter()
            .map(|(range, prefix, value)| {
                (range.clone(), (*prefix).to_owned(), (*value).to_owned())
            })
            .collect();
        assert_eq!(found, expected);
    }
}
