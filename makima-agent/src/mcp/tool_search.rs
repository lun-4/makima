//! `tool_search`: the catalog deferred MCP tools hide behind, and the ranking
//! that decides which of them a query loads.

use serde_json::{Value, json};

use super::{SEPARATOR, ToolDescriptor, UNKNOWN_MCP};
use crate::tools::CallOrigin;

pub const TOOL_SEARCH_TOOL_NAME: &str = "tool_search";
/// Loads per search are capped so one broad query can't flood the context.
pub(super) const MAX_SEARCH_LOADS: usize = 5;
const NAME_HIT_SCORE: usize = 2;
const DESCRIPTION_HIT_SCORE: usize = 1;
/// Overflow names shown to the model so it can re-search by exact name.
const MAX_OVERFLOW_NAMES: usize = 20;
pub(super) const SEARCH_NO_MATCH: &str = "No deferred MCP tools matched";
pub(super) const SEARCH_OVERFLOW_PREFIX: &str = "Also matched but not loaded: ";
/// A nested search loads nothing, so it must not promise a next request that
/// carries the matches.
pub(super) const SEARCH_HEADER_MODEL: (&str, &str) =
    ("Loaded", ", callable from your next message:");
const SEARCH_HEADER_NESTED: (&str, &str) = ("Matched", ", callable here by name:");
pub(crate) const SEARCH_EMPTY_QUERY: &str = "query must not be empty";

pub(super) struct SearchQuery<'q> {
    pub(super) raw: &'q str,
    pub(super) text: String,
}

pub(super) struct SearchHit<'d> {
    exact: bool,
    score: usize,
    pub(super) descriptor: &'d ToolDescriptor,
}

impl<'q> SearchQuery<'q> {
    pub(super) fn parse(raw: &'q str) -> Result<Self, String> {
        let text = raw.trim().to_lowercase();
        if tokens(&text).next().is_none() {
            return Err(SEARCH_EMPTY_QUERY.into());
        }
        Ok(Self { raw, text })
    }

    /// Exact name first, then name hits over description hits, ties by name.
    pub(super) fn rank<'d>(
        &self,
        candidates: impl Iterator<Item = &'d ToolDescriptor>,
    ) -> Vec<SearchHit<'d>> {
        let mut hits: Vec<SearchHit<'d>> = candidates
            .filter_map(|descriptor| self.score(descriptor))
            .collect();
        hits.sort_by(|a, b| {
            (b.exact, b.score)
                .cmp(&(a.exact, a.score))
                .then_with(|| a.descriptor.wire_name().cmp(b.descriptor.wire_name()))
        });
        hits
    }

    fn score<'d>(&self, descriptor: &'d ToolDescriptor) -> Option<SearchHit<'d>> {
        let name = descriptor.wire_name().to_lowercase();
        let haystack = build_haystack(&descriptor.definition);
        // The catalog shows bare tool names, so exact match must accept both
        // `server__tool` and `tool`.
        let exact = name == self.text
            || descriptor
                .qualified_name
                .split_once(SEPARATOR)
                .is_some_and(|(_, raw)| raw.eq_ignore_ascii_case(&self.text));
        let score: usize = tokens(&self.text)
            .map(|token| {
                if name.contains(token) {
                    NAME_HIT_SCORE
                } else if haystack.contains(token) {
                    DESCRIPTION_HIT_SCORE
                } else {
                    0
                }
            })
            .sum();
        (exact || score > 0).then_some(SearchHit {
            exact,
            score,
            descriptor,
        })
    }
}

fn tokens(text: &str) -> impl Iterator<Item = &str> {
    text.split(|c: char| !c.is_alphanumeric())
        .filter(|token| !token.is_empty())
}

/// The hits a search loads, and the overflow it only names.
pub(super) fn split_loads<'a, 'd>(
    hits: &'a [SearchHit<'d>],
) -> (&'a [SearchHit<'d>], &'a [SearchHit<'d>]) {
    hits.split_at(hits.len().min(MAX_SEARCH_LOADS))
}

/// A model-originated search loaded its hits for the next request; a nested
/// one only names them, since the sandbox can already call them.
pub(super) fn render_results(
    query: &str,
    hits: &[SearchHit<'_>],
    overflow: &[SearchHit<'_>],
    origin: CallOrigin,
) -> String {
    if hits.is_empty() {
        return format!(
            "{SEARCH_NO_MATCH} '{query}'. Try other keywords or an exact name from the catalog."
        );
    }
    let plural = if hits.len() == 1 { "tool" } else { "tools" };
    let (verb, tail) = if origin.is_model() {
        SEARCH_HEADER_MODEL
    } else {
        SEARCH_HEADER_NESTED
    };
    let mut out = format!("{verb} {} {plural}{tail}", hits.len());
    for hit in hits {
        out.push_str(&format!("\n- `{}`", hit.descriptor.wire_name()));
    }
    if !overflow.is_empty() {
        let shown = overflow.len().min(MAX_OVERFLOW_NAMES);
        let names: Vec<String> = overflow[..shown]
            .iter()
            .map(|hit| format!("`{}`", hit.descriptor.wire_name()))
            .collect();
        out.push_str(&format!("\n{SEARCH_OVERFLOW_PREFIX}{}", names.join(", ")));
        if overflow.len() > shown {
            out.push_str(&format!(" and {} more", overflow.len() - shown));
        }
        out.push_str(". Search an exact tool name to load it.");
    }
    out
}

fn build_haystack(definition: &Value) -> String {
    let mut hay = definition["description"]
        .as_str()
        .unwrap_or_default()
        .to_lowercase();
    if let Some(props) = definition["input_schema"]["properties"].as_object() {
        for key in props.keys() {
            hay.push(' ');
            hay.push_str(&key.to_lowercase());
        }
    }
    hay
}

pub(super) fn tool_search_definition(deferred: &[&ToolDescriptor]) -> Value {
    // Grouping by server drops the repeated `server__` prefix, a few
    // tokens per tool. Descriptors arrive grouped because entries are
    // sorted and published per server.
    let mut catalog = String::new();
    let mut current_server = "";
    for d in deferred {
        let (server, raw) = d
            .qualified_name
            .split_once(SEPARATOR)
            .unwrap_or((UNKNOWN_MCP, &d.qualified_name));
        if server == current_server {
            catalog.push_str(", ");
        } else {
            if !catalog.is_empty() {
                catalog.push('\n');
            }
            catalog.push_str(server);
            catalog.push_str(": ");
            current_server = server;
        }
        catalog.push_str(raw);
    }
    json!({
        "name": TOOL_SEARCH_TOOL_NAME,
        "description": format!(
            "Search and load deferred MCP tools; they are not callable until \
             loaded, from your next message on. Keywords match tool names, \
             descriptions, and parameter names; an exact tool name always wins.\n\
             Deferred tools:\n{catalog}"
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "query": {
                    "type": "string",
                    "description": "Keywords or an exact tool name from the catalog"
                }
            },
            "required": ["query"]
        }
    })
}
