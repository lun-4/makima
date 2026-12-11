//! Fuzzy matching backed by nucleo, the same matcher makima's built-in
//! pickers use. Plugins get consistent type-ahead search without
//! re-implementing subsequence logic.

use std::cmp::Ordering;

use makima_lua_macro::{lua_fn, lua_table};
use makima_match::{
    CompletionMatchOptions, CompletionRanking, compare_completion_rankings, completion_match,
};
use mlua::{Lua, Result as LuaResult, Value as LuaValue};
use nucleo_matcher::pattern::{CaseMatching, Normalization};
use serde::{Deserialize, Serialize};

use crate::api::util::lua_serde::{error_text, from_lua, into_lua_serde};

const COMPLETION_OPTS: &str = "match.completion: opts";
const COMPARE_LEFT: &str = "match.compare: left";
const COMPARE_RIGHT: &str = "match.compare: right";
const MAX_QUALITY_RANK: u8 = 4;
const MAX_BOUNDARY_RANK: u8 = 1;

fn string_arg(val: &LuaValue, what: &str) -> LuaResult<String> {
    match val {
        LuaValue::String(s) => String::from_utf8(s.as_bytes().to_vec())
            .map_err(|_| mlua::Error::runtime(format!("{what}: expected valid UTF-8 string"))),
        _ => Err(mlua::Error::runtime(format!(
            "{what}: expected string, got {}",
            val.type_name()
        ))),
    }
}

fn decode_arg<T: serde::de::DeserializeOwned>(value: LuaValue, what: &str) -> LuaResult<T> {
    from_lua(value).map_err(|error| mlua::Error::runtime(format!("{what}: {}", error_text(&error))))
}

#[derive(Serialize)]
struct FuzzyMatch {
    score: u32,
    indices: Vec<u32>,
}

into_lua_serde!(FuzzyMatch);

/// Compatibility/raw-score fuzzy matching for {query} against {text} with
/// nucleo, the same matcher makima's built-in pickers use. Every
/// whitespace-separated word in {query} must match somewhere in {text}; word
/// order does not matter. An empty or whitespace-only query matches everything.
///
/// @param query string Search words, whitespace separated.
/// @param text string Text to search in.
/// @return (table|nil) nil when no word matches. On a match: {score = number, indices = {…}} where indices are the 1-based codepoint offsets of the matched characters, ascending.
/// @example
/// local m = makima.match.fuzzy("gh pr", "gh pr 441 review")
/// if m then
///   print(m.score) -- matched codepoint offsets in m.indices
/// end
#[lua_fn]
fn fuzzy(_lua: &Lua, query: LuaValue, text: LuaValue) -> LuaResult<Option<FuzzyMatch>> {
    let query = string_arg(&query, "match.fuzzy: query")?;
    let text = string_arg(&text, "match.fuzzy: text")?;
    Ok(makima_match::fuzzy_match(&query, &text)
        .map(|(score, indices)| FuzzyMatch { score, indices }))
}

#[derive(Deserialize, Default, Clone, Copy)]
#[serde(rename_all = "lowercase")]
enum CaseOpt {
    #[default]
    Smart,
    Ignore,
    Respect,
}

#[derive(Deserialize, Default, Clone, Copy)]
#[serde(rename_all = "lowercase")]
enum NormalizationOpt {
    #[default]
    Smart,
    Never,
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct CompletionOpts {
    case: CaseOpt,
    normalization: NormalizationOpt,
}

impl From<CompletionOpts> for CompletionMatchOptions {
    fn from(opts: CompletionOpts) -> Self {
        Self {
            case_matching: match opts.case {
                CaseOpt::Smart => CaseMatching::Smart,
                CaseOpt::Ignore => CaseMatching::Ignore,
                CaseOpt::Respect => CaseMatching::Respect,
            },
            normalization: match opts.normalization {
                NormalizationOpt::Smart => Normalization::Smart,
                NormalizationOpt::Never => Normalization::Never,
            },
        }
    }
}

/// A completion ranking as Lua sees it: `start_index` is one-based.
#[derive(Serialize, Deserialize)]
struct Ranking {
    quality_rank: u8,
    boundary_rank: u8,
    start_index: usize,
    gap_count: usize,
    span_length: usize,
    unmatched_suffix: usize,
    fuzzy_score: u32,
}

impl From<CompletionRanking> for Ranking {
    fn from(ranking: CompletionRanking) -> Self {
        Self {
            quality_rank: ranking.quality_rank,
            boundary_rank: ranking.boundary_rank,
            start_index: ranking.start_index + 1,
            gap_count: ranking.gap_count,
            span_length: ranking.span_length,
            unmatched_suffix: ranking.unmatched_suffix,
            fuzzy_score: ranking.fuzzy_score,
        }
    }
}

impl TryFrom<Ranking> for CompletionRanking {
    type Error = String;

    fn try_from(ranking: Ranking) -> Result<Self, String> {
        if ranking.quality_rank > MAX_QUALITY_RANK {
            return Err(format!(
                "ranking.quality_rank: expected an integer from 0 through {MAX_QUALITY_RANK}"
            ));
        }
        if ranking.boundary_rank > MAX_BOUNDARY_RANK {
            return Err(format!(
                "ranking.boundary_rank: expected an integer from 0 through {MAX_BOUNDARY_RANK}"
            ));
        }
        let Some(start_index) = ranking.start_index.checked_sub(1) else {
            return Err("ranking.start_index: expected a one-based positive integer".to_owned());
        };
        Ok(Self {
            quality_rank: ranking.quality_rank,
            boundary_rank: ranking.boundary_rank,
            start_index,
            gap_count: ranking.gap_count,
            span_length: ranking.span_length,
            unmatched_suffix: ranking.unmatched_suffix,
            fuzzy_score: ranking.fuzzy_score,
        })
    }
}

#[derive(Serialize)]
struct CompletionResult {
    indices: Vec<u32>,
    ranking: Ranking,
}

into_lua_serde!(CompletionResult);

#[derive(Deserialize)]
struct RankedResult {
    ranking: Ranking,
}

/// Match {query} against a completion {label}, returning one-based Lua
/// indices and the textual ranking metadata used by built-in completion.
///
/// The optional {opts} table accepts `case = "smart" | "ignore" | "respect"`
/// and `normalization = "smart" | "never"`; omitted or nil fields use the
/// defaults. Indices and `ranking.start_index` are one-based Unicode codepoint
/// positions. The other ranking fields are non-negative integers. The result
/// shape is `{ indices, ranking = { quality_rank, boundary_rank, start_index,
/// gap_count, span_length, unmatched_suffix, fuzzy_score } }`.
///
/// @param query string Search pattern.
/// @param label string Completion label.
/// @param opts table? Optional matching options.
/// @return (table|nil) A match with one-based codepoint `indices` and a
/// `ranking` table, or nil when the label does not match.
#[lua_fn]
fn completion(
    _lua: &Lua,
    query: LuaValue,
    label: LuaValue,
    opts: Option<LuaValue>,
) -> LuaResult<Option<CompletionResult>> {
    let query = string_arg(&query, "match.completion: query")?;
    let label = string_arg(&label, "match.completion: label")?;
    let options: CompletionOpts = match opts {
        Some(opts) => decode_arg(opts, COMPLETION_OPTS)?,
        None => CompletionOpts::default(),
    };
    Ok(
        completion_match(&query, &label, options.into()).map(|matched| CompletionResult {
            indices: matched.indices.into_iter().map(|index| index + 1).collect(),
            ranking: matched.ranking.into(),
        }),
    )
}

fn ranking_arg(value: LuaValue, what: &str) -> LuaResult<CompletionRanking> {
    let result: RankedResult = decode_arg(value, what)?;
    CompletionRanking::try_from(result.ranking)
        .map_err(|error| mlua::Error::runtime(format!("{what}: {error}")))
}

/// Compare the textual ranking of two results from {completion}.
///
/// Returns -1 when {left} sorts first, 0 for equal textual ranking, and 1
/// when {right} sorts first. Source priority, provider order, list grouping,
/// and other caller-owned policy are intentionally not compared. Use the
/// result as a boolean predicate for `table.sort`:
/// `function(a, b) return makima.match.compare(a, b) < 0 end`.
///
/// @param left table Match result returned by `makima.match.completion`.
/// @param right table Match result returned by `makima.match.completion`.
/// @return (integer) -1, 0, or 1.
#[lua_fn]
fn compare(_lua: &Lua, left: LuaValue, right: LuaValue) -> LuaResult<i32> {
    let left = ranking_arg(left, COMPARE_LEFT)?;
    let right = ranking_arg(right, COMPARE_RIGHT)?;
    Ok(match compare_completion_rankings(&left, &right) {
        Ordering::Less => -1,
        Ordering::Equal => 0,
        Ordering::Greater => 1,
    })
}

lua_table! {
    /// Fuzzy matching via nucleo, the same matcher makima's built-in pickers use.
    ///
    /// Use it for type-ahead search over a plugin's own item list.
    ///
    /// ```lua
    /// local m = makima.match.fuzzy("gh pr", "gh pr 441 review")
    /// if m then
    ///   print(m.score) -- matched codepoint offsets in m.indices
    /// end
    /// ```
    "makima.match" => pub(crate) fn create_match_table(),     DOCS [
        fuzzy,
        completion,
        compare,
    ]

}

#[cfg(test)]
mod tests {
    use test_case::test_case;

    use super::{COMPARE_LEFT, COMPLETION_OPTS};

    #[test]
    fn completion_returns_one_based_indices_and_ranking() {
        let lua = mlua::Lua::new();
        let t = super::create_match_table(&lua).unwrap();
        let completion: mlua::Function = t.get("completion").unwrap();
        lua.globals().set("completion", completion).unwrap();
        lua.load(
            r#"
            local m = completion("ap", "apple")
            assert(m)
            assert(m.indices[1] == 1 and m.indices[2] == 2)
            assert(m.ranking.quality_rank == 1)
            assert(m.ranking.start_index == 1)
            assert(m.ranking.fuzzy_score ~= nil)
            assert(completion("zzz", "apple") == nil)
            "#,
        )
        .exec()
        .unwrap();
    }

    #[test]
    fn completion_options_control_case_and_normalization() {
        let lua = mlua::Lua::new();
        let t = super::create_match_table(&lua).unwrap();
        let completion: mlua::Function = t.get("completion").unwrap();
        lua.globals().set("completion", completion).unwrap();
        lua.load(
            r#"
            assert(completion("APPLE", "apple", { case = "ignore" }), "ignore case")
            assert(completion("APPLE", "apple", { case = "smart" }) == nil, "smart case")
            assert(completion("a", "A", { case = "respect" }) == nil, "respect case")
            assert(completion("e", "bë", { normalization = "smart" }), "smart normalization")
            assert(completion("e", "bë", { normalization = "never" }) == nil, "never normalization")
            assert(completion("ap", "Apple", { case = nil, normalization = nil }), "nil fields")
            "#,
        )
        .exec()
        .unwrap();
    }

    #[test]
    fn completion_unicode_indices_match_between_rust_and_lua() {
        let lua = mlua::Lua::new();
        let t = super::create_match_table(&lua).unwrap();
        let completion: mlua::Function = t.get("completion").unwrap();
        let cases = [
            ("好世", "你好世界", vec![2, 3]),
            ("e", "éclair", vec![1]),
            ("b", "🇺🇸ab", vec![4]),
            ("a", "👍🏽abc", vec![3]),
        ];
        for (query, label, expected) in cases {
            let rust = makima_match::completion_match_default(query, label).unwrap();
            let lua_result = completion
                .call::<Option<mlua::Table>>((query, label))
                .unwrap()
                .expect("Lua completion should match");
            let lua_indices: Vec<u32> = lua_result.get("indices").unwrap();
            let expected_rust: Vec<u32> = expected.iter().map(|index| index - 1).collect();
            assert_eq!(rust.indices, expected_rust);
            assert_eq!(lua_indices, expected);
        }
    }

    #[test]
    fn completion_rejects_invalid_options() {
        let lua = mlua::Lua::new();
        let t = super::create_match_table(&lua).unwrap();
        let completion: mlua::Function = t.get("completion").unwrap();
        lua.globals().set("completion", completion).unwrap();
        let case = format!("{COMPLETION_OPTS}: case");
        let normalization = format!("{COMPLETION_OPTS}: normalization");
        for (call, expected) in [
            (r#"completion("a", "a", 1)"#, COMPLETION_OPTS),
            (r#"completion("a", "a", { case = 1 })"#, case.as_str()),
            (r#"completion("a", "a", { case = "wrong" })"#, &case),
            (
                r#"completion("a", "a", { normalization = true })"#,
                &normalization,
            ),
            (
                r#"completion("a", "a", { normalization = "wrong" })"#,
                &normalization,
            ),
            (
                r#"completion("a", "a", { case = string.char(255) })"#,
                &case,
            ),
        ] {
            let msg: String = lua
                .load(format!(
                    r#"local ok, err = pcall(function() {call} end) return tostring(err)"#
                ))
                .eval()
                .unwrap();
            assert!(msg.contains(expected), "{call}: {msg}");
        }
    }

    #[test]
    fn compare_completion_results_matches_textual_order() {
        let lua = mlua::Lua::new();
        let t = super::create_match_table(&lua).unwrap();
        let completion: mlua::Function = t.get("completion").unwrap();
        let compare: mlua::Function = t.get("compare").unwrap();
        lua.globals().set("completion", completion).unwrap();
        lua.globals().set("compare", compare).unwrap();
        lua.load(
            r#"
            local exact = completion("app", "app")
            local prefix = completion("app", "apple")
            local substring = completion("app", "xapp")
            assert(compare(exact, prefix) < 0)
            assert(compare(prefix, exact) > 0)
            assert(compare(exact, exact) == 0)
            assert(compare(prefix, prefix) == 0)
            local equal_copy = { indices = {}, ranking = {} }
            for _, field in ipairs({ "quality_rank", "boundary_rank", "start_index", "gap_count", "span_length", "unmatched_suffix", "fuzzy_score" }) do
                equal_copy.ranking[field] = prefix.ranking[field]
            end
            assert(compare(prefix, equal_copy) == 0)
            local results = { substring, exact, prefix }
            table.sort(results, function(a, b) return compare(a, b) < 0 end)
            assert(results[1] == exact)
            assert(results[2] == prefix)
            assert(results[3] == substring)
            "#,
        )
        .exec()
        .unwrap();
    }

    #[test]
    fn compare_rejects_malformed_results() {
        let lua = mlua::Lua::new();
        let t = super::create_match_table(&lua).unwrap();
        let compare: mlua::Function = t.get("compare").unwrap();
        lua.globals().set("compare", compare).unwrap();
        let ranking = format!("{COMPARE_LEFT}: ranking");
        let cases = [
            (r#"compare(1, {})"#, COMPARE_LEFT.to_owned()),
            (
                r#"compare({}, {})"#,
                format!("{COMPARE_LEFT}: missing field `ranking`"),
            ),
            (
                r#"compare({ ranking = {} }, {})"#,
                format!("{ranking}: missing field `quality_rank`"),
            ),
            (
                r#"compare({ ranking = { quality_rank = 1 } }, {})"#,
                format!("{ranking}: missing field `boundary_rank`"),
            ),
            (
                r#"compare({ ranking = { quality_rank = 9, boundary_rank = 0, start_index = 1, gap_count = 0, span_length = 0, unmatched_suffix = 0, fuzzy_score = 0 } }, {})"#,
                format!("{ranking}.quality_rank"),
            ),
            (
                r#"compare({ ranking = { quality_rank = 1, boundary_rank = 0, start_index = 0, gap_count = 0, span_length = 0, unmatched_suffix = 0, fuzzy_score = 0 } }, {})"#,
                format!("{ranking}.start_index"),
            ),
            (
                r#"compare({ ranking = { quality_rank = 1, boundary_rank = 0, start_index = 1, gap_count = -1 } }, {})"#,
                format!("{ranking}.gap_count"),
            ),
            (
                r#"compare({ score = 1, indices = {} }, {})"#,
                format!("{COMPARE_LEFT}: missing field `ranking`"),
            ),
        ];
        for (call, expected) in cases {
            let msg: String = lua
                .load(format!(
                    r#"local ok, err = pcall(function() {call} end) return tostring(err)"#
                ))
                .eval()
                .unwrap();
            assert!(msg.contains(&expected), "{call}: {msg}");
        }
    }

    #[test_case("completion", r#"123, "hello""#, "match.completion: query" ; "completion_query")]
    #[test_case("fuzzy", r#"123, "hello""#, "match.fuzzy: query" ; "fuzzy_query")]
    #[test_case("fuzzy", r#""hello", {}"#, "match.fuzzy: text" ; "fuzzy_text")]
    fn non_string_args_error_names_the_arg(function: &str, args: &str, expected: &str) {
        let lua = mlua::Lua::new();
        let t = super::create_match_table(&lua).unwrap();
        let f: mlua::Function = t.get(function).unwrap();
        lua.globals().set("f", f).unwrap();
        let msg: String = lua
            .load(format!(
                "local ok, err = pcall(f, {args}) assert(not ok) return tostring(err)"
            ))
            .eval()
            .unwrap();
        assert!(msg.contains(expected), "{msg}");
    }
}
