//! How a call ended, from what its session saved and what the model was told.

use std::sync::Arc;

use makima_storage::calls::{CallEnd, SavedCall};

use crate::types::ToolOutput;

/// What a call shows that a crash or a kill cut off.
pub const INTERRUPTED_TEXT: &str = "interrupted";
/// What a call shows whose text was past the limit on what a session saves.
pub const NOT_SAVED_TEXT: &str =
    "not saved, the calls here were past agent.max_nested_output_bytes";

/// The end of a call that does not run, always with an output. {told} is
/// whether it failed and what the model read, for a call that the history has a
/// result of. A result that is no error of a call that never ended is the
/// receipt of a move to the background, so the call was cut off after it.
pub fn saved_end(
    saved: Option<&SavedCall<ToolOutput>>,
    told: Option<(bool, &str)>,
) -> CallEnd<Arc<ToolOutput>> {
    let plain = |text: &str| Arc::new(ToolOutput::Plain(text.into()));
    let never_ended = saved.is_some_and(|call| call.start.is_some() && call.end.is_none());
    let told = told.filter(|(failed, _)| *failed || !never_ended);
    let mut end = match (saved.and_then(|call| call.end.clone()), told) {
        (Some(end), _) => end,
        (None, Some((_, text))) => CallEnd::of(plain(text)),
        (None, None) => CallEnd {
            is_error: true,
            cut_short: true,
            ..CallEnd::of(plain(INTERRUPTED_TEXT))
        },
    };
    // Without a start, an older version saved it, or nothing did. Neither knows
    // whether it failed.
    if let Some((failed, _)) = told
        && saved.is_none_or(|call| call.start.is_none() || call.end.is_none())
    {
        end.is_error = failed;
    }
    end.output
        .get_or_insert_with(|| plain(told.map_or(NOT_SAVED_TEXT, |(_, text)| text)));
    end
}

#[cfg(test)]
mod tests {
    use makima_storage::calls::CallStart;
    use test_case::test_case;

    use super::*;

    const SAVED: &str = "saved";
    const TOLD: &str = "told";

    fn ended(is_error: bool, output: Option<&str>) -> Option<CallEnd<Arc<ToolOutput>>> {
        Some(CallEnd {
            output: output.map(|text| Arc::new(ToolOutput::Plain(text.into()))),
            is_error,
            ..CallEnd::of(Arc::new(ToolOutput::Plain(String::new().into())))
        })
    }

    fn opened() -> Option<CallStart> {
        Some(CallStart::default())
    }

    #[test_case(None, None, None, (true, INTERRUPTED_TEXT) ; "nothing_is_known")]
    #[test_case(None, None, Some((true, TOLD)), (true, TOLD) ; "only_the_history_knows")]
    #[test_case(opened(), None, None, (true, INTERRUPTED_TEXT) ; "never_ended")]
    #[test_case(opened(), None, Some((false, TOLD)), (true, INTERRUPTED_TEXT) ; "cut_off_after_its_receipt")]
    #[test_case(opened(), None, Some((true, TOLD)), (true, TOLD) ; "the_model_was_told_why")]
    #[test_case(opened(), ended(true, Some(SAVED)), Some((false, TOLD)), (true, SAVED) ; "failed_in_the_background_after_its_receipt")]
    #[test_case(None, ended(false, Some(SAVED)), Some((true, TOLD)), (true, SAVED) ; "saved_by_an_older_version")]
    #[test_case(opened(), ended(false, None), None, (false, NOT_SAVED_TEXT) ; "past_the_limit")]
    #[test_case(opened(), ended(false, None), Some((false, TOLD)), (false, TOLD) ; "past_the_limit_and_told")]
    fn joins_the_record_with_the_history(
        start: Option<CallStart>,
        end: Option<CallEnd<Arc<ToolOutput>>>,
        told: Option<(bool, &str)>,
        expected: (bool, &str),
    ) {
        let saved = (start.is_some() || end.is_some()).then_some(SavedCall { start, end });
        let end = saved_end(saved.as_ref(), told);
        assert_eq!((end.is_error, &*end.output.unwrap().as_text()), expected);
    }
}
