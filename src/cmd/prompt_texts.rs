//! The texts that the host sends at moments of its own, from the bundled
//! plugins, against the words they had before they left Rust.

use std::sync::Arc;

use makima_agent::prompt::TextId;
use makima_config::DEFAULT_BUILTINS;
use makima_lua::test_support::{InMemoryFs, spawn_host_with_fs_for_tests};
use test_case::test_case;

use crate::BUNDLE;

const EMPTY_RESPONSE: &str = "You just executed tool calls but returned an empty response. Please process the tool results above and continue with the task.";
const OUTPUT_LIMIT: &str =
    "Your previous response was cut off at the output token limit. Continue from where it stopped.";
const INTERRUPT: &str =
    "The user sent a new message while you were working. Address it and continue.";
const LATE_REPORTS: &str = "[system: work you started finished after your last answer; its results follow. Reply with your complete final answer, updated with these results.]";
const SAVED_OUTPUT: &str = "inspect with read or grep; use bash for long lines";
const COMPACTION_CONTINUE: &str = "Continue with the next step; do not stop just because the turn ended, and only ask for clarification if you are genuinely blocked. If the summary contains a todo list, restore it with todo_write and keep it updated. If you learned important project context during this session, consider saving it to memory before it's lost.";

const CHANGED_VALUES: &str = "These values changed since your system prompt was written. Each replaces what the system prompt says about it.";
const RETIRED_TOOL: &str = "Do not call it again.";
const OUTSIDE_MODE_TOOL: &str = "Use only the tools this mode allows.";
const AWAY_TOOL: &str = "It may come back later; until then, work without it.";

#[test_case(TextId::EmptyResponse, EMPTY_RESPONSE ; "empty_response")]
#[test_case(TextId::OutputLimit, OUTPUT_LIMIT ; "output_limit")]
#[test_case(TextId::Interrupt, INTERRUPT ; "interrupt")]
#[test_case(TextId::LateReports, LATE_REPORTS ; "late_reports")]
#[test_case(TextId::SavedOutput, SAVED_OUTPUT ; "saved_output")]
#[test_case(TextId::CompactionContinue, COMPACTION_CONTINUE ; "compaction_continue")]
#[test_case(TextId::ChangedValues, CHANGED_VALUES ; "changed_values")]
#[test_case(TextId::RetiredTool, RETIRED_TOOL ; "retired_tool")]
#[test_case(TextId::OutsideModeTool, OUTSIDE_MODE_TOOL ; "outside_mode_tool")]
#[test_case(TextId::AwayTool, AWAY_TOOL ; "away_tool")]
fn bundled_text_keeps_its_words(id: TextId, expected: &str) {
    let (handle, _guard) =
        spawn_host_with_fs_for_tests(BUNDLE, DEFAULT_BUILTINS, Arc::new(InMemoryFs::new()), None);
    assert_eq!(handle.collect_prompt_slots().text(id), Some(expected));
}
