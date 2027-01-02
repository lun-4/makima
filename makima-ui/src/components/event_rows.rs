//! The rows for what happened to a conversation and nobody said, for `App` and for the threads of
//! ukai-tui alike.

use std::sync::Arc;

use makima_agent::{AgentId, CompactionStatus, Post, ToolOutput};
use makima_lua::BuiltinAction;
use makima_providers::format_tokens;

use super::keybindings;
use super::messages::COMPACTION_TOOL;
use super::{DisplayMessage, DisplayRole, ToolRole, ToolStatus};

pub const CANCELLED_TEXT: &str = "Cancelled";
pub(crate) const VIEW_CHILD: &str = "[View child transcript]";
pub(crate) const COMPACTING_TEXT: &str = "Compacting context";
pub(crate) const COMPACTED_TEXT: &str = "Context compacted";
pub(crate) const COMPACTION_CANCELLED: &str = "Compaction cancelled";
pub(crate) const COMPACTION_FAILED: &str = "Compaction failed";
const COMPLETION_LABEL_CHARS: usize = 80;
pub(crate) const COMPLETION_PREVIEW_CHARS: usize = 512;
pub(crate) const COMPLETION_TRUNCATED: &str = "... [truncated]";

/// The user stopped a turn.
pub fn cancelled() -> DisplayMessage {
    DisplayMessage::new(DisplayRole::Error, CANCELLED_TEXT.to_owned())
}

/// The agent went back to before {turn}, which counts from 1.
pub fn went_back(turn: usize) -> DisplayMessage {
    DisplayMessage::new(DisplayRole::Done, format!("Rewound from turn {turn}"))
}

/// What makima told the model of what changed since its system prompt, folded to its first line.
pub fn system_note(text: String) -> DisplayMessage {
    let first = text.lines().next().filter(|first| first.len() < text.len());
    let preview = first.map(str::to_owned);
    DisplayMessage {
        result_preview: preview,
        ..DisplayMessage::new(DisplayRole::SystemNote, text)
    }
}

pub(crate) fn parse_agent_link(id: Option<&str>) -> Option<AgentId> {
    id.and_then(|id| id.parse().ok())
}

pub fn post_message(post: &Post) -> DisplayMessage {
    DisplayMessage {
        agent_link: parse_agent_link(post.agent.as_deref()),
        ..DisplayMessage::new(DisplayRole::Post(post.level), post.text.clone())
    }
}

/// The last line of a child result notice, with the key of the tasks as it
/// is bound when the line is drawn.
pub(crate) fn child_action(agent_id: Option<AgentId>) -> String {
    match (agent_id, keybindings::key_of(BuiltinAction::Tasks)) {
        (Some(_), _) => VIEW_CHILD.to_owned(),
        (None, Some(key)) => format!("[Child transcript unavailable; {key} for Tasks]"),
        (None, None) => "[Child transcript unavailable]".to_owned(),
    }
}

/// What an agent in the background came to.
pub fn format_child_result_notice(
    source: &str,
    text: &str,
    output: &[serde_json::Value],
    agent_id: Option<AgentId>,
) -> DisplayMessage {
    let source: String = source.chars().take(COMPLETION_LABEL_CHARS).collect();
    let mut chars = text.chars();
    let preview: String = chars.by_ref().take(COMPLETION_PREVIEW_CHARS).collect();
    let reference = output
        .iter()
        .find(|value| value["truncated"] == true && value["full_result"].is_object());
    let lookup = reference.map_or_else(String::new, |value| {
        format!("\n[Full result lookup: {value}]")
    });
    let action = child_action(agent_id);
    let full_marker = if reference.is_some() {
        COMPLETION_TRUNCATED
    } else {
        ""
    };
    let preview_marker = if chars.next().is_some() || reference.is_some() {
        COMPLETION_TRUNCATED
    } else {
        ""
    };
    let format_text = |body: &str, marker: &str| {
        format!(
            "[Result from {source}] {body}{marker}{lookup}\n[click to expand or collapse]\n{action}"
        )
    };
    let mut notice = DisplayMessage::new(DisplayRole::Done, format_text(text, full_marker));
    notice.result_preview = Some(format_text(&preview, preview_marker));
    notice.result_agent = agent_id;
    notice
}

pub(crate) fn compacting_header(strategy: &str) -> String {
    format!("{COMPACTING_TEXT} ({strategy})…")
}

/// {before} and {after} are sizes of the context in tokens.
pub(crate) fn compaction_header(
    status: CompactionStatus,
    strategy: Option<&str>,
    (before, after): (Option<u32>, Option<u32>),
    error: Option<&str>,
) -> String {
    match status {
        CompactionStatus::Completed => {
            let sizes = after.map(|after| match before {
                Some(before) => format!(
                    "{} → {} tokens",
                    format_tokens(before),
                    format_tokens(after)
                ),
                None => format!("{} tokens", format_tokens(after)),
            });
            let details: Vec<&str> = strategy.into_iter().chain(sizes.as_deref()).collect();
            if details.is_empty() {
                COMPACTED_TEXT.into()
            } else {
                format!("{COMPACTED_TEXT} ({})", details.join(", "))
            }
        }
        CompactionStatus::Cancelled => COMPACTION_CANCELLED.into(),
        CompactionStatus::Failed => {
            format!("{COMPACTION_FAILED}: {}", error.unwrap_or_default())
        }
    }
}

/// The row {id} of a compaction, with its {summary} once it is over. It has no {status} while it
/// runs.
pub fn compaction(
    id: String,
    status: Option<CompactionStatus>,
    strategy: Option<&str>,
    sizes: (Option<u32>, Option<u32>),
    error: Option<&str>,
    summary: String,
) -> DisplayMessage {
    let (header, shown) = match status {
        None => (
            compacting_header(strategy.unwrap_or_default()),
            ToolStatus::InProgress,
        ),
        Some(status) => {
            let shown = match status {
                CompactionStatus::Completed => ToolStatus::Success,
                CompactionStatus::Cancelled | CompactionStatus::Failed => ToolStatus::Error,
            };
            (compaction_header(status, strategy, sizes, error), shown)
        }
    };
    let role = DisplayRole::Tool(Box::new(ToolRole {
        id,
        status: shown,
        name: COMPACTION_TOOL.into(),
    }));
    let output = status.map(|_| Arc::new(ToolOutput::Markdown(summary.into())));
    DisplayMessage {
        annotation: output.as_ref().and_then(|output| output.annotation()),
        tool_output: output,
        ..DisplayMessage::new(role, header)
    }
}
