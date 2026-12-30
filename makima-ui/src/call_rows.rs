//! The rows of calls, built from what runs and from what a session saved. They
//! look the same as the ones that the events of a live call build.

use std::collections::HashSet;
use std::sync::Arc;
#[cfg(test)]
use std::sync::LazyLock;

use makima_agent::ToolOutput;
use makima_agent::calls::{CallView, RunningCall, RunningCalls, saved_end};
use makima_client::ModelCall;
use makima_domain::calls::ChildCalls;
use makima_storage::calls::{CallEnd, CallStart, SavedCall};
use serde_json::Value;

use crate::app::saved::SavedSession;
use crate::components::{DisplayMessage, DisplayRole, ToolRole, ToolStatus};

#[derive(Clone, Copy)]
pub(crate) struct CallRows<'a> {
    pub saved: SavedSession<'a>,
    /// They come before the saved ones, which do not know yet how they end.
    pub running: &'a RunningCalls,
}

/// How far a call got.
enum Progress<'a> {
    Running(&'a RunningCall),
    Ended(CallEnd<Arc<ToolOutput>>),
}

#[cfg(test)]
static NOTHING_RUNS: LazyLock<RunningCalls> = LazyLock::new(Default::default);

#[cfg(test)]
impl<'a> CallRows<'a> {
    pub fn finished(saved: SavedSession<'a>) -> Self {
        let running = &*NOTHING_RUNS;
        Self { saved, running }
    }
}

impl CallRows<'_> {
    /// The rows of those that are {wanted}, by their ids. {by_model} are the calls that the model made, the
    /// newest first. What only the client knows of, as commands of the user, has none.
    pub fn of<'a>(
        self,
        by_model: impl Iterator<Item = ModelCall<'a>>,
        wanted: &[String],
    ) -> Vec<(String, DisplayMessage)> {
        let mut left: HashSet<&str> = wanted.iter().map(String::as_str).collect();
        let mut rows = Vec::new();
        for call in by_model {
            if left.is_empty() {
                break;
            }
            if left.remove(call.id) {
                rows.push((call.id.to_owned(), self.of_model(call)));
            }
        }
        rows.extend(self.of_made(left.into_iter()));
        rows
    }

    /// As [`Self::of`], for calls that others made.
    pub fn of_made<'a>(
        self,
        wanted: impl Iterator<Item = &'a str>,
    ) -> Vec<(String, DisplayMessage)> {
        let is_known = |id: &&str| self.saved.has_call(id) || self.running.get(id).is_some();
        let known = wanted.filter(is_known);
        known
            .map(|id| (id.to_owned(), self.of_nested(id)))
            .collect()
    }

    /// The row of a call that another one made.
    pub fn of_nested(self, id: &str) -> DisplayMessage {
        self.nested(id, self.saved.call(id).as_ref())
    }

    /// The row of a call the model made, with those of the calls under it.
    pub fn of_model(self, call: ModelCall<'_>) -> DisplayMessage {
        let saved = self.saved.call(call.id);
        let saved = saved.as_ref();
        let progress = match self.running.get(call.id) {
            Some(running) => Progress::Running(running),
            None => Progress::Ended(saved_end(saved, call.outcome)),
        };
        let role = saved.and_then(|call| call.start.as_ref()?.children);
        let input = serde_json::from_str(call.input.text()).ok();
        let mut row = self.row(call.id, call.name, input, None, progress);
        row.children = row.children.or(role);
        row.calls = self.under(call.id);
        row
    }

    /// The rows of the calls that {id} made, in the order it made them, and
    /// then of those that run and that no session saves.
    fn under(self, id: &str) -> Vec<DisplayMessage> {
        let saved = self.saved.made_by(id);
        let unsaved = self
            .running
            .children(id)
            .filter(|running| !self.saved.has_call(&running.call.id));
        saved
            .map(|id| self.of_nested(id))
            .chain(unsaved.map(|running| self.nested(&running.call.id, None)))
            .collect()
    }

    fn nested(self, id: &str, saved: Option<&SavedCall<ToolOutput>>) -> DisplayMessage {
        let unknown = CallStart::default();
        let start = saved
            .and_then(|call| call.start.as_ref())
            .unwrap_or(&unknown);
        let progress = match self.running.get(id) {
            Some(running) => Progress::Running(running),
            None => Progress::Ended(saved_end(saved, None)),
        };
        let input = start.input.clone();
        let mut row = self.row(id, &start.tool, input, Some(&start.summary), progress);
        row.children = row.children.or(start.children);
        row.calls = self.under(id);
        row
    }

    /// The one way to build the row of a call that no event announced.
    fn row(
        self,
        id: &str,
        tool: &str,
        input: Option<Value>,
        summary: Option<&str>,
        progress: Progress<'_>,
    ) -> DisplayMessage {
        let end = match progress {
            Progress::Running(running) => return running_row(id, running),
            Progress::Ended(end) => end,
        };
        let text = match summary {
            Some(summary) => summary.lines().next().unwrap_or_default().to_owned(),
            None => tool.to_owned(),
        };
        let annotation = end.annotation.or_else(|| end.output.as_ref()?.annotation());
        let status = match end.is_error {
            true => ToolStatus::Error,
            false => ToolStatus::Success,
        };
        DisplayMessage {
            tool_raw_input: input.map(Arc::new),
            tool_output: end.output,
            annotation,
            turn_usage: end.usage,
            cut_short: end.cut_short,
            ..DisplayMessage::new(tool_role(id, tool.into(), status), text)
        }
    }
}

fn running_row(id: &str, running: &RunningCall) -> DisplayMessage {
    let CallView {
        tool,
        summary,
        input,
        children,
        header,
        annotation,
        usage,
        output,
        body,
        agent,
        ..
    } = running.view.clone();
    DisplayMessage {
        tool_raw_input: Some(input),
        tool_output: output.map(Arc::new),
        render_header: header,
        annotation,
        turn_usage: usage,
        children,
        agent_link: agent.and_then(|agent| agent.parse().ok()),
        live_body: body,
        backgrounded: running.is_moved,
        ..DisplayMessage::new(tool_role(id, tool, ToolStatus::InProgress), summary)
    }
}

fn tool_role(id: &str, name: Arc<str>, status: ToolStatus) -> DisplayRole {
    DisplayRole::Tool(Box::new(ToolRole {
        id: id.to_owned(),
        status,
        name,
    }))
}

/// The calls of the rows of {messages} that are drawn, whose tools draw them
/// again. A step is drawn once it is opened, and is asked for then.
pub(crate) fn drawn_by_tools(messages: &[DisplayMessage]) -> Vec<String> {
    let mut calls = Vec::new();
    collect_drawn(messages, &mut calls);
    calls
}

fn collect_drawn(messages: &[DisplayMessage], calls: &mut Vec<String>) {
    for msg in messages {
        if let DisplayRole::Tool(role) = &msg.role
            && is_drawn_by_tool(msg)
        {
            calls.push(role.id.clone());
        }
        if msg.children == Some(ChildCalls::Result) {
            collect_drawn(&msg.calls, calls);
        }
    }
}

/// Whether the tool of {msg} can draw it again, once it ended. A structured
/// output is drawn here, with more fidelity than the text view of its tool, so
/// only its header comes from there.
pub(crate) fn is_drawn_by_tool(msg: &DisplayMessage) -> bool {
    matches!(&msg.role, DisplayRole::Tool(role) if role.status != ToolStatus::InProgress)
        && msg.tool_raw_input.is_some()
        && msg.tool_output.is_some()
}

#[cfg(test)]
mod tests {
    use super::*;

    const RESTORE_OUTPUT: &str = "rendered output";

    fn tool_msg_with_input(tool: &str) -> DisplayMessage {
        let mut msg = DisplayMessage::new(DisplayRole::User, String::new());
        msg.role = DisplayRole::Tool(Box::new(ToolRole {
            id: "t1".into(),
            status: ToolStatus::Success,
            name: tool.into(),
        }));
        msg.tool_raw_input = Some(Arc::new(serde_json::json!({ "q": tool })));
        msg.tool_output = Some(Arc::new(ToolOutput::Plain(RESTORE_OUTPUT.into())));
        msg
    }

    #[test]
    fn restore_item_for_returns_none_when_data_missing() {
        let plain = DisplayMessage::new(DisplayRole::Assistant, "hi".into());
        assert!(!is_drawn_by_tool(&plain));

        let mut no_input = tool_msg_with_input("bash");
        no_input.tool_raw_input = None;
        assert!(!is_drawn_by_tool(&no_input));

        let mut no_output = tool_msg_with_input("bash");
        no_output.tool_output = None;
        assert!(!is_drawn_by_tool(&no_output));
    }
}
