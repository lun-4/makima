//! The rows of calls, built from what runs and from what a session saved. They
//! look the same as the ones that the events of a live call build.

use std::sync::Arc;
#[cfg(test)]
use std::sync::LazyLock;

use makima_agent::ToolOutput;
use makima_agent::calls::{CallView, RunningCall, RunningCalls, saved_end};
use makima_domain::calls::ChildCalls;
use makima_storage::calls::{CallEnd, CallStart, SavedCall, SavedCalls};
use serde_json::Value;

use crate::components::{DisplayMessage, DisplayRole, ToolRole, ToolStatus};

/// A call as the history has it.
#[derive(Clone, Copy)]
pub(crate) struct ToolUse<'a> {
    pub id: &'a str,
    pub tool: &'a str,
    pub input: &'a Value,
    /// Whether it failed, and what the model was told.
    pub result: Option<(bool, &'a str)>,
}

#[derive(Clone, Copy)]
pub(crate) struct CallRows<'a> {
    pub saved: &'a SavedCalls<ToolOutput>,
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
    pub fn finished(saved: &'a SavedCalls<ToolOutput>) -> Self {
        let running = &*NOTHING_RUNS;
        Self { saved, running }
    }
}

impl CallRows<'_> {
    /// The row of a call that another one made.
    pub fn of_nested(self, id: &str) -> DisplayMessage {
        self.nested(id, self.saved.get(id))
    }

    /// The row of a call the model made, with those of the calls under it.
    pub fn of_history(self, call: ToolUse<'_>) -> DisplayMessage {
        let saved = self.saved.get(call.id);
        let progress = match self.running.get(call.id) {
            Some(running) => Progress::Running(running),
            None => Progress::Ended(saved_end(saved, call.result)),
        };
        let role = saved.and_then(|call| call.start.as_ref()?.children);
        let mut row = self.row(call.id, call.tool, Some(call.input), None, progress);
        row.children = row.children.or(role);
        row.calls = self.under(call.id);
        row
    }

    /// The rows of the calls that {id} made, in the order it made them, and
    /// then of those that run and that no session saves.
    fn under(self, id: &str) -> Vec<DisplayMessage> {
        let saved = self.saved.children(id);
        let unsaved = self
            .running
            .children(id)
            .filter(|running| !self.saved.contains(&running.call.id));
        saved
            .map(|(id, saved)| self.nested(id, Some(saved)))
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
        let input = start.input.as_ref();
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
        input: Option<&Value>,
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
            tool_raw_input: input.cloned().map(Arc::new),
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
