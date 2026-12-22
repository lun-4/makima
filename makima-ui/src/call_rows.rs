//! The rows of calls, built from what runs and from what a session saved. They
//! look the same as the ones that the events of a live call build.

use std::collections::HashMap;
use std::sync::Arc;

use makima_agent::calls::{CallScope, CallView};
use makima_agent::tools::{ToolInvocation, ToolRegistry};
use makima_agent::{AgentRef, ToolOutput};
use makima_config::ToolOutputLines;
use makima_domain::calls::ChildCalls;
use makima_storage::calls::{CallEnd, CallStart, SavedCall, SavedCalls};
use serde_json::Value;

use crate::components::tool_display::append_annotation;
use crate::components::{DisplayMessage, DisplayRole, ToolRole, ToolStatus};

/// What a call shows that a crash or a kill cut off.
pub(crate) const INTERRUPTED_TEXT: &str = "interrupted";
/// What a call shows whose text was past the limit on what a session saves.
pub(crate) const NOT_SAVED_TEXT: &str =
    "not saved, the calls here were past agent.max_nested_output_bytes";

/// The calls that run, by id. They come before the saved ones, which do not know
/// yet how they end.
pub(crate) type RunningCalls = HashMap<String, Arc<CallScope>>;

pub(crate) fn running_calls(root: Option<&AgentRef>) -> RunningCalls {
    root.map(|root| root.manager().running_calls())
        .unwrap_or_default()
        .into_iter()
        .map(|(_, call)| (call.id().to_owned(), call))
        .collect()
}

/// A call as the history has it.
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
    pub running: &'a RunningCalls,
}

/// How far a call got.
enum Progress<'a> {
    Running(&'a CallScope),
    Ended(CallEnd<Arc<ToolOutput>>),
}

#[cfg(test)]
static NOTHING_RUNS: std::sync::LazyLock<RunningCalls> = std::sync::LazyLock::new(HashMap::new);

#[cfg(test)]
impl<'a> CallRows<'a> {
    pub fn finished(saved: &'a SavedCalls<ToolOutput>) -> Self {
        Self {
            saved,
            running: &NOTHING_RUNS,
        }
    }
}

impl CallRows<'_> {
    /// The row of a call the model made, with those of the calls under it.
    pub fn of_history(self, call: ToolUse<'_>) -> DisplayMessage {
        let saved = self.saved.get(call.id);
        let end = saved.and_then(|call| call.end.as_ref());
        let progress = match (self.running.get(call.id), call.result) {
            (Some(running), _) => Progress::Running(running),
            (None, Some((is_error, text))) => {
                let told = || CallEnd::of(Arc::new(ToolOutput::Plain(text.into())));
                Progress::Ended(CallEnd {
                    is_error,
                    ..end.cloned().unwrap_or_else(told)
                })
            }
            (None, None) => Progress::Ended(end.cloned().unwrap_or_else(interrupted)),
        };
        let role = saved.and_then(|call| call.start.as_ref()?.children);
        let mut row = row(call.id, call.tool, Some(call.input), None, progress);
        row.children = row.children.or(role);
        row.calls = self.under(call.id, self.running.get(call.id));
        row
    }

    /// The rows of the calls that {id} made, in the order it made them. {scope} is
    /// there while the call runs, and has those that no session saves.
    fn under(self, id: &str, scope: Option<&Arc<CallScope>>) -> Vec<DisplayMessage> {
        let mut running = scope.map(|scope| scope.children()).unwrap_or_default();
        let mut rows: Vec<_> = self
            .saved
            .children(id)
            .map(|(id, saved)| {
                let index = running.iter().position(|call| call.id() == id);
                let scope = index.map(|index| running.remove(index));
                self.nested(id, Some(saved), scope)
            })
            .collect();
        let unsaved = running.into_iter();
        rows.extend(unsaved.map(|call| self.nested(call.id(), None, Some(Arc::clone(&call)))));
        rows
    }

    fn nested(
        self,
        id: &str,
        saved: Option<&SavedCall<ToolOutput>>,
        scope: Option<Arc<CallScope>>,
    ) -> DisplayMessage {
        let unknown = CallStart::default();
        let start = saved
            .and_then(|call| call.start.as_ref())
            .unwrap_or(&unknown);
        let progress = match &scope {
            Some(scope) => Progress::Running(scope),
            None => Progress::Ended(
                saved
                    .and_then(|call| call.end.clone())
                    .unwrap_or_else(interrupted),
            ),
        };
        let input = start.input.as_ref();
        let mut row = row(id, &start.tool, input, Some(&start.summary), progress);
        row.children = row.children.or(start.children);
        row.calls = self.under(id, scope.as_ref());
        row
    }
}

fn interrupted() -> CallEnd<Arc<ToolOutput>> {
    CallEnd {
        is_error: true,
        cut_short: true,
        ..CallEnd::of(Arc::new(ToolOutput::Plain(INTERRUPTED_TEXT.into())))
    }
}

/// The one way to build the row of a call that no event announced.
fn row(
    id: &str,
    tool: &str,
    input: Option<&Value>,
    summary: Option<&str>,
    progress: Progress<'_>,
) -> DisplayMessage {
    let end = match progress {
        Progress::Running(scope) => return running_row(id, scope),
        Progress::Ended(end) => end,
    };
    let registry = ToolRegistry::global();
    let summary = match (input, summary) {
        (Some(input), _) => registry.resolve_header(tool, input),
        (None, summary) => summary
            .and_then(|text| text.lines().next())
            .unwrap_or_default()
            .to_owned(),
    };
    let call: Option<Box<dyn ToolInvocation>> =
        input.and_then(|input| registry.get(tool).and_then(|entry| entry.try_parse(input)));
    let output = end
        .output
        .unwrap_or_else(|| Arc::new(ToolOutput::Plain(NOT_SAVED_TEXT.into())));
    let mut annotation = end.annotation.or_else(|| output.annotation());
    if let Some(start) = call.as_deref().and_then(|call| call.start_annotation()) {
        append_annotation(&mut annotation, &start);
    }
    DisplayMessage {
        tool_raw_input: input.cloned().map(Arc::new),
        tool_output: Some(output),
        annotation,
        turn_usage: end.usage,
        cut_short: end.cut_short,
        ..DisplayMessage::new(
            tool_role(
                id,
                tool.into(),
                if end.is_error {
                    ToolStatus::Error
                } else {
                    ToolStatus::Success
                },
            ),
            summary,
        )
    }
}

fn running_row(id: &str, scope: &CallScope) -> DisplayMessage {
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
    } = scope.feed().view();
    DisplayMessage {
        tool_raw_input: Some(input),
        tool_output: output.map(Arc::new),
        render_header: header,
        annotation,
        turn_usage: usage,
        children,
        agent_link: agent.and_then(|agent| agent.parse().ok()),
        live_body: body,
        backgrounded: scope.is_moved(),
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

/// What the rows of {messages} that are drawn need from their tools to look as
/// they did. A step is drawn once it is opened, and is restored then.
pub(crate) fn restore_items(
    messages: &[DisplayMessage],
    tool_output_lines: ToolOutputLines,
    target: Option<&AgentRef>,
) -> Vec<makima_lua::RestoreItem> {
    let mut items = Vec::new();
    collect_restore_items(messages, tool_output_lines, target, &mut items);
    items
}

fn collect_restore_items(
    messages: &[DisplayMessage],
    tool_output_lines: ToolOutputLines,
    target: Option<&AgentRef>,
    items: &mut Vec<makima_lua::RestoreItem>,
) {
    for msg in messages {
        items.extend(restore_item_for(
            msg,
            tool_output_lines,
            None,
            target.cloned(),
        ));
        if msg.children == Some(ChildCalls::Result) {
            collect_restore_items(&msg.calls, tool_output_lines, target, items);
        }
    }
}

/// `None` for a call that Rust draws from its structured output, with more
/// fidelity than the text view of its tool, and for one with nothing to draw.
pub(crate) fn restore_item_for(
    msg: &DisplayMessage,
    tool_output_lines: ToolOutputLines,
    theme_gen: Option<u64>,
    state_target: Option<AgentRef>,
) -> Option<makima_lua::RestoreItem> {
    let DisplayRole::Tool(role) = &msg.role else {
        return None;
    };
    if role.status == ToolStatus::InProgress {
        return None;
    }
    let input = msg.tool_raw_input.as_deref()?;
    let stored = msg.tool_output.as_deref()?;
    if stored.structured_display_text().is_some() {
        return None;
    }
    Some(makima_lua::RestoreItem {
        tool: Arc::clone(&role.name),
        tool_use_id: role.id.clone(),
        output: stored.as_text(),
        input: input.clone(),
        is_error: role.status == ToolStatus::Error,
        tool_output_lines,
        theme_gen,
        clicks: Vec::new(),
        state: stored.state().cloned(),
        state_target,
    })
}
