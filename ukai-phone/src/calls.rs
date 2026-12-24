//! What is known of tool calls besides the journal, and how all of it is shown.

use std::collections::HashMap;

use makima_protocol::{
    buffer::{ApplyError, BufferSnapshot, BufferUpdate, apply},
    event::ToolFinished,
    tool::ToolHeader,
};
use serde_json::Value;

use crate::{
    api::{Item, ToolState},
    journal::{Call, Journal, Piece},
};

const SHOWN_LINES: usize = 5;
const SHOWN_CHARS: usize = 400;
const DESCRIPTION: &str = "description";
const ANNOTATION: &str = " · ";
const US_PER_MS: u64 = 1000;

#[derive(Default)]
struct Seen {
    header: Option<String>,
    annotation: Option<String>,
    /// What a running call shows.
    buffer: Option<BufferSnapshot>,
    output: Option<String>,
    /// Whether it failed, once it is over.
    ended: Option<bool>,
    duration_ms: Option<u64>,
}

#[derive(Default)]
pub(crate) struct Calls(HashMap<String, Seen>);

impl Calls {
    fn seen(&mut self, call: String) -> &mut Seen {
        self.0.entry(call).or_default()
    }

    pub(crate) fn started(&mut self, call: String, header: String, annotation: Option<String>) {
        let seen = self.seen(call);
        seen.header = Some(header);
        seen.annotation = annotation.or(seen.annotation.take());
    }

    pub(crate) fn printed(&mut self, call: String, output: String) {
        self.seen(call).output = Some(output);
    }

    pub(crate) fn shows(&mut self, call: String, buffer: BufferSnapshot) {
        self.seen(call).buffer = Some(buffer);
    }

    /// An error when only a new snapshot helps.
    pub(crate) fn update(&mut self, call: String, update: &BufferUpdate) -> Result<(), ApplyError> {
        let buffer = &mut self.seen(call).buffer;
        *buffer = Some(match update {
            BufferUpdate::Snapshot(snapshot) => snapshot.clone(),
            BufferUpdate::Diff(diff) => apply(&buffer.take().unwrap_or_default(), diff)?,
        });
        Ok(())
    }

    pub(crate) fn finished(&mut self, finished: ToolFinished) {
        let seen = self.seen(finished.id);
        seen.ended = Some(finished.is_error);
        seen.duration_ms = finished.run.map(|run| run.duration_us / US_PER_MS);
        seen.annotation = finished.annotation.or(seen.annotation.take());
    }

    pub(crate) fn headed(&mut self, header: ToolHeader) {
        self.started(header.id, header.text, header.annotation);
    }

    /// The calls that the worker still has to name.
    pub(crate) fn without_header(&self, journal: &Journal) -> Vec<String> {
        let calls = journal.shown().iter().filter_map(|piece| match piece {
            Piece::Call(call) => Some(&call.id),
            Piece::Said(_) => None,
        });
        let is_named = |id: &&String| self.0.get(*id).is_some_and(|seen| seen.header.is_some());
        calls.filter(|id| !is_named(id)).cloned().collect()
    }

    /// Everything that is here of what a call printed.
    pub(crate) fn text(&self, call: &str, journal: &Journal) -> String {
        if let Some(outcome) = journal.outcome(call) {
            return outcome.content.clone();
        }
        let seen = self.0.get(call);
        seen.map(Seen::printed).unwrap_or_default()
    }

    pub(crate) fn items(&self, journal: &Journal, from: usize) -> Vec<Item> {
        let pieces = journal.shown().iter().skip(from);
        let items = pieces.map(|piece| match piece {
            Piece::Said(item) => item.clone(),
            Piece::Call(call) => self.item(call, journal),
        });
        items.collect()
    }

    fn item(&self, call: &Call, journal: &Journal) -> Item {
        let unseen = Seen::default();
        let seen = self.0.get(&call.id).unwrap_or(&unseen);
        let outcome = journal.outcome(&call.id);
        let ended = outcome.map(|outcome| outcome.is_error).or(seen.ended);
        // A worker that does not have the tool, or not yet, only says its name.
        let header = seen.header.clone().filter(|header| *header != call.name);
        let header = header.unwrap_or_else(|| summary(&call.input));
        Item::Tool {
            call: call.id.clone(),
            name: call.name.clone(),
            header: match &seen.annotation {
                Some(annotation) => format!("{header}{ANNOTATION}{annotation}"),
                None => header,
            },
            state: match ended {
                None => ToolState::Running,
                Some(false) => ToolState::Done,
                Some(true) => ToolState::Failed,
            },
            lines: match outcome {
                Some(outcome) => outcome.content.lines().take(SHOWN_LINES).map(cut).collect(),
                None => last_lines(&seen.printed()),
            },
            duration_ms: seen.duration_ms,
        }
    }
}

impl Seen {
    fn printed(&self) -> String {
        let shown = self.buffer.as_ref().map(plain);
        let shown = shown.filter(|text| !text.trim().is_empty());
        shown.or_else(|| self.output.clone()).unwrap_or_default()
    }
}

pub(crate) fn plain(buffer: &BufferSnapshot) -> String {
    let lines = buffer.lines.iter().map(|line| {
        let spans = line.spans.iter().map(|span| span.text.as_str());
        spans.collect::<String>()
    });
    lines.collect::<Vec<_>>().join("\n")
}

fn last_lines(text: &str) -> Vec<String> {
    let lines: Vec<&str> = text.trim_end().lines().collect();
    let last = &lines[lines.len().saturating_sub(SHOWN_LINES)..];
    last.iter().copied().map(cut).collect()
}

fn cut(line: &str) -> String {
    line.chars().take(SHOWN_CHARS).collect()
}

/// For a call that no worker named: what the agent says of it, or else its first text.
fn summary(input: &Value) -> String {
    let description = input[DESCRIPTION].as_str();
    if let Some(description) = description.filter(|text| !text.trim().is_empty()) {
        return cut(description);
    }
    let mut values = input
        .as_object()
        .into_iter()
        .flat_map(|input| input.values());
    let text = values.find_map(Value::as_str).unwrap_or_default();
    cut(text.lines().next().unwrap_or_default())
}

#[cfg(test)]
mod tests {
    use makima_protocol::{
        buffer::{BufferDiff, Line, Span, Splice, Style},
        event::ToolRun,
    };
    use serde_json::json;
    use test_case::test_case;

    use super::*;

    const CALL: &str = "c1";

    fn journal() -> Journal {
        let mut journal = Journal::default();
        journal.apply(json!({ "t": "msg", "id": "1", "agent": "root", "d": {
            "role": "assistant",
            "content": [{ "type": "tool_use", "id": CALL, "name": "bash",
                "input": { "timeout": 3, "command": "make\ntest" } }],
        } }));
        journal
    }

    fn line(text: &str) -> std::sync::Arc<Line> {
        let span = Span {
            text: text.to_owned(),
            style: Style::Default,
        };
        Line { spans: vec![span] }.into()
    }

    fn only(calls: &Calls, journal: &Journal) -> (String, ToolState, Vec<String>, Option<u64>) {
        match calls.items(journal, 0).remove(0) {
            Item::Tool {
                header,
                state,
                lines,
                duration_ms,
                ..
            } => (header, state, lines, duration_ms),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn a_call_is_shown_as_it_goes_on() {
        let (mut calls, mut journal) = (Calls::default(), journal());
        let shown = only(&calls, &journal);
        assert_eq!(shown, ("make".to_owned(), ToolState::Running, vec![], None));
        assert_eq!(calls.without_header(&journal), [CALL]);

        calls.started(CALL.to_owned(), "Run tests".to_owned(), None);
        assert!(calls.without_header(&journal).is_empty());
        let lines = (0..9).map(|number| line(&number.to_string())).collect();
        calls.shows(CALL.to_owned(), BufferSnapshot { version: 1, lines });
        let shown = only(&calls, &journal);
        assert_eq!(
            (shown.0.as_str(), shown.1),
            ("Run tests", ToolState::Running)
        );
        assert_eq!(shown.2, ["4", "5", "6", "7", "8"]);

        calls.finished(ToolFinished {
            id: CALL.to_owned(),
            tool: "bash".to_owned(),
            output: Value::Null,
            is_error: true,
            annotation: Some("exit 1".to_owned()),
            written_path: None,
            run: Some(ToolRun {
                input: Value::Null,
                duration_us: 1_500_000,
            }),
        });
        let result = json!([{ "type": "tool_result", "tool_use_id": CALL, "content": "a\nb", "is_error": true }]);
        journal.apply(json!({ "t": "msg", "id": "2", "agent": "root",
            "d": { "role": "user", "content": result } }));
        let (header, state, lines, duration) = only(&calls, &journal);
        assert_eq!(header, "Run tests · exit 1");
        assert_eq!((state, duration), (ToolState::Failed, Some(1500)));
        assert_eq!(lines, ["a", "b"]);
    }

    #[test_case(json!({ "command": "make", "description": "Build it" }), "Build it" ; "described")]
    #[test_case(json!({ "command": "make", "description": " " }), "make" ; "not_described")]
    fn a_call_whose_tool_the_worker_lacks_speaks_for_itself(input: Value, expected: &str) {
        let mut journal = Journal::default();
        journal.apply(json!({ "t": "msg", "id": "1", "agent": "root", "d": {
            "role": "assistant",
            "content": [{ "type": "tool_use", "id": CALL, "name": "bash", "input": input }],
        } }));
        let mut calls = Calls::default();
        calls.headed(ToolHeader {
            id: CALL.to_owned(),
            text: "bash".to_owned(),
            annotation: None,
        });
        assert_eq!(only(&calls, &journal).0, expected);
    }

    #[test]
    fn a_change_that_does_not_fit_asks_for_everything_again() {
        let mut calls = Calls::default();
        let change = |base, text| {
            BufferUpdate::Diff(BufferDiff {
                base,
                version: base + 1,
                splices: vec![Splice {
                    start: 0,
                    delete: 0,
                    insert: vec![line(text)],
                }],
            })
        };
        let first = BufferSnapshot {
            version: 1,
            lines: vec![line("one")],
        };
        calls.shows(CALL.to_owned(), first.clone());
        calls.update(CALL.to_owned(), &change(1, "two")).unwrap();
        assert_eq!(calls.text(CALL, &Journal::default()), "two\none");
        assert!(calls.update(CALL.to_owned(), &change(7, "lost")).is_err());
        let snapshot = BufferUpdate::Snapshot(first);
        calls.update(CALL.to_owned(), &snapshot).unwrap();
        assert_eq!(calls.text(CALL, &Journal::default()), "one");
    }
}
