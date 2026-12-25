//! Which rows a message draws, from top to bottom.

use std::collections::HashSet;

use makima_domain::calls::ChildCalls;

use super::segment::RowName;
use super::{DisplayMessage, loaded_instructions};

/// Columns that each level of calls starts right of the one above.
pub(super) const INDENT: u16 = 2;
/// Deeper calls line up with these, or a narrow terminal has no room for them.
const MAX_INDENTED_LEVELS: u16 = 2;

pub(super) struct Row {
    /// `None` for a blank row.
    pub name: Option<RowName>,
    pub indent: u16,
    /// Whether the row is a call on the way to the result of another one. It
    /// takes one line until it is opened.
    pub step: bool,
}

pub(super) struct Rows<'a> {
    open: &'a HashSet<RowName>,
    rows: Vec<Row>,
}

/// The rows of the message at {index}, after a blank one that sets it off from
/// the message above. {open} has the steps and the lists of them that are open.
pub(super) fn of_message(msg: &DisplayMessage, index: usize, open: &HashSet<RowName>) -> Vec<Row> {
    let mut rows = Rows {
        open,
        rows: Vec::new(),
    };
    if index > 0 {
        rows.push(None, 0);
    }
    match msg.role.tool_id() {
        Some(id) => rows.push_call(msg, id, 0, false),
        None => rows.push(Some(RowName::Message(index)), 0),
    }
    rows.rows
}

/// Whether the calls {msg} made are what it has to show.
pub(super) fn shows_calls(msg: &DisplayMessage) -> bool {
    msg.children == Some(ChildCalls::Result) && !msg.calls.is_empty()
}

impl Rows<'_> {
    fn push(&mut self, name: Option<RowName>, level: u16) {
        self.rows.push(Row {
            name,
            indent: level.min(MAX_INDENTED_LEVELS) * INDENT,
            step: false,
        });
    }

    fn push_call(&mut self, msg: &DisplayMessage, id: &str, level: u16, step: bool) {
        let name = RowName::Call(id.to_owned());
        let closed = step && !self.open.contains(&name);
        self.push(Some(name), level);
        if let Some(row) = self.rows.last_mut() {
            row.step = step;
        }
        if closed {
            return;
        }
        let below = level + 1;
        if loaded_instructions(msg).is_some() {
            self.push(None, below);
            self.push(Some(RowName::Instructions(id.to_owned())), below);
        }
        let shown = shows_calls(msg);
        if !shown && !msg.calls.is_empty() {
            let name = RowName::Steps(id.to_owned());
            let open = self.open.contains(&name);
            self.push(Some(name), below);
            if !open {
                return;
            }
        }
        for call in &msg.calls {
            let Some(id) = call.role.tool_id() else {
                continue;
            };
            if shown {
                self.push(None, below);
            }
            self.push_call(call, id, below, !shown);
        }
    }
}
