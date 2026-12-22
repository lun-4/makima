//! Which rows a message draws, from top to bottom.

use super::mark::GUTTER;
use super::segment::RowName;
use super::{DisplayMessage, loaded_instructions};

pub(super) struct Row {
    /// `None` for a blank row.
    pub name: Option<RowName>,
    pub indent: u16,
}

/// The rows of the message at {index}, after a blank one that sets it off from
/// the message above.
pub(super) fn of_message(msg: &DisplayMessage, index: usize) -> Vec<Row> {
    let mut rows = Vec::new();
    if index > 0 {
        rows.push(Row {
            name: None,
            indent: 0,
        });
    }
    match msg.role.tool_id() {
        Some(id) => push_call(msg, id, &mut rows),
        None => rows.push(Row {
            name: Some(RowName::Message(index)),
            indent: 0,
        }),
    }
    rows
}

fn push_call(msg: &DisplayMessage, id: &str, rows: &mut Vec<Row>) {
    rows.push(Row {
        name: Some(RowName::Call(id.to_owned())),
        indent: 0,
    });
    if loaded_instructions(msg).is_some() {
        let name = RowName::Instructions(id.to_owned());
        for name in [None, Some(name)] {
            rows.push(Row {
                name,
                indent: GUTTER,
            });
        }
    }
}
