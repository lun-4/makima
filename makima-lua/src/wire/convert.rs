//! Internal UI types to wire types and back. Structs are taken apart field by
//! field and enums matched without wildcards, so a new field or variant does
//! not compile until it crosses too.

use makima_protocol::state::HistoryEntry as WirePrompt;
use makima_storage::store::HistoryEntry;

macro_rules! mirror_enum {
    ($internal:ty, $wire:ty { $($variant:ident),+ $(,)? }) => {
        impl From<$internal> for $wire {
            fn from(value: $internal) -> Self {
                match value { $(<$internal>::$variant => Self::$variant,)+ }
            }
        }

        impl From<$wire> for $internal {
            fn from(value: $wire) -> Self {
                match value { $(<$wire>::$variant => Self::$variant,)+ }
            }
        }
    };
}

macro_rules! mirror_struct {
    ($internal:ident, $wire:ty { $($field:ident),* ; into $($converted:ident),* ; maybe $($option:ident),* }) => {
        impl From<$internal> for $wire {
            fn from(value: $internal) -> Self {
                let $internal { $($field,)* $($converted,)* $($option,)* } = value;
                Self {
                    $($field,)*
                    $($converted: $converted.into(),)*
                    $($option: $option.map(Into::into),)*
                }
            }
        }

        impl From<$wire> for $internal {
            fn from(value: $wire) -> Self {
                type Wire = $wire;
                let Wire { $($field,)* $($converted,)* $($option,)* } = value;
                Self {
                    $($field,)*
                    $($converted: $converted.into(),)*
                    $($option: $option.map(Into::into),)*
                }
            }
        }
    };
}

/// Both types are foreign here, so there is no `From` between them.
pub(crate) fn wire_prompts(prompts: impl IntoIterator<Item = HistoryEntry>) -> Vec<WirePrompt> {
    let wire = |HistoryEntry {
                    id,
                    text,
                    sent_at_ms,
                }| WirePrompt {
        id,
        text,
        sent_at_ms,
    };
    prompts.into_iter().map(wire).collect()
}

pub(crate) fn stored_prompts(prompts: Vec<WirePrompt>) -> Vec<HistoryEntry> {
    let stored = |WirePrompt {
                      id,
                      text,
                      sent_at_ms,
                  }| HistoryEntry {
        id,
        text,
        sent_at_ms,
    };
    prompts.into_iter().map(stored).collect()
}

mod action;
pub(super) mod ask;
mod call;
pub(super) mod command;
pub(super) mod event;
pub(super) mod input;
mod key;
mod line;
pub(super) mod model;
mod surface;
mod view;
mod window;

pub(super) use action::{list_picker, wire_picker};
pub(super) use call::{
    appearance, click_rows, click_targets, clicked, clock_format, host_notice, label_request,
    wire_appearance, wire_click, wire_clock_format, wire_label, wire_notice,
};
pub(super) use line::{rendering, snapshot_line, wire_lines};
pub(super) use view::{session_view, wire_agent_view, wire_session_view};
pub(super) use window::{win_command, wire_event};
