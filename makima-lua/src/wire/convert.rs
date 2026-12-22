//! Internal UI types to wire types and back. Structs are taken apart field by
//! field and enums matched without wildcards, so a new field or variant does
//! not compile until it crosses too.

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
    ($internal:ident, $wire:ty { $($field:ident),* ; into $($converted:ident),* }) => {
        impl From<$internal> for $wire {
            fn from(value: $internal) -> Self {
                let $internal { $($field,)* $($converted,)* } = value;
                Self { $($field,)* $($converted: $converted.into(),)* }
            }
        }

        impl From<$wire> for $internal {
            fn from(value: $wire) -> Self {
                type Wire = $wire;
                let Wire { $($field,)* $($converted,)* } = value;
                Self { $($field,)* $($converted: $converted.into(),)* }
            }
        }
    };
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
    appearance, click_row, click_rows, click_target, click_targets, clock_format, host_notice,
    label_request, wire_appearance, wire_clock_format, wire_label, wire_notice,
};
pub(super) use line::{snapshot_line, wire_lines};
pub(super) use view::{session_view, wire_agent_view, wire_session_view};
pub(super) use window::{win_command, wire_event};
