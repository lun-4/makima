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

mod action;
mod key;
mod line;
mod surface;
mod window;

pub(super) use action::{list_picker, wire_picker};
pub(super) use line::{snapshot_line, wire_lines};
pub(super) use window::{win_command, wire_event};
