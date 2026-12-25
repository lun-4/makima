use makima_protocol::window;

use super::key::{key_name, parse_key};
use crate::{
    Anchor, Border, Dimension, FloatConfig, FloatConfigPatch, Split, TitlePos, WinCommand,
    WinEvent, WindowKind,
};

macro_rules! mirror_patch {
    ($internal:ident, $wire:ty { $($field:ident),+ ; into $($converted:ident),+ $(,)? }) => {
        impl From<$internal> for $wire {
            fn from(value: $internal) -> Self {
                let $internal { $($field,)+ $($converted,)+ } = value;
                Self { $($field,)+ $($converted: $converted.map(Into::into),)+ }
            }
        }

        impl From<$wire> for $internal {
            fn from(value: $wire) -> Self {
                type Wire = $wire;
                let Wire { $($field,)+ $($converted,)+ } = value;
                Self { $($field,)+ $($converted: $converted.map(Into::into),)+ }
            }
        }
    };
}

mirror_enum!(WindowKind, window::WindowKind { List, Dialog });
mirror_enum!(Anchor, window::Anchor { NW, NE, SW, SE });
mirror_enum!(
    Border,
    window::Border {
        None,
        Single,
        Double,
        Rounded
    }
);
mirror_enum!(
    Split,
    window::Split {
        None,
        Above,
        Below,
        Left,
        Right,
        Panel
    }
);
mirror_enum!(
    TitlePos,
    window::TitlePos {
        Left,
        Center,
        Right
    }
);

mirror_struct!(FloatConfig, window::WindowConfig {
    content_rows, row, col, title, footer, zindex, cursor_line, reserved_bottom, reserved_top, order, visible,
    needs_input, stack, close_on_click_outside;
    into width, height, anchor, border, title_pos, split; maybe kind
});
mirror_patch!(FloatConfigPatch, window::WindowConfigPatch {
    content_rows, row, col, title, footer, zindex, cursor_line, reserved_bottom, reserved_top, order, visible,
    needs_input;
    into width, height, anchor, border, title_pos, split
});

impl From<Dimension> for window::Dimension {
    fn from(value: Dimension) -> Self {
        match value {
            Dimension::Abs(cells) => Self::Abs(cells),
            Dimension::Percent(percent) => Self::Percent(percent),
        }
    }
}

impl From<window::Dimension> for Dimension {
    fn from(value: window::Dimension) -> Self {
        match value {
            window::Dimension::Abs(cells) => Self::Abs(cells),
            window::Dimension::Percent(percent) => Self::Percent(percent),
        }
    }
}

impl From<WinCommand> for window::WindowCommand {
    fn from(value: WinCommand) -> Self {
        match value {
            WinCommand::SetConfig(patch) => Self::SetConfig {
                config: patch.into(),
            },
            WinCommand::SetCursor(line) => Self::SetCursor { line },
            WinCommand::SetVisible(visible) => Self::SetVisible { visible },
            WinCommand::ScrollHeard(_) => Self::ScrollHeard,
            WinCommand::Close => Self::Close,
        }
    }
}

/// `None` for a size, which only matters to a client that does not size the
/// window itself.
pub(in crate::wire) fn win_command(command: window::WindowCommand) -> Option<WinCommand> {
    Some(match command {
        window::WindowCommand::SetConfig { config } => WinCommand::SetConfig(config.into()),
        window::WindowCommand::SetCursor { line } => WinCommand::SetCursor(line),
        window::WindowCommand::SetVisible { visible } => WinCommand::SetVisible(visible),
        window::WindowCommand::ScrollHeard => WinCommand::ScrollHeard(None),
        window::WindowCommand::SetSize {
            sized_by: _,
            size: _,
        } => return None,
        window::WindowCommand::Close => WinCommand::Close,
    })
}

/// `None` for a key the wire cannot name.
pub(in crate::wire) fn wire_event(event: WinEvent) -> Option<window::WindowEvent> {
    Some(match event {
        WinEvent::Key { key } => window::WindowEvent::Key {
            key: parse_key(&key)?,
        },
        WinEvent::Resize { width, height } => {
            window::WindowEvent::Resize(window::Size { width, height })
        }
        WinEvent::Paste { text } => window::WindowEvent::Paste { text },
        WinEvent::Click { row, col } => window::WindowEvent::Click { row, col },
        WinEvent::Scroll { top } => window::WindowEvent::Scroll { top },
        WinEvent::Close => window::WindowEvent::Close,
        WinEvent::By { event, .. } => return wire_event(*event),
    })
}

impl From<window::WindowEvent> for WinEvent {
    fn from(event: window::WindowEvent) -> Self {
        match event {
            window::WindowEvent::Key { key } => Self::Key {
                key: key_name(&key),
            },
            window::WindowEvent::Resize(window::Size { width, height }) => {
                Self::Resize { width, height }
            }
            window::WindowEvent::Paste { text } => Self::Paste { text },
            window::WindowEvent::Click { row, col } => Self::Click { row, col },
            window::WindowEvent::Scroll { top } => Self::Scroll { top },
            window::WindowEvent::Close => Self::Close,
        }
    }
}
