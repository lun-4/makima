use crossterm::event::KeyEvent;
use ratatui::layout::{Position, Rect};
use strum::VariantArray;

/// One UI surface family that owns a vertical scrollbar.
#[derive(Clone, Copy, Debug, PartialEq, Eq, VariantArray)]
pub enum PickerId {
    Rewind,
    Model,
    Task,
    Theme,
    Login,
    Mcp,
    Lua,
    Search,
    File,
}

/// Every picker once. The length makes the compiler ask for a new one.
type PickerOrder = [PickerId; PickerId::VARIANTS.len()];

/// Which picker goes first when more than one is open.
impl PickerId {
    /// Bottom to top.
    pub const DRAW_ORDER: PickerOrder = [
        Self::Search,
        Self::Rewind,
        Self::Task,
        Self::Lua,
        Self::File,
        Self::Theme,
        Self::Model,
        Self::Login,
        Self::Mcp,
    ];

    pub const KEY_ORDER: PickerOrder = [
        Self::Rewind,
        Self::Lua,
        Self::Search,
        Self::File,
        Self::Task,
        Self::Theme,
        Self::Model,
        Self::Login,
        Self::Mcp,
    ];

    pub const PASTE_ORDER: PickerOrder = [
        Self::Rewind,
        Self::Lua,
        Self::Search,
        Self::File,
        Self::Task,
        Self::Theme,
        Self::Model,
        Self::Mcp,
        Self::Login,
    ];
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ScrollOwner {
    Messages,
    Input,
    Picker(PickerId),
    Help,
    Float(u32),
    Question,
}

/// The palette's three selection domains plus the file completion grid.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CompletionGrid {
    PaletteCommands,
    PaletteArguments,
    PaletteGrid,
    FileCompletion,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Surface {
    Picker(PickerId),
    Help,
    Permission,
    Question,
    Float(u32),
    Menu,
    Plan,
    Queue,
    Completion,
    Toasts,
    Bar,
    /// What a holder of its own has above a session, whatever that is.
    Above,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClickTarget {
    Surface(Surface),
    DismissSurface(Surface),
    PickerInput(PickerId),
    DeferInput,
    KeyHint(KeyEvent),
    BarItem(u32),
    // `span` counts as `makima_lua::BarItem::span` does.
    BarSpan {
        handle: u32,
        span: usize,
    },
    Toast(u32),
    ToastClose(u32),
    MenuRow(u16),
    PickerRow {
        picker: PickerId,
        index: usize,
    },
    PermissionHint {
        row: u16,
        cell: u16,
    },
    PermissionGuidance,
    /// Anywhere on the question form, which finds out what is there.
    Question,
    PlanRow(u16),
    QueueRow(usize),
    CompletionRow {
        grid: CompletionGrid,
        index: usize,
    },
    WindowContent(u32),
    WindowChrome(u32),
    WindowFooter {
        id: u32,
        index: usize,
    },
    Scrollbar(ScrollOwner),
}

#[derive(Clone, Copy, Debug)]
pub struct HitTarget {
    pub rect: Rect,
    pub target: ClickTarget,
}

#[derive(Default)]
pub struct HitRegistry {
    hits: Vec<HitTarget>,
    modal: Option<(Surface, Rect, usize)>,
}

impl HitRegistry {
    pub fn clear(&mut self) {
        self.hits.clear();
        self.modal = None;
    }

    pub fn push(&mut self, rect: Rect, target: ClickTarget) {
        if rect.width == 0 || rect.height == 0 {
            return;
        }
        self.hits.push(HitTarget { rect, target });
    }

    pub fn target_at(&self, pos: Position) -> Option<ClickTarget> {
        self.hits[self.modal.map_or(0, |(_, _, start)| start)..]
            .iter()
            .rev()
            .find(|hit| hit.rect.contains(pos))
            .map(|hit| hit.target)
    }

    pub fn surface_at(&self, pos: Position) -> Option<Surface> {
        self.hits[self.modal.map_or(0, |(_, _, start)| start)..]
            .iter()
            .rev()
            .find_map(|hit| match hit.target {
                ClickTarget::Surface(surface) if hit.rect.contains(pos) => Some(surface),
                _ => None,
            })
    }

    pub fn scroll_surface_at(&self, pos: Position) -> Option<Surface> {
        self.hits.iter().rev().find_map(|hit| match hit.target {
            ClickTarget::Surface(surface) if hit.rect.contains(pos) => Some(surface),
            _ => None,
        })
    }

    pub fn rect_of(&self, target: ClickTarget) -> Option<Rect> {
        self.hits[self.modal.map_or(0, |(_, _, start)| start)..]
            .iter()
            .rev()
            .find(|hit| hit.target == target)
            .map(|hit| hit.rect)
    }

    pub fn surface(&mut self, surface: Surface, rect: Rect, modal: bool) {
        if rect.is_empty() {
            return;
        }
        if modal {
            self.modal = Some((surface, rect, self.hits.len()));
        }
        self.push(rect, ClickTarget::Surface(surface));
    }

    /// Puts the bar item with {handle}, drawn at {rect}, over the open modal:
    /// its targets stay live, and a press between them does not dismiss the
    /// modal.
    pub fn raise_bar_item(&mut self, handle: u32, rect: Rect) {
        let targets: Vec<HitTarget> = self
            .hits
            .iter()
            .filter(|hit| match hit.target {
                ClickTarget::BarItem(item) => item == handle,
                ClickTarget::BarSpan { handle: item, .. } => item == handle,
                _ => false,
            })
            .copied()
            .collect();
        self.surface(Surface::Bar, rect, false);
        self.hits.extend(targets);
    }

    pub fn modal(&self) -> Option<(Surface, Rect)> {
        self.modal.map(|(surface, rect, _)| (surface, rect))
    }

    pub fn inside_modal(&self, pos: Position) -> bool {
        self.modal.is_some_and(|(_, rect, _)| rect.contains(pos))
    }

    /// The ids of the toasts drawn this frame.
    pub fn toasts(&self) -> impl Iterator<Item = u32> + Clone + '_ {
        self.hits.iter().filter_map(|hit| match hit.target {
            ClickTarget::Toast(id) => Some(id),
            _ => None,
        })
    }
}
