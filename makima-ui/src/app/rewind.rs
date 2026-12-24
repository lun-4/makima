use super::{App, Notice};
use crate::components::Action;
use crate::components::list_picker::{PickerAction, PickerItem};
use crate::repaint::Dirty;
use crossterm::event::KeyEvent;
use makima_agent::rewind::{RewindGuard, RewindTarget, RewindTargetId};
use makima_providers::IMAGE_PLACEHOLDER;

pub(super) const REWIND_WARNING: &str =
    "Only conversation context changes. Files and running tasks stay unchanged.";
pub(super) const PLANNING_WARNING: &str =
    "Back to planning session. Files changed during implementation stay changed.";
const NO_REWIND_SESSION: &str = "Rewind is unavailable before the session starts";
pub(super) const PLANNING_LABEL: &str = "Back to planning session";
const PLANNING_SECTION: &str = "Planning";
const REWOUND_SECTION: &str = "Rewound";
const CURRENT_SECTION: &str = "Current context";

#[derive(Clone)]
pub(crate) struct RewindEntry {
    pub index: usize,
    pub label: String,
    pub section: String,
    pub planning: bool,
}

impl PickerItem for RewindEntry {
    fn label(&self) -> &str {
        &self.label
    }

    fn section(&self) -> Option<&str> {
        Some(&self.section)
    }

    fn detail(&self) -> Option<&str> {
        self.planning.then_some(PLANNING_WARNING)
    }
}

/// Newest prompt first, so the usual few-prompts-back rewind sits at the top;
/// the planning session, if any, stays last.
pub(super) fn rewind_entries(targets: &[RewindTarget]) -> Vec<RewindEntry> {
    let (planning, prompts): (Vec<_>, Vec<_>) = targets
        .iter()
        .enumerate()
        .partition(|(_, target)| target.id == RewindTargetId::PlanningSession);
    prompts
        .into_iter()
        .rev()
        .chain(planning)
        .map(|(index, target)| {
            let planning = target.id == RewindTargetId::PlanningSession;
            RewindEntry {
                index,
                label: match &target.prompt {
                    Some(prompt) => prompt.user_text().unwrap_or(IMAGE_PLACEHOLDER),
                    None => PLANNING_LABEL,
                }
                .to_owned(),
                section: if planning {
                    PLANNING_SECTION
                } else if target.cut_off {
                    REWOUND_SECTION
                } else {
                    CURRENT_SECTION
                }
                .into(),
                planning,
            }
        })
        .collect()
}

impl App {
    pub(crate) fn show_rewind(&mut self, guard: RewindGuard) {
        let entries = rewind_entries(guard.targets());
        self.rewind_guard = Some(guard);
        self.rewind_picker.open(entries, REWIND_WARNING);
        self.pending_dirty |= Dirty::YES;
    }

    pub(super) fn open_rewind(&mut self) -> Vec<Action> {
        if self.coordinator.is_none() {
            self.notify(Notice::warn(NO_REWIND_SESSION));
            return vec![];
        }
        self.rewind_pending = true;
        vec![Action::BeginRewind]
    }

    pub(super) fn handle_rewind_key(&mut self, key: KeyEvent) -> Vec<Action> {
        match self.rewind_picker.handle_key(key) {
            PickerAction::Select(entry) => {
                self.rewind_pending = true;
                vec![Action::CommitRewind(entry.index)]
            }
            PickerAction::Close => {
                self.rewind_guard = None;
                vec![]
            }
            _ => vec![],
        }
    }
}
