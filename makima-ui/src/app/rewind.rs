use super::outbox::desk::Desk;
use super::phase::Rewind;
use super::{App, Notice};
use crate::components::Action;
use crate::components::list_picker::{PickerAction, PickerItem};
use crate::repaint::Dirty;
use crossterm::event::KeyEvent;
use makima_agent::AgentId;
use makima_lua::{Asking, RewindOffer, RewindResult, RewindTarget};
use makima_providers::IMAGE_PLACEHOLDER;

pub const REWIND_WARNING: &str =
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
        .partition(|(_, target)| **target == RewindTarget::PlanningSession);
    prompts
        .into_iter()
        .rev()
        .chain(planning)
        .map(|(index, target)| {
            let (label, section, planning) = match target {
                RewindTarget::Prompt { text, cut_off } => {
                    let section = if *cut_off {
                        REWOUND_SECTION
                    } else {
                        CURRENT_SECTION
                    };
                    (text.as_deref().unwrap_or(IMAGE_PLACEHOLDER), section, false)
                }
                RewindTarget::PlanningSession => (PLANNING_LABEL, PLANNING_SECTION, true),
            };
            RewindEntry {
                index,
                label: label.to_owned(),
                section: section.into(),
                planning,
            }
        })
        .collect()
}

/// An offer that the user looks at. Dropping it lets the agent go on.
pub(crate) struct OpenRewind {
    offer: RewindOffer,
    desk: Desk,
    is_committed: bool,
}

impl OpenRewind {
    pub(crate) fn agent(&self) -> AgentId {
        self.offer.agent
    }

    pub(crate) fn has(&self, target: usize) -> bool {
        target < self.offer.targets.len()
    }

    pub(crate) fn commit(mut self, target: usize) -> Asking<RewindResult> {
        self.is_committed = true;
        self.desk.calls().commit_rewind(&self.offer, target)
    }
}

impl Drop for OpenRewind {
    fn drop(&mut self) {
        if !self.is_committed {
            self.desk.tell(self.desk.calls().cancel_rewind(&self.offer));
        }
    }
}

impl App {
    /// The worker offers where to go back to, or says why not.
    pub(crate) fn offer_rewind(&mut self, offer: Result<RewindOffer, String>) {
        self.phase.end_rewind();
        match offer {
            Ok(offer) => self.show_rewind(offer),
            Err(error) => self.notify(Notice::error(error)),
        }
    }

    fn show_rewind(&mut self, offer: RewindOffer) {
        let Some(desk) = self.desk().cloned() else {
            return;
        };
        let mut entries = rewind_entries(&offer.targets);
        if let Some(outbox) = &self.queue.outbox {
            for entry in &mut entries {
                entry.label = outbox.plain(&entry.label).into_owned();
            }
        }
        self.rewind_offer = Some(OpenRewind {
            offer,
            desk,
            is_committed: false,
        });
        self.rewind_picker.open(entries, REWIND_WARNING);
        self.pending_dirty |= Dirty::YES;
    }

    pub(super) fn open_rewind(&mut self) -> Vec<Action> {
        if !self.follows_worker {
            self.notify(Notice::warn(NO_REWIND_SESSION));
            return vec![];
        }
        self.phase.rewind(Rewind::Looks);
        vec![Action::BeginRewind]
    }

    pub(super) fn handle_rewind_key(&mut self, key: KeyEvent) -> Vec<Action> {
        match self.rewind_picker.handle_key(key) {
            PickerAction::Select(entry) => {
                self.phase.rewind(Rewind::Commits);
                vec![Action::CommitRewind(entry.index)]
            }
            PickerAction::Close => {
                self.rewind_offer = None;
                vec![]
            }
            _ => vec![],
        }
    }
}
