//! Global toasts of the other workers: makima's own sessions have one together, and
//! a session of the daemon has its own. A plugin that says something to everybody
//! means the tab on screen.

use std::collections::HashMap;
use std::sync::Arc;

use makima_lua::{LuaPort, ToastEntry, ToastEvent};

use crate::repaint::Dirty;

/// The ids of plugins count from 1 in every worker.
const FIRST_ID: u32 = 1 << 31;

/// A toast that the worker of another tab has open.
pub(crate) struct OtherToast {
    pub tab: String,
    pub entry: Arc<ToastEntry>,
    pub port: LuaPort,
}

struct Source {
    port: LuaPort,
    id: u32,
    epoch: u32,
}

impl Source {
    fn tell(&self, event: &ToastEvent) {
        let event = match event {
            ToastEvent::Dismissed => ToastEvent::Dismissed,
            ToastEvent::Expired { .. } => ToastEvent::Expired { epoch: self.epoch },
        };
        self.port.toast_event(self.id, event);
    }
}

struct Shared {
    /// Under an id that no toast of this tab has.
    entry: Arc<ToastEntry>,
    sources: Vec<Source>,
}

#[derive(Default)]
pub(super) struct SharedToasts {
    shown: Vec<Shared>,
    /// What this tab and another one say in the same words, as after `/reload`,
    /// when every worker runs the same plugins. By the id in this tab.
    echoes: Vec<(u32, Source)>,
    ids: HashMap<(String, u32), u32>,
}

impl SharedToasts {
    /// {own} are the global toasts of this tab.
    pub(super) fn update<'a>(
        &mut self,
        own: impl Iterator<Item = &'a Arc<ToastEntry>> + Clone,
        others: Vec<OtherToast>,
    ) -> Dirty {
        if others.is_empty() && self.shown.is_empty() {
            self.echoes.clear();
            return Dirty::NO;
        }
        self.ids.retain(|(tab, id), _| {
            others
                .iter()
                .any(|other| other.tab == *tab && other.entry.id == *id)
        });
        self.echoes.clear();
        let mut shown: Vec<Shared> = Vec::new();
        for OtherToast { tab, entry, port } in others {
            let source = Source {
                port,
                id: entry.id,
                epoch: entry.epoch,
            };
            if let Some(same) = own.clone().find(|own| own.spec == entry.spec) {
                self.echoes.push((same.id, source));
            } else if let Some(same) = shown.iter_mut().find(|it| it.entry.spec == entry.spec) {
                same.sources.push(source);
            } else {
                let taken = self.ids.values().max();
                let next = taken.map_or(FIRST_ID, |id| id.wrapping_add(1).max(FIRST_ID));
                let id = *self.ids.entry((tab, entry.id)).or_insert(next);
                shown.push(Shared {
                    entry: Arc::new(ToastEntry {
                        id,
                        ..ToastEntry::clone(&entry)
                    }),
                    sources: vec![source],
                });
            }
        }
        let entries = |all: &[Shared]| all.iter().map(|it| Arc::clone(&it.entry)).collect();
        let (before, now): (Vec<_>, Vec<_>) = (entries(&self.shown), entries(&shown));
        self.shown = shown;
        Dirty::from(before != now)
    }

    pub(super) fn entries(&self) -> impl DoubleEndedIterator<Item = &ToastEntry> + Clone {
        self.shown.iter().map(|shared| &*shared.entry)
    }

    /// Tells the workers of the other tabs what became of a toast. Whether it was
    /// theirs alone.
    pub(super) fn tell(&self, id: u32, event: &ToastEvent) -> bool {
        let shared = self.shown.iter().find(|shared| shared.entry.id == id);
        let echoes = self.echoes.iter().filter(|(own, _)| *own == id);
        let sources = shared.into_iter().flat_map(|shared| &shared.sources);
        for source in sources.chain(echoes.map(|(_, source)| source)) {
            source.tell(event);
        }
        shared.is_some()
    }
}
