//! Which modules import which, to reload only the entries a change reaches.

use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Debug, Default)]
pub struct ModuleGraph {
    importers: BTreeMap<String, BTreeSet<String>>,
}

impl ModuleGraph {
    pub fn record(&mut self, importer: &str, imported: &str) {
        self.importers
            .entry(imported.to_owned())
            .or_default()
            .insert(importer.to_owned());
    }

    /// Drops what a module imported, before it is evaluated again.
    pub fn forget(&mut self, importer: &str) {
        self.importers.retain(|_, importers| {
            importers.remove(importer);
            !importers.is_empty()
        });
    }

    /// The changed modules and everything that imports them, directly or not.
    #[must_use]
    pub fn affected<'a>(&self, changed: impl IntoIterator<Item = &'a str>) -> BTreeSet<String> {
        let mut affected = BTreeSet::new();
        let mut pending: Vec<String> = changed.into_iter().map(str::to_owned).collect();
        while let Some(module) = pending.pop() {
            if let Some(importers) = self.importers.get(&module) {
                pending.extend(importers.difference(&affected).cloned());
            }
            affected.insert(module);
        }
        affected
    }
}
