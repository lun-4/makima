//! What the client knows of the models it can switch to.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use makima_domain::LockExt;
use makima_domain::id::AgentId;
use makima_lua::orchestration::{ListedModel, ModelListing};
use makima_providers::{ModelCapabilities, ModelId, ModelTier};

use crate::app::outbox::desk::Desk;
use crate::repaint::Dirty;

/// Clones share what they know.
#[derive(Clone, Default)]
pub(crate) struct ModelFacts(Arc<Mutex<Facts>>);

#[derive(Default)]
struct Facts {
    desk: Option<Desk>,
    list: Option<Arc<ModelListing>>,
    /// Until the next list.
    capabilities: HashMap<ModelId, Capabilities>,
}

enum Capabilities {
    Known(ModelCapabilities),
    Asked(flume::Receiver<Result<ModelCapabilities, String>>),
    #[cfg(test)]
    Unanswered,
}

impl ModelFacts {
    pub(crate) fn connect(&self, desk: Desk) {
        self.0.lock_unpoisoned().desk = Some(desk);
    }

    pub(crate) fn list(&self) -> Option<Arc<ModelListing>> {
        self.0.lock_unpoisoned().list.clone()
    }

    pub(crate) fn find(&self, model: &ModelId) -> Option<ListedModel> {
        let list = self.list()?;
        list.models
            .iter()
            .find(|listed| listed.id == *model)
            .cloned()
    }

    /// The tiers the user gave {model}, strongest first.
    pub(crate) fn assigned_tiers(&self, model: &ModelId) -> Vec<ModelTier> {
        let Some(list) = self.list() else {
            return Vec::new();
        };
        list.assigned
            .iter()
            .filter(|(_, assigned)| assigned == model)
            .map(|(tier, _)| *tier)
            .collect()
    }

    /// Whether {agent} may use {model}, as far as the worker said.
    pub(crate) fn allows(&self, agent: Option<AgentId>, model: &ModelId) -> bool {
        let list = self.list();
        let limit = list
            .iter()
            .flat_map(|list| &list.limits)
            .find(|(limited, _)| Some(*limited) == agent);
        limit.is_none_or(|(_, models)| models.contains(model))
    }

    pub(crate) fn ids(&self) -> Vec<ModelId> {
        self.list().map_or_else(Vec::new, |list| {
            list.models.iter().map(|listed| listed.id.clone()).collect()
        })
    }

    /// Whether {list} is another one than before.
    pub(crate) fn take_list(&self, list: Option<Arc<ModelListing>>) -> bool {
        let mut facts = self.0.lock_unpoisoned();
        let Some(list) = list else {
            return false;
        };
        if facts
            .list
            .as_ref()
            .is_some_and(|known| Arc::ptr_eq(known, &list))
        {
            return false;
        }
        facts.list = Some(list);
        facts.capabilities.clear();
        true
    }

    /// Takes in what the worker answered meanwhile.
    pub(crate) fn poll_answers(&self) -> Dirty {
        let mut facts = self.0.lock_unpoisoned();
        let mut dirty = Dirty::NO;
        for known in facts.capabilities.values_mut() {
            let Capabilities::Asked(answer) = known else {
                continue;
            };
            // An error leaves nothing to know.
            let capabilities = match answer.try_recv() {
                Ok(answer) => answer.unwrap_or(ModelCapabilities::NONE),
                Err(flume::TryRecvError::Empty) => continue,
                Err(flume::TryRecvError::Disconnected) => ModelCapabilities::NONE,
            };
            *known = Capabilities::Known(capabilities);
            dirty = Dirty::YES;
        }
        dirty
    }

    pub(crate) fn is_waiting(&self) -> bool {
        self.0
            .lock_unpoisoned()
            .capabilities
            .values()
            .any(|known| matches!(known, Capabilities::Asked(_)))
    }

    /// What {model} can do. Asks the worker the first time, and is `None`
    /// until it answers.
    pub(crate) fn capabilities(&self, model: &ModelId) -> Option<ModelCapabilities> {
        let mut facts = self.0.lock_unpoisoned();
        match facts.capabilities.get(model) {
            Some(Capabilities::Known(capabilities)) => return Some(capabilities.clone()),
            Some(_) => return None,
            None => {}
        }
        let desk = facts.desk.as_ref()?;
        let answer = desk.request(desk.calls().capabilities(model.clone()));
        facts
            .capabilities
            .insert(model.clone(), Capabilities::Asked(answer));
        None
    }
}

#[cfg(test)]
pub(crate) mod test_support {
    use makima_providers::test_util::offline_ids;
    use makima_providers::{ModelCapabilities, ModelId};

    use super::*;
    use crate::model_id;

    impl ModelFacts {
        /// Knows {resolved}, and never hears back about {pending}.
        pub(crate) fn seeded(resolved: &[(&str, ModelCapabilities)], pending: &[&str]) -> Self {
            let known = resolved
                .iter()
                .map(|(spec, can)| (model_id(spec), Capabilities::Known(can.clone())));
            let unanswered = pending
                .iter()
                .map(|spec| (model_id(spec), Capabilities::Unanswered));
            let facts = Self::default();
            facts.0.lock_unpoisoned().capabilities = known.chain(unanswered).collect();
            facts
        }

        /// Lists {models} as their providers describe them offline, those
        /// that were recent in the list before first, as the worker ranks.
        pub(crate) fn store(&self, models: Option<Arc<Vec<ModelId>>>) {
            let recents: Vec<ModelId> = self.list().map_or_else(Vec::new, |list| {
                let recent = list.models.iter().filter(|listed| listed.recent);
                recent.map(|listed| listed.id.clone()).collect()
            });
            let list = models.map(|models| self.ranked(&models, &recents));
            self.0.lock_unpoisoned().list = list;
        }

        /// Has the worker rank {recents}, newest first, above the others.
        pub(crate) fn rank_for_test(&self, recents: &[ModelId]) {
            let list = self.ranked(&self.ids(), recents);
            self.0.lock_unpoisoned().list = Some(list);
        }

        fn ranked(&self, models: &[ModelId], recents: &[ModelId]) -> Arc<ModelListing> {
            let recent = recents.iter().filter(|recent| models.contains(recent));
            let others = models.iter().filter(|model| !recents.contains(model));
            let models = recent.chain(others).map(|id| {
                let model = offline_ids(&[&*id.provider]).model(id).ok();
                ListedModel {
                    id: id.clone(),
                    provider_name: Arc::clone(&id.provider),
                    tier: model.as_ref().map(|model| model.tier),
                    free: model.as_ref().is_some_and(|model| model.free),
                    vision: model.is_some_and(|model| model.supports_vision()),
                    recent: recents.contains(id),
                }
            });
            Arc::new(ModelListing {
                models: models.collect(),
                limits: Vec::new(),
                assigned: self
                    .list()
                    .map_or_else(Vec::new, |list| list.assigned.clone()),
            })
        }

        pub(crate) fn list_for_test(&self, models: Vec<ListedModel>) {
            self.0.lock_unpoisoned().list = Some(Arc::new(ModelListing {
                models,
                ..ModelListing::default()
            }));
        }

        pub(crate) fn assign(&self, model: ModelId, tier: ModelTier) {
            let mut list = self.list().as_deref().cloned().unwrap_or_default();
            list.assigned.push((tier, model));
            self.0.lock_unpoisoned().list = Some(Arc::new(list));
        }
    }
}
