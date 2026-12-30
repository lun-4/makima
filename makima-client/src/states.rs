//! What agents run with, how they stand towards new input, and what their session shares, as the worker said
//! it last. It is for a holder that draws that from types of its own, and only
//! [kept](crate::Session::keeping_all) for one. The JSON of a setup is where the client itself reads it.

use std::collections::{BTreeMap, BTreeSet};

use crate::values::Raw;

/// Of `makima_protocol::input::AgentLifecycle`.
const REMOVED: &str = "removed";

/// Something that the worker says again with each change.
#[derive(Clone, Copy, Debug)]
pub struct Latest<'a> {
    /// Another one each time.
    pub version: u64,
    pub raw: &'a Raw,
}

type Kept = (u64, Raw);

fn latest((version, raw): &Kept) -> Latest<'_> {
    let version = *version;
    Latest { version, raw }
}

#[derive(Default)]
pub(crate) struct States {
    version: u64,
    inputs: BTreeMap<String, Kept>,
    /// Of agents that run.
    configs: BTreeMap<String, u64>,
    session: Option<Kept>,
    models: Option<Kept>,
    /// Since the link was lost, the agents that the worker told of again.
    confirmed: Option<Confirmed>,
}

#[derive(Default)]
struct Confirmed {
    inputs: BTreeSet<String>,
    configs: BTreeSet<String>,
}

impl States {
    pub(crate) fn input(&self, agent: &str) -> Option<Latest<'_>> {
        self.inputs.get(agent).map(latest)
    }

    /// The version of a setup.
    pub(crate) fn config(&self, agent: &str) -> Option<u64> {
        self.configs.get(agent).copied()
    }

    pub(crate) fn session(&self) -> Option<Latest<'_>> {
        self.session.as_ref().map(latest)
    }

    pub(crate) fn models(&self) -> Option<Latest<'_>> {
        self.models.as_ref().map(latest)
    }

    fn next(&mut self) -> u64 {
        self.version += 1;
        self.version
    }

    pub(crate) fn stands(&mut self, agent: &str, lifecycle: Option<&str>, input: &Raw) {
        let version = self.next();
        if let Some(confirmed) = &mut self.confirmed {
            confirmed.inputs.insert(agent.to_owned());
        }
        match lifecycle {
            Some(REMOVED) => self.inputs.remove(agent),
            _ => {
                let input = (version, input.clone());
                self.inputs.insert(agent.to_owned(), input)
            }
        };
    }

    pub(crate) fn configured(&mut self, agent: &str, runs: bool) {
        let version = self.next();
        if let Some(confirmed) = &mut self.confirmed {
            confirmed.configs.insert(agent.to_owned());
        }
        match runs {
            true => self.configs.insert(agent.to_owned(), version),
            false => self.configs.remove(agent),
        };
    }

    pub(crate) fn shares(&mut self, session: &Raw) {
        self.session = Some((self.next(), session.clone()));
    }

    pub(crate) fn have_models(&mut self, models: &Raw) {
        self.models = Some((self.next(), models.clone()));
    }

    /// What is known stays until the link [is back](Self::told_again).
    pub(crate) fn lost(&mut self) {
        self.confirmed = Some(Confirmed::default());
    }

    /// The worker told all that it knows.
    pub(crate) fn told_again(&mut self) {
        if let Some(Confirmed { inputs, configs }) = self.confirmed.take() {
            self.inputs.retain(|agent, _| inputs.contains(agent));
            self.configs.retain(|agent, _| configs.contains(agent));
        }
    }
}
