use std::collections::BTreeSet;

use makima_domain::id::MakimaId;

use makima_client::{NOT_CONNECTED, Time};

use crate::{
    effect::Via,
    input::{SEED_BYTES, Start},
    stored::{Drafts, Stored},
    view::{Contact, Project, Thread},
    wire::Node,
};

const NO_ANSWER: &str = "Your machine does not answer";
const LOGIN: &str = "login=";

/// What more than one part needs. Everybody reads it, and one part writes it.
pub(crate) struct Known {
    /// Of the screen, until the user says another one.
    default_name: String,
    pub(crate) is_served: bool,
    seed: [u8; SEED_BYTES],
    /// Where new streams to the daemon go, or why there is no way. Written by the network part. All
    /// parts [hear](crate::part::Part::moved) when it changes.
    pub(crate) way: Result<Via, String>,
    /// Whether the way goes there without a relay. Written by the network part, as the next one.
    pub(crate) is_direct: bool,
    /// What the user sees in place of the contact with a daemon, while this device is none of the
    /// user's.
    pub(crate) standing: Option<Contact>,
    /// Written by any part. [`Core`](crate::Core) saves it once the input is handled.
    pub(crate) stored: Stored,
    /// Written by the parts where the user writes, and saved in the same way.
    pub(crate) drafts: Drafts,
    /// Save it even if nothing changed: the network part waits until it is safe.
    pub(crate) must_save: bool,
    /// Of a client on the machine of the daemon. Goes before any other.
    pub(crate) local_token: Option<String>,
    /// Lets a browser in once. Written by the daemon part.
    pub(crate) code: Option<String>,
    /// This device, once it is on the network. Written by the network part.
    pub(crate) node: Option<String>,
    /// Written by the daemon part, as the next three.
    pub(crate) nodes: Vec<Node>,
    pub(crate) projects: Vec<Project>,
    pub(crate) threads: Vec<Thread>,
    /// The threads came over the connection that is there now. Written by the daemon part.
    pub(crate) has_threads: bool,
    /// The machine that answers.
    pub(crate) answering: Option<String>,
    /// The ids of threads that are on screen, which tell their news themselves. Written by the
    /// thread part.
    pub(crate) open_threads: BTreeSet<String>,
}

impl Known {
    pub(crate) fn new(start: &Start, stored: Stored) -> Self {
        Self {
            default_name: start.screen.name.clone(),
            is_served: start.is_served,
            seed: start.seed,
            way: if start.is_served {
                Ok(Via::Daemon)
            } else {
                Err(NOT_CONNECTED.to_owned())
            },
            is_direct: start.is_served,
            standing: None,
            stored,
            drafts: Drafts::default(),
            must_save: false,
            local_token: None,
            code: login_code(&start.text),
            node: None,
            nodes: Vec::new(),
            projects: Vec::new(),
            threads: Vec::new(),
            has_threads: false,
            answering: None,
            open_threads: BTreeSet::new(),
        }
    }

    /// For something that is started at this time.
    pub(crate) fn fresh_id(&self, now: Time) -> String {
        MakimaId::from_parts(now.0, &self.seed).to_string()
    }

    pub(crate) fn name(&self) -> &str {
        let name = self.stored.name.as_deref();
        name.unwrap_or(&self.default_name)
    }

    /// What lets this client in. A node needs none.
    pub(crate) fn token(&self) -> &str {
        let known = [&self.local_token, &self.code, &self.stored.token];
        let token = known.into_iter().flatten().next();
        token.map_or("", String::as_str)
    }

    /// The token that [`Self::token`] takes the place of, when that is a login code.
    pub(crate) fn replaced(&self) -> Option<&str> {
        let is_code = self.local_token.is_none() && self.code.is_some();
        self.stored.token.as_deref().filter(|_| is_code)
    }

    pub(crate) fn machine_name(&self, id: &str) -> Option<&str> {
        let node = self.nodes.iter().find(|node| node.id == id);
        node.map(|node| node.name.as_str())
    }

    pub(crate) fn project_name(&self, id: &str) -> Option<&str> {
        let project = self.projects.iter().find(|project| project.id == id);
        project.map(|project| project.name.as_str())
    }

    pub(crate) fn thread(&self, id: &str) -> Option<&Thread> {
        self.threads.iter().find(|thread| thread.id == id)
    }

    pub(crate) fn silence_of(&self, machine: Option<&str>) -> String {
        match machine.and_then(|id| self.machine_name(id)) {
            Some(name) => format!("{name} does not answer"),
            None => NO_ANSWER.to_owned(),
        }
    }

    /// Remembers where else to turn when the machine of the link is away. The order stays.
    pub(crate) fn learn_machines(&mut self) {
        let machines = self.nodes.iter().filter(|node| !node.is_client);
        let mut machines: Vec<String> = machines.map(|node| node.id.clone()).collect();
        if let Some(device) = &mut self.stored.device
            && !machines.is_empty()
        {
            let place = |id: &String| device.machines.iter().position(|known| known == id);
            machines.sort_by_key(|id| place(id).unwrap_or(usize::MAX));
            device.machines = machines;
        }
    }
}

fn login_code(text: &str) -> Option<String> {
    let code = text.strip_prefix(LOGIN)?;
    let is_code = !code.is_empty() && code.bytes().all(|byte| byte.is_ascii_hexdigit());
    is_code.then(|| code.to_owned())
}
