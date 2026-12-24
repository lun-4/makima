//! What the core knows, and what the app was told of it.

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

use event_listener::{Event, EventListener};
use makima_domain::LockExt;
use smol::Executor;
use ukai_protocol::{
    Ask, CopyInfo, NodeInfo, ProjectInfo, ThreadInfo, ThreadState as State, TransferState,
};

use crate::{
    api::{
        Contact, Copying, CoreListener, Machine, Project, ProjectCopy, Thread, ThreadState, World,
    },
    failure::Failure,
    phone::Phone,
    vault::Vault,
};

const UNKNOWN_MACHINE: &str = "another machine";
const MS_PER_SECOND: u64 = 1000;

#[derive(Default)]
pub(crate) struct Known {
    /// This phone's own id.
    pub(crate) node: Option<String>,
    pub(crate) nodes: Vec<NodeInfo>,
    pub(crate) projects: Vec<ProjectInfo>,
    pub(crate) threads: Vec<ThreadInfo>,
    /// Bytes and total of copies on their way, by project and machine.
    copying: BTreeMap<(String, String), (u64, u64)>,
    pub(crate) warning: Option<String>,
}

impl Known {
    /// The daemon tells again what still holds, and nothing of what ended meanwhile.
    pub(crate) fn forget_passing(&mut self) {
        self.copying.clear();
        self.warning = None;
    }

    pub(crate) fn transfer(&mut self, project: String, machine: String, state: &TransferState) {
        match state {
            TransferState::Copying { bytes, total } => {
                self.copying.insert((project, machine), (*bytes, *total));
            }
            TransferState::Copied { .. } | TransferState::Failed { .. } => {
                self.copying.remove(&(project, machine));
            }
        }
    }

    fn world(&self) -> World {
        let mut threads: Vec<Thread> = self.threads.iter().map(thread).collect();
        threads.sort_by_key(|thread| std::cmp::Reverse(thread.updated_at_ms));
        World {
            machines: self.nodes.iter().map(|node| self.machine(node)).collect(),
            projects: self.projects.iter().map(|it| self.project(it)).collect(),
            threads,
            warning: self.warning.clone(),
        }
    }

    fn machine(&self, node: &NodeInfo) -> Machine {
        Machine {
            id: node.id.clone(),
            name: node.name.clone(),
            online: node.online,
            client_only: node.client_only,
            is_this_phone: self.node.as_ref() == Some(&node.id),
        }
    }

    fn project(&self, project: &ProjectInfo) -> Project {
        let copying = self.copying.iter();
        let copying = copying.filter(|((of, _), _)| *of == project.id);
        Project {
            id: project.id.clone(),
            name: project.name.clone(),
            machine: project.primary.machine.clone(),
            path: project.primary.path.clone(),
            copies: project.copies.iter().map(project_copy).collect(),
            copying: copying
                .map(|((_, machine), (bytes, total))| Copying {
                    machine: machine.clone(),
                    bytes: *bytes,
                    total: *total,
                })
                .collect(),
            missing: project.missing.clone(),
        }
    }
}

pub(crate) fn project_copy(copy: &CopyInfo) -> ProjectCopy {
    ProjectCopy {
        machine: copy.place.machine.clone(),
        path: copy.place.path.clone(),
        from: copy.from.clone(),
        copied_at_ms: copy.copied_at_ms,
    }
}

fn thread(info: &ThreadInfo) -> Thread {
    Thread {
        id: info.id.clone(),
        machine: info.machine.clone(),
        project: info.project.clone(),
        title: info.title.clone(),
        cwd: info.cwd.clone(),
        updated_at_ms: info.updated_at * MS_PER_SECOND,
        state: match &info.state {
            State::Copying { bytes, total } => ThreadState::Copying {
                bytes: *bytes,
                total: *total,
            },
            State::Resting => ThreadState::Resting,
            State::Idle => ThreadState::Idle,
            State::Working => ThreadState::Working,
            State::Waiting {
                on: Ask::Permission,
            } => ThreadState::WaitsForPermission,
            State::Waiting { on: Ask::Question } => ThreadState::WaitsForAnswer,
            State::Failed { reason } => ThreadState::Failed {
                reason: reason.clone(),
            },
        },
        online: info.online,
        read_only: info.folder_missing,
        jobs: info.jobs,
    }
}

#[derive(Default)]
struct Told {
    contact: Option<Contact>,
    world: World,
}

pub(crate) struct Hub {
    pub(crate) executor: Arc<Executor<'static>>,
    pub(crate) vault: Arc<Vault>,
    listener: Arc<dyn CoreListener>,
    /// Between a start and a stop.
    phone: Mutex<Option<Arc<Phone>>>,
    known: Mutex<Known>,
    told: Mutex<Told>,
    changed: Event,
}

impl Hub {
    pub(crate) fn new(
        executor: Arc<Executor<'static>>,
        vault: Arc<Vault>,
        listener: Arc<dyn CoreListener>,
    ) -> Self {
        Self {
            executor,
            vault,
            listener,
            phone: Mutex::default(),
            known: Mutex::default(),
            told: Mutex::default(),
            changed: Event::new(),
        }
    }

    pub(crate) fn phone(&self) -> Result<Arc<Phone>, Failure> {
        self.phone.lock_unpoisoned().clone().ok_or(Failure::Stopped)
    }

    pub(crate) fn set_phone(&self, phone: Option<Arc<Phone>>) -> Option<Arc<Phone>> {
        std::mem::replace(&mut *self.phone.lock_unpoisoned(), phone)
    }

    /// Wakes at the next change of the contact or of what is known.
    pub(crate) fn changes(&self) -> EventListener {
        self.changed.listen()
    }

    pub(crate) fn contact(&self) -> Option<Contact> {
        self.told.lock_unpoisoned().contact.clone()
    }

    /// `None` when the core was stopped, which is nothing to tell.
    pub(crate) fn set_contact(&self, contact: Option<Contact>) {
        let before = {
            let mut told = self.told.lock_unpoisoned();
            std::mem::replace(&mut told.contact, contact.clone())
        };
        if let Some(contact) = contact.filter(|contact| before.as_ref() != Some(contact)) {
            self.listener.contact(contact);
        }
        self.changed.notify(usize::MAX);
    }

    pub(crate) fn change(&self, change: impl FnOnce(&mut Known)) {
        let world = {
            let mut known = self.known.lock_unpoisoned();
            change(&mut known);
            known.world()
        };
        let is_news = {
            let mut told = self.told.lock_unpoisoned();
            let is_news = told.world != world;
            told.world.clone_from(&world);
            is_news
        };
        if is_news {
            self.listener.world(world);
        }
        self.changed.notify(usize::MAX);
    }

    pub(crate) fn thread(&self, id: &str) -> Option<ThreadInfo> {
        let known = self.known.lock_unpoisoned();
        known.threads.iter().find(|thread| thread.id == id).cloned()
    }

    pub(crate) fn machine_name(&self, id: &str) -> String {
        let name = self.known_name(id);
        name.unwrap_or_else(|| UNKNOWN_MACHINE.to_owned())
    }

    fn known_name(&self, id: &str) -> Option<String> {
        let known = self.known.lock_unpoisoned();
        let node = known.nodes.iter().find(|node| node.id == id);
        node.map(|node| node.name.clone())
    }

    /// Why something came to nothing, with the names of machines.
    pub(crate) fn sentence(&self, failure: &Failure) -> String {
        failure.sentence(|id| self.known_name(id))
    }

    pub(crate) fn notice(&self, text: String, is_error: bool, thread: Option<String>) {
        self.listener.notice(text, is_error, thread);
    }
}
