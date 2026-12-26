//! What the core showed last.

use ukai_core_host::View;
use ukai_core_host::view::{Contact, Machine, NewThread, Place, Project, Revocation, Thread};

use super::shell::Happened;

const SHORT_ID_BYTES: usize = 8;

#[derive(Clone, Debug)]
pub(super) struct World {
    pub(super) contact: Contact,
    /// There was a daemon since this began.
    pub(super) was_connected: bool,
    /// Why no core runs, and none will.
    pub(super) fault: Option<String>,
    pub(super) threads: Vec<Thread>,
    pub(super) machines: Vec<Machine>,
    pub(super) projects: Vec<Project>,
    /// Something the user has to do to the daemon.
    pub(super) warning: Option<String>,
    pub(super) form: Option<NewThread>,
    pub(super) revocation: Option<Revocation>,
}

impl Default for World {
    fn default() -> Self {
        Self {
            contact: Contact::Connecting,
            was_connected: false,
            fault: None,
            threads: Vec::new(),
            machines: Vec::new(),
            projects: Vec::new(),
            warning: None,
            form: None,
            revocation: None,
        }
    }
}

/// What brings back a thread whose folder is gone.
#[derive(Clone, Copy, Debug)]
pub(super) enum Remedy<'a> {
    /// It worked in a copy, which can be made again.
    CopyAgain(&'a Project),
    /// It worked in the primary, and the user says where that is now.
    Relocate(&'a Project),
}

impl World {
    pub(super) fn take(&mut self, view: View) -> Option<Happened> {
        match view {
            View::Contact(contact) => {
                self.was_connected |= matches!(contact, Contact::Connected { .. });
                self.contact = contact;
            }
            View::Machines(machines) => self.machines = machines,
            View::Projects(projects) => self.projects = projects,
            View::Threads(threads) => self.threads = threads,
            View::Warning(warning) => self.warning = warning,
            View::Revocation(revocation) => self.revocation = revocation,
            View::NewThread(form) => self.form = form,
            View::Notice(notice) => return Some(Happened::Notice(notice)),
            View::Go(Place::Thread { thread }) => return Some(Happened::Go(thread)),
            View::Go(Place::NewThread) => return Some(Happened::NewThread),
            View::Thread { thread, part } => {
                let part = Box::new(part);
                return Some(Happened::Part { thread, part });
            }
            // The daemon says what this machine is called.
            View::Name(_) => {}
        }
        None
    }

    pub(super) fn is_connected(&self) -> bool {
        matches!(self.contact, Contact::Connected { .. })
    }

    pub(super) fn this(&self) -> Option<&Machine> {
        self.machines.iter().find(|machine| machine.answers)
    }

    pub(super) fn machine<'a>(&'a self, id: &'a str) -> &'a str {
        let known = self.machines.iter().find(|machine| machine.id == id);
        // Whoever has never seen its name sees the start of its id.
        known.map_or_else(
            || id.get(..SHORT_ID_BYTES).unwrap_or(id),
            |machine| &machine.name,
        )
    }

    pub(super) fn is_online(&self, id: &str) -> bool {
        let mut machines = self.machines.iter();
        machines.any(|machine| machine.id == id && machine.is_online)
    }

    pub(super) fn project(&self, id: &str) -> Option<&Project> {
        self.projects.iter().find(|project| project.id == id)
    }

    pub(super) fn thread(&self, id: &str) -> Option<&Thread> {
        self.threads.iter().find(|thread| thread.id == id)
    }

    /// Where a thread runs, in words.
    pub(super) fn place_of(&self, thread: &Thread) -> String {
        let machine = self.machine(&thread.machine);
        let project = thread.project.as_deref();
        match project.and_then(|project| self.project(project)) {
            Some(project) => format!("{} on {machine}", project.name),
            None => machine.to_owned(),
        }
    }

    /// `None` also for a thread whose folder belongs to no project.
    pub(super) fn remedy(&self, thread: &Thread) -> Option<Remedy<'_>> {
        let id = thread.project.as_ref().filter(|_| thread.is_read_only)?;
        let project = self.project(id)?;
        if project.machine == thread.machine {
            return Some(Remedy::Relocate(project));
        }
        let mut copies = project.copies.iter();
        copies
            .any(|copy| copy.machine == thread.machine)
            .then_some(Remedy::CopyAgain(project))
    }
}
