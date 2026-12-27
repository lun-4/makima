//! What a worker asks its client about threads, for plugins and commands: list, start, open, rename
//! read or delete them. Some of it only the daemon can do.

use makima_client::{
    self as client, Call, Effect, Failure, NOT_HERE, Raw, Reply, SessionsAsk, Transcript,
};
use makima_json::from_str;
use makima_protocol::session::SESSION_REFUSED_CODE;
use serde::Serialize;
use ukai_protocol::NewThread;

use crate::{
    known::Known,
    out::Out,
    part::json,
    view::{Place, Thread, ThreadState},
    wire::{
        DELETE_THREAD, Page, RENAME_THREAD, RenameOf, START, StartOf, Started, ThreadOf, ThreadRow,
    },
};

const SECOND_MS: u64 = 1_000;
const DONE: &str = "true";
const NO_THREAD: &str = "there is no such thread";
const ITSELF: &str = "the thread on screen cannot be deleted from within it";

/// Waits for the daemon.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Errand {
    /// To change a thread. That it worked is all there is to say.
    Change,
    Start {
        is_focused: bool,
    },
}

pub(crate) enum Step {
    Reply(Reply),
    /// Something else is to be on screen, too.
    Go(Place, Reply),
    Ask(Call, Errand),
    /// The daemon reads the thread out, page by page.
    Read(Box<Reading>),
}

/// What a plugin wants to know of a thread, while its records come.
pub(crate) struct Reading {
    pub(crate) machine: String,
    pub(crate) thread: String,
    wanted: Wanted,
    transcript: Transcript,
}

#[derive(Clone, Copy)]
enum Wanted {
    Snapshot,
    /// Only the newest ones, if there is a number.
    Messages(Option<u64>),
}

/// In the shape that `makima.session.read` gives to plugins.
#[derive(Serialize)]
struct Snapshot<'a> {
    id: &'a str,
    title: &'a str,
    status: &'a str,
    /// In seconds.
    updated_at: u64,
    usage: &'a Raw,
}

impl Reading {
    /// Gives where the next page begins, if there is one.
    pub(crate) fn read(&mut self, out: &mut Out, page: &Page) -> Option<u64> {
        let mut read = client::Out::default();
        for (_, record) in &page.records {
            self.transcript.read(&mut read, record);
        }
        for effect in read.take() {
            if let Effect::Log(text) = effect {
                out.log(text);
            }
        }
        let last = page.records.last().map(|(ord, _)| *ord);
        last.filter(|_| page.has_more)
    }

    /// Once all of it is here.
    pub(crate) fn end(&self, known: &Known) -> Reply {
        if let Wanted::Messages(last) = self.wanted {
            return Reply::Answer(self.transcript.messages(last));
        }
        let Some(thread) = known.thread(&self.thread) else {
            return refusal(NO_THREAD);
        };
        let snapshot = Snapshot {
            id: &thread.id,
            title: self.transcript.title().unwrap_or(&thread.title),
            status: status(thread),
            updated_at: thread.updated_at.0 / SECOND_MS,
            usage: &from_str(&self.transcript.usage()).unwrap_or_default(),
        };
        Reply::Answer(json(&snapshot))
    }
}

fn answer(result: &str) -> Reply {
    Reply::Answer(result.to_owned())
}

pub(crate) fn refusal(reason: &str) -> Reply {
    Reply::Refusal(SESSION_REFUSED_CODE, reason.to_owned())
}

/// `here` is the thread of the worker.
pub(crate) fn begin(known: &Known, here: &Thread, ask: SessionsAsk) -> Step {
    let find = |id: &str| known.thread(id).ok_or_else(|| refusal(NO_THREAD));
    let is_near = |it: &&Thread| it.machine == here.machine && it.project == here.project;
    match ask {
        SessionsAsk::List => Step::Reply(rows(known, here, known.threads.iter().filter(is_near))),
        // A plugin may well delete all of these but its own.
        SessionsAsk::Live => {
            let runs = |it: &&Thread| {
                let rests = matches!(it.state, ThreadState::Resting | ThreadState::Failed { .. });
                it.id == here.id || !rests
            };
            Step::Reply(rows(
                known,
                here,
                known.threads.iter().filter(is_near).filter(runs),
            ))
        }
        SessionsAsk::ListAll => Step::Reply(rows(known, here, known.threads.iter())),
        SessionsAsk::New { prompt, is_focused } => {
            let thread = &NewThread {
                machine: Some(here.machine.clone()),
                project: here.project.clone(),
                cwd: here.project.is_none().then(|| here.cwd.clone()),
                prompt,
                ..NewThread::default()
            };
            let call = Call::new(START, &StartOf { thread });
            Step::Ask(call, Errand::Start { is_focused })
        }
        SessionsAsk::Focus { id } => Step::Go(Place::Thread { thread: id }, answer(DONE)),
        SessionsAsk::Delete { id } if id == here.id => Step::Reply(refusal(ITSELF)),
        SessionsAsk::Delete { id } => match find(&id) {
            Ok(thread) => {
                let of = ThreadOf {
                    machine: &thread.machine,
                    thread: &id,
                };
                Step::Ask(Call::new(DELETE_THREAD, &of), Errand::Change)
            }
            Err(refusal) => Step::Reply(refusal),
        },
        SessionsAsk::Rename { id, title } => match find(&id) {
            Ok(thread) => {
                let of = RenameOf {
                    machine: &thread.machine,
                    thread: &id,
                    title: &title,
                };
                Step::Ask(Call::new(RENAME_THREAD, &of), Errand::Change)
            }
            Err(refusal) => Step::Reply(refusal),
        },
        SessionsAsk::Read { id } => read(known, id, Wanted::Snapshot),
        SessionsAsk::Messages { id, last } => read(known, id, Wanted::Messages(last)),
        SessionsAsk::Unknown => Step::Reply(refusal(NOT_HERE)),
    }
}

fn read(known: &Known, id: String, wanted: Wanted) -> Step {
    match known.thread(&id) {
        Some(thread) => Step::Read(Box::new(Reading {
            machine: thread.machine.clone(),
            thread: id,
            wanted,
            transcript: Transcript::default(),
        })),
        None => Step::Reply(refusal(NO_THREAD)),
    }
}

/// What the daemon said to an errand. A thread that was started may have to be opened.
pub(crate) fn end(
    errand: Errand,
    said: Result<Option<Started>, &Failure>,
) -> (Reply, Option<Place>) {
    match (errand, said) {
        (_, Err(failure)) => (refusal(&failure.message), None),
        (Errand::Change, Ok(_)) => (answer(DONE), None),
        (Errand::Start { is_focused }, Ok(Some(Started { thread }))) => {
            let reply = Reply::Answer(json(&thread));
            (reply, is_focused.then_some(Place::Thread { thread }))
        }
        (Errand::Start { .. }, Ok(None)) => (refusal(NOT_HERE), None),
    }
}

fn rows<'a>(known: &'a Known, here: &Thread, threads: impl Iterator<Item = &'a Thread>) -> Reply {
    let rows: Vec<ThreadRow<'_>> = threads.map(|thread| row(known, here, thread)).collect();
    Reply::Answer(json(&rows))
}

fn status<'a>(thread: &Thread) -> &'a str {
    match thread.state {
        ThreadState::Working | ThreadState::Copying { .. } => "working",
        ThreadState::WaitsForPermission | ThreadState::WaitsForAnswer => "needs_input",
        ThreadState::Resting | ThreadState::Idle | ThreadState::Failed { .. } => "idle",
    }
}

fn row<'a>(known: &'a Known, here: &Thread, thread: &'a Thread) -> ThreadRow<'a> {
    let machine = known.machine_name(&thread.machine);
    let machine = machine.unwrap_or(&thread.machine);
    let project = thread.project.as_deref();
    let project = project.and_then(|id| known.project_name(id));
    ThreadRow {
        id: &thread.id,
        title: &thread.title,
        status: status(thread),
        updated_at: thread.updated_at.0 / SECOND_MS,
        cwd: &thread.cwd,
        place: match project {
            Some(project) => format!("{project} · {machine}"),
            None => machine.to_owned(),
        },
        focused: thread.id == here.id,
        // Whoever has it on screen shares it.
        open_elsewhere: false,
    }
}
