//! What a worker asks its client about threads, for plugins and commands: list, start, open, rename
//! or delete them. Some of it only the daemon can do.

use makima_protocol::{rpc::INTERNAL_ERROR, session::SESSION_REFUSED_CODE};
use ukai_protocol::NewThread;

use crate::{
    connection::{Call, NOT_HERE},
    known::Known,
    part::json,
    view::{Place, Thread, ThreadState},
    wire::{
        CommandNeeds, DELETE_THREAD, Failure, RENAME_THREAD, RenameOf, START, StartOf, Started,
        ThreadOf, ThreadRow, ThreadsAsk,
    },
};

const SECOND_MS: u64 = 1_000;
const DONE: &str = "true";
const NOTHING: &str = "{}";
const NO_THREAD: &str = "there is no such thread";

/// What the worker hears.
#[derive(Debug, Eq, PartialEq)]
pub(crate) enum Reply {
    /// In JSON.
    Answer(String),
    Refusal(i64, String),
}

/// Waits for the daemon.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Errand {
    /// To change a thread. That it worked is all there is to say.
    Change,
    Start {
        is_focused: bool,
    },
}

#[derive(Debug, Eq, PartialEq)]
pub(crate) enum Step {
    Reply(Reply),
    /// Something else is to be on screen, too.
    Go(Place, Reply),
    Ask(Call, Errand),
}

fn answer(result: &str) -> Reply {
    Reply::Answer(result.to_owned())
}

fn refusal(reason: &str) -> Reply {
    Reply::Refusal(SESSION_REFUSED_CODE, reason.to_owned())
}

/// `here` is the thread of the worker.
pub(crate) fn begin(known: &Known, here: &Thread, ask: ThreadsAsk) -> Step {
    let find = |id: &str| known.thread(id).ok_or(Step::Reply(refusal(NO_THREAD)));
    match ask {
        ThreadsAsk::List => {
            let is_near = |it: &&Thread| it.machine == here.machine && it.project == here.project;
            Step::Reply(rows(known.threads.iter().filter(is_near)))
        }
        ThreadsAsk::ListAll | ThreadsAsk::Live => Step::Reply(rows(known.threads.iter())),
        ThreadsAsk::New { prompt, is_focused } => {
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
        ThreadsAsk::Focus { id } => Step::Go(Place::Thread { thread: id }, answer(DONE)),
        ThreadsAsk::Delete { id } => match find(&id) {
            Ok(thread) => {
                let of = ThreadOf {
                    machine: &thread.machine,
                    thread: &id,
                };
                Step::Ask(Call::new(DELETE_THREAD, &of), Errand::Change)
            }
            Err(refusal) => refusal,
        },
        ThreadsAsk::Rename { id, title } => match find(&id) {
            Ok(thread) => {
                let of = RenameOf {
                    machine: &thread.machine,
                    thread: &id,
                    title: &title,
                };
                Step::Ask(Call::new(RENAME_THREAD, &of), Errand::Change)
            }
            Err(refusal) => refusal,
        },
        ThreadsAsk::Unknown => Step::Reply(refusal(NOT_HERE)),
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

/// What a command needs a client for.
pub(crate) fn serve(need: &CommandNeeds) -> Step {
    match need {
        CommandNeeds::NewThread => Step::Go(Place::NewThread, answer(NOTHING)),
        // Its names are only for the TUI.
        CommandNeeds::ThemeNames => Step::Reply(answer(NOTHING)),
        CommandNeeds::Unknown => Step::Reply(Reply::Refusal(INTERNAL_ERROR, NOT_HERE.to_owned())),
    }
}

fn rows<'a>(threads: impl Iterator<Item = &'a Thread>) -> Reply {
    let rows: Vec<ThreadRow<'_>> = threads.map(row).collect();
    Reply::Answer(json(&rows))
}

fn row(thread: &Thread) -> ThreadRow<'_> {
    ThreadRow {
        id: &thread.id,
        title: &thread.title,
        status: match thread.state {
            ThreadState::Working | ThreadState::Copying { .. } => "working",
            ThreadState::WaitsForPermission | ThreadState::WaitsForAnswer => "needs_input",
            ThreadState::Resting | ThreadState::Idle | ThreadState::Failed { .. } => "idle",
        },
        updated_at: thread.updated_at.0 / SECOND_MS,
        cwd: &thread.cwd,
        machine: &thread.machine,
    }
}
