use serde::{Deserialize, Serialize};

pub use makima_client::{ComposeAction, DialogAction, PermissionChoice, SessionAction, Written};
use makima_client::{QuestionId, Raw};

use crate::values::Key;

/// What the user does. One that makes no sense any more does nothing.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Action {
    /// Become one of the user's devices. `ticket` is any text with one in it. Without one, that of
    /// [`Start::text`](crate::Start::text) counts.
    Enroll {
        ticket: String,
        name: String,
        /// Fresh random bytes from the system. They are dropped if this
        /// ticket was tried with another key before.
        key: Key,
    },
    /// What other devices call this one from now on.
    Rename { name: String },
    /// Forget the key, the machines and everything else that is stored.
    Forget,
    /// Anything that the daemon answers, in the shape of `ukai_protocol::Request`, as [`Effect::Answer`](crate::Effect::Answer). Without a
    /// `question` nobody waits, and notices tell what came of it.
    Ask {
        question: Option<QuestionId>,
        method: String,
        params: Raw,
    },
    /// Shut a machine out, with what the user decides about others.
    Revoke(RevokeAction),
    /// In the form for a new thread.
    NewThread(NewThreadAction),
    /// How tool output is drawn from now on, as [`Screen::appearance`](crate::Screen::appearance).
    Appear { appearance: Raw },
    /// How much text the screen has room for, in letters of one width and in lines. Before a thread
    /// is opened, and on every change. One that never says it does not count in those.
    Resize { width: u16, height: u16 },
    /// Follow a thread, over lost links too, until it is left.
    Open { thread: String },
    /// Nobody looks at it any more. What was sent still goes out.
    Leave { thread: String },
    /// In a thread that is open.
    Thread { thread: String, act: SessionAction },
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RevokeAction {
    Open {
        machine: String,
    },
    /// Of one of [`Revocation::fates`](crate::view::Revocation::fates).
    Choose {
        key: String,
        is_kept: bool,
    },
    Confirm,
    Close,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum NewThreadAction {
    Open {
        project: Option<String>,
    },
    /// What was typed is there again with the next [`Self::Open`].
    Close,
    Write(Written),
    /// One of [`NewThread::choices`](crate::view::NewThread::choices).
    Take {
        choice: u32,
    },
    Project {
        project: Option<String>,
    },
    Machine {
        machine: Option<String>,
    },
    Model {
        model: Option<String>,
    },
    /// Get the models of the machine. `refresh` asks the providers again.
    Models {
        refresh: bool,
    },
    Start,
    /// To [`NewThread::question`](crate::view::NewThread::question).
    Answer(SourceAnswer),
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceAnswer {
    No,
    /// Copy the project, as it was asked.
    Copy,
    /// Copy it from this machine.
    From {
        machine: String,
    },
}
