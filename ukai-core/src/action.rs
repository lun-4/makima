use serde::{Deserialize, Serialize};

use crate::values::{Key, QuestionId, Raw};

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
    Thread { thread: String, act: ThreadAction },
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

/// What the user typed. The core and the screen may both change a field at once, so whatever is
/// based on an older [`Field::revision`](crate::view::Field::revision) is dropped.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct Written {
    pub revision: u32,
    /// All of the field.
    pub text: String,
    /// How many characters are before the caret, as Unicode counts them.
    pub caret: u32,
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

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ThreadAction {
    /// Show more items before the ones that are there.
    Earlier,
    /// Show the conversation of this agent, or the main one.
    Agent {
        agent: Option<String>,
    },
    /// Whether the whole body of a call is on screen. Then
    /// [`ThreadPart::Body`](crate::view::ThreadPart::Body) follows it.
    Look {
        call: String,
        is_seen: bool,
    },
    /// On the header of a call, or a line of its body, which counts from 1.
    Click {
        call: String,
        line: Option<u32>,
    },
    /// Get a picture of an item. The answer has the `type` and the `data` in base64.
    Picture {
        question: QuestionId,
        item: u32,
        picture: u32,
    },
    /// Get one of [`Draft::pictures`](crate::view::Draft::pictures) that is read, in the same way.
    /// Those that came back with their message are only here.
    Attachment {
        question: QuestionId,
        id: u32,
    },
    Compose(ComposeAction),
    /// End the turn. What waits comes back into the field.
    Stop,
    /// The same with Escape in the field, which may have been meant for something that came up or
    /// went right before. Then it does nothing.
    Escape,
    /// End the turn of the agent that asks this, whichever is on screen.
    StopAsker {
        ask: String,
    },
    /// Let the call that runs go on in the background.
    Background,
    DeleteQueued {
        id: String,
    },
    /// Take it back into the field, if that is empty.
    EditQueued {
        id: String,
    },
    Permit {
        ask: String,
        choice: PermissionChoice,
    },
    /// What was chosen or written for each question. Without answers it is dismissed.
    Answer {
        ask: String,
        answers: Option<Vec<Vec<String>>>,
    },
    /// The user did what an ask of another kind says.
    Done {
        ask: String,
    },
    /// Change the model, mode, thinking or permissions, in the shape of
    /// `makima_protocol::config::ConfigureChange`.
    Configure(Raw),
    /// Let the user choose an earlier prompt to go back to, in a
    /// [`Dialog`](crate::view::Dialog).
    Rewind,
    /// Show the plan of the agent and what to do with it, or hide it again.
    Plan,
    /// Edit the plan, on a screen that is [rich](crate::Screen::is_rich).
    EditPlan,
    /// In [`ThreadPart::Dialog`](crate::view::ThreadPart::Dialog), as long as that has this `id`.
    Dialog {
        id: u32,
        act: DialogAction,
    },
    /// Whether the model counts as one of this tier, as `strong` or `weak`. `model` is as in
    /// `provider/model`.
    Tier {
        model: String,
        tier: String,
        is_assigned: bool,
    },
    /// What the user did with a [`Surface`](crate::view::Surface). The shape of `event` depends on
    /// its name.
    Surface {
        name: String,
        id: u64,
        event: Raw,
    },
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DialogAction {
    /// One of [`Dialog::options`](crate::view::Dialog::options).
    Choose {
        option: u32,
    },
    /// What is in [`Dialog::field`](crate::view::Dialog::field), once the user is done.
    Write {
        text: String,
    },
    Close,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PermissionChoice {
    AllowOnce,
    AllowThread,
    AllowProject,
    AllowAlways,
    Deny,
    /// Tells the agent what to do instead.
    DenyWithGuidance {
        guidance: String,
    },
    DenyProject,
    DenyAlways,
}

/// Where the user writes to a thread.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ComposeAction {
    Write(Written),
    /// One of [`Draft::choices`](crate::view::Draft::choices).
    Take {
        choice: u32,
    },
    /// The user looks at one of them. Some commands show what it would do.
    Highlight {
        choice: u32,
    },
    /// Go through earlier messages.
    Recall {
        is_older: bool,
    },
    /// The shell begins to read a picture. `id` is its own, and none twice.
    Attach {
        id: u32,
        name: String,
        media_type: String,
        bytes: u64,
    },
    /// The picture was read. `data` is in base64.
    Attached {
        id: u32,
        data: String,
    },
    /// It cannot be read.
    Unreadable {
        id: u32,
        reason: String,
    },
    Detach {
        id: u32,
    },
    /// Send what is written, once every picture is read. It is in the field again if it was not
    /// taken.
    Send,
    /// Go on writing instead of waiting for pictures.
    Unhold,
}
