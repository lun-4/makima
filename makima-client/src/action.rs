use serde::{Deserialize, Serialize};

use crate::values::{QuestionId, Raw};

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
pub enum SessionAction {
    /// Show more items before the ones that are there.
    Earlier,
    /// Show the conversation of this agent, or the main one.
    Agent {
        agent: Option<String>,
    },
    /// Whether a list of all agents is on screen. Then
    /// [`SessionPart::Tasks`](crate::view::SessionPart::Tasks) follows them.
    Tasks {
        are_shown: bool,
    },
    /// Whether the whole body of a call is on screen. Then
    /// [`SessionPart::Body`](crate::view::SessionPart::Body) follows it.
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
    /// What the agents ask waits until the next message, so that the user can write first. The screen hides
    /// it meanwhile.
    PutOff,
    /// The user wants to answer what they put off.
    TakeUp,
    /// Whether something of the screen itself lies above what the agents ask or a plan. Once it is gone, these
    /// come up anew.
    Cover {
        is_covered: bool,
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
        /// What the user wrote on the form as a whole, for the agent beside the answers.
        feedback: Option<String>,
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
    /// Let the user choose an earlier prompt of the machine of the worker for the field, or delete
    /// one, in a [`Dialog`](crate::view::Dialog). For a screen that shows no windows of plugins.
    History,
    /// Show the plan of the agent and what to do with it, or hide it again.
    Plan,
    /// Edit the plan, on a screen that is [rich](crate::Screen::is_rich).
    EditPlan,
    /// In [`SessionPart::Dialog`](crate::view::SessionPart::Dialog), as long as that has this `id`.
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
    /// What an editor wrote into its file after the user was done with it. The answer comes once the file has
    /// it, or says why not. A newer text takes the place of one that waits.
    SaveLate {
        question: QuestionId,
        editor: u64,
        text: String,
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
    /// Delete one of the options, where [`Dialog::removes`](crate::view::Dialog::removes) says so.
    Remove {
        option: u32,
    },
    Close,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PermissionChoice {
    AllowOnce,
    AllowSession,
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

/// Where the user writes to a session.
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
    /// Back to what was written, from any earlier message.
    Unrecall,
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
