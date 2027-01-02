//! What there is to see. It has only plain types, so that every shell can translate them: numbers,
//! texts, lists, and enums with named fields. What a thread
//! shows is of `makima-client`.

pub use makima_client::plain;
pub use makima_client::view::{
    Agent, Answers, Ask, Attached, Choice, Dialog, DialogField, DialogKind, DialogOption, Draft,
    Field, Item, Live, MOMENT, MadeCall, Milestone, PAUSE, PlanChoice, PlanOffer, Question,
    QuestionOption, Queued, Reference, SessionLink, SessionPart, Setup, Spent, Status, Surface,
    Task, ThinkingChoice, ToolState, Used, Waiting,
};
use serde::{Deserialize, Serialize};

use makima_client::Time;

/// A part of what is on screen. Most take the place of the same part before. [`Self::Notice`] and
/// [`Self::Go`] happen once.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum View {
    Contact(Contact),
    /// What other devices call this one.
    Name(String),
    Machines(Vec<Machine>),
    Projects(Vec<Project>),
    /// The newest first.
    Threads(Vec<Thread>),
    /// What the user has to do about the machine that answers.
    Warning(Option<String>),
    /// The question before a machine is shut out, while it is open.
    Revocation(Option<Revocation>),
    /// The form for a new thread, while it is open.
    NewThread(Option<NewThread>),
    /// Only of threads that are open.
    Thread {
        thread: String,
        part: SessionPart,
    },
    Notice(Notice),
    /// Something else is to be on screen.
    Go(Place),
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Contact {
    /// This is none of the user's devices yet.
    Out {
        /// The app was opened with a ticket, so none has to be asked for.
        has_ticket: bool,
        /// Why the last try to become one came to nothing.
        problem: Option<String>,
    },
    Enrolling,
    Connecting,
    Connected {
        /// The machine that answers for all of them.
        machine: String,
        is_direct: bool,
    },
    /// It is tried again without the user.
    Lost {
        since: Time,
        reason: String,
    },
    /// The user shut this device out. Nothing is tried any more.
    Refused {
        reason: String,
    },
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Notice {
    pub text: String,
    pub is_error: bool,
    /// The thread it is about, if that is not on screen.
    pub thread: Option<String>,
    /// It has a text that is nowhere else, so it stays until the user closes it.
    pub is_kept: bool,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Place {
    Thread { thread: String },
    NewThread,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Machine {
    pub id: String,
    pub name: String,
    pub is_online: bool,
    /// A phone or a browser, on which nothing runs.
    pub is_client: bool,
    /// The one that answers for all of them.
    pub answers: bool,
    pub is_this_device: bool,
    /// Why nothing can be asked of it although it is connected, as when makima has to be updated
    /// on it. It is not online then.
    pub problem: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Revocation {
    pub machine: String,
    pub name: String,
    /// What else would change. Each choice may bring others.
    pub fates: Vec<Fate>,
    /// What does not end with it.
    pub goes_on: String,
    /// What a machine that the user keeps may need, once one is kept.
    pub after_keeping: Option<String>,
    /// What the last choice changes is not known yet. Until then nothing can be confirmed.
    pub is_asking: bool,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Fate {
    pub key: String,
    pub label: String,
    pub is_kept: bool,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Project {
    pub id: String,
    pub name: String,
    pub machine: String,
    pub path: String,
    pub copies: Vec<ProjectCopy>,
    /// Copies on their way.
    pub copying: Vec<Copying>,
    /// Machines on which its folder is gone.
    pub missing: Vec<String>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ProjectCopy {
    pub machine: String,
    pub path: String,
    pub from: String,
    pub copied_at: Time,
    /// Its folder goes with it.
    pub is_made_by_ukai: bool,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Copying {
    pub machine: String,
    pub bytes: u64,
    pub total: u64,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Thread {
    pub id: String,
    pub machine: String,
    pub project: Option<String>,
    pub title: String,
    pub cwd: String,
    pub updated_at: Time,
    pub state: ThreadState,
    /// Whether its machine is. The rest is as last heard otherwise.
    pub is_online: bool,
    /// Its folder is gone.
    pub is_read_only: bool,
    /// Tool calls that go on in the background.
    pub jobs: u64,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ThreadState {
    Copying {
        bytes: u64,
        total: u64,
    },
    /// Without a worker. The next message starts one.
    Resting,
    Idle,
    Working,
    WaitsForPermission,
    WaitsForAnswer,
    Failed {
        reason: String,
    },
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct NewThread {
    pub field: Field,
    pub choices: Vec<Choice>,
    pub project: Option<String>,
    /// Where it would run now. Absent until the daemon said so.
    pub machine: Option<String>,
    /// The user named the machine, here or in the text.
    pub is_machine_chosen: bool,
    pub machines: Vec<MachineChoice>,
    /// The machine's default when absent.
    pub model: Option<String>,
    /// Those of the machine, once they were asked for.
    pub models: Option<Vec<Model>>,
    pub warnings: Vec<String>,
    pub problem: Option<String>,
    pub is_starting: bool,
    /// Nothing starts until it is answered.
    pub question: Option<StartQuestion>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct MachineChoice {
    pub machine: String,
    pub name: String,
    pub placement: Placement,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Placement {
    Primary,
    HasCopy,
    /// So many bytes, once they were counted.
    WillCopy {
        bytes: Option<u64>,
    },
    /// There is no project to place.
    Scratch,
    Offline,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Model {
    /// As in `provider/model`.
    pub id: String,
    pub provider: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum StartQuestion {
    /// The project has to be copied first.
    Copy {
        from: String,
        files: u64,
        bytes: u64,
        warnings: Vec<String>,
        /// What there is to ask besides the size.
        question: Option<String>,
    },
    /// The primary is offline, and one of these may be older or differ.
    ChooseSource {
        reason: String,
        copies: Vec<ProjectCopy>,
    },
}

#[cfg(test)]
mod tests {
    use serde_json::{from_str, to_string};

    use super::*;

    #[test]
    fn a_form_comes_out_of_json_as_it_went_in() {
        let form = NewThread {
            machines: vec![MachineChoice {
                machine: String::new(),
                name: String::new(),
                placement: Placement::WillCopy { bytes: None },
            }],
            models: Some(Vec::new()),
            question: Some(StartQuestion::ChooseSource {
                reason: String::new(),
                copies: Vec::new(),
            }),
            ..NewThread::default()
        };
        assert_eq!(from_str(&to_string(&form).unwrap()).ok(), Some(form));
    }
}
