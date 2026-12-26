//! What there is to see. It has only plain types, so that every shell can translate them: numbers,
//! texts, lists, and enums with named fields. What comes from a protocol and only a rich
//! [`Screen`](crate::Screen) draws is [`Raw`].

use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::{action::PermissionChoice, time::Time, values::Raw};

/// How long something has to be on screen before the user can mean an answer to it.
pub const MOMENT: Duration = Duration::from_millis(450);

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
        part: ThreadPart,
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

/// A field that the core may write into. The screen replaces what it has only when `revision` is
/// another one.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct Field {
    pub revision: u32,
    pub text: String,
    /// As in [`Written::caret`](crate::Written::caret).
    pub caret: u32,
}

/// Something that may be meant by what is typed: a command, a file, a project or a machine.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Choice {
    pub label: String,
    pub detail: String,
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

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Answers {
    #[default]
    Taken,
    /// It came up just now. The next key or tap may have been meant for something else.
    Early,
    /// The user writes a message. A screen on which both need the keys shows the message.
    Writing,
}

/// A part of a thread that is open. All of them are of the agent on screen.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ThreadPart {
    Link(ThreadLink),
    Title(String),
    /// Every agent that said something, the main one first.
    Agents {
        agents: Vec<Agent>,
        shown: Option<String>,
    },
    /// The conversation has `total` items, and these are the ones from `at` on. All others stay as
    /// they are, except those past the end. At first only the newest are told, and the ones before
    /// after [`ThreadAction::Earlier`](crate::ThreadAction::Earlier).
    Items {
        total: u32,
        at: u32,
        items: Vec<Item>,
    },
    Live(Live),
    /// Everything that a call shows. Only while somebody
    /// [looks](crate::ThreadAction::Look).
    Body {
        call: String,
        text: String,
        /// The same in the shape of `makima_protocol::buffer::BufferSnapshot`, for a rich screen.
        styled: Option<Raw>,
    },
    /// Everything that waits for an answer, the oldest first.
    Asks(Vec<Ask>),
    /// Whether an answer to the first of them, or to a plan that came up by itself, counts by now.
    Answers(Answers),
    Status(Status),
    Waiting(Waiting),
    Draft(Draft),
    Setup(Setup),
    /// What the core itself has open, if anything.
    Dialog(Option<Dialog>),
    /// Something that a plugin shows. Only for a rich screen.
    Surface(Surface),
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ThreadLink {
    Opening,
    Ready,
    /// Its folder is gone, so nothing can be sent.
    ReadOnly,
    /// It is tried again without the user. What was shown stays.
    Lost {
        since: Time,
        reason: String,
    },
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Agent {
    pub id: String,
    pub name: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Item {
    User {
        text: String,
        /// How many. [`ThreadAction::Picture`](crate::ThreadAction::Picture) gets one.
        pictures: u32,
    },
    Agent {
        text: String,
        /// What a plugin calls who wrote it.
        writer: Option<String>,
    },
    Thinking {
        text: String,
        writer: Option<String>,
    },
    Note {
        text: String,
        is_error: bool,
    },
    Tool {
        call: String,
        name: String,
        header: String,
        state: ToolState,
        /// The last lines of what it printed so far, and the first ones once it is done.
        lines: Vec<String>,
        /// Only of calls that ended while the thread was open.
        duration_ms: Option<u64>,
    },
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolState {
    Running,
    Done,
    Failed,
}

/// What the agent writes now.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct Live {
    /// What was there is void. Otherwise `text` and `thinking` go behind it.
    pub is_anew: bool,
    pub text: String,
    pub thinking: String,
    pub writer: Option<String>,
    /// The names of calls that it writes.
    pub coming: Vec<String>,
    /// The provider failed, and is asked again.
    pub retry: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Ask {
    Permission {
        id: String,
        /// The agent that asks, unless it is the main one.
        from: Option<String>,
        tool: String,
        /// What it wants to run, each command or path by itself. One can have
        /// several lines.
        scopes: Vec<String>,
        choices: Vec<PermissionChoice>,
    },
    Question {
        id: String,
        from: Option<String>,
        questions: Vec<Question>,
    },
    /// The user has to do something elsewhere, and then says so with
    /// [`ThreadAction::Done`](crate::ThreadAction::Done), or gives up with
    /// [`ThreadAction::StopAsker`](crate::ThreadAction::StopAsker).
    Other {
        id: String,
        from: Option<String>,
        text: String,
    },
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Question {
    /// In Markdown.
    pub text: String,
    pub takes_many: bool,
    pub options: Vec<QuestionOption>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct QuestionOption {
    pub label: String,
    pub description: Option<String>,
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct Status {
    pub is_working: bool,
    /// Why the last turn came to nothing.
    pub failure: Option<String>,
}

/// What the agent does not have yet.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct Waiting {
    /// Messages on their way to the machine.
    pub sending: Vec<String>,
    /// In the order they go in.
    pub queued: Vec<Queued>,
    /// The rows moved just now, so a click may be meant for the one that was there before. What is
    /// done with a pointer counts again once this is over.
    pub is_moving: bool,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Queued {
    /// As the worker writes it, in JSON.
    pub id: String,
    pub text: String,
    pub pictures: u32,
    /// When it goes in, if the machine says so.
    pub goes_in: Option<String>,
}

/// What is written and not sent.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct Draft {
    pub field: Field,
    pub choices: Vec<Choice>,
    pub pictures: Vec<Attached>,
    /// It goes out once every picture is read.
    pub is_held: bool,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Attached {
    /// From [`ComposeAction::Attach`](crate::ComposeAction::Attach), or a new one above all of
    /// those for a picture that came back with its message.
    /// [`ThreadAction::Attachment`](crate::ThreadAction::Attachment) gets it.
    pub id: u32,
    pub name: String,
    pub is_read: bool,
}

/// How the agent is set up, and what else it can be. The shapes are those of `makima_protocol`.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct Setup {
    /// An `AgentConfig`.
    pub config: Option<Raw>,
    pub allows_everything: bool,
    /// Of the model that it has, and the one that is chosen.
    pub thinking: Vec<ThinkingChoice>,
    /// A list of `ModeInfo`.
    pub modes: Raw,
    /// A list of `ModelEntry`.
    pub models: Raw,
    /// What the user chose for a tier, as a list of `TierAssignment`.
    pub tiers: Raw,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ThinkingChoice {
    /// For a `ModelSelection`: a word, or a budget in tokens.
    pub setting: Raw,
    /// Says too what the model gets, if that is something else.
    pub label: String,
    pub is_chosen: bool,
}

/// Something that the user reads, writes or chooses, one step after the other: a prompt to go back
/// to, a plan, a login. A client that draws all fields that are there can show each of them, also
/// those of a kind that is new to it.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Dialog {
    /// Another one for each step, so that nothing is done in a step that the user did not see.
    /// [`DialogAction`](crate::DialogAction) is for this one.
    pub id: u32,
    pub kind: DialogKind,
    pub title: String,
    /// In Markdown. It may still grow while the dialog [waits](Self::is_waiting).
    pub text: String,
    /// To be opened in a browser, once.
    pub url: Option<String>,
    pub field: Option<DialogField>,
    pub options: Vec<DialogOption>,
    /// For the machine. It can be closed meanwhile.
    pub is_waiting: bool,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DialogKind {
    Rewind,
    Plan,
    /// The model that implements the plan.
    Model,
    Login,
    /// MCP servers, which are switched on and off.
    Servers,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct DialogField {
    pub prompt: String,
    /// What is in it at first.
    pub text: String,
    /// Not to be seen while it is typed.
    pub is_secret: bool,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct DialogOption {
    pub label: String,
    pub detail: Option<String>,
    /// Options of the same one follow each other.
    pub section: Option<String>,
    /// For what is switched on and off. The dialog stays open then.
    pub is_on: Option<bool>,
}

/// Something that a plugin shows. A client that does not know its name leaves it out.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Surface {
    pub name: String,
    /// Tells it from others of the same name.
    pub id: u64,
    /// Absent once it is gone.
    pub state: Option<Raw>,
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

    #[test]
    fn what_a_thread_shows_comes_out_of_json_as_it_went_in() {
        let raw = |text: &str| from_str::<Raw>(text).unwrap();
        let styled = || Some(raw(r#"{"version":1,"lines":[{"spans":[]}]}"#));
        let text = String::new;
        let parts = [
            ThreadPart::Link(ThreadLink::Lost {
                since: Time(1),
                reason: text(),
            }),
            ThreadPart::Items {
                total: 2,
                at: 1,
                items: vec![Item::Tool {
                    call: text(),
                    name: text(),
                    header: text(),
                    state: ToolState::Failed,
                    lines: vec![text()],
                    duration_ms: None,
                }],
            },
            ThreadPart::Live(Live::default()),
            ThreadPart::Body {
                call: text(),
                text: text(),
                styled: styled(),
            },
            ThreadPart::Asks(vec![Ask::Permission {
                id: text(),
                from: None,
                tool: text(),
                scopes: vec![text()],
                choices: vec![PermissionChoice::DenyWithGuidance { guidance: text() }],
            }]),
            ThreadPart::Answers(Answers::Early),
            ThreadPart::Status(Status::default()),
            ThreadPart::Waiting(Waiting::default()),
            ThreadPart::Draft(Draft::default()),
            ThreadPart::Setup(Setup {
                config: styled(),
                ..Setup::default()
            }),
            ThreadPart::Dialog(Some(Dialog {
                id: 1,
                kind: DialogKind::Login,
                title: text(),
                text: text(),
                url: None,
                field: Some(DialogField {
                    prompt: text(),
                    text: text(),
                    is_secret: true,
                }),
                options: vec![DialogOption {
                    label: text(),
                    detail: None,
                    section: None,
                    is_on: Some(false),
                }],
                is_waiting: false,
            })),
            ThreadPart::Surface(Surface {
                name: text(),
                id: 1,
                state: None,
            }),
        ];
        for part in parts {
            let view = View::Thread {
                thread: text(),
                part,
            };
            assert_eq!(from_str(&to_string(&view).unwrap()).ok(), Some(view));
        }
    }
}
