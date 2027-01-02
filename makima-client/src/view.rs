//! What there is to see of a session. It has only plain types, so that every shell can translate them:
//! numbers, texts, lists, and enums with named fields. What comes from the protocol and only a rich
//! [`Screen`](crate::Screen) draws is [`Raw`].

use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::{action::PermissionChoice, time::Time, values::Raw};

/// How long something has to be on screen before the user can mean an answer to it.
pub const MOMENT: Duration = Duration::from_millis(450);
/// The user has stopped writing after that.
pub const PAUSE: Duration = Duration::from_secs(2);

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

/// A part of a session that is open. All of them are of the agent on screen.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionPart {
    Link(SessionLink),
    Title(String),
    /// Every agent that said something, the main one first.
    Agents {
        agents: Vec<Agent>,
        shown: Option<String>,
    },
    /// The conversation has `total` items, and these are the ones from `at` on. All others stay as
    /// they are, except those past the end. At first only the newest are told, and the ones before
    /// after [`SessionAction::Earlier`](crate::SessionAction::Earlier).
    Items {
        total: u32,
        at: u32,
        items: Vec<Item>,
    },
    Live(Live),
    /// Everything that a call shows. Only while somebody
    /// [looks](crate::SessionAction::Look).
    Body {
        call: String,
        text: String,
        /// The same in the shape of `makima_protocol::buffer::BufferSnapshot`, for a rich screen.
        styled: Option<Raw>,
        /// The header of the call in that shape, if a plugin drew it.
        header: Option<Raw>,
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
    /// What every agent does, and what runs in the background. Only while somebody
    /// [looks](crate::SessionAction::Tasks).
    Tasks(Vec<Task>),
    /// Something that a plugin shows. Only for a rich screen.
    Surface(Surface),
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionLink {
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

/// An intent token such as `<skill:rev>` in the text of a user message, as a plugin draws it.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Reference {
    /// The bytes of the token in the text, `<` and `>` included.
    pub start: u32,
    pub end: u32,
    /// What stands in for it where there is only text.
    pub text: String,
    /// `makima_protocol::reference::Rendering`, for a rich screen.
    pub look: Raw,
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
        /// How many. [`SessionAction::Picture`](crate::SessionAction::Picture) gets one.
        pictures: u32,
        /// The intent tokens in `text` that plugins draw, in their order.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        references: Vec<Reference>,
    },
    Agent {
        text: String,
        /// What a plugin calls who wrote it.
        writer: Option<String>,
        /// Only for a screen that [has milestones](crate::Screen::has_milestones).
        #[serde(default)]
        pictures: u32,
    },
    Thinking {
        text: String,
        writer: Option<String>,
    },
    Note {
        text: String,
        is_error: bool,
    },
    /// What makima told the model of what changed since its system prompt. It begins with
    /// `[system] `, and its first line says what it is.
    SystemNote {
        text: String,
    },
    Tool {
        call: String,
        name: String,
        header: String,
        state: ToolState,
        /// The last lines of what it printed so far, and the first ones once it is done.
        lines: Vec<String>,
        /// Only of calls that ended while the session was open.
        duration_ms: Option<u64>,
        /// What there is to know besides, as the end of `header` has it: a time limit, a size.
        annotation: Option<String>,
        /// How many lines it said, once it is done and says nothing itself of what came out. None for
        /// something else than a text.
        output_lines: u32,
        /// The calls that it made, and that those made, in the order they were made. Each stands
        /// before those that it made itself. Of very many only the newest.
        made: Vec<MadeCall>,
        /// How many it made before the first of those.
        made_before: u32,
        /// They are what it has to show, and its own body is not.
        shows_made: bool,
        /// Only for a screen that [has milestones](crate::Screen::has_milestones).
        spent: Option<Spent>,
    },
    /// Only for a screen that [has them](crate::Screen::has_milestones). For another one a compaction
    /// and a post are a [`Self::Note`], and it hears nothing of the rest.
    Milestone(Milestone),
}

/// Something that happened to the conversation, and that nobody said.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Milestone {
    /// The user stopped a turn.
    Stopped,
    /// The agent went back to before what was asked in this turn, which counts from 1. What it was told
    /// of that is the [`Self::Post`] behind this.
    WentBack { turn: u32 },
    /// The model goes on with `summary` in place of what is above.
    Compaction {
        call: String,
        state: ToolState,
        strategy: Option<String>,
        /// The size of the context, in tokens.
        before: Option<u32>,
        after: Option<u32>,
        summary: String,
        /// Why it failed. A failed one without a reason was stopped.
        error: Option<String>,
    },
    /// What an agent in the background came to.
    Result {
        agent: String,
        from: String,
        text: String,
        /// As in the message to the model, a list of values.
        output: Raw,
    },
    /// Of a plugin, or of makima itself.
    Post {
        text: String,
        /// As in `makima_domain::PostLevel`.
        level: String,
        /// Whom it is about.
        agent: Option<String>,
    },
    /// The agent submitted its plan.
    Plan { path: String, text: String },
}

/// What was spent on a call, and with what.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct Spent {
    pub used: Option<Used>,
    /// The same, as makima wrote it down when the call ended. For whoever did not hear it.
    pub noted: Option<String>,
    /// The model of the agent that it started.
    pub model: Option<String>,
}

/// What a request to the model used, which a call stands for.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Used {
    /// In tokens, and the next one too.
    pub input: u32,
    pub output: u32,
    /// In millionths of a dollar, if the price is known.
    pub cost: Option<u64>,
    /// The cost is that of all requests of an agent, and not only of this one.
    pub is_total: bool,
}

/// A call that another one made. Its body can be [looked](crate::SessionAction::Look) at too.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct MadeCall {
    pub call: String,
    /// How many calls are between it and the one of the model.
    pub depth: u32,
    /// As for [`Item::Tool`], and the next ones too.
    pub name: String,
    pub header: String,
    pub state: ToolState,
    pub annotation: Option<String>,
    pub output_lines: u32,
    pub made_before: u32,
    pub shows_made: bool,
    pub spent: Option<Spent>,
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
    /// What plugins call the agent for its text.
    pub writer: Option<String>,
    /// And for its thoughts.
    pub thinker: Option<String>,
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
    /// [`SessionAction::Done`](crate::SessionAction::Done), or gives up with
    /// [`SessionAction::StopAsker`](crate::SessionAction::StopAsker).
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
    /// There is a plan that the user put away. [`SessionAction::Plan`](crate::SessionAction::Plan)
    /// shows it again.
    pub has_plan: bool,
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
    /// An earlier message is in the field, and
    /// [`ComposeAction::Unrecall`](crate::ComposeAction::Unrecall) brings back what was written.
    pub is_earlier: bool,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Attached {
    /// From [`ComposeAction::Attach`](crate::ComposeAction::Attach), or a new one above all of
    /// those for a picture that came back with its message.
    /// [`SessionAction::Attachment`](crate::SessionAction::Attachment) gets it.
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
    /// Of a [`DialogKind::Plan`], for a client that draws it in a way of its own.
    pub plan: Option<PlanOffer>,
    /// Each option can be deleted, with [`DialogAction::Remove`](crate::DialogAction::Remove).
    pub removes: bool,
}

/// What there is to do with a plan.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct PlanOffer {
    /// What each of [`Dialog::options`] does.
    pub choices: Vec<PlanChoice>,
    /// The one that the agent has, as in `provider/model`.
    pub model: String,
    /// What the implementation runs with, as a `ModelSelectionPatch`, if the user chose something.
    pub staged: Option<Raw>,
    pub is_parallel: bool,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PlanChoice {
    Refine,
    /// The agent forgets all but the plan, and implements it.
    Clear,
    Implement,
    /// Choose the model that implements it.
    Model,
    CurrentModel,
    /// Spread the work over subagents, or not.
    Parallel,
    Edit,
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
    /// The prompts sent earlier on the machine of the worker, the newest first.
    History,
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

/// An agent, or a call that one of them has in the background.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Task {
    /// Whose conversation it is in.
    pub agent: String,
    /// Absent for the agent itself.
    pub call: Option<String>,
    /// Empty for the main agent.
    pub name: String,
    /// How many are above the one that it goes back to.
    pub depth: u32,
    /// Absent for the main agent.
    pub is_over: Option<bool>,
    /// Only of a call.
    pub has_failed: bool,
    /// The beginning of what was said there last.
    pub last: String,
    /// In tokens, and 0 if nobody knows.
    pub context_size: u32,
    /// The id of its last turn or of the call. The time that it began is in there, as in
    /// `makima_domain::id::MakimaId`.
    pub began: Option<String>,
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
    fn what_a_session_shows_comes_out_of_json_as_it_went_in() {
        let raw = |text: &str| from_str::<Raw>(text).unwrap();
        let styled = || Some(raw(r#"{"version":1,"lines":[{"spans":[]}]}"#));
        let text = String::new;
        let parts = [
            SessionPart::Link(SessionLink::Lost {
                since: Time(1),
                reason: text(),
            }),
            SessionPart::Items {
                total: 2,
                at: 1,
                items: vec![Item::Tool {
                    call: text(),
                    name: text(),
                    header: text(),
                    state: ToolState::Failed,
                    lines: vec![text()],
                    duration_ms: None,
                    annotation: Some(text()),
                    output_lines: 1,
                    made: vec![MadeCall {
                        call: text(),
                        depth: 0,
                        name: text(),
                        header: text(),
                        state: ToolState::Done,
                        annotation: None,
                        output_lines: 0,
                        made_before: 0,
                        shows_made: false,
                        spent: None,
                    }],
                    made_before: 50,
                    shows_made: true,
                    spent: Some(Spent::default()),
                }],
            },
            SessionPart::Live(Live::default()),
            SessionPart::Body {
                call: text(),
                text: text(),
                styled: styled(),
                header: styled(),
            },
            SessionPart::Asks(vec![Ask::Permission {
                id: text(),
                from: None,
                tool: text(),
                scopes: vec![text()],
                choices: vec![PermissionChoice::DenyWithGuidance { guidance: text() }],
            }]),
            SessionPart::Answers(Answers::Early),
            SessionPart::Status(Status::default()),
            SessionPart::Waiting(Waiting::default()),
            SessionPart::Draft(Draft::default()),
            SessionPart::Setup(Setup {
                config: styled(),
                ..Setup::default()
            }),
            SessionPart::Dialog(Some(Dialog {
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
                plan: Some(PlanOffer {
                    choices: vec![PlanChoice::CurrentModel],
                    staged: styled(),
                    ..PlanOffer::default()
                }),
                removes: true,
            })),
            SessionPart::Surface(Surface {
                name: text(),
                id: 1,
                state: None,
            }),
        ];
        for part in parts {
            assert_eq!(from_str(&to_string(&part).unwrap()).ok(), Some(part));
        }
    }
}
