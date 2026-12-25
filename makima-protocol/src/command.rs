//! Slash commands and their argument completion.

use std::ops::Range;

use makima_domain::ModelId;
use makima_domain::id::AgentId;
use serde::{Deserialize, Serialize};

use crate::acp::ContentBlock;
use crate::input::{Admission, Incarnation};

/// One spelling that runs a command.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandInfo {
    pub name: String,
    /// The command's own name, for an alias.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub alias_of: Option<String>,
    pub description: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub argument_hint: Option<String>,
    pub arguments: CommandArguments,
    /// What the client completes the arguments with by itself. Everything
    /// else is asked with [`COMMANDS_COMPLETE`](crate::method::COMMANDS_COMPLETE).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_completion: Option<ClientCompletion>,
    /// Wakes a dormant agent before it runs on it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub wakes_agent: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ClientCompletion {
    Themes,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum CommandArguments {
    Positional {
        arguments: Vec<ArgumentInfo>,
    },
    /// Text that the command reads itself.
    Raw {
        required: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        name: Option<String>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArgumentInfo {
    pub name: String,
    pub kind: ArgumentKind,
    #[serde(default)]
    pub optional: bool,
    /// Takes every argument that is left. Only the last one can.
    #[serde(default)]
    pub variadic: bool,
    /// Whether there can be candidates for it.
    pub completes: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ArgumentKind {
    String,
    Integer,
    Enum {
        choices: Vec<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        default: Option<String>,
    },
    File,
    Directory,
    Model,
}

/// Every spelling once, in the order a client shows them.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandList {
    pub commands: Vec<CommandInfo>,
}

/// Runs what the user typed on the agent they typed it for. Which command that
/// is, if any, is for the worker to say: the client may know an older list.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandRunParams {
    pub session_id: String,
    /// Absent when the user looks at no agent that runs. Commands that need
    /// one are refused then.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<AgentId>,
    /// Refuses the command when another activation of the agent took over.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub incarnation: Option<Incarnation>,
    /// The name, the arguments and the attachments.
    pub input: Vec<ContentBlock>,
    /// As in [`PromptMeta`](crate::acp::PromptMeta), for a command that
    /// prompts the agent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shown: Option<u64>,
    /// The client shows no windows of plugins, so what a command has to say
    /// should be its reply.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub text_only: bool,
}

/// A failed command answers with an error instead.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum CommandOutcome {
    /// Also of a command that goes on beside the conversation. What it replies
    /// comes as [`CommandNews::Replied`].
    Completed,
    /// The command prompted the agent. All that comes of it comes later.
    Prompted {
        admission: Admission,
    },
    Text {
        text: String,
    },
}

/// What a client hears of commands besides the answer to its own requests.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandNewsParams {
    pub session_id: String,
    pub news: CommandNews,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum CommandNews {
    /// What came of a command that a plugin ran.
    Ran {
        outcome: CommandOutcome,
    },
    /// The reply of a command that went on beside the conversation.
    Replied {
        /// As the user ran it.
        command: String,
        text: String,
    },
    /// The root was switched to this model.
    ModelSelected {
        model: ModelId,
    },
    Yolo {
        enabled: bool,
    },
    ContextReloaded,
    /// The root works there from now on.
    Moved {
        cwd: String,
    },
    /// For work that goes on after its command.
    Failed {
        message: String,
    },
}

/// What a command needs a client for. It goes to the one that ran the
/// command, or to the last active one when a plugin did.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FrontendParams {
    pub session_id: String,
    pub request: FrontendRequest,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum FrontendRequest {
    OpenTasks,
    ResetSession,
    ToggleHelp,
    FocusQueue,
    OpenModelPicker {
        agent: AgentId,
        incarnation: Incarnation,
    },
    OpenThemePicker,
    SetTheme {
        name: String,
    },
    ThemeNames,
    OpenMcpPicker,
    OpenLoginPicker,
    Exit,
    Reload,
    Trust,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FrontendAnswer {
    /// For [`FrontendRequest::ThemeNames`].
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub names: Vec<String>,
}

/// The client cannot do it for that agent or session any more.
pub const STALE_TARGET_CODE: i64 = -32015;

/// Asks for candidates for the argument at the cursor.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompleteParams {
    pub session_id: String,
    /// Chosen by the client, for as long as the user stays with one command.
    pub completion: u64,
    /// Rises with every question of a completion. The latest one replaces
    /// those before it.
    pub question: u64,
    /// Whose models and directory count. Absent when the user looks at no
    /// agent that runs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<AgentId>,
    /// The command as the client lists it.
    pub name: String,
    pub arguments: String,
    /// The argument up to the cursor, without its quotes.
    pub argument: String,
    pub index: usize,
    /// Where the argument is, in bytes of `arguments`.
    pub range: Range<usize>,
    /// The mode the agent works in.
    pub mode: String,
}

/// The candidates known so far. While `finished` is false, updates follow and
/// each replaces the one before.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompletionUpdate {
    pub session_id: String,
    pub completion: u64,
    pub question: u64,
    pub finished: bool,
    pub items: Vec<CompletionItem>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompletionItem {
    pub label: String,
    pub insertion: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Accepting it completes inside it, as with a directory.
    #[serde(default)]
    pub descend: bool,
}

/// Lets a command preview what is highlighted.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum CompletionEvent {
    Highlight {
        item: CompletionItem,
    },
    /// Ends the completion.
    Accept {
        item: CompletionItem,
    },
    /// Ends the completion.
    Cancel,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompletionEventParams {
    pub session_id: String,
    pub completion: u64,
    pub event: CompletionEvent,
}
