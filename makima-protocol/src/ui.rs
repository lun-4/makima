//! Actions the worker asks a client's UI to run.

use makima_domain::id::{AgentId, MakimaId};
use serde::{Deserialize, Serialize};

use crate::key::KeyEvent;
use crate::session::SessionRequest;
use crate::state::HistoryEntry;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NoticeLevel {
    Info,
    Warn,
    Error,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MessageLabel {
    Assistant,
    Thinking,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BuiltinAction {
    FilePicker,
    Search,
    Tasks,
    Help,
    PlanToggle,
    PlanEditor,
    PlanSubmit,
    EditInput,
    PopQueue,
    PrevChat,
    NextChat,
    ModelPicker,
    ShowAllThinking,
    CollapseAllThinking,
    ModeMenu,
    ThinkingMenu,
    PermissionMenu,
    ResumeAutoScroll,
    HistoryPrev,
    HistoryNext,
    MoveToBackground,
    ScrollHalfUp,
    ScrollHalfDown,
    ScrollTop,
    DeferInput,
    ToggleMode,
    CopyPrompt,
    CutPrompt,
    DeleteWord,
    KillLine,
    LineStart,
    LineEnd,
    Undo,
    PasteImage,
}

/// The agent that a plugin asked for, when one did. What it opens belongs to
/// that agent's session, and the agent waits in it for the user.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Asker {
    /// Absent when the session was not known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<MakimaId>,
    pub agent: AgentId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum UiAction {
    Notice {
        text: String,
        level: NoticeLevel,
    },
    SetWindowTitle {
        title: String,
    },
    /// Labels the client cached for this kind of message are stale.
    MessageLabelChanged {
        label: MessageLabel,
    },
    /// What the client knows of how plugins draw intent tokens is stale.
    RenderersChanged,
    Builtin {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        asker: Option<Asker>,
        action: BuiltinAction,
        /// Handle of the bar item a menu opens next to.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        anchor: Option<u32>,
    },
    /// Shows the chat of this agent, one of the session on screen.
    FocusAgent {
        agent: AgentId,
    },
    WinRestView {
        scroll_top: u32,
    },
    /// Answered with a [`WinView`].
    WinSaveView,
    /// Answered with a [`PickerResult`].
    OpenListPicker(ListPicker),
    /// Answered with an [`EditorResult`] once the user is done, and every
    /// [`EditorSave`] before that.
    OpenEditor(OpenEditor),
    /// Opens the editor on the file itself. Only for a client in the process of
    /// the worker. Answered with an [`EditorResult`].
    EditInPlace {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        session_id: Option<MakimaId>,
        path: String,
    },
    /// Puts the prompt `id` of `listed` in the input, as going back in the
    /// history does. Answered once it is there.
    RecallPrompt {
        /// Absent for the chat on screen, as `agent` is then.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        session_id: Option<MakimaId>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        agent: Option<AgentId>,
        id: u64,
        /// The history as the plugin saw it, oldest first.
        listed: Vec<HistoryEntry>,
    },
    /// The history does not have the prompt any more.
    PromptRemoved {
        id: u64,
    },
    /// Answered with a [`SessionReply`](crate::session::SessionReply).
    Session {
        request: SessionRequest,
    },
}

/// Viewport of the focused chat transcript, zero-based.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WinView {
    pub scroll_top: u32,
    pub line_count: u32,
    pub height: u16,
    pub auto_scroll: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ListPicker {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub asker: Option<Asker>,
    /// Names the picker in [`PickerEventParams`].
    pub picker: u64,
    pub items: Vec<PickerItem>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// `(key, label)` pairs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub footer: Option<Vec<(String, String)>>,
    /// The item selected at first, 0-based.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<usize>,
    #[serde(default)]
    pub submit_keys: Vec<KeyEvent>,
    #[serde(default)]
    pub notify_initial: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PickerItem {
    pub label: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub section: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub section_detail: Option<String>,
    /// Unix time in milliseconds that the client shows as a live age.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub since_ms: Option<u64>,
}

/// How a picker closed. Indices are 0-based into the items as sent.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum PickerResult {
    Choice { index: usize },
    Delete { index: usize },
    Close,
}

/// What happens to a picker besides its answer, which is the reply.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum PickerEvent {
    Change {
        index: usize,
    },
    Timeout,
    /// The picker is gone, answered or not, and reports nothing further.
    Done,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PickerEventParams {
    pub picker: u64,
    pub event: PickerEvent,
}

/// Carries the content, not a path: the client may run on another machine.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OpenEditor {
    /// Names the edit in [`EditorSave`], also over a later connection.
    pub edit: MakimaId,
    /// Absent when no live agent asked, which a client may refuse.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<MakimaId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<AgentId>,
    /// Where the file really is on the worker's machine, for the user to read and to tell whether
    /// it is the one of an earlier edit of this session: the name or the content of two files may
    /// be the same. Absent when that cannot be told.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    /// File name without directories, so an editor can pick a syntax.
    pub file_name: String,
    /// Empty for a file that does not exist yet.
    pub content: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EditorResult {
    pub exit_code: i32,
}

/// What the user made of the content. Refused when the file changed meanwhile,
/// or when the worker knows nothing of the edit. The client keeps the text until
/// it was answered, and may send it again.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EditorSave {
    pub edit: MakimaId,
    pub content: String,
}
