//! Elm-style `update(Msg) -> Vec<Action>`; side effects are dispatched by the caller.
//! Double-esc: first esc raises a hint notice, second within `flash_duration` cancels/rewinds.
//! `run_id` invalidates in-flight agent events. Only `record_run_start` and
//! the cancel fence write it. Everything else only reads it.

mod composer;
mod image_paste;
pub(crate) mod late;
pub(crate) mod mode;
mod mouse;
mod notice;
mod phase;
mod queue;
mod rewind;
mod session;
pub(crate) mod session_state;
mod shared_toasts;
pub(crate) mod shell;
#[cfg(test)]
pub(crate) mod tests;
pub(crate) mod view;
mod views;

use std::collections::{HashMap, HashSet, VecDeque};
use std::convert::Infallible;
use std::iter;
use std::mem;
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

pub use self::rewind::REWIND_WARNING;
#[cfg(test)]
use crate::AppSession;
use crate::chat::Chat;
use crate::chat::{CANCELLED_TEXT, ChatEventResult, ERROR_TEXT, ToolHeadings};
use crate::click::{ClickTarget, CompletionGrid, HitRegistry, PickerId, ScrollOwner, Surface};
use crate::clipboard::{ClipboardState, CopyResult};
use crate::command_runtime::CommandRuntime;
pub(crate) use crate::components::event_rows::COMPACTION_FAILED;

use crate::components::bar;
use crate::components::command::{CommandAction, CommandPalette};
use crate::components::file_completion::{
    CompletionAction, CompletionItem, FileCompletionMenu, at_token_query, at_token_range,
};
use crate::components::file_picker::{FilePickerModal, FilePickerModalAction};
use crate::components::help_modal::HelpModal;
use crate::components::input::{InputAction, InputBox, ParkedInput, Submission};
use crate::components::keybindings::key;
use crate::components::list_picker::{ClockSample, ListPicker, PickerAction, PickerItem};
use crate::components::login_picker::{LoginPicker, LoginPickerAction};
use crate::components::lua_float::FloatManager;
use crate::components::lua_picker::{LuaPicker, LuaPickerAction};
use crate::components::mcp_picker::{McpPicker, McpPickerAction};
use crate::components::menu::{Menu, MenuAction, MenuItem, MenuKind};
use crate::components::messages::labels::MessageLabels;
use crate::components::model_picker::{ModelPicker, ModelPickerAction};
use crate::components::permission_prompt::{Asker, PermissionPrompt};
use crate::components::picker::Picker;
use crate::components::plan_form::{PlanForm, PlanFormAction};
use crate::components::question_form::{QuestionAction, QuestionForm};
use crate::components::scrollbar;
use crate::components::search_modal::{SearchAction, SearchModal};
use crate::components::theme_picker::{ThemePicker, ThemePickerAction};
use crate::components::tool_display;
use crate::components::truncate;
use crate::components::{
    Action, DisplayMessage, DisplayRole, ExitRequest, Overlay, Status, is_ctrl,
};
use crate::image;
use crate::model_facts::ModelFacts;
use crate::repaint::{Cadence, Dirty, Watch};
use crate::selection::{SelectionState, SelectionZone, ZoneRegistry};
use crate::text_buffer::{EditKind, is_newline_key};
#[cfg(test)]
pub(crate) use crossterm::event::KeyEventKind;
use crossterm::event::{
    KeyCode, KeyEvent, KeyEventKind as CrosstermKeyEventKind, KeyModifiers, MouseEvent,
};
use makima_agent::calls::{Answers, RunningCalls};
use makima_agent::command::CONTEXT_RELOADED;
use makima_agent::journal::SessionJournalSnapshot;
use makima_agent::manager::AgentIncarnation;
use makima_agent::mcp::MCP_SERVERS_NOT_READY;
use makima_agent::permissions::PermissionAnswer;
use makima_agent::plan_state;
use makima_agent::tools::ToolFilter;
use makima_agent::{
    ActorWorkKind, AgentConfig, AgentEvent, AgentId, AgentMode, CompactionStatus, Envelope,
    HistorySnapshot, ImageSource, Post, RetryInfo, SharedBuf, SubagentInfo, ToolDoneEvent,
};
use makima_commands::{CommandError, SlashClass, classify_input};
use makima_config::project::{GatedFile, TrustQuestion};
use makima_config::{ToolKey, UiConfig};
use makima_domain::ThinkingRow;
use makima_domain::add_cost;
use makima_domain::{LockExt, ModelPolicy};
use makima_lua::agent_autocmd::SESSION_CWD_CHANGED_EVENT;
use makima_lua::{
    AgentLifecycle, AnswerKey, AskAnswer, AskNews, Asked, AskedFor, BarReader, BarSnapshot,
    BuiltinAction, CommandNews, CommandOutcome, CompletionCtx, FloatConfig, FrontendAnswer,
    FrontendRequest, HintReader, HintSnapshot, InputState, ItemSpec, KeymapReader, LuaPort,
    NoticeLevel, PlanChange, PlanContent, RewindOffer, SessionClient, ShownConfig, Split,
    StateSetParams, ToastEntry, ToastEvent, ToastReader, ToastScope, ToastSnapshot, TurnStatus,
    Unanswered, WinCommand, WinEvent, WinView, activation, normalize_key,
};
use makima_lua::{BodySink, McpReader};
#[cfg(test)]
use makima_providers::Model;
use makima_providers::{
    ContentBlock, Message, ModelId, ModelSelectionPatch, ModelSettingsPatch, format_tokens,
};
#[cfg(test)]
use makima_storage::StateDir;
use makima_storage::input_history::InputHistory;
use makima_storage::plans::PlanEntry;
use makima_storage::session_state::StoredAgentLifecycle;
use makima_storage::store::HistoryEntry;

use crate::theme::ThemesProvider;
use crate::workers::WorkerState;
use ratatui::layout::{Position, Rect};

const YOLO_ENABLED: &str = "YOLO mode enabled";
const YOLO_DISABLED: &str = "YOLO mode disabled";
const SUBAGENT_STREAMING_STATUS: Status = Status::Streaming;
const RECENT_NOT_SAVED: &str = "recent model not saved";
const SUBAGENT_IDLE_STATUS: Status = Status::Idle;
#[cfg(test)]
use crate::chat::{COMPLETION_PREVIEW_CHARS, COMPLETION_TRUNCATED};

#[cfg(test)]
pub(crate) use queue::QueuedMessage;

#[cfg(test)]
pub(crate) use composer::DRAFT_CARRIED;
pub(crate) use mode::{Mode, PlanState, PlanTrigger};
#[cfg(test)]
use mouse::EDGE_SCROLL_LINES;
use mouse::{MIDDLE_SCROLL_INTERVAL, MiddleScroll, PendingClick};
pub(crate) use notice::Notice;
pub(crate) use phase::{LOCK_LOST_ERR, Phase};
#[cfg(test)]
pub(crate) use queue::REPLACEMENT_IN_PROGRESS;
pub(crate) use queue::{CLOSED_AGENT_ERR, EMPTY_PROMPT_ERR, MessageQueue, SubmitOutcome};
use queue::{Removal, removal_of};
use session_state::{ConfigSource, SessionState};
pub(crate) use shared_toasts::OtherToast;
use shared_toasts::SharedToasts;

const IMAGE_NOT_READ: &str = "The image is still being read. Send the message once it is attached";
const EXIT_COMMAND: &str = "exit";
const WORKER_LOST_MSG: &str =
    "What runs the sessions of this makima stopped unexpectedly, and the log says why.";
const ANSWERED_BEFORE: &str = "before you, so your answer did not count";
const RESTART_HINT: &str = "Press Enter to go on with the session here.";
pub(crate) const DAEMON_LOST_MSG: &str = "The ukai daemon stopped, and this session with it. It goes on there once `makima ukai daemon` runs again. Without the daemon:";
const FLASH_COPIED: &str = "Copied selection";
/// Presentation reserved for re-bake replies. They belong to no agent run, so
/// the staleness filter skips them outright.
pub(crate) const RESTORE_PRESENTATION: u64 = u64::MAX;
/// Presentation reserved for re-bake replies. It is not actor work, so it
/// carries no work identity and bypasses the per-run staleness filter.
const FLASH_CANCEL: &str = "Press esc again to stop...";
const FLASH_REWIND: &str = "Press esc again to rewind...";
const ESC_HINT_KEY: &str = "esc_hint";
pub(crate) const RUN_ERROR_KEY: &str = "run_error";
const UNSHOWABLE_QUESTION: &str = "This question cannot be shown";
const AUTH_EXPIRED_MSG: &str =
    "Token expired. Run `makima auth login` in another terminal, then press Enter to retry.";
pub(crate) const NOT_SENT_PREFIX: &str = "not sent, the text is still in the chat of ";
pub(crate) const RECALLED_PREFIX: &str = "The prompt is in the input of ";
const FLASH_NO_AGENT_CHAT: &str = "Agent chat is unavailable";
const PLAN_EDIT_RUNS: &str = "The edited plan is not saved yet";
const FLASH_NO_PLAN: &str = "No plan file";
const FLASH_NO_PLAN_BODY: &str = "Plan file is empty";
const PLAN_SUBMIT_TOOL: &str = "plan_submit";
const SESSION_PICKER_REQUESTED_EVENT: &str = "SessionPickerRequested";
const THEME_APPLIED_PREFIX: &str = "Theme";

pub(crate) const INPUT_WAITING_ERR: &str = "the prompt in the input waits for its agent to wake";
pub(crate) const HISTORY_LOADING_ERR: &str = "the input history is still loading";
pub(crate) const UNKNOWN_PROMPT_ERR: &str = "no such prompt in the latest list";
pub(crate) const NOTHING_TO_TRUST_MSG: &str = "nothing to trust in this folder";
const TRUSTED_PREFIX: &str = "Trusted this folder: ";

const TASK_DONE_DETAIL: &str = "✓ ";
const MISSING_TOOL_COMPLETION: &str = "Tool did not report completion before the turn ended";
/// Length cap for the `/tasks` row message snippet (AC.10).
const SNIPPET_CHARS: usize = 64;

const NOTIFICATION_PREVIEW_CHARS: usize = 120;

/// A tool-call demand that needs the user's input is held this long after the
/// last keystroke before it steals focus, so it does not interrupt mid-typing.
pub const INPUT_DEFER: Duration = Duration::from_secs(2);

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Notification {
    TurnComplete { response: Option<String> },
    PermissionRequested { tool: Option<String> },
    AuthenticationRequired,
    QuestionRequested,
    PlanReady,
}

impl Notification {
    pub(crate) fn is_urgent(&self) -> bool {
        !matches!(self, Self::TurnComplete { .. })
    }

    pub(crate) fn message(&self) -> String {
        match self {
            Self::TurnComplete { response } => response
                .clone()
                .unwrap_or_else(|| "Agent turn complete".into()),
            Self::PermissionRequested { tool: Some(tool) } => {
                format!("Permission requested: {tool}")
            }
            Self::PermissionRequested { tool: None } => "Permission requested".into(),
            Self::AuthenticationRequired => "Authentication required".into(),
            Self::QuestionRequested => "Question requested".into(),
            Self::PlanReady => "Plan ready".into(),
        }
    }

    pub(crate) fn error_completion() -> Self {
        Self::TurnComplete {
            response: Some("Agent stopped with an error".into()),
        }
    }
}

fn notification_preview(text: &str) -> Option<String> {
    let preview = truncate::one_line(text);
    (!preview.is_empty()).then(|| preview.chars().take(NOTIFICATION_PREVIEW_CHARS).collect())
}

fn normalize_preview(text: &str) -> Option<String> {
    notification_preview(text)
}

pub(crate) fn turn_response(message: &Message) -> Option<String> {
    if message.has_tool_calls() {
        return None;
    }
    notification_preview(
        &message
            .content
            .iter()
            .filter_map(|block| match block {
                ContentBlock::Text { text } => Some(text.as_str()),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join(" "),
    )
}

#[derive(Clone, PartialEq, Eq)]
enum TaskIdentity {
    Main,
    Agent(AgentId),
    Restored(String),
    Background(String),
    Unidentified(usize),
}

/// A tool call the user moved off its turn with Ctrl+B.
pub(super) struct BackgroundCallView {
    id: String,
    chat_index: usize,
    tool: String,
    summary: String,
    started_at: SystemTime,
    /// `None` while the work runs, `Some(is_error)` once it settled.
    finished: Option<bool>,
}

#[derive(Clone)]
pub(super) struct TaskEntry {
    name: String,
    finished: Option<bool>,
    chat_index: usize,
    identity: TaskIdentity,
    parent_chat_index: Option<usize>,
    depth: usize,
    /// First `SNIPPET_CHARS` of the subagent chat's last message, shown dimly.
    snippet: String,
    context: String,
    started_at: Option<SystemTime>,
}

impl PickerItem for TaskEntry {
    fn label(&self) -> &str {
        &self.name
    }
    fn depth(&self) -> usize {
        self.depth
    }
    fn detail(&self) -> Option<&str> {
        matches!(self.finished, Some(true)).then_some(TASK_DONE_DETAIL)
    }
    fn suffix(&self) -> Option<&str> {
        (!self.snippet.is_empty()).then_some(self.snippet.as_str())
    }
    fn is_spinning(&self) -> bool {
        matches!(self.finished, Some(false))
    }
    fn context_str(&self) -> Option<&str> {
        (!self.context.is_empty()).then_some(self.context.as_str())
    }
    fn age(&self, now: &ClockSample) -> Option<Duration> {
        let started = self.started_at?.duration_since(UNIX_EPOCH).ok()?;
        Some(now.unix.saturating_sub(started))
    }
    fn is_finished(&self) -> bool {
        matches!(self.finished, Some(true))
    }
}

/// {text} on one line, cut to `SNIPPET_CHARS`. Each word takes at least one of
/// them, so a long reply is not read past that many words.
fn truncate_snippet(text: &str) -> String {
    let words: Vec<&str> = text.split_whitespace().take(SNIPPET_CHARS).collect();
    let line = words.join(" ");
    let mut chars = line.chars();
    let truncated: String = chars.by_ref().take(SNIPPET_CHARS).collect();
    if chars.next().is_some() {
        format!("{truncated}…")
    } else {
        truncated
    }
}

pub enum Msg {
    Key(KeyEvent),
    Paste(String),
    Mouse(MouseEvent),
    Scroll { column: u16, row: u16, delta: i32 },
    Agent(Box<Envelope>),
    Ask(AskNews),
}

/// The two input-demanding surfaces that can be deferred.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum InputKind {
    Permission,
    Question,
}

/// A queued permission request's payload; lives in the queue so the prompt is
/// not opened (and does not contaminate overlay state) until activation.
#[derive(Debug, Clone)]
pub(crate) struct PermissionPayload {
    ask: AnswerKey,
    tool: ToolKey,
    scopes: Vec<String>,
}

/// The form of the `question` tool, with what the user filled in so far.
pub(crate) struct OpenQuestion {
    ask: AnswerKey,
    form: QuestionForm,
}

/// Tells one question of a session from the next.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum QuestionId {
    /// Of the `question` tool.
    Asked(AnswerKey),
    /// A plugin asks in a window of its own.
    Window(u32),
}

/// One entry in the input-arbitration queue. FIFO: only the head can activate.
pub(crate) struct InputDemand {
    kind: InputKind,
    blocked_by_modal: bool,
    /// Alt+M manual deferral: held until the next submit instead of the 2s
    /// idle timer. Auto-deferrals keep this `false`.
    hold_until_submit: bool,
    perm: Option<PermissionPayload>,
    /// `None` when a plugin's own window asks.
    question: Option<Box<OpenQuestion>>,
}

impl InputDemand {
    /// `None` when a plugin's own window asks.
    fn ask(&self) -> Option<AnswerKey> {
        let question = self.question.as_ref().map(|question| question.ask);
        self.perm.as_ref().map(|perm| perm.ask).or(question)
    }
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum ModelPickerPurpose {
    #[default]
    Session,
    PlanImplementation,
}

pub struct App {
    pub(super) chats: Vec<Chat>,
    pub(super) active_chat: usize,
    pub(super) chat_index: HashMap<String, usize>,
    pub(super) agent_chat_index: HashMap<makima_agent::AgentId, usize>,
    pub(crate) input_box: InputBox,
    pub(crate) command_palette: CommandPalette,
    pub(super) rewind_picker: ListPicker<rewind::RewindEntry>,
    pub(crate) rewind_offer: Option<RewindOffer>,
    /// Dormant agents a typed message or command is waking. Their chats take
    /// no input until it is sent. A key that wakes an agent has no text to
    /// keep, so it is not in here.
    pub(crate) waking_agents: HashSet<AgentId>,
    pub(super) task_picker: ListPicker<TaskEntry>,
    pub(super) task_picker_original: Option<usize>,
    pub(super) background_calls: Vec<BackgroundCallView>,
    pub(super) lua_picker: LuaPicker,
    pub(super) theme_picker: ThemePicker,
    pub(super) model_picker: ModelPicker,
    model_picker_purpose: ModelPickerPurpose,
    pub(crate) model_picker_target: Option<AgentIncarnation>,
    pub(crate) plan_approval_pending: bool,
    /// Closes once the plan the user edits is saved.
    pub(crate) plan_edit: Option<flume::Receiver<Infallible>>,
    pub(crate) login_picker: LoginPicker,
    pub(super) mcp_picker: McpPicker,
    pub(super) help_modal: HelpModal,
    pub(crate) float_mgr: FloatManager,
    pub(super) search_modal: SearchModal,
    pub(super) file_picker: FilePickerModal,
    pub(super) file_completion: FileCompletionMenu,
    pub(super) permission_prompt: PermissionPrompt,
    /// The form on screen. A deferred one waits in `input_queue`.
    pub(super) question: Option<Box<OpenQuestion>>,
    pub(super) plan_form: PlanForm,
    /// Whose plan form and input are up, `None` for the main chat. Follows
    /// `active_chat` in [`Self::sync_loaded_chat`].
    loaded_chat: Option<AgentId>,
    plan_forms: HashMap<Option<AgentId>, (PlanForm, bool)>,
    saved_plan: Option<SavedPlan>,
    parked_inputs: HashMap<Option<AgentId>, ParkedInput>,
    parked_drafts: HashMap<Option<AgentId>, composer::KeptDraft>,
    unsaved_typing: Option<session::UnsavedTyping>,
    pub(crate) worker: Arc<Mutex<WorkerState>>,
    pub(super) menu: Menu,
    pub status: Status,
    pub(crate) state: session_state::SessionState,
    /// The session's id as plugins write it in a scope, kept so matching a
    /// scope never formats the id.
    session_key: String,
    /// The config the root was seeded with, shown until the root answers.
    seed_config: Arc<ShownConfig>,
    pub exit_request: ExitRequest,
    pub(crate) exit_on_done: bool,
    pub(crate) queue: MessageQueue,
    pending_auth: VecDeque<AnswerKey>,
    late: late::LateAnswers,
    pub(crate) run_id: u64,
    /// The root runs already, and its next event says which run that is.
    joining: bool,
    /// The beginning of the message that streams in was missed.
    partly_seen: bool,
    /// The model the in-flight turn started on. A turn captures its provider
    /// when it starts, so a model changed part-way through applies to the next
    /// turn; this is what lets the chat's view say so instead of naming a
    /// model the running turn is not using.
    pub(crate) run_model: Option<ModelId>,
    pub(crate) run_context_window: Option<u32>,
    pub(super) zones: ZoneRegistry,
    pub(super) hits: HitRegistry,
    /// Every bar item the last frame placed, so an action can anchor to one
    /// that takes no clicks.
    pub(super) bar_items: Vec<bar::Drawn>,
    /// What the bars in the last frame were drawn from.
    pub(super) bar_drawn: Option<Arc<BarSnapshot>>,
    pending_click: Option<PendingClick>,
    scroll_drag: Option<mouse::ScrollDrag>,
    pub(super) hover: Option<ClickTarget>,
    /// Where the pointer last moved, so hover follows what is drawn under a
    /// still pointer. `None` until it moves, and after focus loss.
    pub(super) pointer: Option<Position>,
    pub(super) selection_state: Option<SelectionState>,
    middle_scroll: Option<MiddleScroll>,
    pub(super) clipboard: ClipboardState,
    pub(super) last_esc: Option<Instant>,
    /// Last user keystroke/paste; `None` until the first. Drives input deferral.
    pub(super) last_input: Option<Instant>,
    /// The input surface currently shown/focused (`None` when nothing is live).
    pub(super) active_input: Option<InputKind>,
    /// Pending input demands in arrival order; the head promotes when idle.
    pub(super) input_queue: VecDeque<InputDemand>,
    /// Bell owed by a promotion/arrival; drained by the event loop after tick.
    pub(super) pending_bell: bool,
    /// Armed by a keyboard submit (main or subagent input) to release a manual
    /// Alt+M hold; consumed by the next promotion pass.
    pub(super) submit_released: bool,
    pub(crate) pending_dirty: Dirty,

    pub(crate) trust_question: Option<TrustQuestion>,
    /// What still runs in a session that goes to the daemon after that.
    pub(crate) goes_to_daemon: Option<Vec<String>>,
    pub(crate) theme_provider: Arc<dyn ThemesProvider>,
    pub(crate) models: ModelFacts,
    /// Feeds the projection; a fixture without one reads its own journal.
    pub(crate) session_client: Option<SessionClient>,
    /// None until the session is on screen.
    kept_draft: Option<composer::KeptDraft>,
    pub(crate) image_paste_rx: Vec<flume::Receiver<Result<ImageSource, String>>>,
    /// The stored recent models while they load off the UI thread.
    stored_recents: Option<flume::Receiver<Vec<ModelId>>>,
    /// A `/trust` grant while the worker stores it.
    trust_grant: Option<flume::Receiver<Result<TrustQuestion, String>>>,
    #[cfg(test)]
    fixture: tests::Fixture,
    pub(crate) message_labels: MessageLabels,
    pub(crate) phase: Phase,
    pub(crate) shell: shell::ShellState,
    pub(crate) ui_config: UiConfig,
    pub(crate) model_policy: Arc<ModelPolicy>,
    pub(crate) lua_event_handle: LuaPort,
    tool_filter: ToolFilter,
    pub(super) keymap_reader: KeymapReader,
    pub(super) hint_reader: HintReader,
    hints: Watch<HintSnapshot>,
    pub(super) bar_reader: BarReader,
    pub(crate) bar: Watch<BarSnapshot>,
    pub(super) toast_reader: ToastReader,
    toasts: Watch<ToastSnapshot>,
    shared_toasts: SharedToasts,
    pub(crate) body_sink: Option<BodySink>,
    /// How the finished calls of the transcripts are headed.
    tool_headers: ToolHeadings,
    running: RunningCalls,
    pub(super) restoring: Arc<AtomicBool>,
    /// The first live event for a restored chat reopens it.
    observed_live_agents: HashSet<AgentId>,
    /// Stamped child outcomes outrank duplicate terminal delivery.
    stamped_subagent_outcomes: HashSet<(makima_agent::AgentId, makima_agent::TurnId)>,
}

/// What the projection keeps of a plan, read once for each state it had.
struct SavedPlan {
    agent: AgentId,
    path: PathBuf,
    seq: u64,
    entry: Option<PlanEntry>,
}

/// Many terminals paste the end of a line as a carriage return.
pub fn pasted_lines(text: &str) -> String {
    text.replace("\r\n", "\n").replace('\r', "\n")
}

impl App {
    pub(crate) fn handle_actor_event(&mut self, event: makima_agent::actor::ActorEvent) {
        let makima_agent::actor::ActorEvent::Delivery(event) = event else {
            return;
        };
        if !matches!(
            event.status,
            makima_agent::actor::DeliveryStatus::Executed { .. }
        ) {
            return;
        }
        let delivery = event.delivery;
        let source = delivery.label.as_deref().map_or_else(
            || delivery.result.outcome.agent_id().to_string(),
            str::to_owned,
        );
        let notice = crate::chat::format_child_result_notice(
            &source,
            &delivery.result.text,
            &delivery.result.output,
            Some(delivery.result.outcome.agent_id()),
        );
        self.chats[0].push(notice);
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn prepare(
        shown: Arc<ShownConfig>,
        agent_config: &AgentConfig,
        projection: Arc<SessionJournalSnapshot>,
        plan_missing: bool,
        mcp_reader: McpReader,
        keymap_reader: KeymapReader,
        hint_reader: HintReader,
        bar_reader: BarReader,
        toast_reader: ToastReader,
        ui_config: UiConfig,
        input_history_size: usize,
        lua_event_handle: LuaPort,
        model_policy: Arc<ModelPolicy>,
        theme_provider: Arc<dyn ThemesProvider>,
        command_runtime: Arc<CommandRuntime>,
    ) -> color_eyre::Result<Self> {
        tool_display::init_assistant_label(&agent_config.identity_name);
        scrollbar::set_enabled(ui_config.scrollbar);
        let mut state = SessionState::from_projection(projection, plan_missing)?;
        state.adopt(&shown);
        let mut input_box = InputBox::new(
            InputHistory::new(Vec::new(), input_history_size),
            ui_config.max_input_lines,
        );
        let (history_tx, stored_history) = flume::bounded(1);
        let (recents_tx, stored_recents) = flume::bounded(1);
        let history = lua_event_handle.input_history(input_history_size);
        let recents = lua_event_handle.recent_models();
        smol::spawn(async move {
            let entries = history.await.unwrap_or_else(|refusal| {
                tracing::warn!(error = refusal.message, "input history starts empty");
                Vec::new()
            });
            let _ = history_tx.send(InputHistory::new(entries, input_history_size));
            let recents = recents.await.unwrap_or_else(|refusal| {
                tracing::warn!(error = refusal.message, "recent models start over");
                Vec::new()
            });
            let _ = recents_tx.send(recents);
        })
        .detach();
        input_box.connect(lua_event_handle.clone(), stored_history);
        let models = ModelFacts::default();
        Ok(Self {
            chats: vec![Chat::new(
                "Main".into(),
                ui_config.clone(),
                lua_event_handle.clone(),
                Arc::clone(&theme_provider),
            )],
            active_chat: 0,
            chat_index: HashMap::new(),
            agent_chat_index: HashMap::new(),
            input_box,
            command_palette: command_runtime.palette(),
            rewind_picker: ListPicker::new().with_picker(PickerId::Rewind),
            rewind_offer: None,
            waking_agents: HashSet::new(),
            task_picker: ListPicker::new().with_picker(PickerId::Task),
            task_picker_original: None,
            background_calls: Vec::new(),
            lua_picker: LuaPicker::new(lua_event_handle.clone()),
            theme_picker: ThemePicker::new(Arc::clone(&theme_provider)),
            model_picker: ModelPicker::new(models.clone()),
            model_picker_purpose: ModelPickerPurpose::Session,
            model_picker_target: None,
            plan_approval_pending: false,
            plan_edit: None,
            login_picker: LoginPicker::new(),
            mcp_picker: McpPicker::new(mcp_reader),
            help_modal: HelpModal::new(),
            float_mgr: FloatManager::new(),
            search_modal: SearchModal::new(),
            file_picker: FilePickerModal::new(lua_event_handle.clone()),
            file_completion: FileCompletionMenu::new(lua_event_handle.clone()),
            permission_prompt: PermissionPrompt::new(),
            question: None,
            plan_form: PlanForm::new(),
            loaded_chat: None,
            plan_forms: HashMap::new(),
            saved_plan: None,
            parked_inputs: HashMap::new(),
            parked_drafts: HashMap::new(),
            unsaved_typing: None,
            worker: Arc::default(),
            menu: Menu::default(),
            status: Status::Idle,
            session_key: state.projection.id.to_string(),
            state,
            tool_filter: ToolFilter::configured(agent_config),
            seed_config: shown,
            exit_request: ExitRequest::None,
            exit_on_done: false,
            queue: MessageQueue::default(),
            pending_auth: VecDeque::new(),
            late: late::LateAnswers::default(),
            run_id: 0,
            joining: false,
            partly_seen: false,
            run_model: None,
            run_context_window: None,
            zones: ZoneRegistry::new(),
            hits: HitRegistry::default(),
            bar_items: Vec::new(),
            bar_drawn: None,
            pending_click: None,
            scroll_drag: None,
            hover: None,
            pointer: None,
            selection_state: None,
            middle_scroll: None,
            clipboard: ClipboardState::new(),
            last_esc: None,
            last_input: None,
            active_input: None,
            input_queue: VecDeque::new(),
            pending_bell: false,
            submit_released: false,
            trust_question: None,
            goes_to_daemon: None,
            theme_provider,
            models,
            session_client: None,
            kept_draft: Some(composer::KeptDraft::default()),
            image_paste_rx: vec![],
            stored_recents: Some(stored_recents),
            trust_grant: None,
            #[cfg(test)]
            fixture: tests::Fixture::new(command_runtime),
            message_labels: MessageLabels::new(lua_event_handle.clone()),
            phase: Phase::default(),
            shell: shell::ShellState::default(),
            ui_config,
            model_policy: Arc::clone(&model_policy),
            lua_event_handle,
            hints: Watch::seeded(hint_reader.load_full()),
            bar: Watch::seeded(bar_reader.load_full()),
            keymap_reader,
            hint_reader,
            bar_reader,
            toasts: Watch::seeded(toast_reader.load_full()),
            shared_toasts: SharedToasts::default(),
            toast_reader,
            body_sink: None,
            tool_headers: ToolHeadings::default(),
            running: RunningCalls::default(),
            restoring: Arc::new(AtomicBool::new(false)),
            observed_live_agents: HashSet::new(),
            stamped_subagent_outcomes: HashSet::new(),
            pending_dirty: Dirty::NO,
        })
    }

    /// What {agent} runs with, `None` for one that does not run now.
    pub(crate) fn agent_config(&self, agent: AgentId) -> Option<Arc<ShownConfig>> {
        self.queue.session()?.config(agent)
    }

    pub(crate) fn focused_config(&self) -> Option<Arc<ShownConfig>> {
        self.agent_config(self.selected_agent_id()?)
    }

    /// The request settings the visible chat is rendered with, resolved from
    /// exactly one source so a frame cannot show one source's thinking next to
    /// another's fast flag.
    pub(crate) fn displayed_config(&self, chat_index: usize) -> ConfigSource {
        if let Some(config) = self.focused_config() {
            ConfigSource::Actor(config)
        } else if chat_index == 0 {
            ConfigSource::Actor(self.root_config())
        } else {
            ConfigSource::Chat(self.chats[chat_index].opts.unwrap_or_default())
        }
    }

    pub(crate) fn seed_mode(&self) -> AgentMode {
        self.seed_config.mode.clone()
    }

    /// The root's committed config, or the seed before the root is bound.
    pub(crate) fn root_config(&self) -> Arc<ShownConfig> {
        self.chats
            .first()
            .and_then(|main| self.agent_config(main.agent_id?))
            .unwrap_or_else(|| Arc::clone(&self.seed_config))
    }

    pub(super) fn focused_model(&self) -> ModelId {
        self.focused_config()
            .map(|config| config.model.id.clone())
            .unwrap_or_else(|| {
                self.chats[self.active_chat]
                    .model_id
                    .clone()
                    .unwrap_or_else(|| self.root_config().model.id.clone())
            })
    }

    /// A dormant subagent has no live config, so the model list
    /// describes what it wakes with.
    pub(super) fn focused_supports_vision(&self) -> bool {
        match self.focused_config() {
            Some(config) => config.model.vision,
            None if self.is_main_chat() => self.root_config().model.vision,
            None => self
                .models
                .find(&self.focused_model())
                .is_some_and(|model| model.vision),
        }
    }

    pub(super) fn focused_mode(&self) -> Mode {
        match self.focused_config() {
            Some(config) => Mode::from(&config.mode),
            None if self.is_main_chat() => self.root_mode(),
            None => Mode::Build,
        }
    }

    pub(crate) fn root_mode(&self) -> Mode {
        Mode::from(&self.root_config().mode)
    }

    pub(crate) fn focused_cwd(&self) -> PathBuf {
        self.focused_config()
            .map(|config| config.cwd.clone())
            .unwrap_or_else(|| PathBuf::from(self.state.projection.cwd()))
    }

    pub(crate) fn selected_agent_id(&self) -> Option<makima_agent::AgentId> {
        self.chats
            .get(self.active_chat)
            .and_then(|chat| chat.agent_id)
    }

    /// What the selected agent runs as, unless it does not run.
    pub(crate) fn selected_activation(&self) -> Option<AgentIncarnation> {
        let input = self.focused_input()?;
        (input.lifecycle == AgentLifecycle::Live)
            .then_some(activation(input.agent, input.incarnation?))
    }

    pub(crate) fn main_chat(&mut self) -> &mut Chat {
        &mut self.chats[0]
    }

    pub(crate) fn is_main_chat(&self) -> bool {
        self.active_chat == 0
    }

    pub(super) fn focused_streaming(&self) -> bool {
        self.chat_streaming(self.active_chat)
    }

    /// A queued prompt counts too: it was sent, and runs any moment.
    fn focused_can_cancel(&self) -> bool {
        self.focused_streaming()
            || self.focused_input().is_some_and(|input| {
                input.status != TurnStatus::Idle || input.held || !input.queue.is_empty()
            })
    }

    /// How the focused agent stands towards new input.
    fn focused_input(&self) -> Option<Arc<InputState>> {
        self.queue.input(self.selected_agent_id()?)
    }

    /// How {agent} stands. A fixture without a session has no say.
    fn agent_input(&self, agent: AgentId) -> Option<Arc<InputState>> {
        let client = self.session_client.as_ref();
        #[cfg(test)]
        let client = client.or(self.fixture.input.as_ref());
        client?.input(agent)
    }

    fn status_for_chat(&self, chat_idx: usize) -> &Status {
        if chat_idx == 0 {
            &self.status
        } else if self
            .chats
            .get(chat_idx)
            .is_some_and(|chat| !chat.is_finished())
        {
            &SUBAGENT_STREAMING_STATUS
        } else {
            &SUBAGENT_IDLE_STATUS
        }
    }

    pub(super) fn focused_plan_path(&self) -> Option<PathBuf> {
        if self.is_main_chat() {
            self.state.plan.path().map(Path::to_path_buf)
        } else {
            self.focused_config()
                .and_then(|config| config.mode.plan_path().map(Path::to_path_buf))
        }
    }

    /// Has the worker change {agent}'s plan at {path}. One that is busy may
    /// still refuse, which the user is told then.
    fn change_plan(
        &mut self,
        agent: Option<AgentId>,
        path: &Path,
        change: PlanChange,
    ) -> Result<(), String> {
        let (Some(session), Some(agent)) = (self.queue.session(), agent) else {
            return Ok(());
        };
        match session.change_plan(agent, path, change) {
            Err(Unanswered::Refused(error)) => Err(error),
            answer => {
                self.once_answered(answer, |app, changed| {
                    if let Err(error) = changed {
                        app.notify(Notice::error(error));
                    }
                });
                Ok(())
            }
        }
    }

    /// The journal the plans of this session are in. A fixture's root keeps
    /// one of its own.
    fn plan_projection(&self) -> Arc<SessionJournalSnapshot> {
        #[cfg(test)]
        if self.session_client.is_none()
            && let Some(session) = self.queue.session()
        {
            return session.projection().unwrap();
        }
        self.session_projection()
    }

    /// Runs on every turn of the event loop, so it reads the projection only
    /// when the state in it or the plan is another one.
    fn saved_plan(&mut self, agent: AgentId, path: &Path) -> Option<&PlanEntry> {
        let changed = self.refresh_session_projection();
        self.pending_dirty |= Dirty::from(changed);
        let projection = self.plan_projection();
        let seq = projection.seq;
        let saved = self
            .saved_plan
            .take_if(|saved| saved.agent == agent && saved.path == path && saved.seq == seq)
            .unwrap_or_else(|| SavedPlan {
                agent,
                path: path.to_path_buf(),
                seq,
                entry: plan_state::saved_plan(&projection, agent, path),
            });
        self.saved_plan.insert(saved).entry.as_ref()
    }

    pub(crate) fn stage_plan_selection(&mut self, selection: ModelSelectionPatch) {
        self.stage_plan(selection, false);
    }

    /// Stages {selection} for the implementation; {model_picked} marks that
    /// the user picked its model, also when it names none.
    fn stage_plan(&mut self, selection: ModelSelectionPatch, model_picked: bool) {
        let change = PlanChange::Staged {
            selection: selection.clone(),
            model_picked,
        };
        if let Some(path) = self.focused_plan_path()
            && let Err(error) = self.change_plan(self.selected_agent_id(), &path, change)
        {
            self.notify(Notice::error(error));
            return;
        }
        if model_picked {
            self.plan_form.pick_implementation_selection(selection);
        } else {
            self.plan_form.set_implementation_selection(selection);
        }
    }

    /// Brings up the plan form and the input of the chat in front, and keeps
    /// those of the chat that was there.
    fn sync_loaded_chat(&mut self) {
        let chat = if self.is_main_chat() {
            None
        } else {
            self.selected_agent_id()
        };
        if chat == self.loaded_chat {
            return;
        }
        if self.model_picker_purpose == ModelPickerPurpose::PlanImplementation {
            self.close_model_picker();
        }
        let (form, pending) = self
            .plan_forms
            .remove(&chat)
            .unwrap_or_else(|| (PlanForm::new(), false));
        let previous = mem::replace(&mut self.plan_form, form);
        let previous_pending = mem::replace(&mut self.plan_approval_pending, pending);
        self.plan_forms
            .insert(self.loaded_chat, (previous, previous_pending));
        self.swap_input(chat);
    }

    /// Brings the focused plan form forward, and retires its staging once
    /// the focused agent's plan is gone or replaced.
    pub(crate) fn sync_focused_plan_form(&mut self) {
        self.sync_loaded_chat();
        let path = if self.is_main_chat() {
            self.focused_plan_path()
        } else if let Some(config) = self.focused_config() {
            config.mode.plan_path().map(Path::to_path_buf)
        } else {
            return;
        };
        self.sync_plan_form_path(self.loaded_chat, path.as_deref());
        if let (Some(agent), Some(path)) = (self.selected_agent_id(), path.as_deref())
            && let Some(entry) = self.saved_plan(agent, path)
        {
            let (written, model_picked) = (entry.written, entry.model_picked);
            let staged = entry.staged_model.clone().unwrap_or_default();
            if self.plan_form.implementation_selection() != &staged
                || self.plan_form.model_picked() != model_picked
            {
                if model_picked {
                    self.plan_form.pick_implementation_selection(staged);
                } else {
                    self.plan_form.set_implementation_selection(staged);
                }
            }
            self.plan_form.restore_ready(written);
        }
        if path.is_none() && self.plan_picker_edits(self.loaded_chat) {
            self.close_model_picker();
            self.pending_dirty |= Dirty::YES;
        }
    }

    /// Retires the staging of saved child plan forms whose plans are gone.
    pub(crate) fn sync_child_plan_paths(&mut self) {
        let targets = self
            .plan_forms
            .keys()
            .copied()
            .flatten()
            .chain(self.loaded_chat)
            .collect::<Vec<_>>();
        for target in targets {
            let config = self.agent_config(target);
            let path = config.as_ref().and_then(|config| config.plan_path());
            self.sync_plan_form_path(Some(target), path);
        }
    }

    /// A form staged for one plan never carries over to the next, and a
    /// picker editing it closes with it.
    pub(super) fn sync_plan_form_path(&mut self, key: Option<AgentId>, path: Option<&Path>) {
        let Some((form, pending)) = self.plan_form_entry(key) else {
            return;
        };
        if !form.sync_plan_path(path) {
            return;
        }
        *pending = false;
        if self.plan_picker_edits(key) {
            self.close_model_picker();
        }
        self.pending_dirty |= Dirty::YES;
    }

    /// The plan form for `key` (`None` is the root) and its approval-pending
    /// flag, whether it is the focused form or a saved one.
    pub(super) fn plan_form_entry(
        &mut self,
        key: Option<AgentId>,
    ) -> Option<(&mut PlanForm, &mut bool)> {
        if self.loaded_chat == key {
            Some((&mut self.plan_form, &mut self.plan_approval_pending))
        } else {
            self.plan_forms
                .get_mut(&key)
                .map(|(form, pending)| (form, pending))
        }
    }

    pub(super) fn plan_picker_edits(&self, key: Option<AgentId>) -> bool {
        self.model_picker_purpose == ModelPickerPurpose::PlanImplementation
            && self.loaded_chat == key
    }

    fn plan_form_active(&self) -> bool {
        self.focused_plan_path().is_some() && self.plan_form.is_visible()
    }

    /// Puts `model` first in the picker now and has the worker store it.
    pub(crate) fn record_recent_model(&mut self, model: &ModelId) {
        let recents = iter::once(model.clone())
            .chain(self.model_picker.recents().iter().cloned())
            .collect();
        self.set_recents(recents);
        let model = model.clone();
        self.lua_event_handle
            .save_state(StateSetParams::PushRecentModel { model }, RECENT_NOT_SAVED);
    }

    /// Shows `recents`, newest first, without repeats or models the policy
    /// forbids.
    fn set_recents(&mut self, recents: Vec<ModelId>) {
        let mut seen = HashSet::new();
        let recents = recents
            .into_iter()
            .filter(|model| self.model_policy.allows(model) && seen.insert(model.clone()))
            .take(makima_storage::model::MAX_RECENTS)
            .collect();
        self.model_picker.set_recents(recents);
        self.command_palette.refresh_model_arguments();
    }

    /// Applies the input history and recent models once they load off the
    /// UI thread. Models recorded meanwhile stay first. Neither is on screen
    /// until the user opens it, and an open model picker or `/model` popup
    /// repaints itself.
    fn poll_stored_state(&mut self) {
        self.input_box.poll_history();
        if let Some(stored) = self
            .stored_recents
            .as_ref()
            .and_then(|stored| stored.try_recv().ok())
        {
            self.adopt_recents(stored);
        }
    }

    fn adopt_recents(&mut self, stored: Vec<ModelId>) {
        self.stored_recents = None;
        let recents = self
            .model_picker
            .recents()
            .iter()
            .cloned()
            .chain(stored)
            .collect();
        self.set_recents(recents);
    }

    /// Hands {notice} about this session to `makima.notify`. Some failures
    /// surface nowhere else and a notice is gone within seconds, so it is
    /// mirrored to the log as well.
    pub(crate) fn notify(&mut self, notice: Notice) {
        tracing::info!(notice = %notice.text, level = notice.level.as_str(), "host notice");
        #[cfg(test)]
        self.fixture.notices.push(notice.clone());
        // Nobody draws a toast now, and the row of a hint would stay.
        if matches!(self.phase, Phase::WorkerLost { .. }) {
            if notice.level != NoticeLevel::Info {
                say_in(&mut self.chats[self.active_chat], &notice.text);
                self.pending_dirty |= Dirty::YES;
            }
            return;
        }
        self.lua_event_handle.notify(
            self.state.projection.id.to_string(),
            notice.into_host(self.ui_config.flash_duration_ms),
        );
    }

    pub(super) fn copy(&mut self, text: &str) {
        match self.clipboard.copy_text(text) {
            Ok(CopyResult::Noop) => {}
            Ok(CopyResult::Copied) => self.notify(Notice::info(FLASH_COPIED)),
            Err(error) => self.notify(Notice::error(format!("Copy failed: {error}"))),
        }
    }

    /// The root agent's run error stays until that agent runs again, so it
    /// is keyed to the agent and never expires on its own.
    fn notify_run_error(&mut self, message: String, turn: Option<makima_agent::TurnId>) {
        let root = self.chats[0].agent_id;
        self.notify(
            Notice::error(message)
                .key(RUN_ERROR_KEY)
                .agent(root)
                .turn(turn)
                .sticky(),
        );
    }

    pub(crate) fn fire_session_autocmd(&self, event: &str, mut data: serde_json::Value) {
        if let Some(map) = data.as_object_mut() {
            map.insert(
                "session_id".into(),
                serde_json::Value::String(self.session_projection().id.to_string()),
            );
        }
        self.lua_event_handle.fire_autocmd(event, data);
    }

    pub(crate) fn attention(&self) -> Option<Notification> {
        if self.permission_active() {
            let tool = self
                .permission_prompt
                .tool()
                .filter(|t| !matches!(t, ToolKey::Wildcard))
                .and_then(|t| normalize_preview(&t.to_string()));
            return Some(Notification::PermissionRequested { tool });
        }
        if !self.pending_auth.is_empty() {
            return Some(Notification::AuthenticationRequired);
        }
        if self.status != Status::Streaming && self.plan_form_active() {
            return Some(Notification::PlanReady);
        }
        (self.question_active() || self.question_waits()).then_some(Notification::QuestionRequested)
    }

    pub fn tick_error_expiry(&mut self) -> Dirty {
        if !self.status.is_error_expired() {
            return Dirty::NO;
        }
        self.status = Status::Idle;
        Dirty::YES
    }

    pub fn poll_login_picker(&mut self) -> (Dirty, Vec<Action>) {
        let (dirty, action) = self.login_picker.poll();
        let actions = action.map_or_else(Vec::new, |action| self.login_picker_actions(action));
        (dirty, actions)
    }

    fn login_picker_actions(&self, action: LoginPickerAction) -> Vec<Action> {
        match action {
            LoginPickerAction::Consumed | LoginPickerAction::Close => vec![],
            LoginPickerAction::Authenticated { model } => {
                vec![Action::ChangeModel(model), Action::RefreshModels]
            }
            LoginPickerAction::Configured { slug } => {
                vec![Action::RefreshProvider { slug }, Action::RefreshModels]
            }
        }
    }

    fn active_chat(&mut self) -> &mut Chat {
        &mut self.chats[self.active_chat]
    }

    pub(crate) fn win_view(&self) -> WinView {
        self.chats[self.active_chat].win_view()
    }

    pub(crate) fn set_scroll_top(&mut self, top: u32) {
        self.active_chat().set_scroll_top(top);
    }

    fn clear_selection_unless_pending_copy(&mut self) {
        if !self
            .selection_state
            .as_ref()
            .is_some_and(|s| s.is_pending_copy())
        {
            self.selection_state = None;
        }
    }

    pub(crate) fn sync_focused_queue(&mut self) {
        self.sync_focused_plan_form();
        let id = self.selected_agent_id();
        self.queue.select(id, !self.is_main_chat());
    }

    pub fn update(&mut self, msg: Msg) -> Vec<Action> {
        self.sync_focused_queue();
        match &msg {
            Msg::Key(key) if key.kind == CrosstermKeyEventKind::Release => return vec![],
            Msg::Key(key) => {
                let active = self.middle_scroll.is_some();
                let dirty = self.cancel_middle_scroll();
                self.pending_dirty |= dirty;
                if active && key.code == KeyCode::Esc {
                    return vec![];
                }
            }
            Msg::Paste(_) | Msg::Scroll { .. } => {
                let dirty = self.cancel_middle_scroll();
                self.pending_dirty |= dirty;
            }
            _ => {}
        }
        let actions = match msg {
            Msg::Key(key) => {
                self.last_input = Some(Instant::now());
                self.handle_key(key)
            }
            Msg::Paste(text) => {
                self.last_input = Some(Instant::now());
                self.route_paste(&pasted_lines(&text));
                vec![]
            }
            Msg::Mouse(event) => {
                let (dirty, actions) = self.handle_mouse(event);
                self.pending_dirty |= dirty;
                actions
            }
            Msg::Scroll { column, row, delta } => {
                self.handle_scroll(column, row, delta);
                vec![]
            }
            Msg::Agent(envelope) => self.handle_agent_event(*envelope),
            Msg::Ask(news) => {
                self.handle_ask(news);
                vec![]
            }
        };
        self.sync_loaded_chat();
        // A modal-closing key or an answered permission yields the next demand
        // immediately, rather than waiting for the next 100ms tick.
        let dirty = self.promote_deferred_if_ready();
        self.pending_dirty |= dirty;
        if self.has_modal_overlay() || self.permission_active() {
            self.menu.close();
        }
        let dirty = self.validate_middle_scroll();
        self.pending_dirty |= dirty;
        let dirty = self.validate_scroll_drag();
        self.pending_dirty |= dirty;
        actions
    }

    fn answer(&self, ask: AnswerKey, answer: AskAnswer) {
        if let Some(session) = self.queue.session() {
            session.answer(ask, answer);
        }
    }

    /// Whether the agent in front has to be woken before it takes anything.
    fn waits_to_wake(&self) -> bool {
        self.focused_input()
            .is_some_and(|input| input.lifecycle == AgentLifecycle::Dormant)
    }

    /// Whether the chat in front waits for its agent to wake.
    pub(crate) fn input_wake_pending(&self) -> bool {
        self.selected_agent_id()
            .is_some_and(|id| self.waking_agents.contains(&id))
    }

    fn active_subagent_closed(&self) -> bool {
        !self.is_main_chat()
            && self
                .selected_agent_id()
                .is_none_or(|id| self.agent_closed(id))
    }

    fn agent_closed(&self, id: AgentId) -> bool {
        if let Some(input) = self.agent_input(id) {
            return input.lifecycle.is_over();
        }
        self.state
            .projection
            .agent_record(id)
            .is_some_and(|record| record.lifecycle != StoredAgentLifecycle::Open)
    }

    pub(super) fn scroll_content_len(&self, owner: ScrollOwner) -> Option<u32> {
        match owner {
            ScrollOwner::Messages => Some(self.chats[self.resolve_render_chat()].content_len()),
            ScrollOwner::Input => Some(self.input_box.content_len()),
            ScrollOwner::Picker(picker) => self.picker(picker).content_len(),
            ScrollOwner::Help => self
                .help_modal
                .is_open()
                .then(|| self.help_modal.content_len()),
            ScrollOwner::Float(id) => self.float_mgr.content_len(id),
            ScrollOwner::Question => self
                .question
                .as_ref()
                .map(|question| question.form.content_len()),
        }
    }

    pub(super) fn scroll_line(&self, owner: ScrollOwner) -> u32 {
        match owner {
            ScrollOwner::Messages => self.chats[self.resolve_render_chat()].scroll_top(),
            ScrollOwner::Input => self.input_box.scroll_y(),
            ScrollOwner::Picker(picker) => self.picker(picker).scroll_line().unwrap_or(0),
            ScrollOwner::Help => self.help_modal.scroll_line(),
            ScrollOwner::Float(id) => self.float_mgr.scroll_line(id).unwrap_or(0),
            ScrollOwner::Question => self
                .question
                .as_ref()
                .map_or(0, |question| question.form.scroll_line()),
        }
    }

    pub(super) fn scroll_owner_to(&mut self, owner: ScrollOwner, line: u32) {
        let chat = self.resolve_render_chat();
        match owner {
            ScrollOwner::Messages => self.chats[chat].scroll_to_line(line),
            ScrollOwner::Input => self.input_box.scroll_to_line(line),
            ScrollOwner::Picker(picker) => self.picker_mut(picker).scroll_to_line(line),
            ScrollOwner::Help => self.help_modal.scroll_to_line(line),
            ScrollOwner::Float(id) => self.float_mgr.scroll_to_line(id, line),
            ScrollOwner::Question => {
                if let Some(question) = &mut self.question {
                    question.form.scroll_to_line(line);
                }
            }
        }
    }

    fn answer_permission(&mut self, answer: PermissionAnswer) {
        if let Some(ask) = self.permission_prompt.answer_key() {
            self.answer(ask, AskAnswer::Permission(answer));
        }
        self.permission_prompt.close();
    }

    fn act_on_question(&mut self, act: impl FnOnce(&mut QuestionForm) -> QuestionAction) {
        let answer = self
            .question
            .as_mut()
            .and_then(|question| act(&mut question.form).into_answer());
        if let Some(answer) = answer
            && let Some(question) = self.question.take()
        {
            self.active_input = None;
            self.answer(question.ask, AskAnswer::Answers(answer));
        }
    }

    pub(super) fn dispatch_click(&mut self, target: ClickTarget, pos: Position) -> Vec<Action> {
        match target {
            ClickTarget::DeferInput => {
                self.toggle_defer_input();
                vec![]
            }
            ClickTarget::KeyHint(key) => match self.hits.surface_at(pos) {
                Some(Surface::Picker(picker)) => self.handle_picker_key(picker, key),
                Some(Surface::Plan) => self.handle_key(key),
                _ => vec![],
            },
            ClickTarget::PickerInput(picker) => {
                self.picker_mut(picker).click_input(pos);
                vec![]
            }
            ClickTarget::ToastClose(id) => {
                self.toast_event(id, ToastEvent::Dismissed);
                vec![]
            }
            ClickTarget::BarItem(handle) => {
                self.lua_event_handle.click_region(handle, None);
                vec![]
            }
            ClickTarget::BarSpan { handle, .. } => {
                if let Some(id) = self.bar_span_id(target) {
                    self.lua_event_handle
                        .click_region(handle, Some(id.to_owned()));
                }
                vec![]
            }
            ClickTarget::WindowFooter { id, index } => {
                self.float_mgr.click_footer(id, index);
                vec![]
            }
            ClickTarget::WindowContent(id) | ClickTarget::WindowChrome(id) => {
                self.float_mgr.click_at(id, pos);
                vec![]
            }
            ClickTarget::PermissionHint { row, cell } => {
                if let Some(answer) = self.permission_prompt.click_hint(row, cell) {
                    self.answer_permission(answer);
                }
                vec![]
            }
            ClickTarget::PermissionGuidance => {
                self.permission_prompt.click_guidance(pos);
                vec![]
            }
            ClickTarget::Question => {
                self.act_on_question(|form| form.click(pos));
                vec![]
            }
            ClickTarget::CompletionRow { grid, index } => {
                let selected = match grid {
                    CompletionGrid::PaletteCommands => self.command_palette.select_command(index),
                    CompletionGrid::PaletteArguments => self.command_palette.select_argument(index),
                    CompletionGrid::PaletteGrid => self.command_palette.select_grid(index),
                    CompletionGrid::FileCompletion => self.file_completion.select_grid(index),
                };
                if selected {
                    self.handle_key(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE))
                } else {
                    vec![]
                }
            }
            ClickTarget::PlanRow(row) => {
                if !self.plan_approval_pending && self.plan_form.select_row(row as usize) {
                    self.handle_key(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE))
                } else {
                    vec![]
                }
            }
            ClickTarget::QueueRow(index) => {
                if self.queue.focus() == Some(index) {
                    self.handle_key(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE))
                } else {
                    self.queue.set_focus_at(index);
                    vec![]
                }
            }
            ClickTarget::PickerRow { picker, index } => {
                if self.picker_mut(picker).select(index) {
                    self.handle_picker_key(
                        picker,
                        KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE),
                    )
                } else {
                    vec![]
                }
            }
            ClickTarget::MenuRow(index) => {
                let action = self.menu.click_row(index as usize);
                if let Some(action) = action {
                    self.menu.close();
                    self.apply_menu_action(action)
                } else {
                    vec![]
                }
            }
            _ => vec![],
        }
    }

    fn handle_picker_key(&mut self, picker: PickerId, key: KeyEvent) -> Vec<Action> {
        match picker {
            PickerId::Rewind => self.handle_rewind_key(key),
            PickerId::Lua => match self.lua_picker.handle_key(key) {
                LuaPickerAction::Confirming(msg) => {
                    self.notify(Notice::info(msg));
                    vec![]
                }
                LuaPickerAction::Consumed
                | LuaPickerAction::Choice(..)
                | LuaPickerAction::Delete(..)
                | LuaPickerAction::Close => vec![],
            },
            PickerId::Search => {
                match self.search_modal.handle_key(key) {
                    SearchAction::Consumed => self.refresh_search_matches(),
                    SearchAction::Navigate => {
                        sync_search_highlight(
                            &self.search_modal,
                            &mut self.chats[self.active_chat],
                        );
                    }
                    SearchAction::Select(row) => {
                        let chat = &mut self.chats[self.active_chat];
                        chat.scroll_to_row(&row);
                        chat.set_highlight_row(None);
                        self.search_modal.close();
                    }
                    SearchAction::Close(place) => {
                        let chat = &mut self.chats[self.active_chat];
                        chat.set_highlight_row(None);
                        if let Some(place) = place {
                            chat.return_to(place);
                        }
                        self.search_modal.close();
                    }
                }
                vec![]
            }
            PickerId::File => {
                let action = self.file_picker.handle_key(key);
                let dirty = self.finish_file_picker(action);
                self.pending_dirty |= dirty;
                vec![]
            }
            PickerId::Task => {
                if key::TASKS.matches(key) {
                    self.task_picker.close();
                    return vec![];
                }
                match self.task_picker.handle_key(key) {
                    PickerAction::Consumed
                    | PickerAction::Toggle(..)
                    | PickerAction::Delete(..) => {
                        vec![]
                    }
                    PickerAction::Select(entry) => {
                        self.task_picker_original = None;
                        match &entry.identity {
                            TaskIdentity::Background(id) => {
                                self.active_chat = entry.chat_index;
                                let status = self
                                    .background_calls
                                    .iter()
                                    .find(|call| &call.id == id)
                                    .map_or("running", |call| match call.finished {
                                        None => "running",
                                        Some(true) => "failed",
                                        Some(false) => "finished",
                                    });
                                self.notify(Notice::info(format!(
                                    "Background task {id}: {status}"
                                )));
                            }
                            _ => self.active_chat = entry.chat_index,
                        }
                        vec![]
                    }
                    PickerAction::Close => {
                        self.active_chat = self.task_picker_original.take().unwrap_or(0);
                        vec![]
                    }
                }
            }
            PickerId::Theme => match self.theme_picker.handle_key(key) {
                ThemePickerAction::Consumed => vec![],
                ThemePickerAction::Closed => vec![],
            },
            PickerId::Model => self.handle_model_picker_key(key),
            PickerId::Login => {
                let action = self.login_picker.handle_key(key);
                self.login_picker_actions(action)
            }
            PickerId::Mcp => match self.mcp_picker.handle_key(key) {
                McpPickerAction::Consumed => vec![],
                McpPickerAction::Toggle {
                    server_name,
                    enabled,
                } => {
                    vec![Action::ToggleMcp(server_name, enabled)]
                }
                McpPickerAction::Close => vec![],
            },
        }
    }

    fn apply_menu_action(&mut self, action: MenuAction) -> Vec<Action> {
        match action {
            MenuAction::Permission(enabled) => vec![Action::SetYolo(Some(enabled))],
            MenuAction::Mode(key) => vec![Action::ChangeMode(key)],
            MenuAction::Thinking(thinking) => {
                vec![Action::SelectModel {
                    selection: ModelSelectionPatch {
                        settings: ModelSettingsPatch {
                            thinking: Some(thinking),
                            fast: None,
                        },
                        ..ModelSelectionPatch::default()
                    },
                    model_picked: false,
                }]
            }
        }
    }

    fn toggle_permission_menu(&mut self, anchor: Option<Rect>) {
        if self.menu.kind() == Some(MenuKind::Permission) {
            self.menu.close();
            return;
        }
        self.menu.open_permission(anchor, self.is_yolo());
    }

    fn toggle_mode_menu(&mut self, anchor: Option<Rect>) {
        if self.menu.kind() == Some(MenuKind::Mode) {
            self.menu.close();
            return;
        }
        let list = self.lua_event_handle.modes();
        let current = self.focused_mode();
        let current = current.info(&list).map(|mode| mode.id.as_str());
        let mut modes: Vec<_> = list.modes.iter().collect();
        modes.sort_by_key(|mode| {
            let rank = match Mode::from_key(&mode.id) {
                Mode::Build => 0,
                Mode::Plan => 1,
                Mode::Custom(_) => 2,
            };
            (rank, &mode.label)
        });
        let items = modes
            .into_iter()
            .map(|mode| MenuItem {
                current: current == Some(mode.id.as_str()),
                label: mode.label.clone(),
                action: MenuAction::Mode(mode.id.clone()),
            })
            .collect();
        self.menu.open(MenuKind::Mode, anchor, items);
    }

    fn toggle_thinking_menu(&mut self, anchor: Option<Rect>) {
        if self.menu.kind() == Some(MenuKind::Thinking) {
            self.menu.close();
            return;
        }
        let config = self.displayed_config(self.active_chat);
        let held = config.options().thinking;
        let items = ThinkingRow::choices(config.thinking_levels(), held)
            .into_iter()
            .map(|(setting, label)| MenuItem {
                label,
                current: setting == held,
                action: MenuAction::Thinking(setting),
            })
            .collect();
        self.menu.open(MenuKind::Thinking, anchor, items);
    }

    fn scroll_surface(&mut self, surface: Surface, delta: i32) {
        match surface {
            Surface::Picker(picker) => self.picker_mut(picker).scroll(delta),
            Surface::Help => self.help_modal.scroll(delta),
            Surface::Permission => self.permission_prompt.scroll(delta),
            Surface::Float(id) => self.float_mgr.scroll_window(id, delta),
            Surface::Question => {
                if let Some(question) = &mut self.question {
                    question.form.scroll(delta);
                }
            }
            _ => {}
        }
    }

    fn scroll_at(&mut self, column: u16, row: u16, delta: i32) -> Option<SelectionZone> {
        let pos = Position::new(column, row);
        if let Some(surface) = self.hits.scroll_surface_at(pos) {
            self.scroll_surface(surface, delta);
            return None;
        }
        let zone = [SelectionZone::Input, SelectionZone::Messages]
            .into_iter()
            .find(|&zone| {
                self.zones
                    .find(zone)
                    .is_some_and(|entry| entry.area.contains(pos))
            })?;
        self.scroll_zone(zone, delta);
        Some(zone)
    }

    fn track_background_call(
        &mut self,
        chat_index: usize,
        id: &str,
        tool: &std::sync::Arc<str>,
        summary: &str,
    ) {
        if let Some(call) = self.background_calls.iter_mut().find(|call| call.id == id) {
            call.chat_index = chat_index;
            call.tool = tool.to_string();
            call.summary = summary.to_owned();
            call.finished = None;
            return;
        }
        self.background_calls.push(BackgroundCallView {
            id: id.to_owned(),
            chat_index,
            tool: tool.to_string(),
            summary: summary.to_owned(),
            started_at: SystemTime::now(),
            finished: None,
        });
    }

    fn settle_background_call(&mut self, chat_idx: usize, done: &ToolDoneEvent) {
        let id = &done.call.id;
        if self.background_calls.iter().all(|call| call.id != *id) {
            self.track_background_call(chat_idx, id, &done.tool, "");
        }
        if let Some(call) = self.background_calls.iter_mut().find(|call| call.id == *id) {
            call.finished = Some(done.is_error);
        }
        self.sync_task_picker();
    }

    fn task_entries(&self) -> Vec<TaskEntry> {
        let mut entries: Vec<TaskEntry> = self
            .chats
            .iter()
            .enumerate()
            .map(|(chat_index, chat)| TaskEntry {
                name: chat.name.clone(),
                finished: (chat_index > 0).then_some(chat.is_finished()),
                chat_index,
                identity: if chat_index == 0 {
                    TaskIdentity::Main
                } else if let Some(agent_id) = chat.agent_id {
                    TaskIdentity::Agent(agent_id)
                } else if let Some(subagent_id) = &chat.subagent_id {
                    TaskIdentity::Restored(subagent_id.clone())
                } else {
                    TaskIdentity::Unidentified(chat_index)
                },
                parent_chat_index: chat.parent_agent_id.and_then(|parent_id| {
                    self.chats
                        .iter()
                        .position(|parent| parent.agent_id == Some(parent_id))
                }),
                depth: 0,
                snippet: if chat_index == 0 {
                    String::new()
                } else {
                    truncate_snippet(chat.last_message_text())
                },
                context: if chat_index > 0 && chat.context_size > 0 {
                    format_tokens(chat.context_size)
                } else {
                    String::new()
                },
                started_at: (chat_index > 0).then_some(chat.started_at()).flatten(),
            })
            .collect();
        entries[1..].sort_by(|a, b| {
            a.is_finished()
                .cmp(&b.is_finished())
                .then_with(|| b.started_at.cmp(&a.started_at))
        });
        entries.extend(self.background_calls.iter().map(|call| {
            TaskEntry {
                name: call
                    .summary
                    .lines()
                    .next()
                    .filter(|line| !line.is_empty())
                    .map_or_else(|| call.tool.clone(), str::to_owned),
                finished: Some(call.finished.is_some()),
                chat_index: call.chat_index,
                identity: TaskIdentity::Background(call.id.clone()),
                parent_chat_index: Some(call.chat_index),
                depth: 0,
                snippet: String::new(),
                context: match call.finished {
                    Some(true) => "failed".into(),
                    _ => String::new(),
                },
                started_at: Some(call.started_at),
            }
        }));
        Self::order_task_hierarchy(entries)
    }

    fn order_task_hierarchy(mut entries: Vec<TaskEntry>) -> Vec<TaskEntry> {
        fn append_subtree(
            mut entry: TaskEntry,
            depth: usize,
            remaining: &mut Vec<TaskEntry>,
            ordered: &mut Vec<TaskEntry>,
        ) {
            entry.depth = depth;
            let parent = entry.chat_index;
            let leaf = matches!(entry.identity, TaskIdentity::Background(_));
            ordered.push(entry);
            if leaf {
                return;
            }
            while let Some(index) = remaining
                .iter()
                .position(|entry| entry.parent_chat_index == Some(parent))
            {
                let child = remaining.remove(index);
                append_subtree(child, depth + 1, remaining, ordered);
            }
        }

        let mut ordered = Vec::with_capacity(entries.len());
        while !entries.is_empty() {
            let index = entries
                .iter()
                .position(|entry| entry.parent_chat_index.is_none())
                .unwrap_or(0);
            let root = entries.remove(index);
            append_subtree(root, 0, &mut entries, &mut ordered);
        }
        ordered
    }

    fn open_tasks(&mut self) {
        self.task_picker_original = Some(self.active_chat);
        self.task_picker.open(self.task_entries(), " Tasks ");
        self.task_picker
            .select_item_by(|entry| entry.chat_index == self.active_chat);
    }

    fn sync_task_picker(&mut self) {
        if !self.task_picker.is_open() {
            return;
        }
        let selected = self
            .task_picker
            .selected_item()
            .map(|entry| entry.identity.clone());
        let previous = self
            .task_picker
            .items()
            .unwrap_or_default()
            .iter()
            .map(|entry| entry.identity.clone())
            .collect::<Vec<_>>();
        self.task_picker.replace_items_preserving_order(
            Self::reconcile_task_entries(&previous, self.task_entries()),
            |previous, current| previous.identity == current.identity,
        );
        if let Some(identity) = selected {
            self.task_picker
                .select_item_by(|entry| entry.identity == identity);
        }
    }

    fn reconcile_task_entries(
        previous: &[TaskIdentity],
        mut current: Vec<TaskEntry>,
    ) -> Vec<TaskEntry> {
        let mut ordered = Vec::with_capacity(current.len());
        for identity in previous {
            if let Some(index) = current.iter().position(|entry| &entry.identity == identity) {
                ordered.push(current.remove(index));
            }
        }
        ordered.extend(current);
        Self::order_task_hierarchy(ordered)
    }

    fn sync_command_arguments(&mut self, input: &str, cursor: usize) {
        self.command_palette
            .set_agent(self.focused_input().map(|input| input.agent));
        if self
            .command_palette
            .sync_arguments(input, cursor, self.focused_mode().id_key())
        {
            self.command_palette.finish_theme_preview(false);
        }
    }

    fn close_command_palette(&mut self) {
        if self.command_palette.has_accepted_argument() {
            self.command_palette.finish_theme_preview(false);
        }
        self.command_palette.close();
    }

    fn handle_ctrl(&mut self, key: KeyEvent) -> Option<Vec<Action>> {
        if !is_ctrl(&key) {
            return None;
        }
        if key::QUIT.matches(key) {
            self.close_command_palette();
            self.sync_file_completion();
            // Copying lets go of the selection, so the next press clears the
            // input and the one after quits, like it does without a selection.
            if let Some(text) = self.input_box.take_selected_text() {
                self.copy(&text);
                return Some(vec![]);
            }
            return Some(if self.input_box.is_empty() {
                if self.focused_can_cancel() {
                    return Some(self.handle_cancel());
                }
                self.quit()
            } else {
                self.input_box.clear();
                self.file_completion.close();
                vec![]
            });
        }
        if key::HELP.matches(key) {
            return Some(self.run_builtin(BuiltinAction::Help));
        }
        if key::TASKS.matches(key) {
            return Some(self.run_builtin(BuiltinAction::Tasks));
        }
        if key::BACKGROUND.matches(key) {
            return Some(vec![Action::MoveToBackground {
                agent: self.selected_agent_id(),
            }]);
        }
        if key::SCROLL_HALF_UP.matches(key) {
            let half = self.chats[self.active_chat].half_page();
            self.active_chat().scroll(half);
            return Some(vec![]);
        }
        if key::SCROLL_HALF_DOWN.matches(key) {
            let half = self.chats[self.active_chat].half_page();
            self.active_chat().scroll(-half);
            return Some(vec![]);
        }
        if key::SCROLL_TOP.matches(key) {
            self.active_chat().scroll_to_top();
            return Some(vec![]);
        }
        None
    }

    fn dispatch_overlay(&mut self, key: KeyEvent) -> Option<Vec<Action>> {
        // Alt+M hides the active permission/ask surface and returns focus to
        // the input box; pressed again while a demand is held it restores it.
        // It is still consumed when neither side of the toggle applies.
        if key::DEFER_INPUT.matches(key) {
            self.toggle_defer_input();
            return Some(vec![]);
        }

        if self.phase.is_rewinding() {
            return Some(vec![]);
        }
        if self.rewind_picker.is_open() {
            return Some(self.handle_rewind_key(key));
        }

        if self.permission_active() {
            if let Some(answer) = self.permission_prompt.handle_key(key) {
                self.answer_permission(answer);
            }
            return Some(vec![]);
        }

        if self.menu.is_open() && !self.has_modal_overlay() {
            match key.code {
                KeyCode::Up => {
                    self.menu.up();
                    return Some(vec![]);
                }
                KeyCode::Down => {
                    self.menu.down();
                    return Some(vec![]);
                }
                KeyCode::Enter => {
                    if let Some(action) = self.menu.take_action() {
                        self.menu.close();
                        return Some(self.apply_menu_action(action));
                    }
                    return Some(vec![]);
                }
                KeyCode::Esc => {
                    self.menu.close();
                    return Some(vec![]);
                }
                _ => self.menu.close(),
            }
        }

        if self.help_modal.is_open() {
            self.help_modal.handle_key(key);
            return Some(vec![]);
        }
        if self.form_has_keys() {
            self.act_on_question(|form| form.handle_key(key));
            return Some(vec![]);
        }
        if self.float_mgr.is_focused() && self.float_mgr.handle_key(key) {
            return Some(vec![]);
        }

        if self.plan_approval_pending {
            return Some(if key.code == KeyCode::Esc || key::QUIT.matches(key) {
                vec![Action::CancelPlanApproval]
            } else {
                vec![]
            });
        }

        if self.model_picker.is_open() && self.plan_form_active() {
            return Some(self.handle_model_picker_key(key));
        }

        // plan_form is non-modal: Passthrough falls through to the rest of dispatch
        if self.plan_form_active() {
            let model = self.focused_model();
            let before = self.plan_form.implementation_selection().clone();
            self.plan_form.clear_model_if_current(&model);
            let selection = self.plan_form.implementation_selection().clone();
            if selection != before {
                self.plan_form.set_implementation_selection(before);
                self.stage_plan(selection, true);
            }
            let action = self.plan_form.handle_key(key);
            if action != PlanFormAction::Passthrough {
                return Some(self.handle_plan_form_action(action));
            }
        }

        if self.lua_picker.is_open() {
            return Some(self.handle_picker_key(PickerId::Lua, key));
        }

        if !self.permission_active() && self.float_mgr.handle_key(key) {
            return Some(vec![]);
        }

        if self.search_modal.is_open() {
            return Some(self.handle_picker_key(PickerId::Search, key));
        }

        if self.file_picker.is_open() {
            return Some(self.handle_picker_key(PickerId::File, key));
        }

        if self.queue.lost_focus() {
            if removal_of(key).is_some() {
                self.remove_focused_queued(Removal::Delete);
                return Some(vec![]);
            }
            self.queue.unfocus();
        }

        if !key::BACKGROUND.matches(key) && self.queue.focus().is_some() {
            if let Some(removal) = removal_of(key) {
                self.remove_focused_queued(removal);
                return Some(vec![]);
            }
            match key.code {
                KeyCode::Up => self.queue.move_focus_up(),
                KeyCode::Down => self.queue.move_focus_down(),
                KeyCode::Esc => self.queue.unfocus(),
                _ if key::QUIT.matches(key) => self.queue.unfocus(),
                _ if key::POP_QUEUE.matches(key) => self.pop_newest_queued(),
                _ => {}
            }
            return Some(vec![]);
        }

        let open = PickerId::KEY_ORDER
            .into_iter()
            .find(|id| self.picker(*id).is_open());
        if let Some(picker) = open {
            return Some(self.handle_picker_key(picker, key));
        }

        if key::PLAN_TOGGLE.matches(key) && self.plan_toggle_ready() {
            return Some(self.run_builtin(BuiltinAction::PlanToggle));
        }

        None
    }

    fn model_picker_agent(&self) -> Option<AgentId> {
        self.model_picker_target
            .as_ref()
            .map(|target| target.agent_id)
            .or_else(|| self.selected_agent_id())
            .or_else(|| self.queue.root())
    }

    pub(crate) fn poll_models(&mut self) -> Dirty {
        if self.models.take_list() {
            self.command_palette.refresh_model_arguments();
        }
        self.model_picker.set_agent(self.model_picker_agent());
        self.model_picker.refresh()
    }

    pub(crate) fn open_agent_model_picker(
        &mut self,
        target: AgentIncarnation,
    ) -> Result<(), CommandError> {
        let live = self
            .queue
            .input(target.agent_id)
            .is_some_and(|input| input.lifecycle == AgentLifecycle::Live);
        let config = self
            .agent_config(target.agent_id)
            .filter(|_| live)
            .ok_or(CommandError::StaleTarget)?;
        self.model_picker_purpose = ModelPickerPurpose::Session;
        self.model_picker_target = Some(target);
        self.model_picker.set_agent(self.model_picker_agent());
        self.model_picker.open(
            config.model_selection(),
            config.model.capabilities(),
            &ModelSelectionPatch::default(),
        );
        Ok(())
    }

    fn open_model_picker(&mut self, purpose: ModelPickerPurpose) {
        if purpose == ModelPickerPurpose::Session
            && let Some(target) = self.selected_activation()
        {
            if let Err(error) = self.open_agent_model_picker(target) {
                self.close_model_picker();
                self.notify(Notice::error(error.to_string()));
            }
            return;
        }
        if purpose == ModelPickerPurpose::Session
            && (self.selected_agent_id().is_some() || self.session_client.is_some())
        {
            self.close_model_picker();
            self.notify(Notice::error(CommandError::StaleTarget.to_string()));
            return;
        }
        let config = self.focused_config().unwrap_or_else(|| self.root_config());
        let draft = match purpose {
            ModelPickerPurpose::PlanImplementation => {
                self.plan_form.implementation_selection().clone()
            }
            ModelPickerPurpose::Session => ModelSelectionPatch::default(),
        };
        self.model_picker_target = None;
        self.model_picker_purpose = purpose;
        self.model_picker.set_agent(self.model_picker_agent());
        self.model_picker.open(
            config.model_selection(),
            config.model.capabilities(),
            &draft,
        );
    }

    /// Closes the picker and retires its purpose together, so the open state
    /// and the purpose can never disagree.
    fn close_model_picker(&mut self) {
        self.model_picker.close();
        self.model_picker_purpose = ModelPickerPurpose::Session;
        self.model_picker_target = None;
    }

    fn handle_model_picker_key(&mut self, key: KeyEvent) -> Vec<Action> {
        match self.model_picker.handle_key(key) {
            ModelPickerAction::Consumed => vec![],
            ModelPickerAction::Select(selection) => {
                let purpose = self.model_picker_purpose;
                let target = self.model_picker_target.clone();
                self.close_model_picker();
                if purpose == ModelPickerPurpose::PlanImplementation {
                    self.stage_plan(selection, true);
                    vec![]
                } else if let Some(target) = target {
                    vec![Action::SelectPinnedModel { target, selection }]
                } else {
                    vec![Action::SelectModel {
                        selection,
                        model_picked: true,
                    }]
                }
            }
            ModelPickerAction::AssignTier(model, tier) => vec![Action::AssignTier(model, tier)],
            ModelPickerAction::UnassignTier(model, tier) => {
                vec![Action::UnassignTier(model, tier)]
            }
            ModelPickerAction::Close => {
                self.close_model_picker();
                vec![]
            }
        }
    }

    fn plan_toggle_ready(&self) -> bool {
        if self.is_main_chat() {
            self.root_mode() == Mode::Plan && self.state.plan.is_ready()
        } else {
            self.focused_plan_path().is_some() && self.plan_form.is_visible()
        }
    }

    fn plan_submit_active(&self) -> bool {
        if self.focused_plan_path().is_none() {
            return false;
        }
        let tools = match self.focused_config() {
            Some(config) => config.mode_tools.clone(),
            None => {
                let modes = self.lua_event_handle.modes();
                let mode = self.focused_mode();
                mode.info(&modes).and_then(|mode| mode.tools.clone())
            }
        };
        tools
            .as_deref()
            .is_none_or(|tools| tools.iter().any(|t| t.as_str() == PLAN_SUBMIT_TOOL))
            && self.tool_filter.matches(PLAN_SUBMIT_TOOL)
            && self.lua_event_handle.has_native_tool(PLAN_SUBMIT_TOOL)
    }

    /// Whether the plan file may still change under the user's last edit.
    pub(crate) fn plan_edit_runs(&self) -> bool {
        self.plan_edit
            .as_ref()
            .is_some_and(|ended| !ended.is_disconnected())
    }

    /// Shows the plan of {agent} in its chat for review, or without one, that
    /// of the chat in front.
    pub(crate) fn submit_plan(&mut self, agent: Option<AgentId>) -> Vec<Action> {
        let has_plan = match agent {
            Some(agent) if self.chat_key(agent).is_some() => {
                let config = self.agent_config(agent);
                config.is_some_and(|config| config.plan_path().is_some())
            }
            Some(_) => self.state.plan.path().is_some(),
            None => self.focused_plan_path().is_some(),
        };
        if !has_plan {
            self.notify(Notice::warn(FLASH_NO_PLAN));
            return vec![];
        }
        if self.plan_edit_runs() {
            self.notify(Notice::warn(PLAN_EDIT_RUNS));
            return vec![];
        }
        match agent.or_else(|| self.selected_agent_id()) {
            Some(agent) => vec![Action::SubmitPlan(agent)],
            None => vec![],
        }
    }

    /// Offers {agent}'s plan for approval. The user may look at another agent
    /// by now.
    pub(crate) fn show_submitted_plan(
        &mut self,
        agent: AgentId,
        read: Result<PlanContent, String>,
    ) {
        let plan = match read {
            Ok(plan) if !plan.content.trim().is_empty() => plan,
            Ok(_) => return self.notify(Notice::warn(FLASH_NO_PLAN_BODY)),
            Err(error) => return self.notify(Notice::error(error)),
        };
        let key = self.chat_key(agent);
        if key.is_none() {
            self.state.plan.mark_ready();
        }
        let typing = self.loaded_chat == key && self.is_busy();
        if let Some((form, _)) = self.plan_form_entry(key) {
            form.on_plan_submitted(typing);
        }
        if let Some(chat) = self
            .chats
            .iter_mut()
            .find(|chat| chat.agent_id == Some(agent))
        {
            chat.push(DisplayMessage::plan(plan.content, plan.path));
        }
    }

    /// Single implementation behind both the default keybindings and
    /// `makima.ui.action`, so a Lua rebind can never drift from the
    /// original key's behavior.
    pub(crate) fn run_builtin(&mut self, action: BuiltinAction) -> Vec<Action> {
        self.run_anchored_builtin(action, None)
    }

    /// A menu action opens next to the bar item with handle {anchor} when
    /// that item is on screen, and at the bottom left otherwise.
    pub(crate) fn run_anchored_builtin(
        &mut self,
        action: BuiltinAction,
        anchor: Option<u32>,
    ) -> Vec<Action> {
        let anchor = anchor.and_then(|handle| self.bar_item_rect(handle));
        match action {
            BuiltinAction::FilePicker => {
                self.file_picker.open(&self.focused_cwd().to_string_lossy());
            }
            BuiltinAction::Search => {
                let place = self.chats[self.active_chat].scroll_place();
                self.search_modal.open(place);
            }
            BuiltinAction::Tasks => {
                if self.task_picker.is_open() {
                    self.task_picker.close();
                } else {
                    self.open_tasks();
                }
            }
            BuiltinAction::Help => self.help_modal.toggle(),
            BuiltinAction::PlanToggle => {
                if self.plan_toggle_ready() {
                    self.plan_form.toggle();
                }
            }
            BuiltinAction::PlanEditor => {
                let root = self.chats[0].agent_id;
                return match root.filter(|_| self.state.plan.path().is_some()) {
                    Some(root) => vec![Action::EditPlan(root)],
                    None => {
                        self.notify(Notice::warn(FLASH_NO_PLAN));
                        vec![]
                    }
                };
            }
            BuiltinAction::PlanSubmit => return self.submit_plan(None),
            BuiltinAction::EditInput => return vec![Action::EditInputInEditor],
            BuiltinAction::PopQueue => self.pop_newest_queued(),
            BuiltinAction::PrevChat => self.active_chat = self.active_chat.saturating_sub(1),
            BuiltinAction::NextChat => {
                self.active_chat = (self.active_chat + 1).min(self.chats.len() - 1);
            }
            BuiltinAction::ModelPicker => {
                if self.plan_approval_pending {
                    return vec![];
                }
                if self.plan_form_active() {
                    return self.handle_plan_form_action(PlanFormAction::OpenModelPicker);
                }
                self.open_model_picker(ModelPickerPurpose::Session);
                return vec![Action::RefreshModels];
            }
            BuiltinAction::ShowAllThinking => self.active_chat().show_all_thinking(),
            BuiltinAction::CollapseAllThinking => self.active_chat().collapse_all_thinking(),
            BuiltinAction::ModeMenu => self.toggle_mode_menu(anchor),
            BuiltinAction::ThinkingMenu => self.toggle_thinking_menu(anchor),
            BuiltinAction::PermissionMenu => self.toggle_permission_menu(anchor),
            BuiltinAction::ResumeAutoScroll => self.active_chat().enable_auto_scroll(),
            BuiltinAction::HistoryPrev => return self.browse_history(InputBox::history_up),
            BuiltinAction::HistoryNext => return self.browse_history(InputBox::history_down),
        }
        // A script may switch the chat and go on with its input, with no
        // `update` in between.
        self.sync_loaded_chat();
        vec![]
    }

    fn browse_history(&mut self, step: fn(&mut InputBox)) -> Vec<Action> {
        if self.input_wake_pending() {
            return vec![];
        }
        step(&mut self.input_box);
        self.sync_recalled_input()
    }

    /// Puts the prompt with `id` in `listed` in the input of the chat of
    /// `agent`, or of the chat in front without one, as the up arrow would.
    pub(crate) fn recall_prompt(
        &mut self,
        agent: Option<AgentId>,
        id: u64,
        listed: &[HistoryEntry],
    ) -> Result<Vec<Action>, &'static str> {
        let agent = agent.or_else(|| self.selected_agent_id());
        if agent.is_some_and(|agent| self.waking_agents.contains(&agent)) {
            return Err(INPUT_WAITING_ERR);
        }
        self.input_box.poll_history();
        if self.input_box.history_loading() {
            return Err(HISTORY_LOADING_ERR);
        }
        if let Some(agent) = agent.filter(|agent| self.chat_key(*agent) != self.loaded_chat) {
            self.recall_in_parked(agent, id, listed)?;
            return Ok(vec![]);
        }
        if !self.input_box.recall(id, listed) {
            return Err(UNKNOWN_PROMPT_ERR);
        }
        Ok(self.sync_recalled_input())
    }

    /// Nothing on screen shows the prompt then, so a notice names the chat. A
    /// closed subagent gets none, because nothing can be sent from its chat.
    fn recall_in_parked(
        &mut self,
        agent: AgentId,
        id: u64,
        listed: &[HistoryEntry],
    ) -> Result<(), &'static str> {
        let Some(index) = self.chat_of(agent) else {
            return Err(FLASH_NO_AGENT_CHAT);
        };
        let chat = self.chat_key(agent);
        if chat.is_some() && self.agent_closed(agent) {
            return Err(queue::CLOSED_AGENT_ERR);
        }
        if !self.change_parked(chat, |input| input.recall(id, listed)) {
            return Err(UNKNOWN_PROMPT_ERR);
        }
        let name = &self.chats[index].name;
        self.notify(Notice::info(format!("{RECALLED_PREFIX}{name}")));
        Ok(())
    }

    fn sync_recalled_input(&mut self) -> Vec<Action> {
        let text = self.input_box.buffer.value();
        self.handle_input_action(InputAction::PaletteSync(text))
    }

    fn handle_key(&mut self, key: KeyEvent) -> Vec<Action> {
        self.clear_selection_unless_pending_copy();

        if key::SUSPEND.matches(key) && cfg!(unix) {
            return vec![Action::Suspend];
        }

        if let Some(actions) = self.dispatch_overlay(key) {
            return actions;
        }

        if key::SCROLL_BOTTOM.matches(key) {
            self.active_chat().enable_auto_scroll();
            return vec![];
        }

        if !(is_streaming_stop_key(key) && self.focused_can_cancel())
            && let Some(id) = self.dispatch_override(key)
        {
            return vec![Action::RunKeybind(id)];
        }

        if let Some(actions) = self.handle_ctrl(key) {
            return actions;
        }

        self.handle_chat_key(key)
    }

    /// Whether keymap callback {id} asked for a live agent.
    pub(crate) fn keybind_wakes_agent(&self, id: u64) -> bool {
        self.keymap_reader
            .load()
            .entries
            .iter()
            .any(|entry| entry.id == id && entry.wakes_agent)
    }

    fn dispatch_override(&self, key: KeyEvent) -> Option<u64> {
        let (code, modifiers) = normalize_key(key.code, key.modifiers);
        self.keymap_reader
            .load()
            .entries
            .iter()
            .find(|entry| entry.key == code && entry.modifiers == modifiers)
            .filter(|_| !self.lua_event_handle.is_disconnected())
            .map(|entry| entry.id)
    }

    fn handle_chat_key(&mut self, key: KeyEvent) -> Vec<Action> {
        // Also with nothing typed, which is never submitted.
        if matches!(self.phase, Phase::WorkerLost { .. })
            && key.code == KeyCode::Enter
            && self.input_box.buffer.value().trim() != EXIT_COMMAND
        {
            return vec![Action::RestartWorker];
        }
        if self.input_wake_pending() {
            return vec![];
        }
        if key::SHOW_ALL_THINKING.matches(key) {
            return self.run_builtin(BuiltinAction::ShowAllThinking);
        }
        if key::COLLAPSE_ALL_THINKING.matches(key) {
            return self.run_builtin(BuiltinAction::CollapseAllThinking);
        }
        if key::EDIT_INPUT.matches(key) {
            return self.run_builtin(BuiltinAction::EditInput);
        }
        if key::MODEL_PICKER.matches(key) {
            return self.run_builtin(BuiltinAction::ModelPicker);
        }
        if is_ctrl(&key) {
            if key::POP_QUEUE.matches(key) {
                return self.run_builtin(BuiltinAction::PopQueue);
            } else if key::OPEN_EDITOR.matches(key) {
                return self.run_builtin(BuiltinAction::PlanEditor);
            } else if key::SEARCH.matches(key) {
                return self.run_builtin(BuiltinAction::Search);
            } else if key::FILE_PICKER.matches(key) {
                return self.run_builtin(BuiltinAction::FilePicker);
            } else if key.code == KeyCode::Char('v') && self.image_paste_rx.is_empty() {
                self.start_image_paste();
            } else {
                let action = self.input_box.handle_key(key);
                return self.handle_input_action(action);
            }
            return vec![];
        }

        if is_newline_key(&key) && self.typed_path_completion_context().is_some() {
            let action = self.input_box.handle_key(key);
            return self.handle_input_action(action);
        }
        let command_action = self
            .command_palette
            .handle_key(key, &self.input_box.buffer.value());
        match command_action {
            CommandAction::Consumed => {
                if key.code == KeyCode::Esc {
                    self.sync_file_completion();
                }
                return vec![];
            }
            CommandAction::SelectionChanged => {
                let input = self.input_box.buffer.value();
                self.sync_command_arguments(&input, self.input_box.buffer.cursor_byte_offset());
                return vec![];
            }
            CommandAction::Execute(_) if self.refuses_input() => return vec![],
            CommandAction::Execute(cmd) => {
                let text = format!("{} {}", cmd.command.name, cmd.args);
                // Like a prompt, it stays in the input until the agent is awake.
                if cmd.command.wakes_agent && self.waits_to_wake() {
                    let text = text.trim_end();
                    self.input_box.edit_input(text, text.len());
                    self.file_completion.close();
                    return self
                        .input_box
                        .current_submission()
                        .map_or_else(Vec::new, |sub| self.handle_submit(sub));
                }
                let images = self.input_box.take_pending_images();
                self.input_box.record_and_discard(text.clone());
                self.file_completion.close();
                return vec![Action::RunCommand { text, images }];
            }
            CommandAction::AcceptArgument { text, cursor } => {
                self.pending_dirty |= self.command_palette.sync(&text);
                self.refresh_at_ref_labels(&text);
                self.input_box.edit_input(&text, cursor);
                self.sync_file_completion();
                return vec![];
            }
            CommandAction::Complete { text, cursor } => {
                self.pending_dirty |= self.command_palette.sync(&text);
                self.refresh_at_ref_labels(&text);
                self.input_box.edit_input(&text, cursor);
                self.sync_command_arguments(&text, cursor);
                self.sync_file_completion();
                return vec![];
            }
            CommandAction::Passthrough => {}
        }

        if self.file_completion.is_active() && self.handle_completion_key(key) {
            return vec![];
        }

        let action = self.input_box.handle_key(key);
        self.handle_input_action(action)
    }

    fn handle_completion_key(&mut self, key: KeyEvent) -> bool {
        match self.file_completion.handle_key(key) {
            CompletionAction::Consumed => {}
            CompletionAction::Close => self.file_completion.close(),
            CompletionAction::Select(item) => self.insert_completion(item),
            CompletionAction::Advance(item) => self.advance_completion(item),
            CompletionAction::Passthrough => return false,
        }
        true
    }

    fn handle_input_action(&mut self, action: InputAction) -> Vec<Action> {
        let streaming = self.focused_streaming();
        match action {
            InputAction::Submit(sub) => {
                self.file_completion.close();
                self.handle_submit(sub)
            }
            // An open palette would take the next arrow key from the history,
            // and Enter could swap the recalled argument for a completion.
            InputAction::PaletteSync(_) | InputAction::CursorMoved
                if self.input_box.holds_recalled_command() =>
            {
                self.close_command_palette();
                self.file_completion.close();
                vec![]
            }
            InputAction::PaletteSync(val) => {
                self.pending_dirty |= self.command_palette.sync(&val);
                self.sync_command_arguments(&val, self.input_box.buffer.cursor_byte_offset());
                self.sync_file_completion();
                vec![]
            }
            InputAction::CursorMoved | InputAction::ContinueLine => {
                let val = self.input_box.buffer.value();
                self.sync_command_arguments(&val, self.input_box.buffer.cursor_byte_offset());
                self.sync_file_completion();
                vec![]
            }
            InputAction::Passthrough(key) => {
                if key.code != KeyCode::Esc {
                    self.last_esc = None;
                }
                match key.code {
                    KeyCode::Up if streaming => {
                        self.active_chat().scroll(1);
                        vec![]
                    }
                    KeyCode::Down if streaming => {
                        self.active_chat().scroll(-1);
                        vec![]
                    }
                    KeyCode::BackTab if !self.is_bash_input() => self.toggle_mode(),
                    KeyCode::Tab
                        if key.modifiers.contains(KeyModifiers::SHIFT) && !self.is_bash_input() =>
                    {
                        self.toggle_mode()
                    }
                    KeyCode::Esc => {
                        if let Some(t) = self.last_esc.take()
                            && t.elapsed() < self.ui_config.flash_duration()
                        {
                            if self.focused_can_cancel() {
                                self.handle_cancel()
                            } else {
                                self.open_rewind()
                            }
                        } else {
                            self.last_esc = Some(Instant::now());
                            let hint = if self.focused_can_cancel() {
                                FLASH_CANCEL
                            } else {
                                FLASH_REWIND
                            };
                            self.notify(Notice::info(hint).key(ESC_HINT_KEY));
                            vec![]
                        }
                    }
                    _ => vec![],
                }
            }
            InputAction::None => vec![],
        }
    }

    /// Store the labels the completion sources currently offer in the input,
    /// replacing any previous set: the sources' full item list *is* the known
    /// set for the current mode and models, so the input can style `@`-tokens
    /// as detected or undetected.
    fn store_at_ref_labels(&mut self, items: &[ItemSpec]) {
        self.input_box.at_ref_labels = items.iter().map(|i| i.label.clone()).collect();
    }

    /// The context completion sources receive: the current mode id and the
    /// models listed now.
    pub(crate) fn completion_ctx(&self) -> CompletionCtx {
        CompletionCtx {
            mode: self.focused_mode().id_key().to_owned(),
            models: self.models.ids(),
        }
    }

    /// Refresh the input's known `@`-label set after external text (restore,
    /// rewind, command completion, editor edit) may have put a token in the
    /// input. File references resolve by path existence, so the Lua round-trip
    /// is skipped unless the text has a tagged `@`-token.
    pub(crate) fn refresh_at_ref_labels(&mut self, text: &str) {
        if !makima_lua::parse_at_tokens(text)
            .iter()
            .any(|t| !t.prefix.is_empty())
        {
            return;
        }
        let items = self
            .lua_event_handle
            .collect_completion_items(&self.completion_ctx());
        self.once_answered(items, |app, items| {
            app.store_at_ref_labels(&items.unwrap_or_default());
        });
    }

    fn typed_path_completion_context(
        &self,
    ) -> Option<(makima_commands::ArgumentKind, String, (usize, usize))> {
        if self.input_box.buffer.y() != 0 {
            return None;
        }
        let (kind, range, query) = self.command_palette.typed_path_argument(
            &self.input_box.buffer.lines()[0],
            self.input_box.buffer.cursor_byte_offset(),
        )?;
        Some((kind, query, range))
    }

    fn sync_file_completion(&mut self) {
        let cwd = self.focused_cwd().to_string_lossy().into_owned();
        if self.typed_path_completion_context().is_some() {
            self.file_completion.close();
            return;
        }
        let buf = &self.input_box.buffer;
        let Some(range) = at_token_range(&buf.lines()[buf.y()], buf.x()) else {
            self.file_completion.close();
            return;
        };
        if self.command_palette.is_active() || self.any_overlay_open() {
            self.file_completion.close();
            return;
        }
        let query = at_token_query(&buf.lines()[buf.y()], buf.x()).unwrap_or_default();
        self.file_completion.set_token_byte_range(range);
        if self.file_completion.is_active() && !self.file_completion.needs_reopen(&cwd) {
            self.file_completion.sync_query(&query);
            return;
        }
        let items = self
            .lua_event_handle
            .collect_completion_items(&self.completion_ctx());
        let items = match items {
            // Files are offered meanwhile, and the rest once it is known.
            Err(late @ Unanswered::Late(_)) => {
                self.once_answered(Err(late), |app, items| {
                    app.store_at_ref_labels(items.as_deref().unwrap_or_default());
                    if app.file_completion.is_active() {
                        app.offer_completions(items.unwrap_or_default());
                    }
                });
                Vec::new()
            }
            items => items.unwrap_or_default(),
        };
        self.store_at_ref_labels(&items);
        self.file_completion.open(&cwd, items, &query, range);
    }

    /// Opens the popup again for what is typed by now, with {items} too.
    fn offer_completions(&mut self, items: Vec<ItemSpec>) {
        let cwd = self.focused_cwd().to_string_lossy().into_owned();
        let buf = &self.input_box.buffer;
        let line = &buf.lines()[buf.y()];
        let Some(range) = at_token_range(line, buf.x()) else {
            return;
        };
        let query = at_token_query(line, buf.x()).unwrap_or_default();
        self.file_completion.open(&cwd, items, &query, range);
    }

    /// Replaces the `@` token with a final completion and closes the popup.
    fn insert_completion(&mut self, item: CompletionItem) {
        self.apply_completion(item, true);
    }

    /// Replaces the `@` token with an explicit directory and refreshes its children.
    fn advance_completion(&mut self, item: CompletionItem) {
        self.apply_completion_replacement(item.advance_replacement(), false);
        self.sync_file_completion();
    }

    fn apply_completion(&mut self, item: CompletionItem, close: bool) {
        self.apply_completion_replacement(item.replacement(), close);
    }

    fn apply_completion_replacement(&mut self, replacement: String, close: bool) {
        let (start, end) = self.file_completion.token_byte_range();
        if close {
            self.file_completion.close();
        }
        self.input_box.buffer.edit(EditKind::Single, |buf| {
            buf.replace_range_on_current_line(start, end, &replacement)
        });
        let value = self.input_box.buffer.value();
        self.pending_dirty |= self.command_palette.sync(&value);
        self.sync_command_arguments(&value, self.input_box.buffer.cursor_byte_offset());
    }

    fn quit(&mut self) -> Vec<Action> {
        self.quit_with(ExitRequest::Success)
    }

    /// `makima trust` lives outside the TUI, so without this a "not now" or a
    /// `.makima/` created mid-session is unrecoverable without quitting.
    fn trust_folder(&mut self) -> Vec<Action> {
        let Some(question) = self.trust_question.clone() else {
            self.notify(Notice::info(NOTHING_TO_TRUST_MSG));
            return Vec::new();
        };
        let (granted, grant) = flume::bounded(1);
        let stored = self.lua_event_handle.set_state(StateSetParams::Trust {
            folder: question.folder.path().to_string_lossy().into_owned(),
            files: question
                .present
                .iter()
                .map(|file| file.file_name().to_owned())
                .collect(),
        });
        smol::spawn(async move {
            let stored = stored.await.map_err(|refusal| refusal.message);
            let _ = granted.send(stored.map(|_| question));
        })
        .detach();
        self.trust_grant = Some(grant);
        Vec::new()
    }

    /// Reloads once a `/trust` grant is stored, so the trusted files load.
    pub fn poll_trust_grant(&mut self) -> (Dirty, Vec<Action>) {
        let Some(granted) = self
            .trust_grant
            .as_ref()
            .and_then(|grant| grant.try_recv().ok())
        else {
            return (Dirty::NO, Vec::new());
        };
        self.trust_grant = None;
        let question = match granted {
            Ok(question) => question,
            Err(error) => {
                self.notify(Notice::error(error));
                return (Dirty::YES, Vec::new());
            }
        };
        let covered: Vec<String> = question.present.iter().map(GatedFile::to_string).collect();
        self.notify(Notice::info(format!(
            "{TRUSTED_PREFIX}{}",
            covered.join(", ")
        )));
        (Dirty::YES, self.quit_with(ExitRequest::Reload))
    }

    fn quit_with(&mut self, req: ExitRequest) -> Vec<Action> {
        self.exit_request = req;
        vec![Action::ManualExit]
    }

    pub(crate) fn clear_exit_request(&mut self) {
        self.exit_request = ExitRequest::None;
    }

    pub(crate) fn accept_submission(&mut self, sub: &Submission) {
        self.accept_submission_in(self.loaded_chat, sub);
    }

    /// Clears {sub} from the input of {chat}, which need not be in front.
    pub(crate) fn accept_submission_in(&mut self, chat: Option<AgentId>, sub: &Submission) {
        if chat != self.loaded_chat {
            return self.change_parked(chat, |input| input.accept_submission(sub));
        }
        self.input_box.accept_submission(sub);
        // Nobody else knows of one that is still on its way.
        self.keep_draft(self.is_sending());
    }

    /// Tells the user in the transcript that the session goes on only in a new
    /// worker: nothing that a worker draws, such as a toast, shows any more.
    pub(crate) fn worker_lost(&mut self) {
        self.phase = Phase::WorkerLost { restarts: false };
        self.close_asks();
        self.plan_approval_pending = false;
        self.status = Status::Idle;
        let text = match self.worker.lock_unpoisoned().is_daemons {
            true => format!("{DAEMON_LOST_MSG} {RESTART_HINT}"),
            false => format!("{WORKER_LOST_MSG} {RESTART_HINT}"),
        };
        self.say_without_worker(&text);
    }

    /// The session is saved and open nowhere, for the reason that {text} says.
    pub(crate) fn stay_closed(&mut self, text: &str) {
        self.phase = Phase::WorkerLost { restarts: false };
        self.say_without_worker(&format!("{text} {RESTART_HINT}"));
    }

    /// Where in the session the user is: the agent whose chat is in front, and
    /// how far down unless it follows.
    pub(crate) fn place(&self) -> (Option<AgentId>, Option<u32>) {
        let chat = &self.chats[self.active_chat];
        let top = (!chat.auto_scroll()).then(|| chat.win_view().scroll_top);
        (chat.agent_id, top)
    }

    /// Goes to a [`Self::place`] of the same session, as far as it is there.
    pub(crate) fn return_to(&mut self, (agent, top): (Option<AgentId>, Option<u32>)) {
        if let Some(agent) = agent.filter(|agent| self.chat_of(*agent).is_some()) {
            self.open_agent_chat(agent);
        }
        if let Some(top) = top {
            self.active_chat().return_to_line(top);
        }
    }

    /// In the transcript, which nobody else has to draw.
    fn say_without_worker(&mut self, text: &str) {
        for chat in &mut self.chats {
            say_in(chat, text);
        }
        self.pending_dirty |= Dirty::YES;
    }

    /// Tells what concerns {chat} alone when its worker may be gone, before the
    /// tab knows of it.
    pub(super) fn tell_in_chat(&mut self, chat: Option<AgentId>, text: String) {
        tracing::warn!(text, "told in the transcript");
        #[cfg(test)]
        self.fixture.notices.push(Notice::error(text.clone()));
        let index = chat
            .and_then(|agent| self.agent_chat_index.get(&agent).copied())
            .unwrap_or_default();
        say_in(&mut self.chats[index], &text);
        self.pending_dirty |= Dirty::YES;
    }

    /// {chat} as the user knows it. `None` for the main chat.
    pub(super) fn name_of(&self, chat: Option<AgentId>) -> &str {
        let index = chat.and_then(|agent| self.agent_chat_index.get(&agent));
        &self.chats[index.copied().unwrap_or_default()].name
    }

    /// Says why the session takes nothing, if so.
    fn refuses_input(&mut self) -> bool {
        let refusal = self.phase.refusal();
        if let Some(reason) = refusal {
            self.notify(Notice::warn(reason));
        }
        refusal.is_some()
    }

    pub(crate) fn handle_submit(&mut self, sub: Submission) -> Vec<Action> {
        // Any main-input submit releases a manual Alt+M hold, so the deferred
        // panel re-promotes once the user has placed their message.
        self.submit_released = true;
        if let Some(ask) = self.pending_auth.pop_front() {
            self.answer(ask, AskAnswer::LoggedIn);
            self.accept_submission(&sub);
            return vec![];
        }
        if sub.is_empty() {
            return vec![];
        }
        if self.refuses_input() {
            return vec![];
        }
        if sub.text.trim() == EXIT_COMMAND {
            self.accept_submission(&sub);
            return self.quit();
        }
        if self.input_wake_pending() {
            return vec![];
        }
        let class = classify_input(&sub.text);
        let is_message = !matches!(class, SlashClass::Command(_))
            && shell::parse_shell_prefix(&sub.text).is_none();
        // It belongs to this message, and would end up in the next one.
        if is_message && !self.image_paste_rx.is_empty() {
            self.notify(Notice::warn(IMAGE_NOT_READ));
            return vec![];
        }
        let is_command = matches!(class, SlashClass::Command(_));
        if !is_command || self.command_palette.wakes_agent(&sub.text) {
            if self.active_subagent_closed() {
                self.notify(Notice::error(queue::CLOSED_AGENT_ERR));
                return vec![];
            }
            if let Some(input) = self.focused_input()
                && input.lifecycle == AgentLifecycle::Dormant
            {
                self.waking_agents.insert(input.agent);
                return vec![Action::WakeForInput {
                    agent: input.agent,
                    submission: sub,
                }];
            }
        }
        if is_command {
            self.accept_submission(&sub);
            return vec![Action::RunCommand {
                text: sub.text,
                images: sub.images,
            }];
        }
        self.send_submission(self.selected_agent_id(), sub)
            .unwrap_or_else(|error| {
                self.notify(Notice::error(error));
                vec![]
            })
    }

    /// Sends a message or a command that waited for {agent} to wake, whichever
    /// chat is in front by now.
    pub(crate) fn finish_input_wake(
        &mut self,
        agent: AgentId,
        sub: Submission,
        woken: Result<(), String>,
    ) -> Vec<Action> {
        self.waking_agents.remove(&agent);
        let is_command = matches!(classify_input(&sub.text), SlashClass::Command(_));
        woken
            .and_then(|()| match is_command {
                true if self.phase.refusal().is_some() => {
                    Err(self.phase.refusal().unwrap_or_default().into())
                }
                true => Ok(vec![Action::AgentCommand {
                    agent,
                    submission: sub,
                }]),
                false => self.send_submission(Some(agent), sub),
            })
            .unwrap_or_else(|error| {
                self.notify_not_sent(agent, &error);
                vec![]
            })
    }

    /// Reports a message that {agent} did not get. Its chat keeps the text and
    /// need not be in front, so the notice names the agent.
    pub(crate) fn notify_not_sent(&mut self, agent: AgentId, error: &str) {
        let name = self
            .chat_of(agent)
            .map_or_else(|| agent.to_string(), |chat| self.chats[chat].name.clone());
        self.notify(Notice::error(format!("{NOT_SENT_PREFIX}{name}: {error}")));
    }

    pub(crate) fn accept_shell_command(
        &mut self,
        agent: AgentId,
        sub: &Submission,
        command: &str,
        visible: bool,
    ) {
        if command == "cd" || command.starts_with("cd ") {
            self.notify(Notice::warn("Only /cd can change the working directory"));
        }
        let sigil = if visible { "!" } else { "!!" };
        if let Some(chat) = self.chat_of(agent) {
            self.chats[chat].show_user_message(format!("{sigil} {command}"), Vec::new());
        }
        self.accept_submission_in(self.chat_key(agent), sub);
    }

    fn handle_cancel(&mut self) -> Vec<Action> {
        let target = self
            .focused_input()
            .filter(|input| input.lifecycle == AgentLifecycle::Live)
            .map(|input| input.agent);
        let (Some(target), Some(session)) = (target, self.queue.session().cloned()) else {
            self.notify(Notice::error(queue::CLOSED_AGENT_ERR));
            return Vec::new();
        };
        match session.cancel(target, self.run_id) {
            Ok(fence) => self.stopped(target, fence),
            Err(Unanswered::Refused(error)) => {
                self.notify(Notice::error(error));
                return Vec::new();
            }
            late => self.once_answered(late, move |app, fence| match fence {
                Ok(fence) if app.selected_agent_id() == Some(target) => app.stopped(target, fence),
                Ok(_) => {}
                Err(error) => app.notify(Notice::error(error)),
            }),
        }
        match self.is_main_chat() {
            true => vec![Action::CancelAgent],
            false => Vec::new(),
        }
    }

    /// Shows that the work of {target}, which is on screen, was cut. {fence} is
    /// the last presentation of it.
    fn stopped(&mut self, target: AgentId, fence: u64) {
        if let Some(session) = self.queue.session() {
            for command in self.shell.running(target) {
                session.cancel_shell(command);
            }
        }
        self.active_chat().flush();
        self.active_chat().cancel_in_progress();
        self.active_chat().retry_info = None;
        self.queue.unfocus();
        if !self.is_main_chat() {
            return;
        }
        self.run_id = fence;
        self.queue.fence_cancelled_presentations(fence);
        self.close_all_overlays();
        // An ask goes once its agent gave it up. The children still wait for
        // theirs.
        self.input_queue.retain(|demand| demand.ask().is_some());
        self.reconcile_active();
        self.main_chat().show_cancel_notice(CANCELLED_TEXT);
        self.status = Status::Idle;
    }

    /// Shows {history} once a turn dropped the end of what the chat shows, or
    /// got it back.
    fn rewind_chat(&mut self, index: usize, history: &HistorySnapshot, context_size: u32) {
        self.refresh_session_projection();
        self.chats[index].drop_stream();
        self.chats[index].context_size = context_size;
        self.show_history(index, history);
    }

    pub(crate) fn adopt_actor_presentation(&mut self, envelope: &Envelope) {
        let Some(presentation) = envelope.presentation() else {
            return;
        };
        if envelope.subagent.is_some() || !self.queue.accepts_actor_presentation(presentation) {
            return;
        }
        let starts = matches!(
            envelope.event,
            AgentEvent::QueueItemConsumed { .. }
                | AgentEvent::HistoryRewound { .. }
                | AgentEvent::ModelSwitched { .. }
                | AgentEvent::CompactionStarted { .. }
                | AgentEvent::CompactionDone { .. }
        );
        if (mem::take(&mut self.joining) || starts) && presentation > self.run_id {
            self.record_run_start(presentation);
        }
    }

    /// Follows a run that began while nobody here looked, or lets go of one
    /// that ended meanwhile.
    pub(crate) fn join_run(&mut self) {
        let root = self.queue.root();
        let Some(input) = root.and_then(|root| self.queue.input(root)) else {
            return;
        };
        let runs = input.status != TurnStatus::Idle;
        self.joining = runs;
        self.partly_seen = runs;
        if runs {
            self.status = Status::Streaming;
        } else if self.status == Status::Streaming {
            self.status = Status::Idle;
        }
    }

    /// Draws the message that was seen only in part, now that the projection
    /// has all of it.
    pub(crate) fn complete_partly_seen(&mut self) {
        if mem::take(&mut self.partly_seen) {
            self.redraw_session();
        }
    }

    fn chat_for_event(&mut self, envelope: &Envelope) -> usize {
        envelope
            .subagent
            .as_ref()
            .map_or(0, |subagent| self.resolve_or_create_chat(subagent))
    }

    /// Whether {event} draws a call that left its turn, or a call under one.
    fn is_from_background(&self, event: &AgentEvent) -> bool {
        match event {
            AgentEvent::ToolDone(done) if done.answers == Answers::Background => true,
            event => event.call().is_some_and(|call| {
                self.background_calls
                    .iter()
                    .any(|background| background.id == call.root)
            }),
        }
    }

    fn handle_agent_event(&mut self, envelope: Envelope) -> Vec<Action> {
        // Re-bake replies belong to no run and arrive on the restore channel,
        // so they skip the staleness filter outright.
        if envelope.presentation() == Some(RESTORE_PRESENTATION) {
            let (id, snapshot, theme_gen, header_agent) = match envelope.event {
                AgentEvent::ToolSnapshot {
                    call,
                    snapshot,
                    theme_gen,
                } => (call.id, snapshot, theme_gen, None),
                AgentEvent::ToolHeaderSnapshot {
                    call,
                    snapshot,
                    theme_gen,
                    agent,
                } => (call.id, snapshot, theme_gen, Some(agent)),
                _ => return vec![],
            };
            let is_header = header_agent.is_some();
            if let Some(chat) = self.chat_with_call(&id) {
                match header_agent {
                    Some(agent) => {
                        chat.tool_header_snapshot(&id, snapshot, theme_gen, agent.as_deref())
                    }
                    None => chat.tool_snapshot(&id, snapshot, theme_gen),
                }
            } else {
                tracing::warn!(
                    tool_id = %id,
                    is_header, "snapshot dropped: no tool message with this id"
                );
            }
            return vec![];
        }
        let agent = envelope.subagent.as_ref().map(|subagent| subagent.agent_id);
        self.running.observe(agent, &envelope.event);
        // The body shows what a hook held back, so it goes from the screen even
        // when the run is over or its agent is closed.
        if let AgentEvent::ToolBodyCleared { .. } = &envelope.event {
            let index = agent.map_or(Some(0), |agent| self.agent_chat_index.get(&agent).copied());
            if let Some(index) = index {
                self.chats[index].handle_event(envelope.event, None);
            }
            return vec![];
        }
        // Posts belong to no run, so the stale-run filter below must not see them.
        if let AgentEvent::Post(post) = envelope.event {
            self.display_post(envelope.subagent.as_ref(), &post);
            return vec![];
        }
        if let AgentEvent::ToolMoved {
            call,
            tool,
            summary,
        } = &envelope.event
        {
            let chat_idx = self.chat_for_event(&envelope);
            self.track_background_call(chat_idx, &call.id, tool, summary);
            self.chats[chat_idx].mark_tool_backgrounded(&call.id);
            self.sync_task_picker();
            return vec![];
        }
        // A moved call goes on after the turn that took its receipt is gone, so
        // what it reports skips the run filter like posts do.
        if self.is_from_background(&envelope.event) {
            let chat_idx = self.chat_for_event(&envelope);
            // Only the call that moved is in the task picker.
            if let AgentEvent::ToolDone(done) = &envelope.event
                && !done.call.is_nested()
            {
                self.settle_background_call(chat_idx, done);
            }
            self.chats[chat_idx].handle_event(envelope.event, None);
            return vec![];
        }
        self.adopt_actor_presentation(&envelope);
        let presentation = envelope.presentation();
        if envelope.subagent.is_none() && presentation != Some(self.run_id) {
            // A hook took what the call drew, also after a cancel. What it left,
            // or why it left nothing, goes there.
            if let AgentEvent::ToolDone(done) = &envelope.event
                && self.chats[0].awaits_output(&done.call.id)
            {
                self.chats[0].handle_event(envelope.event, None);
                return vec![];
            }
            // A cancelled run's compaction still spent: only its presentation
            // is stale, so its cost is counted.
            if let AgentEvent::CompactionDone { cost, .. } = &envelope.event {
                add_cost(&mut self.chats[0].cost, *cost);
            }
            // The cancel came after the cut, so the saved session has it.
            if let AgentEvent::HistoryRewound {
                history,
                context_size,
            } = &envelope.event
                && self.status == Status::Idle
            {
                self.rewind_chat(0, history, *context_size);
                self.main_chat().show_cancel_notice(CANCELLED_TEXT);
            }
            // A snapshot dropped here degrades the tool body to llm_output.
            if let AgentEvent::ToolSnapshot { call, .. }
            | AgentEvent::ToolHeaderSnapshot { call, .. }
            | AgentEvent::LiveToolBuf { call, .. }
            | AgentEvent::ToolAgentLink { call, .. } = &envelope.event
            {
                tracing::debug!(
                    tool_id = %call.id,
                    ?presentation,
                    current_run_id = self.run_id,
                    "tool render event dropped: stale presentation"
                );
            }
            // The history keeps the input a cancelled run had taken, so the
            // chat shows it too.
            if let AgentEvent::QueueItemConsumed {
                text,
                images,
                already_displayed: false,
                ..
            } = envelope.event
                && presentation.is_some_and(|run_id| self.queue.was_cancelled(run_id))
            {
                self.main_chat().show_cancelled_input(text, images);
            }
            return vec![];
        }

        // The run reached its next request and picked the model up; the bar
        // can stop marking the switch as queued.
        if envelope.subagent.is_none()
            && let AgentEvent::ModelSwitched {
                model,
                context_window,
            } = &envelope.event
        {
            self.chats[0].retry_info = None;
            self.run_model = Some(model.clone());
            self.run_context_window = Some(*context_window);
            return vec![];
        }

        if let Some(subagent) = &envelope.subagent {
            if matches!(&envelope.event, AgentEvent::SubagentClosed) {
                self.finish_child_plan_approval(subagent.agent_id);
                if self.plan_picker_edits(Some(subagent.agent_id))
                    || self
                        .model_picker_target
                        .as_ref()
                        .is_some_and(|target| target.agent_id == subagent.agent_id)
                {
                    self.close_model_picker();
                }
                self.stamped_subagent_outcomes
                    .retain(|(agent_id, _)| *agent_id != subagent.agent_id);
                if let Some(&chat_idx) = self.agent_chat_index.get(&subagent.agent_id) {
                    self.chats[chat_idx].stop_all();
                    self.chats[chat_idx].retry_info = None;
                    if !self.chats[chat_idx].is_finished() {
                        self.chats[chat_idx].mark_finished(DisplayRole::Error, CANCELLED_TEXT);
                    }
                    self.sync_task_picker();
                }
                return vec![];
            }
            if self.agent_closed(subagent.agent_id) {
                if let AgentEvent::TurnComplete(turn) = envelope.event
                    && let Some(&chat_idx) = self.agent_chat_index.get(&subagent.agent_id)
                {
                    add_cost(&mut self.chats[chat_idx].cost, turn.cost);
                }
                return vec![];
            }
        }

        if let (Some(subagent), AgentEvent::TurnOutcome(outcome)) =
            (&envelope.subagent, &envelope.event)
        {
            let agent_id = subagent.agent_id;
            let turn_id = match outcome {
                makima_agent::TurnOutcome::Completed { turn_id, .. }
                | makima_agent::TurnOutcome::Cancelled { turn_id, .. }
                | makima_agent::TurnOutcome::Failed { turn_id, .. } => *turn_id,
            };
            if !self.stamped_subagent_outcomes.insert((agent_id, turn_id)) {
                return vec![];
            }
            let chat_idx = self.resolve_or_create_chat(subagent);
            self.chats[chat_idx].retry_info = None;
            match outcome {
                makima_agent::TurnOutcome::Completed { .. } => {
                    self.chats[chat_idx].finish();
                }
                makima_agent::TurnOutcome::Cancelled { .. } => {
                    self.chats[chat_idx].mark_finished(DisplayRole::Error, CANCELLED_TEXT);
                }
                makima_agent::TurnOutcome::Failed { failure, .. } => {
                    self.chats[chat_idx].mark_failed(&failure.user_message);
                }
            }
            self.sync_task_picker();
            return vec![];
        }

        let subagent_agent_id = envelope.subagent.as_ref().map(|subagent| subagent.agent_id);
        if let AgentEvent::SubagentHistory { tool_use_id, .. } = envelope.event {
            // Workflow sessions use synthetic ids that no ToolDone will match,
            // so we finish them here on SubagentHistory.
            let subagent_chat = envelope
                .subagent
                .as_ref()
                .map(|subagent| self.resolve_or_create_chat(subagent))
                .or_else(|| self.chat_index.get(&tool_use_id).copied());
            if subagent_agent_id.is_none()
                && let Some(sub_idx) = subagent_chat
            {
                self.chats[sub_idx].finish();
            }
            self.sync_task_picker();
            return vec![];
        }

        let subagent_id = envelope
            .subagent
            .as_ref()
            .map(|s| s.parent_tool_use_id.clone());

        let chat_idx = match envelope.subagent {
            Some(ref subagent) => self.resolve_or_create_chat(subagent),
            None => 0,
        };
        if chat_idx > 0
            && !matches!(
                envelope.event,
                AgentEvent::TurnOutcome(_) | AgentEvent::SubagentHistory { .. }
            )
        {
            self.chats[chat_idx].reopen(envelope.identity.and_then(|identity| identity.turn_id()));
            self.sync_task_picker();
        }

        if let AgentEvent::ToolDone(ref e) = envelope.event {
            if chat_idx > 0
                && self
                    .focused_config()
                    .filter(|_| self.active_chat == chat_idx)
                    .and_then(|config| config.mode.plan_path().map(Path::to_path_buf))
                    .is_some_and(|path| e.wrote_to(&path))
            {
                self.plan_form.on_plan_ready();
            }
            if chat_idx == 0
                && self.root_mode() == Mode::Plan
                && !self.plan_submit_active()
                && self.state.plan.path().is_some_and(|pp| e.wrote_to(pp))
            {
                self.transition_plan(PlanTrigger::WriteDone);
            }
            let sub_idx = subagent_agent_id
                .is_none()
                .then(|| self.chat_index.get(&e.call.id).copied())
                .flatten();
            if let Some(sub_idx) = sub_idx {
                if e.is_error {
                    let text = e.output.as_text();
                    let text = if text.is_empty() { ERROR_TEXT } else { &text };
                    self.chats[sub_idx].mark_finished(DisplayRole::Error, text);
                } else {
                    self.chats[sub_idx].finish();
                }
            }
            self.sync_task_picker();
        }

        if let AgentEvent::Retry {
            attempt,
            message,
            delay_ms,
        } = envelope.event
        {
            self.chats[chat_idx].stream_reset();
            self.chats[chat_idx].retry_info = Some(RetryInfo::new(
                attempt,
                message,
                Duration::from_millis(delay_ms),
            ));
            return vec![];
        }

        if let AgentEvent::HistoryRewound {
            history,
            context_size,
        } = &envelope.event
        {
            self.rewind_chat(chat_idx, history, *context_size);
            return vec![];
        }

        self.chats[chat_idx].retry_info = None;

        if let AgentEvent::TurnComplete(ref tc) = envelope.event {
            add_cost(&mut self.chats[chat_idx].cost, tc.cost);
            let ctx_size = tc.context_size.unwrap_or_else(|| tc.usage.context_tokens());
            self.chats[chat_idx].context_size = ctx_size;
            self.chats[chat_idx].set_pending_turn_usage(tc.usage.format(tc.cost));
            if let Some(tool_id) = &subagent_id {
                let formatted = tc.usage.format_sum_cost(self.chats[chat_idx].cost);
                if let Some(chat) = self.chat_with_call(tool_id) {
                    chat.set_tool_turn_usage(tool_id, formatted);
                }
            }
        }

        if let AgentEvent::CompactionDone {
            context_size, cost, ..
        } = &envelope.event
        {
            add_cost(&mut self.chats[chat_idx].cost, *cost);
            if let Some(context_size) = context_size {
                self.chats[chat_idx].context_size = *context_size;
            }
        }

        let plan_path = if self.root_mode() == Mode::Plan && !self.plan_submit_active() {
            self.state.plan.path()
        } else {
            None
        };
        let standalone = envelope
            .identity
            .is_some_and(|work| matches!(work.kind, ActorWorkKind::Compact { .. }));
        let turn = envelope.identity.and_then(|work| work.turn_id());
        let result = self.chats[chat_idx].handle_event(envelope.event, plan_path);

        if let ChatEventResult::QueueItemConsumed {
            text,
            images,
            mcp_startup_notice,
            already_displayed,
        } = result
        {
            let notice = mcp_startup_notice.map(|count| format!("{count} {MCP_SERVERS_NOT_READY}"));
            if !already_displayed {
                self.chats[chat_idx].show_user_message_with_notice(text, images, notice);
            } else if let Some(notice) = notice {
                self.chats[chat_idx].annotate_last_user_message(notice);
            }
            if chat_idx == 0 {
                self.status = Status::Streaming;
            }
            return vec![];
        }

        let mut actions = Vec::new();
        if chat_idx == 0 {
            match result {
                ChatEventResult::Done => {
                    self.terminalize_turn(MISSING_TOOL_COMPLETION);
                    self.status = Status::Idle;
                    if self.exit_on_done {
                        self.exit_request = ExitRequest::Success;
                    }
                    if self.ui_config.bell.turn_complete {
                        actions.push(Action::Bell);
                    }
                }
                ChatEventResult::Error(message) => {
                    self.status = Status::error();
                    self.notify_run_error(message.clone(), turn);
                    self.terminalize_turn(&message);
                    if self.exit_on_done {
                        self.exit_request = ExitRequest::Error;
                    }
                }
                ChatEventResult::QueueItemConsumed { .. } => unreachable!(),
                ChatEventResult::ControlComplete => {
                    self.status = Status::Idle;
                }
                ChatEventResult::CompactionDone { status, error } if standalone => {
                    self.status = match status {
                        CompactionStatus::Failed => {
                            let message =
                                format!("{COMPACTION_FAILED}: {}", error.unwrap_or_default());
                            self.notify_run_error(message, turn);
                            Status::error()
                        }
                        CompactionStatus::Completed | CompactionStatus::Cancelled => Status::Idle,
                    };
                }
                ChatEventResult::CompactionDone { .. } => {}
                ChatEventResult::Continue => {}
            }
        }
        actions
    }

    fn handle_ask(&mut self, news: AskNews) {
        match news {
            AskNews::Asked(asked) => self.show_ask(*asked),
            AskNews::Answered(answered) => {
                let ask = answered.ask;
                let was_open = self.permission_prompt.answer_key() == Some(ask)
                    || self.question.as_ref().is_some_and(|open| open.ask == ask)
                    || self.input_queue.iter().any(|open| open.ask() == Some(ask));
                self.drop_ask(ask);
                self.notify(match was_open {
                    true => Notice::info(answered.to_string()),
                    false => Notice::warn(format!("{answered} {ANSWERED_BEFORE}")),
                });
            }
            AskNews::Withdrawn(ask) => self.drop_ask(ask),
        }
    }

    /// It belongs to no run the user could have left behind: an agent waits
    /// until it is answered.
    fn show_ask(&mut self, asked: Asked) {
        let Asked {
            key: ask,
            subagent,
            question,
        } = asked;
        let is_subagent = subagent.is_some();
        let chat = subagent
            .as_ref()
            .map_or(0, |subagent| self.resolve_or_create_chat(subagent));
        self.chats[chat].retry_info = None;
        match question {
            AskedFor::Permission { tool, scopes } => {
                let demand = InputDemand {
                    kind: InputKind::Permission,
                    blocked_by_modal: self.has_modal_overlay(),
                    hold_until_submit: false,
                    perm: Some(PermissionPayload { ask, tool, scopes }),
                    question: None,
                };
                let defer = self.begin_input_demand(demand);
                if !defer && self.ui_config.bell.permission {
                    self.pending_bell = true;
                }
            }
            AskedFor::Answers(questions) => match QuestionForm::new(
                &questions,
                is_subagent.then(|| self.chats[chat].name.as_str()),
            ) {
                Ok(form) => {
                    self.begin_question(Some(Box::new(OpenQuestion { ask, form })));
                }
                Err(error) => {
                    self.notify(Notice::error(format!("{UNSHOWABLE_QUESTION}: {error}")));
                    self.answer(ask, AskAnswer::Unshowable(error));
                }
            },
            AskedFor::Login => {
                self.pending_auth.push_back(ask);
                let expired = || DisplayMessage::new(DisplayRole::Error, AUTH_EXPIRED_MSG.into());
                self.chats[chat].push(expired());
                if is_subagent {
                    self.main_chat().push(expired());
                }
            }
        }
    }

    /// Nobody is there to take an answer. The agents ask again once the session
    /// goes on.
    fn close_asks(&mut self) {
        let waiting = self.input_queue.iter().filter_map(InputDemand::ask);
        let open = self.question.as_ref().map(|question| question.ask);
        let asks: Vec<_> = waiting
            .chain(open)
            .chain(self.permission_prompt.answer_key())
            .collect();
        for ask in asks {
            self.drop_ask(ask);
        }
    }

    /// Nobody waits for the user to answer {ask} any more.
    fn drop_ask(&mut self, ask: AnswerKey) {
        self.pending_auth.retain(|pending| *pending != ask);
        self.input_queue.retain(|demand| demand.ask() != Some(ask));
        if self.permission_prompt.answer_key() == Some(ask) {
            self.permission_prompt.close();
            self.pending_dirty |= Dirty::YES;
        }
        // Cleared here, or a plugin's window that queues would pass for it.
        if self
            .question
            .take_if(|question| question.ask == ask)
            .is_some()
        {
            self.active_input = None;
        }
        self.reconcile_active();
        let dirty = self.promote_deferred_if_ready();
        self.pending_dirty |= dirty;
    }

    /// Asks {question}, or what a plugin's own window asks. False when it had
    /// to queue.
    fn begin_question(&mut self, question: Option<Box<OpenQuestion>>) -> bool {
        let defer = self.begin_input_demand(InputDemand {
            kind: InputKind::Question,
            blocked_by_modal: self.has_modal_overlay(),
            hold_until_submit: false,
            perm: None,
            question,
        });
        if !defer {
            self.transition_plan(PlanTrigger::InteractivePrompt);
        }
        if (!defer || self.question_waits()) && self.ui_config.bell.ask {
            self.pending_bell = true;
        }
        !defer
    }

    /// Shared `UiAction::OpenWin` path. Returns `true` when the window went
    /// active immediately, `false` when an input demand was queued. Non-input
    /// windows (tool output, panels, centered popups) always return `true`
    /// and keep their original focus.
    pub(crate) fn handle_open_win(
        &mut self,
        buf: Arc<SharedBuf>,
        config: FloatConfig,
        focus: bool,
        event_tx: flume::Sender<WinEvent>,
        cmd_rx: flume::Receiver<WinCommand>,
    ) -> bool {
        let is_input_demand = config.needs_input && config.split == Split::Below;
        let active = !is_input_demand || self.begin_question(None);
        let open_focus = if is_input_demand { active } else { focus };
        self.float_mgr
            .open(buf, config, open_focus, event_tx, cmd_rx);
        active
    }

    fn display_post(&mut self, subagent: Option<&SubagentInfo>, post: &Post) {
        let chat_idx = subagent.map_or(0, |subagent| {
            self.agent_chat_index
                .get(&subagent.agent_id)
                .copied()
                .unwrap_or_else(|| self.resolve_or_create_chat(subagent))
        });
        self.chats[chat_idx].push_post(post);
    }

    /// The chat that draws the call {id}, which any agent can have made.
    fn chat_with_call(&mut self, id: &str) -> Option<&mut Chat> {
        self.chats.iter_mut().find(|chat| chat.has_tool(id))
    }

    fn resolve_or_create_chat(&mut self, subagent: &SubagentInfo) -> usize {
        let refreshed = self.refresh_session_projection();
        self.pending_dirty |= Dirty::from(refreshed);
        let record = self.state.projection.agent_record(subagent.agent_id);
        let name = record.map_or_else(
            || subagent.name.clone(),
            |record| {
                record
                    .label
                    .clone()
                    .unwrap_or_else(|| record.id.to_string())
            },
        );
        let id = &subagent.parent_tool_use_id;
        if let Some(&idx) = self.agent_chat_index.get(&subagent.agent_id) {
            if !self.observed_live_agents.insert(subagent.agent_id) {
                return idx;
            }
            let chat = &mut self.chats[idx];
            chat.name = name;
            chat.model_id = subagent.model.clone();
            chat.opts = subagent.opts;
            chat.parent_agent_id = subagent.parent_agent_id;
            chat.reopen(None);
            self.sync_task_picker();
            return idx;
        }
        let idx = self.chats.len();
        self.chat_index.entry(id.clone()).or_insert(idx);
        self.agent_chat_index.insert(subagent.agent_id, idx);
        self.observed_live_agents.insert(subagent.agent_id);
        if let Some(chat) = self.chat_with_call(id) {
            chat.update_tool_summary(id, &name);
            if let Some(model) = &subagent.model {
                chat.update_tool_model(id, &model.to_string());
            }
        }
        let mut chat = Chat::new(
            name,
            self.ui_config.clone(),
            self.lua_event_handle.clone(),
            Arc::clone(&self.theme_provider),
        );
        chat.set_body_sink(self.body_sink.clone());
        chat.model_id = subagent.model.clone();
        chat.opts = subagent.opts;
        chat.subagent_id = Some(id.clone());
        chat.agent_id = Some(subagent.agent_id);
        chat.set_restore_agent(chat.agent_id);
        chat.parent_agent_id = subagent.parent_agent_id;
        chat.set_started_at_now();
        self.chats.push(chat);
        self.sync_task_picker();
        idx
    }

    pub(crate) fn is_yolo(&self) -> bool {
        self.queue
            .session()
            .is_some_and(|session| session.state().yolo)
    }

    pub(crate) fn announce_yolo(&mut self, enabled: bool) {
        self.notify(Notice::info(if enabled {
            YOLO_ENABLED
        } else {
            YOLO_DISABLED
        }));
    }

    pub(crate) fn execute_frontend_request(
        &mut self,
        request: FrontendRequest,
    ) -> Result<(FrontendAnswer, Vec<Action>), CommandError> {
        let actions = match request {
            FrontendRequest::ThemeNames => {
                let names = self.theme_provider.names();
                return Ok((FrontendAnswer { names }, vec![]));
            }
            FrontendRequest::OpenTasks => {
                self.open_tasks();
                vec![]
            }
            FrontendRequest::ResetSession => self.reset_session(),
            FrontendRequest::ToggleHelp => {
                self.help_modal.toggle();
                vec![]
            }
            FrontendRequest::FocusQueue => {
                self.queue.set_focus();
                vec![]
            }
            FrontendRequest::OpenModelPicker { agent, incarnation } => {
                self.open_agent_model_picker(activation(agent, incarnation))?;
                vec![Action::RefreshModels]
            }
            FrontendRequest::OpenThemePicker => {
                self.theme_picker.open();
                self.command_palette.finish_theme_preview(false);
                vec![]
            }
            FrontendRequest::SetTheme { name } => {
                let applied = match self.theme_provider.install(&name) {
                    Ok(()) => {
                        self.theme_provider.persist(&name);
                        self.notify(Notice::info(format!("{THEME_APPLIED_PREFIX}: {name}")));
                        true
                    }
                    Err(error) => {
                        self.notify(Notice::error(error));
                        false
                    }
                };
                self.command_palette.finish_theme_preview(applied);
                vec![]
            }
            FrontendRequest::OpenMcpPicker => {
                self.mcp_picker.open();
                vec![]
            }
            FrontendRequest::OpenLoginPicker => {
                self.login_picker.open();
                vec![]
            }
            FrontendRequest::Exit => self.quit(),
            FrontendRequest::Reload => self.quit_with(ExitRequest::Reload),
            FrontendRequest::Trust => self.trust_folder(),
        };
        Ok((FrontendAnswer::default(), actions))
    }

    /// Shows what came of a command. A prompt is drawn from its events.
    pub(crate) fn show_command_outcome(&mut self, outcome: Result<CommandOutcome, String>) {
        match outcome {
            Ok(CommandOutcome::Completed) => {}
            Ok(CommandOutcome::Prompted { admission }) => {
                if admission.starting {
                    self.record_run_start(admission.presentation);
                }
            }
            Ok(CommandOutcome::Text { text }) => self.notify(Notice::info(text)),
            Err(error) => self.notify(Notice::error(error)),
        }
    }

    pub(crate) fn hear_command_news(&mut self, news: CommandNews) {
        match news {
            CommandNews::Ran { outcome } => self.show_command_outcome(Ok(outcome)),
            CommandNews::Replied { command: _, text } => self.notify(Notice::info(text)),
            CommandNews::ModelSelected { model } => self.record_recent_model(&model),
            CommandNews::Yolo { enabled } => self.announce_yolo(enabled),
            CommandNews::ContextReloaded => self.notify(Notice::info(CONTEXT_RELOADED)),
            CommandNews::Moved { cwd } => self.apply_directory_change(cwd.into()),
            CommandNews::Failed { message } => self.notify(Notice::error(message)),
        }
    }

    pub(crate) fn open_startup_session_picker(&self) {
        self.lua_event_handle
            .fire_autocmd(SESSION_PICKER_REQUESTED_EVENT, serde_json::json!({}));
    }

    /// The app-side half of `/cd`, run once the coordinator has adopted the
    /// canonical path.
    pub(crate) fn apply_directory_change(&mut self, path: PathBuf) {
        self.refresh_session_projection();
        self.fire_session_autocmd(
            SESSION_CWD_CHANGED_EVENT,
            serde_json::json!({ "cwd": path.to_string_lossy() }),
        );
        if !self.input_box.holds_recalled_command() {
            let input = self.input_box.buffer.value();
            self.sync_command_arguments(&input, self.input_box.buffer.cursor_byte_offset());
        }
        if self.file_completion.is_active() {
            self.sync_file_completion();
        }
        self.notify(Notice::info(format!("cd {}", path.display())));
    }

    fn picker(&self, id: PickerId) -> &dyn Picker {
        match id {
            PickerId::Rewind => &self.rewind_picker,
            PickerId::Model => &self.model_picker,
            PickerId::Task => &self.task_picker,
            PickerId::Theme => &self.theme_picker,
            PickerId::Login => &self.login_picker,
            PickerId::Mcp => &self.mcp_picker,
            PickerId::Lua => &self.lua_picker,
            PickerId::Search => &self.search_modal,
            PickerId::File => &self.file_picker,
        }
    }

    fn picker_mut(&mut self, id: PickerId) -> &mut dyn Picker {
        match id {
            PickerId::Rewind => &mut self.rewind_picker,
            PickerId::Model => &mut self.model_picker,
            PickerId::Task => &mut self.task_picker,
            PickerId::Theme => &mut self.theme_picker,
            PickerId::Login => &mut self.login_picker,
            PickerId::Mcp => &mut self.mcp_picker,
            PickerId::Lua => &mut self.lua_picker,
            PickerId::Search => &mut self.search_modal,
            PickerId::File => &mut self.file_picker,
        }
    }

    fn overlays(&self) -> impl Iterator<Item = &dyn Overlay> {
        let others: [&dyn Overlay; 3] =
            [&self.help_modal, &self.float_mgr, &self.permission_prompt];
        let pickers = PickerId::DRAW_ORDER
            .into_iter()
            .map(move |id| self.picker(id) as &dyn Overlay);
        others.into_iter().chain(pickers)
    }

    /// Last user keystroke/paste is recent enough that stealing focus would
    /// interrupt mid-typing.
    pub(crate) fn is_busy(&self) -> bool {
        self.last_input.is_some_and(|t| t.elapsed() < INPUT_DEFER)
    }

    /// Clears a stale `active_input` once the active surface closed on its own
    /// (permission answered, question float dismissed). Called before any
    /// promotion check so the queue head can become promotable.
    pub(crate) fn reconcile_active(&mut self) {
        match self.active_input {
            Some(InputKind::Permission) if !self.permission_prompt.is_open() => {
                self.active_input = None;
            }
            Some(InputKind::Question) if !self.question_active() => {
                self.active_input = None;
            }
            _ => {}
        }
    }

    /// The agent behind the open permission prompt, unless its chat is the one
    /// on screen.
    pub(super) fn permission_asker(&self) -> Option<Asker> {
        let chat = self.chat_of(self.permission_prompt.answer_key()?.agent_id)?;
        (chat != self.resolve_render_chat()).then(|| Asker {
            name: self.chats[chat].name.clone(),
            named_by_model: chat != 0,
        })
    }

    pub(crate) fn permission_active(&self) -> bool {
        self.active_input == Some(InputKind::Permission) && self.permission_prompt.is_open()
    }

    pub(crate) fn question_active(&self) -> bool {
        self.form_active() || self.question_window_active()
    }

    /// The `question` tool's form is open, in place of the input box.
    pub(crate) fn form_active(&self) -> bool {
        self.active_input == Some(InputKind::Question) && self.question.is_some()
    }

    /// A popup that opened over the form goes before it.
    fn form_has_keys(&self) -> bool {
        self.form_active() && !self.float_mgr.popup_focused()
    }

    /// A plugin's own below-split input window has the keyboard.
    pub(crate) fn question_window_active(&self) -> bool {
        self.active_input == Some(InputKind::Question)
            && self.question.is_none()
            && self.float_mgr.below_is_input()
    }

    /// The question that gets the next key. `None` when what
    /// [`Self::dispatch_overlay`] asks first gets it.
    pub(crate) fn question_with_keys(&self) -> Option<QuestionId> {
        let asked_first =
            self.phase.is_rewinding() || self.rewind_picker.is_open() || self.help_modal.is_open();
        if asked_first || !self.question_active() {
            return None;
        }
        match &self.question {
            Some(question) => self
                .form_has_keys()
                .then_some(QuestionId::Asked(question.ask)),
            None => self.float_mgr.focused_form().map(QuestionId::Window),
        }
    }

    pub(crate) fn any_input_active(&self) -> bool {
        self.permission_active() || self.question_active()
    }

    /// A question never takes the keys from a popup the user is in: Esc or
    /// Enter meant for the popup would dismiss or answer it.
    fn waits_for_popup(&self, kind: InputKind) -> bool {
        kind == InputKind::Question && self.float_mgr.popup_focused()
    }

    /// A question shows as soon as the focused popup closes.
    pub(crate) fn question_waits(&self) -> bool {
        self.input_queue
            .iter()
            .any(|demand| !demand.hold_until_submit && self.waits_for_popup(demand.kind))
    }

    /// Time until the deferral window (2s after the last keystroke) elapses.
    pub(crate) fn defer_remaining(&self) -> Duration {
        self.last_input
            .map(|t| INPUT_DEFER.saturating_sub(t.elapsed()))
            .unwrap_or(Duration::ZERO)
    }

    /// The single arbitration entry point. Returns `true` when the demand was
    /// queued (caller must not open/ring/transition); `false` when it went
    /// active immediately. The prompt and the form are opened here on the
    /// active path; a plugin's window is opened by the caller.
    pub(crate) fn begin_input_demand(&mut self, demand: InputDemand) -> bool {
        if self.is_busy()
            || self.any_input_active()
            || !self.input_queue.is_empty()
            || self.waits_for_popup(demand.kind)
        {
            self.input_queue.push_back(demand);
            return true;
        }
        self.active_input = Some(demand.kind);
        self.question = demand.question;
        if let Some(perm) = demand.perm {
            self.permission_prompt
                .open_request(perm.ask, perm.tool, perm.scopes);
        }
        false
    }

    /// Pops the queue head and activates it once the user is idle or the modal
    /// that was blocking it has closed. Idempotent; sets `pending_bell` on a
    /// promotion (the event loop drains it).
    pub(crate) fn promote_deferred_if_ready(&mut self) -> Dirty {
        self.reconcile_active();
        if self.question_window_active() && !self.float_mgr.is_focused() {
            self.float_mgr.focus_input_window();
        }
        if self.any_input_active() {
            return Dirty::NO;
        }
        // A submit arms the release once, even for the auto-idle path; consume
        // it here so it cannot leak into later promotions.
        let released = mem::take(&mut self.submit_released);
        while let Some((kind, is_ask, blocked_by_modal, hold_until_submit)) =
            self.input_queue.front().map(|d| {
                let is_ask = d.ask().is_some();
                (d.kind, is_ask, d.blocked_by_modal, d.hold_until_submit)
            })
        {
            // A queued window that already closed is stale: drop it.
            if !is_ask && !self.float_mgr.below_is_input() {
                self.input_queue.pop_front();
                continue;
            }
            // An Alt+M hold ignores the idle/blocking-modal timers and waits
            // for the user's next submit.
            let ready = if hold_until_submit {
                released
            } else {
                !self.waits_for_popup(kind)
                    && (!self.is_busy() || (blocked_by_modal && !self.has_modal_overlay()))
            };
            if !ready {
                return Dirty::NO;
            }
            let d = self.input_queue.pop_front().expect("front checked above");
            return self.activate_deferred_input(d);
        }
        Dirty::NO
    }

    fn activate_deferred_input(&mut self, d: InputDemand) -> Dirty {
        self.active_input = Some(d.kind);
        let bell = match d.kind {
            InputKind::Permission => {
                if let Some(perm) = d.perm {
                    self.permission_prompt
                        .open_request(perm.ask, perm.tool, perm.scopes);
                }
                self.ui_config.bell.permission
            }
            InputKind::Question => {
                self.question = d.question;
                if self.question.is_none() {
                    self.float_mgr.focus_input_window();
                }
                self.transition_plan(PlanTrigger::InteractivePrompt);
                self.ui_config.bell.ask
            }
        };
        if bell {
            self.pending_bell = true;
        }
        Dirty::YES
    }

    /// Alt+M toggles: defer the active input surface, or restore one this key
    /// deferred earlier (a hold-until-submit demand at the queue head).
    pub(crate) fn toggle_defer_input(&mut self) -> bool {
        if self.defer_active_input() {
            return true;
        }
        if !self
            .input_queue
            .front()
            .is_some_and(|d| d.hold_until_submit)
        {
            return false;
        }
        // Arm the submit release so `promote_deferred_if_ready` treats the held
        // head as ready regardless of idle/modal timers.
        self.submit_released = true;
        let dirty = self.promote_deferred_if_ready();
        self.pending_dirty |= dirty;
        true
    }

    /// Alt+M: hide the active input surface and hold it until the user's next
    /// submit (instead of the 2s idle timer). Returns `false` when nothing was
    /// active. The surface is re-promoted by `promote_deferred_if_ready` once
    /// `submit_released` is armed by a keyboard submit.
    pub(crate) fn defer_active_input(&mut self) -> bool {
        if self.permission_active() {
            let demand = InputDemand {
                kind: InputKind::Permission,
                blocked_by_modal: false,
                hold_until_submit: true,
                perm: Some(self.active_permission_payload()),
                question: None,
            };
            self.permission_prompt.close();
            self.active_input = None;
            self.input_queue.push_back(demand);
            return true;
        }
        if self.question_active() {
            let question = self.question.take();
            if question.is_none() {
                self.float_mgr.release_focus();
            }
            self.active_input = None;
            self.input_queue.push_back(InputDemand {
                kind: InputKind::Question,
                blocked_by_modal: false,
                hold_until_submit: true,
                perm: None,
                question,
            });
            return true;
        }
        false
    }

    /// Snapshots the open permission prompt into a queueable payload. Only
    /// called while `permission_active()`, so the prompt is guaranteed open.
    fn active_permission_payload(&self) -> PermissionPayload {
        match &self.permission_prompt {
            PermissionPrompt::Open {
                ask, tool, scopes, ..
            } => PermissionPayload {
                ask: *ask,
                tool: tool.clone(),
                scopes: scopes.clone(),
            },
            PermissionPrompt::Closed => unreachable!("permission_active requires an open prompt"),
        }
    }

    /// Drains the bell owed by a promotion/arrival. The event loop rings it.
    pub fn take_pending_bell(&mut self) -> bool {
        mem::take(&mut self.pending_bell)
    }

    /// A below-split input window that is *not* the active surface (queued).
    pub(crate) fn below_input_hidden(&self) -> bool {
        self.float_mgr.below_is_input() && !self.question_window_active()
    }

    /// A manually deferred (Alt+M) input demand is waiting in the queue.
    pub(crate) fn held_input_pending(&self) -> bool {
        self.input_queue.iter().any(|d| d.hold_until_submit)
    }

    pub fn any_overlay_open(&self) -> bool {
        self.form_active() || self.overlays().any(|o| o.is_open())
    }

    /// Derived fresh every time rather than snapshotted on open: output can
    /// land behind the modal, and a `!` shell command streams into a segment
    /// that already existed without ever setting [`Status::Streaming`]. The
    /// copy is cheaper than the match pass that follows it over the same bytes.
    fn refresh_search_matches(&mut self) {
        let chat = &mut self.chats[self.active_chat];
        self.search_modal.update_matches(|| chat.search_texts());
        sync_search_highlight(&self.search_modal, chat);
    }

    /// True when the agent is parked on user input. Drives the `needs_input`
    /// session status.
    pub(crate) fn awaiting_input(&self) -> bool {
        self.permission_active()
            || !self.pending_auth.is_empty()
            || self.question_active()
            || self.question_waits()
    }

    /// True when a plugin window or list that an agent opened has the keys.
    pub(crate) fn plugin_window_awaited(&self) -> bool {
        self.float_mgr.is_awaited() || (self.lua_picker.is_open() && self.lua_picker.awaited)
    }

    /// A modal overlay (e.g. the `/model` picker) is open. Neither the
    /// permission prompt (non-modal) nor a deferred question float
    /// (`focused_id == None`, so not `Overlay::is_open`) self-counts.
    pub fn has_modal_overlay(&self) -> bool {
        self.form_active() || self.overlays().any(|o| o.is_open() && o.is_modal())
    }

    /// Closes what closes without a word. The permission prompt and the
    /// question form do not: an agent waits for their answer.
    pub fn close_all_overlays(&mut self) {
        self.rewind_offer = None;
        self.close_model_picker();
        self.close_command_palette();
        self.file_completion.close();
        let others: [&mut dyn Overlay; 2] = [&mut self.help_modal, &mut self.float_mgr];
        for overlay in others {
            overlay.close();
        }
        for id in PickerId::DRAW_ORDER {
            self.picker_mut(id).close();
        }
    }

    pub(crate) fn reconcile_bar(&mut self) -> Dirty {
        self.bar.poll(self.bar_reader.load_full())
    }

    /// What the clock moves in the bar items the last frame placed. An item
    /// the fit hid, or one in a top bar without a row, owes no frame; a
    /// snapshot that changes what shows repaints on its own.
    fn bar_cadence(&self) -> Cadence {
        let spans = self
            .drawn_bar_items()
            .flat_map(|(drawn, entry)| drawn.content(entry));
        bar::cadence(spans, bar::Clock::now().unix_ms)
    }

    /// The global toasts that this tab's worker has open.
    pub(crate) fn global_toasts(&self) -> Vec<Arc<ToastEntry>> {
        let snapshot = self.toast_reader.load_full();
        let entries = snapshot.entries.iter();
        entries
            .filter(|entry| entry.spec.scope == ToastScope::Global)
            .cloned()
            .collect()
    }

    /// Shows the toasts of {others} here too.
    pub(crate) fn share_toasts(&mut self, others: Vec<OtherToast>) -> Dirty {
        let own = self.toasts.get();
        let own = own.into_iter().flat_map(|snapshot| &snapshot.entries);
        let own = own.filter(|entry| entry.spec.scope == ToastScope::Global);
        self.shared_toasts.update(own, others)
    }

    /// Tells every worker that has the toast.
    pub(crate) fn toast_event(&self, id: u32, event: ToastEvent) {
        if !self.shared_toasts.tell(id, &event) {
            self.lua_event_handle.toast_event(id, event);
        }
    }

    /// The toasts the last frame drew, which are the ones whose timers run.
    pub(crate) fn shown_toasts(&self) -> impl Iterator<Item = &ToastEntry> + Clone {
        let entries = self
            .toasts
            .get()
            .map_or(&[][..], |snapshot| &snapshot.entries[..]);
        self.hits.toasts().filter_map(move |id| {
            let mut own = entries.iter().map(Arc::as_ref);
            let mut shared = self.shared_toasts.entries();
            own.find(|entry| entry.id == id)
                .or_else(|| shared.find(|entry| entry.id == id))
        })
    }

    pub(crate) fn tick_at(&mut self, now: Instant) -> Dirty {
        self.poll_stored_state();
        // `|` never short-circuits: every poller must run on every tick.
        let mut dirty = mem::take(&mut self.pending_dirty)
            | self.float_mgr.tick()
            | self.lua_picker.tick()
            | self.tick_edge_scroll()
            | self.tick_error_expiry()
            | self.poll_image_paste()
            | self.input_box.poll_files()
            | self.mcp_picker.refresh()
            | self.poll_models()
            | self.hints.poll(self.hint_reader.load_full())
            | self.reconcile_bar()
            | self.toasts.poll(self.toast_reader.load_full())
            | self.tick_file_picker()
            | self.tick_file_completion()
            | self.command_palette.tick(self.model_picker.recents());
        dirty |= self.tick_chats();
        dirty |= self.sync_message_labels();
        while let Some(shown) = self.chats[0].take_splash_event() {
            // The autocmd is fire-and-forget; repainting is the frame pull's
            // job (which already reports dirty), so the event itself owes none.
            self.fire_session_autocmd(
                if shown { "SplashShown" } else { "SplashHidden" },
                serde_json::json!({}),
            );
        }
        // `float_mgr.tick` above may have closed the active question float; the
        // promote call reconciles that, then pops the queue head when idle.
        dirty |= self.promote_deferred_if_ready();
        dirty |= self.open_waiting_plan_form();
        dirty |= self.tick_middle_scroll_at(now);
        dirty
    }

    /// Stops the splash until the next frame draws it again.
    pub(crate) fn hide_splash(&mut self) {
        self.chats.iter_mut().for_each(Chat::hide_splash);
    }

    fn open_waiting_plan_form(&mut self) -> Dirty {
        if !self.plan_form.is_waiting() || self.is_busy() {
            return Dirty::NO;
        }
        self.plan_form.open();
        Dirty::YES
    }

    fn tick_chats(&mut self) -> Dirty {
        let shown = self.resolve_render_chat();
        Dirty::any(self.chats.iter_mut().enumerate().map(|(index, chat)| {
            if index != shown {
                chat.hide_splash();
            }
            chat.tick()
        }))
    }

    fn sync_message_labels(&mut self) -> Dirty {
        let arrived = self.message_labels.poll();
        let refreshed = self.refresh_session_projection();
        self.message_labels.observe(&self.state.projection);
        let root = self.state.projection.root_agent_id();
        let labels = &mut self.message_labels;
        Dirty::from(arrived || refreshed)
            | Dirty::any(
                self.chats
                    .iter_mut()
                    .map(|chat| chat.sync_labels(root, labels)),
            )
    }

    fn tick_file_picker(&mut self) -> Dirty {
        let (dirty, notice) = self.file_picker.tick();
        if let Some(notice) = notice {
            self.notify(notice);
        }
        let action = self.file_picker.take_waiting_enter();
        dirty | self.finish_file_picker(action)
    }

    /// Closes the file picker when {action} is what it ends with.
    fn finish_file_picker(&mut self, action: FilePickerModalAction) -> Dirty {
        let chosen = match action {
            FilePickerModalAction::Consumed => return Dirty::NO,
            FilePickerModalAction::Select(path) => Some(path),
            FilePickerModalAction::Close => None,
        };
        self.file_picker.close();
        if let Some(path) = chosen
            && let InputAction::PaletteSync(val) = self.input_box.handle_paste_with_spaces(&path)
        {
            self.pending_dirty |= self.command_palette.sync(&val);
            self.sync_command_arguments(&val, self.input_box.buffer.cursor_byte_offset());
            self.sync_file_completion();
        }
        Dirty::YES
    }

    fn tick_file_completion(&mut self) -> Dirty {
        let (dirty, failure) = self.file_completion.tick();
        if let Some(failure) = failure {
            self.notify(Notice::error(failure));
        }
        dirty
    }

    /// What moves with the clock alone; changes that come from arriving data
    /// are reported by [`Self::tick`] instead. Overlays answer as a group, so
    /// adding one to [`Self::overlays`] is enough.
    pub fn cadence(&self) -> Cadence {
        Cadence::any([
            Cadence::when(
                self.middle_scroll.is_some(),
                Cadence::after(MIDDLE_SCROLL_INTERVAL),
            ),
            Cadence::any(self.overlays().map(Overlay::cadence)),
            self.bar_cadence(),
            self.selection_state
                .as_ref()
                .map_or(Cadence::IDLE, SelectionState::cadence),
            self.file_completion.cadence(),
            self.command_palette.cadence(),
            Cadence::any(self.chats.iter().map(Chat::cadence)),
            Cadence::when(self.message_labels.is_pending(), Cadence::PENDING),
            Cadence::when(self.input_box.awaits_files(), Cadence::PENDING),
            // Wake precisely at the 2s idle mark to promote a queued demand,
            // unless its head waits for the user rather than the clock.
            Cadence::when(
                !self.any_input_active()
                    && self.input_queue.front().is_some_and(|demand| {
                        !demand.hold_until_submit && !self.waits_for_popup(demand.kind)
                    }),
                Cadence::after(self.defer_remaining()),
            ),
            Cadence::when(
                self.plan_form.is_waiting(),
                Cadence::after(self.defer_remaining()),
            ),
        ])
    }

    /// Finishes only the main turn's tools; descendants own their terminal events.
    fn terminalize_turn(&mut self, message: &str) {
        self.chats[0].fail_in_progress_except(message.into(), self.shell.active_ids());
        self.sync_task_picker();
    }

    fn route_paste(&mut self, text: &str) {
        if self.phase.is_rewinding() {
            return;
        }
        if self.rewind_picker.handle_paste(text) {
            return;
        }
        if self.permission_active() {
            self.permission_prompt.handle_paste(text);
            return;
        }
        if self.help_modal.is_open() {
            return;
        }
        if self.form_has_keys() {
            if let Some(question) = &mut self.question {
                question.form.handle_paste(text);
            }
            return;
        }
        if self.float_mgr.is_focused() {
            self.float_mgr.handle_paste(text);
            return;
        }
        if self.plan_approval_pending {
            return;
        }
        if self.model_picker.is_open() && self.plan_form_active() {
            self.model_picker.handle_paste(text);
            return;
        }
        if self.plan_form_active() {
            return;
        }
        if self.lua_picker.handle_paste(text) {
            return;
        }
        if self.float_mgr.handle_paste(text) {
            return;
        }
        if self.search_modal.handle_paste(text) {
            self.refresh_search_matches();
            return;
        }
        for id in PickerId::PASTE_ORDER {
            if self.picker_mut(id).handle_paste(text) {
                return;
            }
        }
        if self.input_wake_pending() || self.attach_pasted_images(text) {
            return;
        }
        if let InputAction::PaletteSync(val) = self.input_box.handle_paste(text) {
            self.pending_dirty |= self.command_palette.sync(&val);
            self.sync_command_arguments(&val, self.input_box.buffer.cursor_byte_offset());
            self.sync_file_completion();
        }
    }

    fn attach_pasted_images(&mut self, text: &str) -> bool {
        if text.is_empty() {
            if self.image_paste_rx.is_empty() {
                self.start_image_paste();
            }
            return true;
        }
        let Some(images) = image::listed_images(text) else {
            return false;
        };
        for (path, media_type) in images {
            self.start_file_image_paste(path, media_type);
        }
        true
    }

    fn handle_plan_form_action(&mut self, action: PlanFormAction) -> Vec<Action> {
        match action {
            PlanFormAction::UseCurrentModel => {
                self.stage_plan_selection(ModelSelectionPatch::default());
                vec![]
            }
            PlanFormAction::OpenModelPicker => {
                self.open_model_picker(ModelPickerPurpose::PlanImplementation);
                vec![Action::RefreshModels]
            }
            PlanFormAction::Consumed | PlanFormAction::Passthrough => vec![],
            PlanFormAction::Hide => {
                self.plan_form.hide();
                vec![]
            }
            PlanFormAction::OpenEditor => match self
                .selected_agent_id()
                .filter(|_| self.focused_plan_path().is_some())
            {
                Some(agent) => vec![Action::EditPlan(agent)],
                None => {
                    self.notify(Notice::warn(FLASH_NO_PLAN));
                    vec![]
                }
            },
            PlanFormAction::Implement => self.implement_plan(false),
            PlanFormAction::ClearAndImplement => self.implement_plan(true),
        }
    }

    fn implement_plan(&mut self, clear_context: bool) -> Vec<Action> {
        let Some(path) = self.focused_plan_path() else {
            self.notify(Notice::warn(FLASH_NO_PLAN));
            return vec![];
        };
        self.plan_approval_pending = true;
        vec![Action::ApprovePlan {
            clear_context,
            selection: self.plan_form.implementation_selection().clone(),
            model_picked: self.plan_form.model_picked(),
            parallel: self.plan_form.parallel(),
            path,
        }]
    }

    /// How plan forms, inputs and drafts name the chat of `target`: the main
    /// chat goes without an id.
    pub(crate) fn chat_key(&self, target: AgentId) -> Option<AgentId> {
        (self.chats.first().and_then(|chat| chat.agent_id) != Some(target)).then_some(target)
    }

    pub(crate) fn clear_plan_approval_pending(&mut self, target: AgentId) {
        if let Some((_, pending)) = self.plan_form_entry(self.chat_key(target)) {
            *pending = false;
        }
    }

    pub(crate) fn finish_child_plan_approval(&mut self, target: AgentId) {
        if let Some((form, pending)) = self.plan_form_entry(self.chat_key(target)) {
            form.reset();
            *pending = false;
        }
    }

    pub(crate) fn record_plan_implementation(
        &mut self,
        run_id: u64,
        content: String,
        path: String,
        prompt: String,
    ) {
        self.state.plan = PlanState::None;
        self.main_chat().push(DisplayMessage::plan(content, path));
        self.main_chat().show_user_message(prompt, vec![]);
        self.record_run_start(run_id);
    }
}

fn say_in(chat: &mut Chat, text: &str) {
    chat.flush();
    chat.push(DisplayMessage::new(DisplayRole::Error, text.to_owned()));
}

fn is_streaming_stop_key(key: KeyEvent) -> bool {
    key::QUIT.matches(key) || key.code == KeyCode::Esc
}

fn sync_search_highlight(modal: &SearchModal, chat: &mut Chat) {
    if let Some(row) = modal.current_row() {
        chat.scroll_to_row(row);
    }
}
