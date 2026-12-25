//! Every method of the worker protocol: its text, who takes it, what it carries
//! and what it is answered with. The standard ACP methods are in
//! [`acp`](crate::acp).

use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, from_value};

use crate::aside::{AsideCancel, AsideNewsParams, AsideParams};
use crate::ask::{Answered, AuthRequiredParams, QuestionParams, QuestionResult, Withdrawn};
use crate::command::{
    CommandList, CommandNewsParams, CommandOutcome, CommandRunParams, CompleteParams,
    CompletionEventParams, CompletionUpdate, FrontendAnswer, FrontendParams,
};
use crate::config::{ConfigState, ConfigureParams, Configured};
use crate::event::{RootNewsParams, SessionEventParams};
use crate::files::{
    FilesCancel, FilesCompleteParams, FilesCompletion, FilesExist, FilesExistParams, FilesList,
    FilesListParams,
};
use crate::frontend::{
    Autocmd, ChatClosed, ClientNotice, ClockFormatParams, LabelParams, LabelResult, SessionClosed,
    SessionRestored, VersionInfo, WorkerNotice,
};
use crate::hello::{ClientsParams, HelloParams, HelloResult};
use crate::input::{
    Admitted, BackgroundParams, BackgroundResult, Cancelled, CompactParams, DraftParams,
    InputState, ShellCancel, ShellNewsParams, ShellParams, TitleParams, WakeParams,
};
use crate::key::{KeymapPress, KeymapSnapshot};
use crate::login::{LoginAnswer, LoginNewsParams, LoginParams};
use crate::mcp::{McpList, McpToggle};
use crate::mode::ModeList;
use crate::model::{
    AssignTierParams, CapabilitiesParams, ModelCapabilities, ModelEntry, ModelList,
};
use crate::plan::{
    ApproveCancel, ApproveParams, Approved, PlanContent, PlanEditParams, PlanParams, PlanReadParams,
};
use crate::queue::{QueueList, QueueListParams, QueueRemoveParams, QueueRemoveResult};
use crate::reference::{ExpandParams, Expansion, ReferenceList, ReferenceListParams};
use crate::rewind::{RewindCancel, RewindCommit, RewindOffer, RewindParams, RewindResult};
use crate::rpc::{CodecError, encode_notification};
use crate::session::{
    CloseParams, Closed, DeleteParams, Handover, HoldParams, Interrupted, ListParams, OpenParams,
    OpenedSession, RetitleParams, SessionNotify, SessionRow, SessionState, ShutdownResult,
    StorageState,
};
use crate::splash::{SplashHide, SplashShow, SplashTaken, SplashUpdate};
use crate::state::{StateGetParams, StateSetParams, StateStored, StateValue};
use crate::status::{BarClick, BarSnapshot, HintSnapshot, ToastEventParams, ToastSnapshot};
use crate::subscribe::{
    JournalEvent, JournalSaved, JournalStart, SessionParams, SubscribeParams, SubscribeResult,
};
use crate::tool::{
    Appearance, ToolBody, ToolBodyParams, ToolBufResync, ToolBufUpdate, ToolClick, ToolHeaders,
    ToolHeadersParams, ToolRedrawn,
};
use crate::ui::{EditorSave, PickerEventParams, UiAction};
use crate::view::ViewSnapshot;
use crate::window::{
    WindowCommandParams, WindowEventParams, WindowOpen, WindowResync, WindowUpdate,
};

/// What a method carries. Its type has the name of its constant.
pub trait Method: 'static {
    const NAME: &'static str;
    type Params: Serialize + DeserializeOwned;
}

/// A method that is answered.
pub trait RequestMethod: Method {
    type Result: Serialize + DeserializeOwned + Send + 'static;
}

/// Who takes a message. What a session takes and sends keeps its order, and
/// needs a subscription.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Route {
    ToWorker,
    ToSession,
    FromWorker,
    FromSession,
}

pub struct MethodInfo {
    pub name: &'static str,
    pub route: Route,
    pub is_request: bool,
    pub marks: &'static [Mark],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mark {
    /// Only something the user did makes a client send it, so that client is
    /// the active one from then on.
    ByUser,
    /// Says how the client is from now on. A client that lost its worker says
    /// the last one again.
    Kept,
    /// Says what the client shows. Plugins see that of the active client.
    Shown,
}

impl MethodInfo {
    pub fn is(&self, mark: Mark) -> bool {
        self.marks.contains(&mark)
    }
}

/// `"text" => NAME: Route(Params) -> Result, Mark;`, where a notification has no
/// result. It makes a constant and a type of that name, so that
/// `match` arms and `read::<NAME>` say the same word.
macro_rules! methods {
    ($(
        $(#[$doc:meta])*
        $text:literal => $name:ident: $route:ident($params:ty) $(-> $result:ty)? $(, $mark:ident)*;
    )*) => {
        $(
            $(#[$doc])*
            pub const $name: &str = $text;
            #[allow(non_camel_case_types)]
            pub struct $name {}
            impl $crate::method::Method for $name {
                const NAME: &'static str = $text;
                type Params = $params;
            }
            $(impl $crate::method::RequestMethod for $name {
                type Result = $result;
            })?
        )*
        pub const METHODS: &[$crate::method::MethodInfo] = &[$(
            $crate::method::MethodInfo {
                name: $text,
                route: $crate::method::Route::$route,
                is_request: $crate::method::methods!(@is_request $($result)?),
                marks: &[$($crate::method::Mark::$mark),*],
            },
        )*];
    };
    (@is_request) => { false };
    (@is_request $result:ty) => { true };
}
pub(crate) use methods;

pub fn find(name: &str) -> Option<&'static MethodInfo> {
    let mut methods = METHODS.iter().chain(crate::acp::METHODS);
    methods.find(|method| method.name == name)
}

pub fn read<M: Method>(params: Value) -> Result<M::Params, CodecError> {
    Ok(from_value(params)?)
}

/// The notification as one line.
pub fn notice<M: Method>(params: &M::Params) -> Result<String, CodecError> {
    encode_notification(M::NAME, params)
}

methods! {
    /// First on every connection.
    "_makima/hello" => HELLO: ToWorker(HelloParams) -> HelloResult;
    /// Answered once the worker is done with every message sent before it.
    "_makima/sync" => SYNC: ToWorker(()) -> ();

    /// Refused for a session the worker does not have open. Sent again, it starts
    /// a new stream in place of the last.
    "_makima/subscribe" => SUBSCRIBE: ToWorker(SubscribeParams) -> SubscribeResult;
    "_makima/unsubscribe" => UNSUBSCRIBE: ToWorker(SessionParams);
    /// Ends a subscription, because another client closed the session.
    "_makima/unsubscribed" => UNSUBSCRIBED: FromWorker(SessionParams);
    /// A session the worker has open already is answered as it is.
    "_makima/session/open" => SESSION_OPEN: ToWorker(OpenParams) -> OpenedSession, ByUser;
    /// Lets the agents of an opened session run, once the client shows it.
    "_makima/session/activate" => SESSION_ACTIVATE: ToWorker(SessionParams);
    /// Answered once the session is saved and released.
    "_makima/session/close" => SESSION_CLOSE: ToWorker(CloseParams) -> Closed;
    /// Answered once the session is gone, open or not.
    "_makima/session/delete" => SESSION_DELETE: ToWorker(DeleteParams) -> ();
    /// Newest first.
    "_makima/session/list" => SESSION_LIST: ToWorker(ListParams) -> Vec<SessionRow>;
    /// For a session that is not open.
    "_makima/session/retitle" => SESSION_RETITLE: ToWorker(RetitleParams) -> ();
    /// Ends every session. A worker that loses its last client does the same by
    /// itself.
    "_makima/shutdown" => SHUTDOWN: ToWorker(()) -> ShutdownResult;
    /// For a new client and on every change.
    "_makima/storage" => STORAGE: FromWorker(StorageState);
    /// For a new client and on every change.
    "_makima/handover" => HANDOVER: FromWorker(Handover);
    /// To the worker's owner, on every change.
    "_makima/clients" => CLIENTS: FromWorker(ClientsParams);
    "_makima/notice" => WORKER_NOTICE: FromWorker(WorkerNotice);

    /// For a new client and on every change.
    "_makima/mcp/list" => MCP_LIST: FromWorker(McpList);
    "_makima/mcp/toggle" => MCP_TOGGLE: ToWorker(McpToggle);

    /// Answered like a subscription, once the whole journal was sent again.
    "_makima/journal/replay" => JOURNAL_REPLAY: ToSession(SessionParams) -> SubscribeResult;
    "_makima/journal/start" => JOURNAL_START: FromSession(JournalStart);
    "_makima/journal" => JOURNAL: FromSession(JournalEvent);
    "_makima/journal/saved" => JOURNAL_SAVED: FromSession(JournalSaved);
    "_makima/session/event" => SESSION_EVENT: FromSession(SessionEventParams);
    "_makima/session/root" => SESSION_ROOT: FromSession(RootNewsParams);
    /// Answered once the client got all that happened in the session before it.
    "_makima/session/sync" => SESSION_SYNC: ToSession(SessionParams) -> ();
    /// Answered once all that happened in the session before it is saved. A write that fails is tried
    /// again for as long as that takes, so it can be a while.
    "_makima/session/flush" => SESSION_FLUSH: ToSession(SessionParams) -> ();

    "_makima/session/input" => SESSION_INPUT: FromSession(InputState);
    "_makima/session/config" => SESSION_CONFIG: FromSession(ConfigState);
    /// Answered once the change is saved.
    "_makima/session/configure" => SESSION_CONFIGURE: ToSession(ConfigureParams) -> Configured, ByUser;
    "_makima/session/state" => SESSION_STATE: FromSession(SessionState);
    "_makima/session/interrupted" => SESSION_INTERRUPTED: ToSession(SessionParams) -> Interrupted;
    /// From a client that leaves with the run, or waits for the user in a window.
    "_makima/session/hold" => SESSION_HOLD: ToSession(HoldParams);
    /// Answered once the journal has the change.
    "_makima/session/plan" => SESSION_PLAN: ToSession(PlanParams) -> ();
    "_makima/session/plan/read" => PLAN_READ: ToSession(PlanReadParams) -> PlanContent;
    /// Answered after everything that led to it.
    "_makima/session/plan/approve" => PLAN_APPROVE: ToSession(ApproveParams) -> Approved, ByUser;
    "_makima/session/plan/approve/cancel" => PLAN_APPROVE_CANCEL: ToSession(ApproveCancel);
    "_makima/session/admitted" => SESSION_ADMITTED: FromSession(Admitted);
    "_makima/session/cancelled" => SESSION_CANCELLED: FromSession(Cancelled);
    /// Ends the turn of every agent as a cancel does. What waits is held until the
    /// next prompt.
    "_makima/session/stop" => SESSION_STOP: ToSession(SessionParams);
    /// Answered once the compaction is queued.
    "_makima/session/compact" => SESSION_COMPACT: ToSession(CompactParams) -> (), ByUser;
    /// Moves a running tool call to the background.
    "_makima/session/background" => SESSION_BACKGROUND: ToSession(BackgroundParams) -> BackgroundResult;
    /// Answered once the agent takes input.
    "_makima/session/wake" => SESSION_WAKE: ToSession(WakeParams) -> ();
    "_makima/session/shell/run" => SHELL_RUN: ToSession(ShellParams), ByUser;
    "_makima/session/shell/cancel" => SHELL_CANCEL: ToSession(ShellCancel);
    "_makima/session/shell/news" => SHELL_NEWS: FromSession(ShellNewsParams);
    "_makima/session/draft" => SESSION_DRAFT: ToSession(DraftParams);
    /// Saves the session although it has no message yet.
    "_makima/session/save" => SESSION_SAVE: ToSession(SessionParams);
    "_makima/session/title" => SESSION_TITLE: ToSession(TitleParams);
    "_makima/session/rewind" => REWIND: ToSession(RewindParams) -> RewindOffer, ByUser;
    "_makima/session/rewind/commit" => REWIND_COMMIT: ToSession(RewindCommit) -> RewindResult;
    "_makima/session/rewind/cancel" => REWIND_CANCEL: ToSession(RewindCancel);
    /// Followed by news until the login is over.
    "_makima/session/login" => LOGIN: ToSession(LoginParams);
    "_makima/session/login/answer" => LOGIN_ANSWER: ToSession(LoginAnswer);
    "_makima/session/login/cancel" => LOGIN_CANCEL: ToSession(LoginParams);
    "_makima/session/login/news" => LOGIN_NEWS: FromSession(LoginNewsParams);
    /// Answered once the question was taken.
    "_makima/session/aside" => ASIDE: ToSession(AsideParams) -> ();
    "_makima/session/aside/cancel" => ASIDE_CANCEL: ToSession(AsideCancel);
    "_makima/session/aside/news" => ASIDE_NEWS: FromSession(AsideNewsParams);

    "_makima/queue/list" => QUEUE_LIST: ToSession(QueueListParams) -> QueueList;
    "_makima/queue/remove" => QUEUE_REMOVE: ToSession(QueueRemoveParams) -> QueueRemoveResult;

    "_makima/tool/buf" => TOOL_BUF: FromSession(ToolBufUpdate);
    /// When a diff did not fit.
    "_makima/tool/buf/resync" => TOOL_BUF_RESYNC: ToSession(ToolBufResync);
    "_makima/tool/body" => TOOL_BODY: ToWorker(ToolBodyParams) -> ToolBody;
    "_makima/tool/headers" => TOOL_HEADERS: ToSession(ToolHeadersParams) -> ToolHeaders;
    "_makima/tool/click" => TOOL_CLICK: ToWorker(ToolClick), ByUser;
    /// When a click drew a finished body again.
    "_makima/tool/redrawn" => TOOL_REDRAWN: FromWorker(ToolRedrawn);
    /// Before the first request for a body and on every change.
    "_makima/appearance" => APPEARANCE: ToWorker(Appearance), Kept, Shown;

    /// To every client.
    "_makima/question" => QUESTION: FromSession(QuestionParams) -> QuestionResult;
    /// To every client, answered once the login was renewed.
    "_makima/auth/required" => AUTH_REQUIRED: FromSession(AuthRequiredParams) -> ();
    /// To the clients that lost the race.
    "_makima/answered" => ANSWERED: FromSession(Answered);
    /// To the clients that show an ask the session took back.
    "_makima/ask/withdrawn" => ASK_WITHDRAWN: FromSession(Withdrawn);

    "_makima/ui/win/open" => WIN_OPEN: FromWorker(WindowOpen);
    "_makima/ui/win/update" => WIN_UPDATE: FromWorker(WindowUpdate);
    "_makima/ui/win/command" => WIN_COMMAND: FromWorker(WindowCommandParams);
    "_makima/ui/win/event" => WIN_EVENT: ToWorker(WindowEventParams);
    "_makima/ui/win/resync" => WIN_RESYNC: ToWorker(WindowResync);

    /// Answered once the user is done and the plan is saved, or no editor opened.
    "_makima/ui/plan/edit" => PLAN_EDIT: ToWorker(PlanEditParams) -> (), ByUser;
    /// Answered once the text is in the file.
    "_makima/ui/editor/save" => EDITOR_SAVE: ToWorker(EditorSave) -> (), ByUser;
    "_makima/ui/splash/show" => SPLASH_SHOW: ToWorker(SplashShow);
    "_makima/ui/splash/update" => SPLASH_UPDATE: FromWorker(SplashUpdate);
    /// Asks for the next frame.
    "_makima/ui/splash/taken" => SPLASH_TAKEN: ToWorker(SplashTaken);
    "_makima/ui/splash/hide" => SPLASH_HIDE: ToWorker(SplashHide);

    /// A request where the action names an answer, and else a notification.
    "_makima/ui/action" => UI_ACTION: FromWorker(UiAction);
    "_makima/ui/picker/event" => PICKER_EVENT: ToWorker(PickerEventParams);
    "_makima/ui/bar" => BAR: FromWorker(BarSnapshot);
    "_makima/ui/click" => BAR_CLICK: ToWorker(BarClick), ByUser;
    "_makima/ui/toast" => TOAST: FromWorker(ToastSnapshot);
    "_makima/ui/toast/event" => TOAST_EVENT: ToWorker(ToastEventParams);
    "_makima/ui/keymaps" => KEYMAPS: FromWorker(KeymapSnapshot);
    "_makima/ui/keymaps/press" => KEYMAP_PRESS: ToWorker(KeymapPress), ByUser;
    "_makima/ui/hints" => HINTS: FromWorker(HintSnapshot);
    "_makima/ui/views" => VIEWS: ToWorker(ViewSnapshot), Kept, Shown;
    "_makima/ui/notify" => NOTIFY: ToWorker(ClientNotice);
    /// Once an opened session shows what it had saved.
    "_makima/ui/session/restored" => SESSION_RESTORED: ToWorker(SessionRestored);
    "_makima/ui/session/closed" => SESSION_CLOSED: ToWorker(SessionClosed);
    /// Passes on what a plugin of another worker reports to a session of this one.
    "_makima/session/notify" => SESSION_NOTIFY: ToWorker(SessionNotify);
    "_makima/ui/chat/closed" => CHAT_CLOSED: ToWorker(ChatClosed);
    "_makima/ui/autocmd" => AUTOCMD: ToWorker(Autocmd);
    "_makima/ui/version" => VERSION: ToWorker(VersionInfo), Kept;
    "_makima/ui/clock_format" => CLOCK_FORMAT: ToWorker(ClockFormatParams), Kept, Shown;
    "_makima/ui/label" => MESSAGE_LABEL: ToWorker(LabelParams) -> LabelResult;

    "_makima/references/list" => REFERENCES_LIST: ToWorker(ReferenceListParams) -> ReferenceList;
    "_makima/references/expand" => REFERENCES_EXPAND: ToWorker(ExpandParams) -> Expansion;

    /// Asks for more of a walk.
    "_makima/files/list" => FILES_LIST: ToWorker(FilesListParams) -> FilesList;
    /// Ends a walk.
    "_makima/files/cancel" => FILES_CANCEL: ToWorker(FilesCancel);
    "_makima/files/complete" => FILES_COMPLETE: ToWorker(FilesCompleteParams) -> FilesCompletion;
    "_makima/files/exist" => FILES_EXIST: ToWorker(FilesExistParams) -> FilesExist;

    "_makima/state/get" => STATE_GET: ToWorker(StateGetParams) -> StateValue;
    /// Answered once it is stored.
    "_makima/state/set" => STATE_SET: ToWorker(StateSetParams) -> StateStored;

    /// For a new client and on every change.
    "_makima/commands/list" => COMMANDS_LIST: FromWorker(CommandList);
    /// Answered after everything that led to it.
    "_makima/commands/run" => COMMANDS_RUN: ToSession(CommandRunParams) -> CommandOutcome, ByUser;
    "_makima/commands/news" => COMMANDS_NEWS: FromSession(CommandNewsParams);
    /// To one client.
    "_makima/commands/frontend" => COMMANDS_FRONTEND: FromSession(FrontendParams) -> FrontendAnswer;
    /// Followed by updates.
    "_makima/commands/complete" => COMMANDS_COMPLETE: ToSession(CompleteParams);
    /// Replaces the candidates of an open completion.
    "_makima/commands/complete/update" => COMMANDS_COMPLETE_UPDATE: FromSession(CompletionUpdate);
    "_makima/commands/complete/event" => COMMANDS_COMPLETE_EVENT: ToSession(CompletionEventParams);

    /// For a new client and on every change.
    "_makima/modes/list" => MODES_LIST: FromWorker(ModeList);
    /// For a new client and whenever what is known of the models changed.
    "_makima/session/models" => MODELS_LIST: FromSession(ModelList);
    /// Answered once all providers were asked. It needs no session.
    "_makima/models/catalog" => MODELS_CATALOG: ToWorker(()) -> Vec<ModelEntry>;
    /// It can take a while, because the provider may have to log in first.
    "_makima/session/models/capabilities" => MODELS_CAPABILITIES: ToSession(CapabilitiesParams) -> ModelCapabilities;
    /// Looks for the models of every provider again, those of the session's first.
    "_makima/session/models/refresh" => MODELS_REFRESH: ToWorker(SessionParams);
    /// Followed by a new list.
    "_makima/session/models/assign" => MODELS_ASSIGN: ToSession(AssignTierParams);
}
