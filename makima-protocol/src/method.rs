//! Every `_makima/` method. "Request" expects a response, "notification" does
//! not. Standard ACP methods keep their ACP names and are not listed.

/// Client request, first on every connection, answered with a
/// [`HelloResult`](crate::hello::HelloResult):
/// [`HelloParams`](crate::hello::HelloParams).
pub const HELLO: &str = "_makima/hello";

/// Client request without params, answered with `null` once the worker is done
/// with every message sent before it.
pub const SYNC: &str = "_makima/sync";

/// Client request: [`SubscribeParams`](crate::subscribe::SubscribeParams).
/// Refused for a session the worker does not have open. Sent again, it starts
/// a new stream in place of the last.
pub const SUBSCRIBE: &str = "_makima/subscribe";
/// Client notification that ends a subscription:
/// [`SessionParams`](crate::subscribe::SessionParams).
pub const UNSUBSCRIBE: &str = "_makima/unsubscribe";
/// Worker notification that ends a subscription, because another client closed
/// the session: [`SessionParams`](crate::subscribe::SessionParams).
pub const UNSUBSCRIBED: &str = "_makima/unsubscribed";
/// Client request, answered with an
/// [`OpenedSession`](crate::session::OpenedSession):
/// [`OpenParams`](crate::session::OpenParams). A session the worker has open
/// already is answered as it is.
pub const SESSION_OPEN: &str = "_makima/session/open";
/// Client notification that lets the agents of an opened session run, once the
/// client shows it: [`SessionParams`](crate::subscribe::SessionParams).
pub const SESSION_ACTIVATE: &str = "_makima/session/activate";
/// Client request, answered with [`Closed`](crate::session::Closed) once the
/// session is saved and released: [`CloseParams`](crate::session::CloseParams).
pub const SESSION_CLOSE: &str = "_makima/session/close";
/// Client request, answered with `null` once the session is gone, open or not:
/// [`DeleteParams`](crate::session::DeleteParams).
pub const SESSION_DELETE: &str = "_makima/session/delete";
/// Client request, answered with the
/// [`SessionRow`](crate::session::SessionRow)s, newest first:
/// [`ListParams`](crate::session::ListParams).
pub const SESSION_LIST: &str = "_makima/session/list";
/// Client request, answered with `null`, for a session that is not open:
/// [`RetitleParams`](crate::session::RetitleParams).
pub const SESSION_RETITLE: &str = "_makima/session/retitle";
/// Client request without params that ends every session, answered with a
/// [`ShutdownResult`](crate::session::ShutdownResult). A worker that loses its
/// last client does the same by itself.
pub const SHUTDOWN: &str = "_makima/shutdown";
/// Worker notification, for a new client and on every change:
/// [`StorageState`](crate::session::StorageState).
pub const STORAGE: &str = "_makima/storage";
/// Worker notification, for a new client and on every change:
/// [`Handover`](crate::session::Handover).
pub const HANDOVER: &str = "_makima/handover";
/// Worker notification to its owner, on every change:
/// [`ClientsParams`](crate::hello::ClientsParams).
pub const CLIENTS: &str = "_makima/clients";
/// Worker notification: [`WorkerNotice`](crate::frontend::WorkerNotice).
pub const WORKER_NOTICE: &str = "_makima/notice";

/// Worker notification, for a new client and on every change:
/// [`McpList`](crate::mcp::McpList).
pub const MCP_LIST: &str = "_makima/mcp/list";
/// Client notification: [`McpToggle`](crate::mcp::McpToggle).
pub const MCP_TOGGLE: &str = "_makima/mcp/toggle";

/// Client request in a subscription, answered like it once the whole journal
/// was sent again: [`SessionParams`](crate::subscribe::SessionParams).
pub const JOURNAL_REPLAY: &str = "_makima/journal/replay";
/// Worker notification: [`JournalStart`](crate::subscribe::JournalStart).
pub const JOURNAL_START: &str = "_makima/journal/start";
/// Worker notification: [`JournalEvent`](crate::subscribe::JournalEvent).
pub const JOURNAL: &str = "_makima/journal";
/// Worker notification: [`JournalSaved`](crate::subscribe::JournalSaved).
pub const JOURNAL_SAVED: &str = "_makima/journal/saved";
/// Worker notification: [`SessionEventParams`](crate::event::SessionEventParams).
pub const SESSION_EVENT: &str = "_makima/session/event";
/// Worker notification: [`RootNewsParams`](crate::event::RootNewsParams).
pub const SESSION_ROOT: &str = "_makima/session/root";
/// Client request, answered with `null` once the client got all that happened
/// in the session before it: [`SessionParams`](crate::subscribe::SessionParams).
pub const SESSION_SYNC: &str = "_makima/session/sync";

/// Worker notification: [`InputState`](crate::input::InputState).
pub const SESSION_INPUT: &str = "_makima/session/input";
/// Worker notification: [`ConfigState`](crate::config::ConfigState).
pub const SESSION_CONFIG: &str = "_makima/session/config";
/// Client request, answered with [`Configured`](crate::config::Configured) once
/// the change is saved: [`ConfigureParams`](crate::config::ConfigureParams).
pub const SESSION_CONFIGURE: &str = "_makima/session/configure";
/// Worker notification: [`SessionState`](crate::session::SessionState).
pub const SESSION_STATE: &str = "_makima/session/state";
/// Client request, answered with [`Interrupted`](crate::session::Interrupted):
/// [`SessionParams`](crate::subscribe::SessionParams).
pub const SESSION_INTERRUPTED: &str = "_makima/session/interrupted";
/// Client notification from a client that leaves with the run, or waits for the
/// user in a window: [`HoldParams`](crate::session::HoldParams).
pub const SESSION_HOLD: &str = "_makima/session/hold";
/// Client request, answered with `null` once the journal has the change:
/// [`PlanParams`](crate::plan::PlanParams).
pub const SESSION_PLAN: &str = "_makima/session/plan";
/// Client request, answered with a [`PlanContent`](crate::plan::PlanContent):
/// [`PlanReadParams`](crate::plan::PlanReadParams).
pub const PLAN_READ: &str = "_makima/session/plan/read";
/// Client request, answered with [`Approved`](crate::plan::Approved) after
/// everything that led to it: [`ApproveParams`](crate::plan::ApproveParams).
pub const PLAN_APPROVE: &str = "_makima/session/plan/approve";
/// Client notification: [`ApproveCancel`](crate::plan::ApproveCancel).
pub const PLAN_APPROVE_CANCEL: &str = "_makima/session/plan/approve/cancel";
/// Worker notification: [`Admitted`](crate::input::Admitted).
pub const SESSION_ADMITTED: &str = "_makima/session/admitted";
/// Worker notification: [`Cancelled`](crate::input::Cancelled).
pub const SESSION_CANCELLED: &str = "_makima/session/cancelled";
/// Client request, answered with `null` once the compaction is queued:
/// [`CompactParams`](crate::input::CompactParams).
pub const SESSION_COMPACT: &str = "_makima/session/compact";
/// Client request that moves a running tool call to the background:
/// [`BackgroundParams`](crate::input::BackgroundParams).
pub const SESSION_BACKGROUND: &str = "_makima/session/background";
/// Client request, answered with `null` once the agent takes input:
/// [`WakeParams`](crate::input::WakeParams).
pub const SESSION_WAKE: &str = "_makima/session/wake";
/// Client notification that runs a command of the user:
/// [`ShellParams`](crate::input::ShellParams).
pub const SHELL_RUN: &str = "_makima/session/shell/run";
/// Client notification: [`ShellCancel`](crate::input::ShellCancel).
pub const SHELL_CANCEL: &str = "_makima/session/shell/cancel";
/// Worker notification: [`ShellNewsParams`](crate::input::ShellNewsParams).
pub const SHELL_NEWS: &str = "_makima/session/shell/news";
/// Client notification: [`DraftParams`](crate::input::DraftParams).
pub const SESSION_DRAFT: &str = "_makima/session/draft";
/// Client notification: [`TitleParams`](crate::input::TitleParams).
pub const SESSION_TITLE: &str = "_makima/session/title";
/// Client request, answered with a [`RewindOffer`](crate::rewind::RewindOffer):
/// [`RewindParams`](crate::rewind::RewindParams).
pub const REWIND: &str = "_makima/session/rewind";
/// Client request, answered with a
/// [`RewindResult`](crate::rewind::RewindResult):
/// [`RewindCommit`](crate::rewind::RewindCommit).
pub const REWIND_COMMIT: &str = "_makima/session/rewind/commit";
/// Client notification: [`RewindCancel`](crate::rewind::RewindCancel).
pub const REWIND_CANCEL: &str = "_makima/session/rewind/cancel";
/// Client notification, followed by news until the login is over:
/// [`LoginParams`](crate::login::LoginParams).
pub const LOGIN: &str = "_makima/session/login";
/// Client notification: [`LoginAnswer`](crate::login::LoginAnswer).
pub const LOGIN_ANSWER: &str = "_makima/session/login/answer";
/// Client notification: [`LoginParams`](crate::login::LoginParams).
pub const LOGIN_CANCEL: &str = "_makima/session/login/cancel";
/// Worker notification: [`LoginNewsParams`](crate::login::LoginNewsParams).
pub const LOGIN_NEWS: &str = "_makima/session/login/news";
/// Client request, answered with `null` once the question was taken:
/// [`AsideParams`](crate::aside::AsideParams).
pub const ASIDE: &str = "_makima/session/aside";
/// Client notification: [`AsideCancel`](crate::aside::AsideCancel).
pub const ASIDE_CANCEL: &str = "_makima/session/aside/cancel";
/// Worker notification: [`AsideNewsParams`](crate::aside::AsideNewsParams).
pub const ASIDE_NEWS: &str = "_makima/session/aside/news";

/// Client request, answered with a [`QueueList`](crate::queue::QueueList):
/// [`QueueListParams`](crate::queue::QueueListParams).
pub const QUEUE_LIST: &str = "_makima/queue/list";
/// Client request, answered with a
/// [`QueueRemoveResult`](crate::queue::QueueRemoveResult):
/// [`QueueRemoveParams`](crate::queue::QueueRemoveParams).
pub const QUEUE_REMOVE: &str = "_makima/queue/remove";

/// Worker notification: [`ToolBufUpdate`](crate::tool::ToolBufUpdate).
pub const TOOL_BUF: &str = "_makima/tool/buf";
/// Client notification, when a diff did not fit:
/// [`ToolBufResync`](crate::tool::ToolBufResync).
pub const TOOL_BUF_RESYNC: &str = "_makima/tool/buf/resync";
/// Client request: [`ToolBodyParams`](crate::tool::ToolBodyParams).
pub const TOOL_BODY: &str = "_makima/tool/body";
/// Client request, answered with [`ToolHeaders`](crate::tool::ToolHeaders):
/// [`ToolHeadersParams`](crate::tool::ToolHeadersParams).
pub const TOOL_HEADERS: &str = "_makima/tool/headers";
/// Client notification: [`ToolClick`](crate::tool::ToolClick).
pub const TOOL_CLICK: &str = "_makima/tool/click";
/// Worker notification, when a click drew a finished body again:
/// [`ToolRedrawn`](crate::tool::ToolRedrawn).
pub const TOOL_REDRAWN: &str = "_makima/tool/redrawn";
/// Client notification, before the first request for a body and on every
/// change: [`Appearance`](crate::tool::Appearance).
pub const APPEARANCE: &str = "_makima/appearance";

/// Worker request to every client, answered with a
/// [`QuestionResult`](crate::ask::QuestionResult):
/// [`QuestionParams`](crate::ask::QuestionParams).
pub const QUESTION: &str = "_makima/question";
/// Worker request to every client, answered with `null` once the login was
/// renewed: [`AuthRequiredParams`](crate::ask::AuthRequiredParams).
pub const AUTH_REQUIRED: &str = "_makima/auth/required";
/// Worker notification to the clients that lost the race: [`Answered`](crate::ask::Answered).
pub const ANSWERED: &str = "_makima/answered";
/// Worker notification to the clients that show an ask the session took back:
/// [`Withdrawn`](crate::ask::Withdrawn).
pub const ASK_WITHDRAWN: &str = "_makima/ask/withdrawn";

/// Worker notification: [`WindowOpen`](crate::window::WindowOpen).
pub const WIN_OPEN: &str = "_makima/ui/win/open";
/// Worker notification: [`WindowUpdate`](crate::window::WindowUpdate).
pub const WIN_UPDATE: &str = "_makima/ui/win/update";
/// Worker notification: [`WindowCommandParams`](crate::window::WindowCommandParams).
pub const WIN_COMMAND: &str = "_makima/ui/win/command";
/// Client notification: [`WindowEventParams`](crate::window::WindowEventParams).
pub const WIN_EVENT: &str = "_makima/ui/win/event";
/// Client notification: [`WindowResync`](crate::window::WindowResync).
pub const WIN_RESYNC: &str = "_makima/ui/win/resync";

/// Client request, answered with `null` once the user is done and the plan is
/// saved, or no editor opened: [`PlanEditParams`](crate::plan::PlanEditParams).
pub const PLAN_EDIT: &str = "_makima/ui/plan/edit";
/// Client request, answered with `null` once the text is in the file:
/// [`EditorSave`](crate::ui::EditorSave).
pub const EDITOR_SAVE: &str = "_makima/ui/editor/save";
/// Client notification: [`SplashShow`](crate::splash::SplashShow).
pub const SPLASH_SHOW: &str = "_makima/ui/splash/show";
/// Worker notification: [`SplashUpdate`](crate::splash::SplashUpdate).
pub const SPLASH_UPDATE: &str = "_makima/ui/splash/update";
/// Client notification that asks for the next frame:
/// [`SplashTaken`](crate::splash::SplashTaken).
pub const SPLASH_TAKEN: &str = "_makima/ui/splash/taken";
/// Client notification: [`SplashHide`](crate::splash::SplashHide).
pub const SPLASH_HIDE: &str = "_makima/ui/splash/hide";

/// Worker request where [`UiAction`](crate::ui::UiAction) names an answer, and else a notification.
pub const UI_ACTION: &str = "_makima/ui/action";
/// Client notification: [`PickerEventParams`](crate::ui::PickerEventParams).
pub const PICKER_EVENT: &str = "_makima/ui/picker/event";
/// Worker notification: [`BarSnapshot`](crate::status::BarSnapshot).
pub const BAR: &str = "_makima/ui/bar";
/// Client notification: [`BarClick`](crate::status::BarClick).
pub const BAR_CLICK: &str = "_makima/ui/click";
/// Worker notification: [`ToastSnapshot`](crate::status::ToastSnapshot).
pub const TOAST: &str = "_makima/ui/toast";
/// Client notification: [`ToastEventParams`](crate::status::ToastEventParams).
pub const TOAST_EVENT: &str = "_makima/ui/toast/event";
/// Worker notification: [`KeymapSnapshot`](crate::key::KeymapSnapshot).
pub const KEYMAPS: &str = "_makima/ui/keymaps";
/// Client notification: [`KeymapPress`](crate::key::KeymapPress).
pub const KEYMAP_PRESS: &str = "_makima/ui/keymaps/press";
/// Worker notification: [`HintSnapshot`](crate::status::HintSnapshot).
pub const HINTS: &str = "_makima/ui/hints";
/// Client notification: [`ViewSnapshot`](crate::view::ViewSnapshot).
pub const VIEWS: &str = "_makima/ui/views";
/// Client notification: [`ClientNotice`](crate::frontend::ClientNotice).
pub const NOTIFY: &str = "_makima/ui/notify";
/// Client notification, once an opened session shows what it had saved:
/// [`SessionRestored`](crate::frontend::SessionRestored).
pub const SESSION_RESTORED: &str = "_makima/ui/session/restored";
/// Client notification: [`SessionClosed`](crate::frontend::SessionClosed).
pub const SESSION_CLOSED: &str = "_makima/ui/session/closed";
/// Client notification that passes on what a plugin of another worker reports
/// to a session of this one: [`SessionNotify`](crate::session::SessionNotify).
pub const SESSION_NOTIFY: &str = "_makima/session/notify";
/// Client notification: [`ChatClosed`](crate::frontend::ChatClosed).
pub const CHAT_CLOSED: &str = "_makima/ui/chat/closed";
/// Client notification: [`Autocmd`](crate::frontend::Autocmd).
pub const AUTOCMD: &str = "_makima/ui/autocmd";
/// Client notification: [`VersionInfo`](crate::frontend::VersionInfo).
pub const VERSION: &str = "_makima/ui/version";
/// Client notification: [`ClockFormatParams`](crate::frontend::ClockFormatParams).
pub const CLOCK_FORMAT: &str = "_makima/ui/clock_format";
/// Client request: [`LabelParams`](crate::frontend::LabelParams).
pub const MESSAGE_LABEL: &str = "_makima/ui/label";

/// Client request: [`ReferenceListParams`](crate::reference::ReferenceListParams).
pub const REFERENCES_LIST: &str = "_makima/references/list";
/// Client request: [`ExpandParams`](crate::reference::ExpandParams).
pub const REFERENCES_EXPAND: &str = "_makima/references/expand";

/// Client request for more of a walk, answered with a
/// [`FilesList`](crate::files::FilesList):
/// [`FilesListParams`](crate::files::FilesListParams).
pub const FILES_LIST: &str = "_makima/files/list";
/// Client notification that ends a walk:
/// [`FilesCancel`](crate::files::FilesCancel).
pub const FILES_CANCEL: &str = "_makima/files/cancel";
/// Client request, answered with a
/// [`FilesCompletion`](crate::files::FilesCompletion):
/// [`FilesCompleteParams`](crate::files::FilesCompleteParams).
pub const FILES_COMPLETE: &str = "_makima/files/complete";
/// Client request, answered with a [`FilesExist`](crate::files::FilesExist):
/// [`FilesExistParams`](crate::files::FilesExistParams).
pub const FILES_EXIST: &str = "_makima/files/exist";

/// Client request, answered with a [`StateValue`](crate::state::StateValue):
/// [`StateGetParams`](crate::state::StateGetParams).
pub const STATE_GET: &str = "_makima/state/get";
/// Client request, answered with `null` once it is stored:
/// [`StateSetParams`](crate::state::StateSetParams).
pub const STATE_SET: &str = "_makima/state/set";

/// Worker notification, for a new client and on every change:
/// [`CommandList`](crate::command::CommandList).
pub const COMMANDS_LIST: &str = "_makima/commands/list";
/// Client request, answered with a
/// [`CommandOutcome`](crate::command::CommandOutcome) after everything that led
/// to it: [`CommandRunParams`](crate::command::CommandRunParams).
pub const COMMANDS_RUN: &str = "_makima/commands/run";
/// Worker notification:
/// [`CommandNewsParams`](crate::command::CommandNewsParams).
pub const COMMANDS_NEWS: &str = "_makima/commands/news";
/// Worker request to one client, answered with a
/// [`FrontendAnswer`](crate::command::FrontendAnswer):
/// [`FrontendParams`](crate::command::FrontendParams).
pub const COMMANDS_FRONTEND: &str = "_makima/commands/frontend";
/// Client notification, answered with updates:
/// [`CompleteParams`](crate::command::CompleteParams).
pub const COMMANDS_COMPLETE: &str = "_makima/commands/complete";
/// Worker notification that replaces the candidates of an open completion:
/// [`CompletionUpdate`](crate::command::CompletionUpdate).
pub const COMMANDS_COMPLETE_UPDATE: &str = "_makima/commands/complete/update";
/// Client notification: [`CompletionEventParams`](crate::command::CompletionEventParams).
pub const COMMANDS_COMPLETE_EVENT: &str = "_makima/commands/complete/event";

/// Worker notification, for a new client and on every change:
/// [`ModeList`](crate::mode::ModeList).
pub const MODES_LIST: &str = "_makima/modes/list";
/// Worker notification, for a new client and whenever what is known of the
/// models changed: [`ModelList`](crate::model::ModelList).
pub const MODELS_LIST: &str = "_makima/session/models";
/// Client request without params, answered with every
/// [`ModelEntry`](crate::model::ModelEntry) once all providers were asked. It
/// needs no session.
pub const MODELS_CATALOG: &str = "_makima/models/catalog";
/// Client request, answered with
/// [`ModelCapabilities`](crate::model::ModelCapabilities). It can take a while,
/// because the provider may have to log in first:
/// [`CapabilitiesParams`](crate::model::CapabilitiesParams).
pub const MODELS_CAPABILITIES: &str = "_makima/session/models/capabilities";
/// Client notification that looks for the models of every provider again, those
/// of the session's first: [`SessionParams`](crate::subscribe::SessionParams).
pub const MODELS_REFRESH: &str = "_makima/session/models/refresh";
/// Client notification, followed by a new list:
/// [`AssignTierParams`](crate::model::AssignTierParams).
pub const MODELS_ASSIGN: &str = "_makima/session/models/assign";
