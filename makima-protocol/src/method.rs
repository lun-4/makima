//! Every `_makima/` method. "Request" expects a response, "notification" does
//! not. Standard ACP methods keep their ACP names and are not listed.

/// Client request, first on every connection: [`HelloParams`](crate::hello::HelloParams).
pub const HELLO: &str = "_makima/hello";

/// Client request without params, answered with `null` once the worker is done
/// with every message sent before it.
pub const SYNC: &str = "_makima/sync";

/// Client request: [`SubscribeParams`](crate::subscribe::SubscribeParams).
/// Sent again in a subscription, only the journal is replayed.
pub const SUBSCRIBE: &str = "_makima/subscribe";
/// Client notification that ends a subscription:
/// [`SessionParams`](crate::subscribe::SessionParams).
pub const UNSUBSCRIBE: &str = "_makima/unsubscribe";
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

/// Worker request or notification, as
/// [`UiAction::expects_reply`](crate::ui::UiAction::expects_reply) says.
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
/// Client notification: [`SessionOpened`](crate::frontend::SessionOpened).
pub const SESSION_OPENED: &str = "_makima/ui/session/opened";
/// Client notification, once an opened session shows what it had saved:
/// [`SessionRestored`](crate::frontend::SessionRestored).
pub const SESSION_RESTORED: &str = "_makima/ui/session/restored";
/// Client notification: [`SessionClosed`](crate::frontend::SessionClosed).
pub const SESSION_CLOSED: &str = "_makima/ui/session/closed";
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

/// Client request: [`FilesListParams`](crate::files::FilesListParams).
pub const FILES_LIST: &str = "_makima/files/list";
/// Client request: [`FilesCompleteParams`](crate::files::FilesCompleteParams).
pub const FILES_COMPLETE: &str = "_makima/files/complete";
/// Client request: [`AttachParams`](crate::files::AttachParams).
pub const ATTACH: &str = "_makima/attach";

/// Client request: [`StateGetParams`](crate::state::StateGetParams).
pub const STATE_GET: &str = "_makima/state/get";
/// Client request: [`StateSetParams`](crate::state::StateSetParams).
pub const STATE_SET: &str = "_makima/state/set";

/// Client request without params, answered with a
/// [`CommandList`](crate::command::CommandList).
pub const COMMANDS_LIST: &str = "_makima/commands/list";
/// Client request: [`CommandRunParams`](crate::command::CommandRunParams).
pub const COMMANDS_RUN: &str = "_makima/commands/run";
/// Client request: [`CompleteParams`](crate::command::CompleteParams).
pub const COMMANDS_COMPLETE: &str = "_makima/commands/complete";
/// Worker notification that replaces the candidates of an open completion:
/// [`CompletionSnapshot`](crate::command::CompletionSnapshot).
pub const COMMANDS_COMPLETE_UPDATE: &str = "_makima/commands/complete/update";
/// Client notification: [`CompletionEventParams`](crate::command::CompletionEventParams).
pub const COMMANDS_COMPLETE_EVENT: &str = "_makima/commands/complete/event";

/// Client request without params, answered with a
/// [`ModelList`](crate::model::ModelList).
pub const MODELS_LIST: &str = "_makima/models/list";
