pub mod agent_autocmd;
pub mod agent_errors;
mod api;
mod bundle;
mod coalesced_latest;
pub mod command_completions;
mod command_menu;
mod credentials;
mod ctx;
pub mod docs;
pub mod docs_render;
mod elsewhere;
mod error;
pub(crate) mod hook;
pub mod language;
mod loader;
mod login_ui;
pub mod model_capabilities;
pub mod model_completion;
pub mod orchestration;
pub mod path_completion;
pub mod plan_approval;
pub(crate) mod plugin_permissions;
mod provider;
pub mod provider_usage;
mod published;
mod runtime;
pub mod session_commands;
pub mod session_control;
pub mod session_host;
pub mod session_login;
pub mod session_snapshot;
mod splash;
mod tool_calls;
pub mod tool_wake;
pub mod ui_sink;
mod wire;

pub use api::keymap::{
    Bound, Chord, DEFAULT_KEYS, DefaultKey, KeymapEntry, KeymapReader, KeymapRhs, KeymapSnapshot,
    canonical_key, chord_label, normalize_key,
};
pub use api::options::{OptionSpec, OptionType, PluginOptionSpecs};
pub use api::time::format_ago;
pub use api::top::{HostNotice, NoticeLevel};
pub use api::ui::bar::{
    BarEntry, BarItem, BarReader, BarRow, BarScope, BarSide, BarSnapshot, BarSpan, BarSpanKind,
    BarTruncate,
};
pub use api::ui::buf::parse_hex_color;
pub use api::ui::label::{MessageLabel, MessageLabelAgent, MessageLabelContext};
pub use api::ui::toast::{
    ToastEntry, ToastEvent, ToastReader, ToastScope, ToastSnapshot, ToastSpec,
};
pub use api::ui::tty_size;
pub use api::ui::view::{
    AGENT_VIEW_CHANGED, AgentStatus, AgentView, AgentViewEntry, ContextView, DaemonStatus,
    DaemonView, InputPrefix, ModeView, ModelView, RetryView, SESSION_VIEW_CHANGED, SessionView,
    StorageView, ViewSnapshot,
};
pub use api::util::command::{
    Anchor, Axis, Border, BuiltinAction, CommandArgumentItem, Dimension, Edge, FloatConfig,
    FloatConfigPatch, HintReader, HintSnapshot, ProviderUsageAck, ProviderUsageInvalidation,
    ProviderUsageLimit, ProviderUsageReply, ProviderUsageSnapshot, ProviderUsageWindow,
    SessionReply, SessionRequest, Split, TitlePos, UiAction, UiReply, WinCommand, WinEvent,
    WinView,
};
pub use api::util::picker::{PickerConfig, PickerEvent, PickerItemSpec, PickerResult};
pub use api::util::window::{WindowKind, WindowSize};
pub use bundle::Bundle;
pub use command_menu::CommandMenuReader;
pub use docs::{DocKind, FnDoc, ModuleDoc, ParamDoc, api_docs};
pub use elsewhere::{SessionElsewhere, SessionsElsewhere, Taken, TakesSessions};
pub use error::{PluginError, SessionOptionMutationError};
pub use loader::{EventHandle, PluginHost};
pub use makima_protocol::acp::PromptWhen;
pub use makima_protocol::ask::{AnswerKey, Answered};
pub use makima_protocol::command::{
    CommandNews, CommandOutcome, CompleteParams, CompletionEvent, CompletionEventParams,
    CompletionItem, CompletionUpdate, FrontendAnswer, FrontendRequest,
};
pub use makima_protocol::config::{ConfigureChange, Configured, SaveDefaults};
pub use makima_protocol::files::PathCandidate;
pub use makima_protocol::frontend::WorkerNotice;
pub use makima_protocol::input::{
    Admission, AgentLifecycle, InputState, ShellNews, ShellNewsParams, TurnStatus,
};
pub use makima_protocol::key::KeymapTarget;
pub use makima_protocol::login::{
    LoginNews, LoginNewsParams, LoginNotice, LoginOption, LoginPrompt,
};
pub use makima_protocol::mcp::{McpList, McpServer, McpStatus};
pub use makima_protocol::mode::{ModeInfo, ModeList};
pub use makima_protocol::plan::{ApproveParams, Approved, Implementation, PlanChange, PlanContent};
pub use makima_protocol::queue::{
    FIELD_IN_USE, GoesIn, QueueEntry, QueueEntryId, QueueEntryKind, RAN_ALREADY,
};
pub use makima_protocol::rewind::{RewindResult, RewindTarget};
pub use makima_protocol::session::{
    CloseReason, Closed, GiveParams, Given, Interrupted, OpenParams, OpenReason, OpenSession,
    OpenedSession, SessionEnd, SessionRow, SessionState, ShutdownResult, StorageState,
};
pub use makima_protocol::splash::FIELD_STYLE as SPLASH_FIELD_STYLE;
pub use makima_protocol::state::StateSetParams;
pub use makima_protocol::tool::ToolHeader;
pub use makima_protocol::ui::Asker;
pub use plugin_permissions::{Permission, PluginPermissions};
pub use runtime::{CommandArgumentContext, CommandArgumentLifecycle, RestoreItem, WARM_TOOL_CAP};
pub use splash::{
    SPLASH_FADE, SPLASH_PULL_TIMEOUT, SplashFrame, SplashLines, SplashPull, SplashRow, SplashStyle,
    VersionInfo,
};
pub use tool_calls::{SessionEnding, SessionServices, SessionSource, ToolBodyRequest};
pub use wire::as_json;
pub use wire::files::{FileFeed, WalkStatus};
pub use wire::{
    AskAnswer, AskNews, Asked, AskedFor, Asking, BodySink, CommandEvent, EditorCopy, EventReader,
    Following, Frontend, FrontendSession, HostEnd, Late, Leaving, LuaPort, McpReader, Passage,
    Passed, Replayed, Replaying, RestoreBatch, RewindOffer, ServedWorker, SessionCalls,
    SessionClient, ShownConfig, ShownModel, SplashFeed, Surfaces, Telling, ToolClickRequest,
    Unanswered, WORKER_GONE, WorkerAddress, activation, asked, read_config, read_models,
    remove_unchanged_copies, unsaved_edits,
};
#[cfg(debug_assertions)]
pub use wire::{Dial, Loopback};

pub use api::completion::{
    ActiveAtToken, AtToken, AtTokenStatus, CompletionCtx, ItemSpec, active_at_token,
    is_trailing_at_token_punctuation, parse_at_tokens,
};
pub use api::net::{fetch_guarded, set_allowed_private_hosts};
pub use api::renderer::RenderedToken;
pub use makima_protocol::reference::{InputSurface, intent_tokens};

#[cfg(debug_assertions)]
pub mod test_support;
