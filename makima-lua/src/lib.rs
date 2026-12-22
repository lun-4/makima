pub mod agent_autocmd;
pub mod agent_errors;
mod api;
mod bundle;
mod coalesced_latest;
mod credentials;
mod ctx;
pub mod docs;
pub mod docs_render;
mod error;
pub(crate) mod hook;
pub mod language;
mod loader;
mod login_ui;
pub mod orchestration;
pub(crate) mod plugin_permissions;
mod provider;
pub mod provider_usage;
mod published;
mod runtime;
pub mod session_snapshot;
mod splash;
mod tool_calls;
pub mod tool_wake;
pub mod ui_sink;
mod wire;

pub use api::keymap::{KeymapEntry, KeymapReader, KeymapSnapshot, normalize_key};
pub use api::options::{OptionSpec, OptionType, PluginOptionSpecs};
pub use api::time::format_ago;
pub use api::top::{HostNotice, NoticeLevel};
pub use api::ui::bar::{
    BarEntry, BarItem, BarReader, BarRow, BarScope, BarSide, BarSnapshot, BarSpan, BarSpanKind,
    BarTruncate,
};
pub use api::ui::label::{MessageLabel, MessageLabelAgent, MessageLabelContext};
pub use api::ui::toast::{
    ToastEntry, ToastEvent, ToastReader, ToastScope, ToastSnapshot, ToastSpec,
};
pub use api::ui::view::{
    AGENT_VIEW_CHANGED, AgentStatus, AgentView, AgentViewEntry, ContextView, FrontendViewStore,
    InputPrefix, ModeView, ModelView, RetryView, SESSION_VIEW_CHANGED, SessionView, StorageView,
    ViewSnapshot,
};
pub use api::util::command::{
    Anchor, Axis, Border, BuiltinAction, CommandArgumentItem, Dimension, Edge, FloatConfig,
    FloatConfigPatch, HintReader, HintSnapshot, ProviderUsageAck, ProviderUsageInvalidation,
    ProviderUsageLimit, ProviderUsageReply, ProviderUsageSnapshot, ProviderUsageWindow,
    SessionReply, SessionRequest, Split, TitlePos, UiAction, UiReply, WinCommand, WinEvent,
    WinView,
};
pub use api::util::picker::{PickerConfig, PickerEvent, PickerItemSpec, PickerResult};
pub use bundle::Bundle;
pub use docs::{DocKind, FnDoc, ModuleDoc, ParamDoc, api_docs};
pub use error::{PluginError, SessionOptionMutationError};
pub use loader::{EventHandle, PluginHost};
pub use makima_protocol::acp::PromptWhen;
pub use makima_protocol::ask::{AnswerKey, Answered};
pub use makima_protocol::input::{
    Admission, AgentLifecycle, InputState, ShellNews, ShellNewsParams, TurnStatus,
};
pub use makima_protocol::queue::{QueueEntry, QueueEntryId, QueueEntryKind};
pub use plugin_permissions::{Permission, PluginPermissions};
pub use runtime::{CommandArgumentContext, CommandArgumentLifecycle, RestoreItem, WARM_TOOL_CAP};
pub use splash::{
    SPLASH_PULL_TIMEOUT, SplashFrame, SplashPull, SplashRow, SplashStyle, VersionInfo,
};
pub use tool_calls::{SessionServices, SessionSource, ToolBodyRequest};
pub use wire::{
    AskAnswer, AskNews, Asked, AskedFor, FrontendSession, Loopback, LuaPort, Prompt, RestoreBatch,
    SessionClient, SessionNews, Surfaces, ToolClickRequest,
};

pub use api::completion::{
    ActiveAtToken, AtToken, AtTokenStatus, CompletionCtx, ItemSpec, active_at_token,
    is_trailing_at_token_punctuation, parse_at_tokens,
};
pub use api::net::set_allowed_private_hosts;

#[cfg(debug_assertions)]
pub mod test_support;
