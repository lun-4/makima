pub mod agent_autocmd;
pub mod agent_errors;
mod api;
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
pub use runtime::current_managed_turn;
pub(crate) mod plugin_permissions;
mod provider;
mod runtime;
pub mod session_snapshot;
mod splash;
pub mod ui_sink;
#[cfg(test)]
mod write_lock_regression;

pub use api::compaction::{RESERVED_STRATEGY_ERROR, UNKNOWN_STRATEGY_ERROR};
pub use api::keymap::{KeymapEntry, KeymapReader, KeymapSnapshot};
pub use api::options::{OptionSpec, OptionType, PluginOptionSpecs};
pub use api::time::format_ago;
pub use api::util::command::{
    Anchor, Axis, Border, BuiltinAction, CommandArgumentItem, Dimension, Edge, FloatConfig,
    FloatConfigPatch, HintReader, HintSnapshot, ProviderUsageAck, ProviderUsageInvalidation,
    ProviderUsageLimit, ProviderUsageReply, ProviderUsageSnapshot, ProviderUsageWindow,
    SessionReply, SessionRequest, Split, StatusContent, StatusContentReader, StatusContentSnapshot,
    StatusEntry, TitlePos, UiAction, UiReply, WinCommand, WinEvent, WinView,
};
pub use api::util::picker::{PickerConfig, PickerEvent, PickerItemSpec, PickerResult};
pub use docs::{DocKind, FnDoc, ModuleDoc, ParamDoc, api_docs};
pub use error::{PluginError, SessionOptionMutationError};
pub use loader::{EventHandle, PERMISSION_NAME_WARNING, PluginHost};
pub use plugin_permissions::{Permission, PluginPermissions};
pub use runtime::{COMMAND_HANDLER_UNAVAILABLE, CommandArgumentContext, CommandArgumentLifecycle};
pub use runtime::{KILL_GRACE, MAX_INFLIGHT_TOOLS, RestoreItem, WARM_TOOL_CAP};
pub use splash::{
    SPLASH_PULL_TIMEOUT, SplashFrame, SplashPull, SplashRow, SplashStyle, VersionInfo,
};

pub use api::completion::{
    ActiveAtToken, AtToken, AtTokenStatus, CompletionCtx, ItemSpec, active_at_token,
    at_is_token_start, is_trailing_at_token_punctuation, parse_at_tokens,
};
pub use api::net::set_allowed_private_hosts;

#[cfg(feature = "test-support")]
pub mod test_support;
