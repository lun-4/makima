//! Errors the Lua agent API reports to plugins. Plugins see the message
//! text, so it must not change.

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("{}", self.message())]
pub enum AgentApiError {
    InvocationExpired,
    NoTaskAuthority,
    ManagedAuthorityInactive,
    ManagedAuthorityExpired,
    SessionRequired,
    AgentConfigUnavailable,
    OtherRuntime,
    NoOrchestrationServices,
    OrchestrationServicesExpired,
    TrustedSubscriptionRequired,
    TrustedRunCommandRequired,
    TrustedTimerRequired,
    BarAuthorityRequired,
    DelegatedRegistration,
    DelegatedHostMutation,
    DelegatedForeignSession,
    DelegatedSessionLifecycle,
    DelegatedFocus,
    DelegatedInputHistory,
    SelfTurnWait,
    NoFocusedAgent,
    TurnWaitTimeout,
    UnknownSpawnOption,
    UnknownForkOption,
    DurableForkContinuation,
    TypedOptionSetter,
    AgentBusy,
    EmptyHistory,
    HookNeedsPlugin,
    SessionLevelOption,
    StaleTurn,
    RestrictedModeChange,
    NotDescendantOfCaller,
    ForeignAgentReference,
    OrchestrationContextExpired,
    OutputSchemaNotObject,
    StructuredOutputConflict,
    ShowSilentAgent,
    ShowTemporaryAgent,
    ShowToolAgent,
    ShowUntrustedParent,
    BlankPost,
    UnknownPostOption,
    UnknownPostLevel,
    PostTargetSilent,
    PostTargetNotStarted,
}

impl AgentApiError {
    pub const fn message(self) -> &'static str {
        match self {
            Self::InvocationExpired => "context invocation expired",
            Self::NoTaskAuthority => "no active task authority",
            Self::ManagedAuthorityInactive => {
                "managed agent authority is not active in this invocation"
            }
            Self::ManagedAuthorityExpired => "managed authority expired",
            Self::SessionRequired => "session is required",
            Self::AgentConfigUnavailable => "agent configuration is unavailable",
            Self::OtherRuntime => "agent belongs to another runtime",
            Self::NoOrchestrationServices => "no host orchestration services",
            Self::OrchestrationServicesExpired => "host orchestration services expired",
            Self::TrustedSubscriptionRequired => "agent subscriptions require trusted authority",
            Self::TrustedRunCommandRequired => "run_command requires trusted authority",
            Self::TrustedTimerRequired => "timers and deferred callbacks require trusted authority",
            Self::BarAuthorityRequired => "bar items require trusted authority",
            Self::DelegatedRegistration => "delegated tool handlers cannot register host callbacks",
            Self::DelegatedHostMutation => {
                "delegated tool handlers cannot change session modes, global modes or preferences; address the tool's own agent through ctx instead"
            }
            Self::DelegatedForeignSession => {
                "delegated tool handlers can only use the session their turn belongs to"
            }
            Self::DelegatedSessionLifecycle => {
                "delegated tool handlers cannot create, focus, delete or hand over sessions"
            }
            Self::DelegatedFocus => "delegated tool handlers cannot read UI focus",
            Self::DelegatedInputHistory => "delegated tool handlers cannot use the input history",
            Self::SelfTurnWait => "cannot wait for a turn on the calling agent",
            Self::NoFocusedAgent => "no agent has UI focus",
            Self::TurnWaitTimeout => "agent turn wait timed out",
            Self::UnknownSpawnOption => "unknown spawn option",
            Self::UnknownForkOption => "unknown fork option",
            Self::DurableForkContinuation => "max_continuation_turns needs a temporary fork",
            Self::TypedOptionSetter => {
                "model, thinking, fast and mode have typed setters: use Agent:set_model or Agent:set_mode"
            }
            Self::AgentBusy => "agent has pending work",
            Self::EmptyHistory => "replacement history must not be empty",
            Self::HookNeedsPlugin => "pre-tool-call hooks must be set from a plugin",
            Self::SessionLevelOption => {
                "yolo and plugin options belong to the session; set them on its root agent"
            }
            Self::StaleTurn => "after_turn is not the agent's latest turn that ran",
            Self::RestrictedModeChange => "restricted agents cannot change mode",
            Self::NotDescendantOfCaller => "agent is not a descendant of the caller",
            Self::ForeignAgentReference => "agent reference belongs to another runtime",
            Self::OrchestrationContextExpired => "orchestration context expired",
            Self::OutputSchemaNotObject => "output_schema must have type object",
            Self::StructuredOutputConflict => {
                "output_schema conflicts with existing structured_output tool"
            }
            Self::ShowSilentAgent => "silent agents cannot be shown",
            Self::ShowTemporaryAgent => "temporary agents cannot be shown",
            Self::ShowToolAgent => "agents spawned by a tool call are shown by that call",
            Self::ShowUntrustedParent => "showing an agent requires a trusted parent",
            Self::BlankPost => "post text must not be blank",
            Self::UnknownPostOption => "unknown post option",
            Self::UnknownPostLevel => "unknown post level",
            Self::PostTargetSilent => "silent agents have no chat to post to",
            Self::PostTargetNotStarted => "agent has no chat before its first turn",
        }
    }
}

impl From<AgentApiError> for String {
    fn from(error: AgentApiError) -> Self {
        error.message().to_owned()
    }
}

impl From<AgentApiError> for std::sync::Arc<str> {
    fn from(error: AgentApiError) -> Self {
        std::sync::Arc::from(error.message())
    }
}

impl From<AgentApiError> for mlua::Error {
    fn from(error: AgentApiError) -> Self {
        mlua::Error::runtime(error)
    }
}
