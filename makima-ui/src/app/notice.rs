use makima_agent::{AgentId, TurnId};
use makima_lua::{HostNotice, NoticeLevel};

/// A notice the TUI raises. It goes through `makima.notify`, so whichever
/// plugin shows plugin notices shows these the same way.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Notice {
    pub(crate) text: String,
    pub(crate) level: NoticeLevel,
    pub(crate) key: Option<&'static str>,
    pub(crate) agent: Option<AgentId>,
    pub(crate) turn: Option<TurnId>,
    /// Stays until dismissed instead of expiring after the flash duration.
    pub(crate) sticky: bool,
}

impl Notice {
    pub(crate) fn info(text: impl Into<String>) -> Self {
        Self::new(text.into(), NoticeLevel::Info)
    }

    pub(crate) fn warn(text: impl Into<String>) -> Self {
        Self::new(text.into(), NoticeLevel::Warn)
    }

    pub(crate) fn error(text: impl Into<String>) -> Self {
        Self::new(text.into(), NoticeLevel::Error)
    }

    fn new(text: String, level: NoticeLevel) -> Self {
        Self {
            text,
            level,
            key: None,
            agent: None,
            turn: None,
            sticky: false,
        }
    }

    /// Replaces the open notice with the same {key} instead of stacking.
    pub(crate) fn key(self, key: &'static str) -> Self {
        Self {
            key: Some(key),
            ..self
        }
    }

    pub(crate) fn agent(self, agent: Option<AgentId>) -> Self {
        Self { agent, ..self }
    }

    pub(crate) fn turn(self, turn: Option<TurnId>) -> Self {
        Self { turn, ..self }
    }

    pub(crate) fn sticky(self) -> Self {
        Self {
            sticky: true,
            ..self
        }
    }

    /// The notice as `makima.notify` gets it, expiring after {timeout_ms}
    /// unless sticky.
    pub(crate) fn into_host(self, timeout_ms: u64) -> HostNotice {
        HostNotice {
            text: self.text,
            level: self.level,
            key: self.key.map(str::to_owned),
            agent_id: self.agent.map(|agent| agent.to_string()),
            turn_id: self.turn.map(|turn| turn.to_string()),
            timeout_ms: (!self.sticky).then_some(timeout_ms),
        }
    }
}
