//! What a worker and the TUI that launched it say to each other over the worker's
//! stdin and stdout, one JSON message per line, until the worker listens.
//! Afterwards stdin stays open: its end tells the worker that its launcher is
//! gone. A daemon reads the same lines as [`makima_protocol::launch::Launched`].

use std::path::PathBuf;

use color_eyre::Report;
use color_eyre::eyre::eyre;
use makima_config::env::ClientEnv;
use makima_config::project::{TrustAnswer, TrustQuestion};
use makima_config::{AgentConfig, StorageConfig, UiConfig};
use makima_domain::id::MakimaId;
use makima_protocol::launch::Listening;
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(super) enum FromWorker {
    /// Waits for a [`TrustAnswer`].
    AskTrust {
        question: TrustQuestion,
    },
    Ready(Box<Ready>),
    Failed(Failure),
}

/// The worker listens, and has read the configuration.
#[derive(Serialize, Deserialize)]
pub(super) struct Ready {
    #[serde(flatten)]
    pub(super) listening: Listening,
    /// That of the session to resume, if there is one.
    pub(super) cwd: PathBuf,
    pub(super) resumed: Option<MakimaId>,
    pub(super) agent: AgentConfig,
    pub(super) ui: UiConfig,
    pub(super) storage: StorageConfig,
    pub(super) env: ClientEnv,
    pub(super) allowed_models: Vec<String>,
    pub(super) excluded_models: Vec<String>,
    pub(super) trust_question: Option<TrustQuestion>,
    pub(super) notice: Option<String>,
    pub(super) warnings: Vec<String>,
}

/// An error with what caused it, outermost first.
#[derive(Debug, PartialEq, Serialize, Deserialize)]
pub(super) struct Failure {
    chain: Vec<String>,
}

#[derive(Serialize, Deserialize)]
pub(super) struct TrustReply {
    pub(super) answer: TrustAnswer,
}

impl From<&Report> for Failure {
    fn from(error: &Report) -> Self {
        Self {
            chain: error.chain().map(ToString::to_string).collect(),
        }
    }
}

impl From<Failure> for Report {
    fn from(failure: Failure) -> Self {
        const NO_REASON: &str = "the session worker gave no reason";
        let mut chain = failure.chain.into_iter().rev();
        let root = chain.next().unwrap_or_else(|| NO_REASON.to_owned());
        chain.fold(eyre!(root), |error, outer| error.wrap_err(outer))
    }
}

#[cfg(test)]
mod tests {
    use color_eyre::eyre::{Report, eyre};

    use super::Failure;

    const ROOT: &str = "syntax error near end";
    const OUTER: &str = "load init.lua files";

    #[test]
    fn failure_keeps_every_cause_in_order() {
        let error = eyre!(ROOT).wrap_err(OUTER);
        let line = serde_json::to_string(&Failure::from(&error)).unwrap();
        let told: Report = serde_json::from_str::<Failure>(&line).unwrap().into();
        let chain: Vec<String> = told.chain().map(ToString::to_string).collect();
        assert_eq!(chain, [OUTER, ROOT]);
    }
}
