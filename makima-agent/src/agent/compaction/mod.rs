//! The host side of compaction. The host decides when an agent compacts and
//! applies the result; a named [`CompactionStrategy`] decides how.

mod threshold;

use std::sync::{Arc, Mutex};

use makima_config::AgentConfig;
use makima_domain::LockExt;
use makima_providers::provider::Provider;
use makima_providers::{
    ConversationEnd, ImageLimits, Message, Role, estimate_message_tokens, estimate_prompt_tokens,
};
use serde::Serialize;

use super::history::{HistorySnapshot, split_unanswered_tail};
use super::request_inputs::RequestInputs;
use super::streaming::end_conversation_detached;
use crate::actor::ActorHistory;
use crate::cancel::CancelToken;
use crate::tools::registry::BoxFuture;
use crate::{AgentId, CurrentManagedTurn, RunLedger};
use makima_domain::id::MakimaId;

pub(crate) use threshold::exceeds_threshold;

const CANCELLED_ERROR: &str = "compaction was cancelled";
pub const SETTLEMENT_UNSAVED_ERROR: &str = "compaction result could not be saved";
pub const DEFAULT_REPLACE_REASON: &str = "compaction";

/// How a compaction ended, as `CompactionDone` reports it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CompactionStatus {
    Completed,
    Failed,
    Cancelled,
}

impl CompactionStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CompactionOutcome {
    Completed { context_size: u32 },
    Failed { message: String },
    Cancelled,
}

impl CompactionOutcome {
    pub fn status(&self) -> CompactionStatus {
        match self {
            Self::Completed { .. } => CompactionStatus::Completed,
            Self::Failed { .. } => CompactionStatus::Failed,
            Self::Cancelled => CompactionStatus::Cancelled,
        }
    }

    pub fn context_size(&self) -> Option<u32> {
        match self {
            Self::Completed { context_size } => Some(*context_size),
            _ => None,
        }
    }

    pub fn error(&self) -> Option<&str> {
        match self {
            Self::Failed { message } => Some(message),
            Self::Cancelled => Some(CANCELLED_ERROR),
            Self::Completed { .. } => None,
        }
    }

    pub fn failed(message: impl Into<String>) -> Self {
        Self::Failed {
            message: message.into(),
        }
    }

    /// What to report when this outcome's settlement could not be saved: the
    /// request may run again after a restart, so it fails, keeping any error
    /// it already had next to the save {error}.
    pub fn unsaved(self, error: &str) -> Self {
        let unsaved = format!("{SETTLEMENT_UNSAVED_ERROR}: {error}");
        Self::failed(match self.error() {
            Some(earlier) => format!("{earlier}; {unsaved}"),
            None => unsaved,
        })
    }
}

/// What one compaction produced, and the spend of everything it ran, which
/// settlement charges to whoever compacted. `summary` is the assistant text
/// of the checkpoint it installed, `messages` the whole history it installed.
#[derive(Debug)]
pub struct CompactionReport {
    pub outcome: CompactionOutcome,
    pub usage: Arc<RunLedger>,
    pub summary: Option<String>,
    pub messages: Option<Arc<Vec<Message>>>,
}

impl CompactionReport {
    pub fn unrun(outcome: CompactionOutcome) -> Self {
        Self {
            outcome,
            usage: Arc::default(),
            summary: None,
            messages: None,
        }
    }

    fn completed(&self) -> bool {
        matches!(self.outcome, CompactionOutcome::Completed { .. })
    }

    /// The summary to report, which only a completed compaction installed.
    pub fn installed_summary(&self) -> Option<String> {
        self.completed().then(|| self.summary.clone()).flatten()
    }

    /// The history to report, which only a completed compaction installed.
    pub fn installed_messages(&self) -> Option<Arc<Vec<Message>>> {
        self.completed().then(|| self.messages.clone()).flatten()
    }
}

fn checkpoint_summary(messages: &[Message]) -> Option<String> {
    let summary = messages
        .iter()
        .filter(|message| message.role == Role::Assistant)
        .filter_map(Message::first_text_content)
        .collect::<Vec<_>>()
        .join("\n\n");
    (!summary.is_empty()).then_some(summary)
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CompactionError {
    #[error("no compaction strategy is available")]
    NoStrategy,
    #[error(
        "the pending input, with the system prompt and tools, is larger than the context window, so compaction cannot make it fit; shorten it (edit or rewind that message) or switch to a model with a larger context window"
    )]
    PendingInputTooLarge,
    #[error("the compaction strategy returned without replacing the history")]
    NoReplacement,
    #[error("this compaction already replaced the history")]
    AlreadyReplaced,
    #[error("a compaction cannot send to or compact the agent it is compacting")]
    Reentrant,
    #[error("{}", CANCELLED_ERROR)]
    Cancelled,
    #[error("{0}")]
    Failed(String),
}

impl From<CompactionError> for CompactionOutcome {
    fn from(error: CompactionError) -> Self {
        match error {
            CompactionError::Cancelled => Self::Cancelled,
            error => Self::failed(error.to_string()),
        }
    }
}

/// The message that follows the replacement. Only an in-turn compaction uses
/// it; between turns only `post_compaction_instructions` follow.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ContinueMessage {
    Default,
    Custom(String),
    None,
}

#[derive(Debug, Clone, PartialEq)]
pub struct CompactionReplacement {
    pub messages: Vec<Message>,
    pub reason: String,
    pub continue_message: ContinueMessage,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CompactionMode {
    /// Inside a turn that goes on after the compaction, with the text that
    /// tells the agent to go on (`TextId::CompactionContinue`), if a plugin
    /// gave one.
    InTurn(Option<String>),
    /// Between turns, with no turn waiting to continue.
    Standalone,
}

#[derive(Default)]
struct InvocationState {
    recorded: Option<CompactionReplacement>,
    poisoned: bool,
    invalidated: bool,
    closers: Vec<InvalidationCloser>,
}

/// Whether a closer still has an open agent to close, and the closer.
type InvalidationCloser = (Box<dyn Fn() -> bool + Send>, Box<dyn FnOnce() + Send>);

/// One running compaction, shared with the strategy's ctx. It holds what the
/// strategy may read and the replacement it records; the host decides the
/// outcome from this state alone.
pub struct CompactionInvocation {
    agent_id: AgentId,
    history: HistorySnapshot,
    inputs: Option<RequestInputs>,
    managed_turn: Option<CurrentManagedTurn>,
    cancel: CancelToken,
    usage: Arc<RunLedger>,
    state: Mutex<InvocationState>,
    /// Input the model has not answered, kept out of `history` and installed
    /// verbatim after the replacement.
    unanswered: Vec<Message>,
    /// The ids of the `unanswered` messages, which their copies record.
    unanswered_ids: Vec<MakimaId>,
}

impl CompactionInvocation {
    pub fn new(
        agent_id: AgentId,
        history: HistorySnapshot,
        inputs: Option<RequestInputs>,
        managed_turn: Option<CurrentManagedTurn>,
        cancel: CancelToken,
    ) -> Arc<Self> {
        let (history, unanswered, unanswered_ids) = split_unanswered_tail(history);
        Arc::new(Self {
            agent_id,
            history,
            unanswered,
            unanswered_ids,
            inputs,
            managed_turn,
            cancel,
            usage: Arc::default(),
            state: Mutex::default(),
        })
    }

    pub fn agent_id(&self) -> AgentId {
        self.agent_id
    }

    /// The history as it stood when the compaction started, without the
    /// input the model has not answered yet: the strategy compacts what the
    /// model has seen, and that input goes back after the replacement.
    pub fn history(&self) -> &HistorySnapshot {
        &self.history
    }

    /// The estimated size of a request that carries the history with the
    /// agent's request inputs, as a fork of it sends before its own message.
    pub fn request_tokens(&self) -> u32 {
        self.estimate_request(&self.history.messages)
    }

    /// {messages} with the system prompt and tools every request carries.
    fn estimate_request(&self, messages: &[Message]) -> u32 {
        let limits = self.image_limits();
        match &self.inputs {
            Some(inputs) => {
                estimate_prompt_tokens(messages, &inputs.system, &inputs.schemas, &limits)
            }
            None => estimate_message_tokens(messages, &limits),
        }
    }

    /// The limits the images of the next request are held to.
    fn image_limits(&self) -> ImageLimits {
        self.inputs
            .as_ref()
            .map(|inputs| inputs.model.image_limits.clone())
            .unwrap_or_default()
    }

    /// The request inputs the agent's next request would send.
    pub fn request_inputs(&self) -> Option<&RequestInputs> {
        self.inputs.as_ref()
    }

    /// The lease the compaction runs under.
    pub fn managed_turn(&self) -> Option<&CurrentManagedTurn> {
        self.managed_turn.as_ref()
    }

    pub fn cancel(&self) -> &CancelToken {
        &self.cancel
    }

    /// Where the agents the strategy creates charge their spend.
    pub fn usage(&self) -> &Arc<RunLedger> {
        &self.usage
    }

    /// Records the strategy's replacement. A second call poisons the
    /// invocation: nothing is applied, even if the strategy catches the error.
    pub fn record(&self, replacement: CompactionReplacement) -> Result<(), CompactionError> {
        let mut state = self.state.lock_unpoisoned();
        self.admit(&mut state)?;
        state.recorded = Some(replacement);
        Ok(())
    }

    /// Fails as [`Self::record`] would, poisoning on a second call, before
    /// the replacement is decoded: a malformed second call still poisons.
    pub fn admit_replacement(&self) -> Result<(), CompactionError> {
        self.admit(&mut self.state.lock_unpoisoned())
    }

    fn admit(&self, state: &mut InvocationState) -> Result<(), CompactionError> {
        if state.invalidated || self.cancel.is_cancelled() {
            return Err(CompactionError::Cancelled);
        }
        if state.recorded.is_some() || state.poisoned {
            state.poisoned = true;
            state.recorded = None;
            return Err(CompactionError::AlreadyReplaced);
        }
        Ok(())
    }

    /// Invalidated, or about to be: the cancel token fired.
    pub fn is_invalidated(&self) -> bool {
        self.state.lock_unpoisoned().invalidated || self.cancel.is_cancelled()
    }

    /// Runs {closer} when the invocation is invalidated, or now when it
    /// already is. Closers must not touch a Lua VM.
    /// Runs {closer} when the invocation is invalidated, while {open} still
    /// holds; a closer whose agent closed on its own is dropped when the
    /// next one is registered.
    pub fn on_invalidate(
        &self,
        open: Box<dyn Fn() -> bool + Send>,
        closer: Box<dyn FnOnce() + Send>,
    ) {
        let mut state = self.state.lock_unpoisoned();
        if state.invalidated {
            drop(state);
            closer();
        } else {
            state.closers.retain(|(open, _)| open());
            state.closers.push((open, closer));
        }
    }

    #[cfg(test)]
    pub(crate) fn pending_closers(&self) -> usize {
        self.state.lock_unpoisoned().closers.len()
    }

    /// The replacement the strategy recorded, judged by the invocation state.
    pub fn take_replacement(&self) -> Result<CompactionReplacement, CompactionError> {
        let mut state = self.state.lock_unpoisoned();
        Self::judge(&state)?;
        state.recorded.take().ok_or(CompactionError::NoReplacement)
    }

    fn judge(state: &InvocationState) -> Result<(), CompactionError> {
        if state.invalidated {
            return Err(CompactionError::Cancelled);
        }
        if state.poisoned {
            return Err(CompactionError::AlreadyReplaced);
        }
        Ok(())
    }

    /// Discards any recorded replacement, closes the strategy's temporary
    /// agents and fails every later use of the invocation as cancelled.
    pub(crate) fn invalidate(&self) {
        let closers = {
            let mut state = self.state.lock_unpoisoned();
            state.invalidated = true;
            state.recorded = None;
            std::mem::take(&mut state.closers)
        };
        for (_, closer) in closers {
            closer();
        }
    }

    /// [`Self::invalidate`] without firing the cancel token, so a strategy
    /// keeps running and can observe what its ctx now raises.
    #[cfg(debug_assertions)]
    pub fn invalidate_for_test(&self) {
        self.invalidate();
    }
}

/// Everything one strategy run is handed.
pub struct CompactionCall {
    /// The strategy the agent selected, or the configured default.
    pub strategy: String,
    pub instructions: Option<String>,
    pub context_size: u32,
    pub context_window: Option<u32>,
    pub invocation: Arc<CompactionInvocation>,
}

pub trait CompactionStrategy: Send + Sync + 'static {
    /// Succeeds with the replacement the strategy recorded on
    /// [`CompactionCall::invocation`].
    fn run<'a>(
        &'a self,
        call: CompactionCall,
    ) -> BoxFuture<'a, Result<CompactionReplacement, CompactionError>>;

    /// Whether {name} names a strategy this can run for {agent}, asked when
    /// there is nothing to compact so a missing strategy still fails.
    fn resolves<'a>(&'a self, _agent: AgentId, _name: &'a str) -> BoxFuture<'a, bool> {
        Box::pin(std::future::ready(true))
    }

    /// Tokens the strategy {name} (or the one an unknown name falls back to)
    /// keeps free below the window to compact in. Asked after every response,
    /// so it must answer without a round trip.
    fn reserve(&self, _name: &str) -> u32 {
        0
    }
}

/// `ArcSwapOption` needs a sized payload, hence the `Box`.
pub type InstalledCompactionStrategy = Arc<Box<dyn CompactionStrategy>>;

fn normalize(text: Option<&str>) -> Option<&str> {
    text.map(str::trim).filter(|t| !t.is_empty())
}

/// Config instructions steer every compaction, `request` only the one the
/// user asked for with `/compact <guidance>`, so both are kept.
pub fn compaction_instructions(config: &AgentConfig, request: Option<&str>) -> Option<String> {
    let extras = [
        normalize(config.compaction_instructions.as_deref()),
        normalize(request),
    ]
    .into_iter()
    .flatten()
    .collect::<Vec<_>>();
    (!extras.is_empty()).then(|| extras.join("\n"))
}

/// The agent's selected strategy, else the configured default.
pub fn strategy_name(selected: Option<&str>, config: &AgentConfig) -> String {
    selected_strategy(selected, config).to_owned()
}

fn selected_strategy<'a>(selected: Option<&'a str>, config: &'a AgentConfig) -> &'a str {
    selected.unwrap_or(&config.compaction_strategy)
}

/// The plugin's {text}, then the user's `post_compaction_instructions`:
/// either alone when the other is missing, and `None` without both.
fn continue_message(text: Option<String>, config: &AgentConfig) -> Option<String> {
    let extra = normalize(config.post_compaction_instructions.as_deref());
    match (text, extra) {
        (Some(text), Some(extra)) => Some(format!("{text}\n\n{extra}")),
        (Some(text), None) => Some(text),
        (None, extra) => extra.map(str::to_owned),
    }
}

fn trailing_message(
    mode: CompactionMode,
    continuation: ContinueMessage,
    config: &AgentConfig,
) -> Option<String> {
    match (mode, continuation) {
        (CompactionMode::InTurn(text), ContinueMessage::Default) => continue_message(text, config),
        (CompactionMode::InTurn(_), ContinueMessage::Custom(text)) => Some(text),
        (CompactionMode::InTurn(_), ContinueMessage::None) => None,
        (CompactionMode::Standalone, _) => {
            normalize(config.post_compaction_instructions.as_deref()).map(str::to_owned)
        }
    }
}

/// Saves a committed compaction where the backend keeps it; an error rolls
/// the compaction back.
pub type CompactionCheckpoint<'a> =
    Box<dyn FnOnce(HistorySnapshot) -> BoxFuture<'a, Result<(), String>> + Send + 'a>;

/// Runs {call} through {strategy} and installs what it recorded together with
/// the trailing message in one commit, kept only once {checkpoint} saved it.
/// Emits nothing: the caller settles the report, whose usage includes what
/// the strategy's closed temporaries still owed.
pub async fn run_compaction(
    history: ActorHistory<'_>,
    strategy: Option<InstalledCompactionStrategy>,
    call: CompactionCall,
    mode: CompactionMode,
    config: &AgentConfig,
    provider: &Arc<dyn Provider>,
    checkpoint: Option<CompactionCheckpoint<'_>>,
) -> CompactionReport {
    let report = compact(history, strategy, call, mode, config, provider, checkpoint).await;
    report.usage.settled().await;
    report
}

/// Everything is input the model has not answered, which no compaction may
/// summarize away: with the strategy still there the compaction completes
/// without change.
async fn nothing_to_compact(
    invocation: &CompactionInvocation,
    strategy: &dyn CompactionStrategy,
    call: &CompactionCall,
    history: &ActorHistory<'_>,
) -> CompactionOutcome {
    let resolved = invocation
        .cancel
        .race(strategy.resolves(invocation.agent_id(), &call.strategy))
        .await;
    invocation.invalidate();
    match resolved {
        _ if invocation.cancel.is_cancelled() => CompactionOutcome::Cancelled,
        Ok(false) | Err(_) => CompactionError::NoStrategy.into(),
        Ok(true) => CompactionOutcome::Completed {
            context_size: estimate_message_tokens(history.as_slice(), &invocation.image_limits()),
        },
    }
}

async fn compact(
    mut history: ActorHistory<'_>,
    strategy: Option<InstalledCompactionStrategy>,
    call: CompactionCall,
    mode: CompactionMode,
    config: &AgentConfig,
    provider: &Arc<dyn Provider>,
    checkpoint: Option<CompactionCheckpoint<'_>>,
) -> CompactionReport {
    let invocation = Arc::clone(&call.invocation);
    let usage = Arc::clone(&invocation.usage);
    let report = |outcome| CompactionReport {
        outcome,
        usage: Arc::clone(&usage),
        summary: None,
        messages: None,
    };
    let Some(strategy) = strategy else {
        return report(CompactionError::NoStrategy.into());
    };
    let cancel = invocation.cancel.clone();
    if cancel.is_cancelled() {
        invocation.invalidate();
        return report(CompactionOutcome::Cancelled);
    }
    // No compaction makes room for input it must keep whole, so none is paid
    // for when that input, with the system prompt and tools every request
    // carries, overflows the window.
    let pending = invocation.estimate_request(&invocation.unanswered);
    // The window of the request the compaction was assembled for, as the
    // provider prepared it, over the one its call was configured with.
    let window = invocation
        .inputs
        .as_ref()
        .map(|inputs| inputs.model.context_window)
        .or(call.context_window);
    if window.is_some_and(|window| pending > window) {
        invocation.invalidate();
        return report(CompactionError::PendingInputTooLarge.into());
    }
    if invocation.history.messages.is_empty() {
        return report(nothing_to_compact(&invocation, &**strategy, &call, &history).await);
    }
    // Invalidates as soon as the token fires, even while the lease waits for
    // its lent permit, so the temporaries holding it close.
    let watcher = smol::spawn({
        let invocation = Arc::clone(&invocation);
        let cancel = cancel.clone();
        async move {
            cancel.cancelled().await;
            invocation.invalidate();
        }
    });
    let result = cancel.race(strategy.run(call)).await;
    // Waits for an invalidation under way, whose closers would otherwise still
    // run after the report.
    watcher.cancel().await;
    if cancel.is_cancelled() {
        invocation.invalidate();
        return report(CompactionOutcome::Cancelled);
    }
    let replacement = match result {
        Ok(Ok(replacement)) => {
            CompactionInvocation::judge(&invocation.state.lock_unpoisoned()).map(|()| replacement)
        }
        Ok(Err(error)) => Err(error),
        Err(_) => Err(CompactionError::Cancelled),
    };
    // The strategy is done: a ctx it kept must not read or record anymore.
    invocation.invalidate();
    let replacement = match replacement {
        Ok(replacement) => replacement,
        Err(error) => return report(error.into()),
    };
    let summary = checkpoint_summary(&replacement.messages);
    let mut messages = replacement.messages;
    if let Some(text) = trailing_message(mode, replacement.continue_message, config) {
        messages.push(Message::synthetic(text));
    }
    messages.extend(invocation.unanswered.iter().cloned());
    let context_size = estimate_message_tokens(&messages, &invocation.image_limits());
    let previous = history.snapshot().clone();
    let conversation = history.conversation().clone();
    let ended = match history
        .replace_compacted_unless_cancelled(
            messages,
            &invocation.unanswered_ids,
            Some(replacement.reason),
            &cancel,
        )
        .await
    {
        None => {
            invocation.invalidate();
            return report(CompactionOutcome::Cancelled);
        }
        Some(Err(error)) => return report(CompactionOutcome::failed(error.to_string())),
        Some(Ok(ended)) => ended,
    };
    if let Some(checkpoint) = checkpoint
        && let Err(error) = checkpoint(history.snapshot().clone()).await
    {
        history.restore_compacted(previous, conversation).await;
        return report(if cancel.is_cancelled() {
            CompactionOutcome::Cancelled
        } else {
            CompactionOutcome::failed(error)
        });
    }
    if let Some(ended) = ended {
        end_conversation_detached(provider, ended, ConversationEnd::Compacted);
    }
    CompactionReport {
        summary,
        messages: Some(Arc::clone(&history.snapshot().messages)),
        ..report(CompactionOutcome::Completed { context_size })
    }
}

#[cfg(test)]
pub(crate) mod test_support {
    use super::*;
    use makima_providers::TokenUsage;

    pub(crate) const SCRIPTED_CHECKPOINT: &str = "scripted checkpoint";

    /// What a scripted strategy does with its call.
    #[derive(Clone)]
    pub(crate) enum Script {
        Replace(Vec<Message>, ContinueMessage),
        ReplaceTwice(Vec<Message>),
        Skip,
        Raise(String),
        Hang,
        /// Reports it entered, then raises once released.
        RaiseWhenReleased(flume::Sender<()>, flume::Receiver<()>, String),
        /// Names no strategy it can run.
        Missing,
        /// Spends what it is given, then raises.
        RaiseAfterSpending(f64, String),
    }

    pub(crate) struct ScriptedStrategy {
        pub(crate) script: Script,
        pub(crate) calls: Mutex<Vec<(String, Option<String>)>>,
        /// The history each call compacted.
        pub(crate) histories: Mutex<Vec<Arc<Vec<Message>>>>,
    }

    impl ScriptedStrategy {
        pub(crate) fn new(script: Script) -> Arc<Self> {
            Arc::new(Self {
                script,
                calls: Mutex::default(),
                histories: Mutex::default(),
            })
        }

        pub(crate) fn installed(script: Script) -> (Arc<Self>, InstalledCompactionStrategy) {
            let strategy = Self::new(script);
            let boxed: Box<dyn CompactionStrategy> = Box::new(Arc::clone(&strategy));
            (strategy, Arc::new(boxed))
        }

        /// Installs a strategy that replaces the history with one message.
        pub(crate) fn install(registry: &crate::tools::ToolRegistry) -> Arc<Self> {
            let strategy = Self::new(Script::Replace(
                vec![Message::user(SCRIPTED_CHECKPOINT.into())],
                ContinueMessage::Default,
            ));
            registry.set_compaction_strategy(Arc::clone(&strategy));
            strategy
        }
    }

    impl CompactionStrategy for Arc<ScriptedStrategy> {
        fn run<'a>(
            &'a self,
            call: CompactionCall,
        ) -> BoxFuture<'a, Result<CompactionReplacement, CompactionError>> {
            self.calls
                .lock_unpoisoned()
                .push((call.strategy.clone(), call.instructions.clone()));
            self.histories
                .lock_unpoisoned()
                .push(Arc::clone(&call.invocation.history().messages));
            let replacement = |messages, continue_message| CompactionReplacement {
                messages,
                reason: DEFAULT_REPLACE_REASON.into(),
                continue_message,
            };
            Box::pin(async move {
                match self.script.clone() {
                    Script::Replace(messages, continuation) => {
                        call.invocation
                            .record(replacement(messages, continuation))?;
                    }
                    Script::ReplaceTwice(messages) => {
                        call.invocation
                            .record(replacement(messages.clone(), ContinueMessage::Default))?;
                        let _ = call
                            .invocation
                            .record(replacement(messages, ContinueMessage::Default));
                    }
                    Script::Skip => {}
                    Script::Missing => return Err(CompactionError::NoStrategy),
                    Script::Raise(message) => return Err(CompactionError::Failed(message)),
                    Script::RaiseAfterSpending(cost, message) => {
                        call.invocation
                            .usage
                            .add(TokenUsage::default(), Some(cost), Some(cost));
                        return Err(CompactionError::Failed(message));
                    }
                    Script::Hang => std::future::pending::<()>().await,
                    Script::RaiseWhenReleased(entered, release, message) => {
                        entered.send(()).unwrap();
                        release.recv_async().await.unwrap();
                        return Err(CompactionError::Failed(message));
                    }
                }
                call.invocation.take_replacement()
            })
        }

        fn resolves<'a>(&'a self, _: AgentId, _: &'a str) -> BoxFuture<'a, bool> {
            Box::pin(std::future::ready(!matches!(self.script, Script::Missing)))
        }
    }

    pub(crate) fn call(history: HistorySnapshot, cancel: CancelToken) -> CompactionCall {
        CompactionCall {
            strategy: makima_config::DEFAULT_COMPACTION_STRATEGY.into(),
            instructions: None,
            context_size: 0,
            context_window: None,
            invocation: CompactionInvocation::new(AgentId::generate(), history, None, None, cancel),
        }
    }
}

#[cfg(test)]
mod tests {
    use makima_domain::ModelId;
    use test_case::test_case;

    use super::test_support::{Script, ScriptedStrategy, call};
    use super::*;
    use crate::ToolFilter;
    use crate::actor::HistoryMutationError;
    use crate::agent::History;
    use crate::agent::test_support::{MockProvider, dyn_provider};
    use std::sync::atomic::{AtomicBool, Ordering};

    use crate::journal::{
        JournalChange, JournalCheckpoint, JournalCommit, JournalError, SessionJournal,
    };
    use makima_domain::id::MakimaId;
    use makima_providers::{ContentBlock, Role};
    use makima_storage::session_state::StateChange;
    use makima_storage::sessions::RetainedMessage;

    const KEPT_HISTORY: &str = "history before compaction";
    const KEPT_ANSWER: &str = "answer before compaction";
    /// Context windows {KEPT_HISTORY} alone fits in and overflows.
    const UNANSWERED_FITS: u32 = 1_000;
    const UNANSWERED_OVERFLOWS: u32 = 1;
    /// A system prompt of this many characters per token of
    /// [`UNANSWERED_FITS`] overflows that window on its own.
    const OVERHEAD_CHARS_PER_FIT: usize = 8;
    const OVERHEAD_MODEL: &str = "anthropic/claude-sonnet-4-20250514";
    const CHECKPOINT: &str = "checkpoint";
    const RAISED: &str = "strategy raised";
    const CUSTOM: &str = "carry on";
    const POST: &str = "post instructions";
    const CONTINUE_TEXT: &str = "go on";
    const CONTINUE_AND_POST: &str = "go on\n\npost instructions";
    const CHECKPOINT_ERROR: &str = "checkpoint could not be saved";
    /// Closers registered for agents that then closed on their own.
    const PRUNED_CLOSERS: usize = 16;

    fn in_turn() -> CompactionMode {
        CompactionMode::InTurn(Some(CONTINUE_TEXT.into()))
    }

    #[test_case(Some(CONTINUE_TEXT), Some(POST), Some(CONTINUE_AND_POST) ; "text_then_post")]
    #[test_case(Some(CONTINUE_TEXT), None, Some(CONTINUE_TEXT) ; "text_alone")]
    #[test_case(None, Some(POST), Some(POST) ; "post_alone")]
    #[test_case(None, None, None ; "nothing")]
    fn continue_message_joins_what_there_is(
        text: Option<&str>,
        post: Option<&str>,
        expected: Option<&str>,
    ) {
        let config = AgentConfig {
            post_compaction_instructions: post.map(String::from),
            ..AgentConfig::default()
        };
        assert_eq!(
            continue_message(text.map(String::from), &config).as_deref(),
            expected
        );
    }

    fn checkpoint() -> Vec<Message> {
        vec![Message::user(CHECKPOINT.into())]
    }

    /// A question and the model's answer: history a compaction may compact.
    fn answered_history() -> Vec<Message> {
        vec![
            Message::user(KEPT_HISTORY.into()),
            Message {
                role: Role::Assistant,
                content: vec![ContentBlock::Text {
                    text: KEPT_ANSWER.into(),
                }],
                ..Default::default()
            },
        ]
    }

    fn texts(history: &History) -> Vec<String> {
        history
            .as_slice()
            .iter()
            .map(|message| message.first_text_content().unwrap_or_default().to_owned())
            .collect()
    }

    /// One `replace_history` call installs the replacement and its trailing
    /// message in one commit; anything else keeps the history. Either way the
    /// invocation is spent once the strategy returns, so a kept ctx fails.
    #[test_case(Script::Replace(checkpoint(), ContinueMessage::Default), in_turn(), Ok(Some(CONTINUE_AND_POST)); "single_replace_applies_with_continue")]
    #[test_case(Script::Replace(checkpoint(), ContinueMessage::Default), CompactionMode::InTurn(None), Ok(Some(POST)); "default_continue_without_its_text_sends_post_only")]
    #[test_case(Script::Replace(checkpoint(), ContinueMessage::Custom(CUSTOM.into())), in_turn(), Ok(Some(CUSTOM)); "single_replace_custom_continue")]
    #[test_case(Script::Replace(checkpoint(), ContinueMessage::None), in_turn(), Ok(None); "single_replace_without_continue")]
    #[test_case(Script::Replace(checkpoint(), ContinueMessage::Default), CompactionMode::Standalone, Ok(Some(POST)); "standalone_replace_sends_post_only")]
    #[test_case(Script::Skip, CompactionMode::Standalone, Err(CompactionError::NoReplacement); "no_replace_is_failed_and_keeps_history")]
    #[test_case(Script::ReplaceTwice(checkpoint()), CompactionMode::Standalone, Err(CompactionError::AlreadyReplaced); "caught_duplicate_replace_fails")]
    #[test_case(Script::Raise(RAISED.into()), CompactionMode::Standalone, Err(CompactionError::Failed(RAISED.into())); "raise_fails_and_keeps_history")]
    fn single_replace_applies(
        script: Script,
        mode: CompactionMode,
        trailing: Result<Option<&str>, CompactionError>,
    ) {
        smol::block_on(async {
            let mut history = History::new(answered_history());
            history.mark_sent();
            let before = history.snapshot().clone();
            let conversation = Arc::clone(history.conversation_id());
            let config = AgentConfig {
                post_compaction_instructions: Some(POST.into()),
                ..AgentConfig::default()
            };
            let provider = MockProvider::new(Vec::new());
            let (_, installed) = ScriptedStrategy::installed(script.clone());
            let call = call(before.clone(), CancelToken::none());
            let invocation = Arc::clone(&call.invocation);
            let report = run_compaction(
                ActorHistory::new(&mut history),
                Some(installed),
                call,
                mode,
                &config,
                &dyn_provider(&provider),
                None,
            )
            .await;
            assert!(invocation.is_invalidated());
            let ended = provider.ended.1.clone();
            drop(provider);
            let trailing = match trailing {
                Ok(trailing) => trailing,
                Err(failure) => {
                    assert_eq!(report.outcome, CompactionOutcome::from(failure));
                    assert_eq!(history.snapshot().epoch, before.epoch);
                    assert_eq!(history.snapshot().messages, before.messages);
                    assert_eq!(ended.recv_async().await.ok(), None);
                    return;
                }
            };
            let expected: Vec<&str> = [CHECKPOINT].into_iter().chain(trailing).collect();
            assert_eq!(texts(&history), expected);
            assert_eq!(
                report.outcome,
                CompactionOutcome::Completed {
                    context_size: estimate_message_tokens(
                        history.as_slice(),
                        &ImageLimits::default()
                    )
                }
            );
            assert!(history.snapshot().compacted);
            assert_ne!(history.conversation_id(), &conversation);
            assert_eq!(
                ended.recv_async().await.unwrap(),
                (conversation, ConversationEnd::Compacted)
            );
        });
    }

    /// Each input carried over records the message it copies, so identical
    /// inputs keep their own provenance.
    #[test]
    fn retained_input_records_its_origin() {
        smol::block_on(async {
            let mut history = History::new(
                answered_history()
                    .into_iter()
                    .chain([
                        Message::user(KEPT_HISTORY.into()),
                        Message::user(KEPT_HISTORY.into()),
                    ])
                    .collect(),
            );
            history.mark_sent();
            let before = history.snapshot().clone();
            let provider = MockProvider::new(Vec::new());
            let (_, installed) =
                ScriptedStrategy::installed(Script::Replace(checkpoint(), ContinueMessage::None));
            let report = run_compaction(
                ActorHistory::new(&mut history),
                Some(installed),
                call(before.clone(), CancelToken::none()),
                CompactionMode::Standalone,
                &AgentConfig::default(),
                &dyn_provider(&provider),
                None,
            )
            .await;
            assert!(matches!(
                report.outcome,
                CompactionOutcome::Completed { .. }
            ));
            let after = history.snapshot();
            let copies = &after.ids[after.ids.len() - 2..];
            let expected: Vec<_> = copies
                .iter()
                .zip(&before.ids[2..])
                .map(|(&id, &origin)| RetainedMessage { id, origin })
                .collect();
            assert_eq!(after.retained.as_ref(), &expected);
        });
    }

    /// Input nothing has answered yet is never summarized: with nothing else
    /// in the history, the strategy there and the input inside the window the
    /// compaction completes without running it or touching the history.
    /// Cancellation and a missing strategy end it as on every other path, and
    /// input that alone overflows the window fails before any strategy runs,
    /// since no compaction can make it fit.
    #[test_case(Vec::new(), Script::Skip, false, None, None ; "no_window_completes")]
    #[test_case(Vec::new(), Script::Skip, false, Some(UNANSWERED_FITS), None ; "input_inside_window_completes")]
    #[test_case(Vec::new(), Script::Skip, false, Some(UNANSWERED_OVERFLOWS), Some(CompactionError::PendingInputTooLarge.into()) ; "input_over_window_fails")]
    #[test_case(Vec::new(), Script::Skip, true, None, Some(CompactionOutcome::Cancelled) ; "cancelled")]
    #[test_case(Vec::new(), Script::Missing, false, None, Some(CompactionError::NoStrategy.into()) ; "missing_strategy_fails")]
    #[test_case(answered_history(), Script::Replace(checkpoint(), ContinueMessage::Default), false, Some(UNANSWERED_OVERFLOWS), Some(CompactionError::PendingInputTooLarge.into()) ; "answered_prefix_input_over_window_fails_unpaid")]
    fn unanswered_input_is_never_compacted(
        answered: Vec<Message>,
        script: Script,
        cancelled: bool,
        context_window: Option<u32>,
        expected: Option<CompactionOutcome>,
    ) {
        smol::block_on(async {
            let mut history = History::new(
                answered
                    .into_iter()
                    .chain([Message::user(KEPT_HISTORY.into())])
                    .collect(),
            );
            history.mark_sent();
            let before = history.snapshot().clone();
            let provider = MockProvider::new(Vec::new());
            let (strategy, installed) = ScriptedStrategy::installed(script);
            let (trigger, cancel) = CancelToken::new();
            if cancelled {
                trigger.cancel();
            }
            let mut call = call(before.clone(), cancel);
            call.context_window = context_window;
            let report = run_compaction(
                ActorHistory::new(&mut history),
                Some(installed),
                call,
                CompactionMode::Standalone,
                &AgentConfig::default(),
                &dyn_provider(&provider),
                None,
            )
            .await;
            assert_eq!(
                report.outcome,
                expected.unwrap_or(CompactionOutcome::Completed {
                    context_size: estimate_message_tokens(
                        &before.messages,
                        &ImageLimits::default()
                    )
                })
            );
            assert!(strategy.calls.lock().unwrap().is_empty());
            assert_eq!(history.snapshot().epoch, before.epoch);
            assert_eq!(history.snapshot().messages, before.messages);
        });
    }

    /// The request the compaction was assembled for decides what fits: the
    /// system prompt and tools it carries count too, and its prepared
    /// model's window wins over the one the call was configured with. Input
    /// that does not fit fails before any strategy runs.
    #[test_case(UNANSWERED_FITS as usize * OVERHEAD_CHARS_PER_FIT, UNANSWERED_FITS ; "system_and_tools_count")]
    #[test_case(0, u32::MAX ; "prepared_window_wins")]
    fn unanswered_input_over_window_with_request_overhead_fails(
        system_chars: usize,
        configured_window: u32,
    ) {
        smol::block_on(async {
            let mut history = History::new(vec![Message::user(KEPT_HISTORY.into())]);
            history.mark_sent();
            let before = history.snapshot().clone();
            let provider = MockProvider::new(Vec::new());
            let (strategy, installed) = ScriptedStrategy::installed(Script::Skip);
            let mut model =
                makima_providers::Model::from_id(ModelId::parse(OVERHEAD_MODEL).unwrap());
            model.context_window = if system_chars == 0 {
                UNANSWERED_OVERFLOWS
            } else {
                UNANSWERED_FITS
            };
            let inputs = RequestInputs::restored(
                "x".repeat(system_chars),
                &[],
                &ToolFilter::All,
                Arc::default(),
                Arc::default(),
                None,
                dyn_provider(&provider),
                Arc::new(model),
                makima_providers::ModelSettings::default(),
            );
            let call = CompactionCall {
                context_window: Some(configured_window),
                invocation: CompactionInvocation::new(
                    AgentId::generate(),
                    before.clone(),
                    Some(inputs),
                    None,
                    CancelToken::none(),
                ),
                ..call(before.clone(), CancelToken::none())
            };
            let report = run_compaction(
                ActorHistory::new(&mut history),
                Some(installed),
                call,
                CompactionMode::Standalone,
                &AgentConfig::default(),
                &dyn_provider(&provider),
                None,
            )
            .await;
            assert_eq!(
                report.outcome,
                CompactionOutcome::from(CompactionError::PendingInputTooLarge)
            );
            assert!(strategy.calls.lock().unwrap().is_empty());
            assert_eq!(history.snapshot().messages, before.messages);
        });
    }

    #[test]
    fn publication_failure_settles_failed() {
        smol::block_on(async {
            let journal = Arc::new(SessionJournal::default());
            let agent = AgentId::generate();
            let mut history =
                History::new(answered_history()).with_journal(agent, Arc::clone(&journal));
            history.mark_sent();
            let before = history.snapshot().clone();
            let conversation = Arc::clone(history.conversation_id());
            let incarnation = journal.incarnation(agent);
            journal.set_incarnation(agent, incarnation.reservation.wrapping_add(1));
            let provider = MockProvider::new(Vec::new());
            let (_, installed) =
                ScriptedStrategy::installed(Script::Replace(checkpoint(), ContinueMessage::None));
            let report = run_compaction(
                ActorHistory::new(&mut history),
                Some(installed),
                call(before.clone(), CancelToken::none()),
                in_turn(),
                &AgentConfig::default(),
                &dyn_provider(&provider),
                None,
            )
            .await;
            let ended = provider.ended.1.clone();
            drop(provider);
            let expected = HistoryMutationError::Publication(JournalError::StaleIncarnation(agent));
            assert_eq!(
                report.outcome,
                CompactionOutcome::failed(expected.to_string())
            );
            assert_eq!(history.snapshot().epoch, before.epoch);
            assert_eq!(history.snapshot().messages, before.messages);
            assert_eq!(history.conversation_id(), &conversation);
            assert_eq!(ended.recv_async().await.ok(), None);
        });
    }

    #[derive(Debug, Clone, Copy)]
    enum Commit {
        CancelBeforePermit,
        CheckpointFails,
        CancelDuringFailedCheckpoint,
        CancelDuringSavedCheckpoint,
    }

    /// Cancellation decides a compaction only until it commits, and a
    /// checkpoint that cannot save the commit rolls it back together with the
    /// conversation the provider still holds, which is never ended.
    #[test_case(Commit::CancelBeforePermit, CompactionStatus::Cancelled ; "cancel_before_commit_keeps_history")]
    #[test_case(Commit::CheckpointFails, CompactionStatus::Failed ; "failed_checkpoint_keeps_old_conversation")]
    #[test_case(Commit::CancelDuringFailedCheckpoint, CompactionStatus::Cancelled ; "cancelled_failed_checkpoint_reports_cancellation")]
    #[test_case(Commit::CancelDuringSavedCheckpoint, CompactionStatus::Completed ; "committed_compaction_completes_despite_cancel")]
    fn commit_decides_outcome(commit: Commit, expected: CompactionStatus) {
        smol::block_on(async {
            let journal = Arc::new(SessionJournal::default());
            let agent = AgentId::generate();
            let mut history =
                History::new(answered_history()).with_journal(agent, Arc::clone(&journal));
            history.mark_sent();
            let before = history.snapshot().clone();
            let conversation = Arc::clone(history.conversation_id());
            let provider = MockProvider::new(Vec::new());
            let (_, installed) =
                ScriptedStrategy::installed(Script::Replace(checkpoint(), ContinueMessage::None));
            let (trigger, cancel) = CancelToken::new();
            let trigger = Mutex::new(Some(trigger));
            let cancel_now = || drop(trigger.lock_unpoisoned().take());
            let saved = match commit {
                Commit::CancelBeforePermit => None,
                Commit::CheckpointFails => Some(Err(CHECKPOINT_ERROR.to_owned())),
                Commit::CancelDuringFailedCheckpoint => Some(Err(CHECKPOINT_ERROR.to_owned())),
                Commit::CancelDuringSavedCheckpoint => Some(Ok(())),
            };
            let cancels_in_checkpoint = matches!(
                commit,
                Commit::CancelDuringFailedCheckpoint | Commit::CancelDuringSavedCheckpoint
            );
            let checkpoint = saved.map(|saved| -> CompactionCheckpoint<'_> {
                Box::new(move |_| {
                    Box::pin(async move {
                        if cancels_in_checkpoint {
                            cancel_now();
                        }
                        saved
                    })
                })
            });
            let held = match commit {
                Commit::CancelBeforePermit => Some(
                    journal
                        .prepare(JournalCommit {
                            changes: vec![JournalChange {
                                agent: Some(AgentId::generate()),
                                generation: 0,
                                change: StateChange::Preamble {
                                    id: MakimaId::generate(),
                                    message: KEPT_HISTORY.into(),
                                },
                            }],
                            ..JournalCommit::default()
                        })
                        .await
                        .unwrap(),
                ),
                _ => None,
            };
            let config = AgentConfig::default();
            let compacting = dyn_provider(&provider);
            let run = run_compaction(
                ActorHistory::new(&mut history),
                Some(installed),
                call(before.clone(), cancel),
                CompactionMode::Standalone,
                &config,
                &compacting,
                checkpoint,
            );
            let (report, ()) = futures_lite::future::zip(run, async {
                if held.is_some() {
                    cancel_now();
                }
            })
            .await;
            drop(held);
            drop(compacting);
            let ended = provider.ended.1.clone();
            drop(provider);
            assert_eq!(report.outcome.status(), expected);
            if expected == CompactionStatus::Completed {
                assert_eq!(texts(&history), [CHECKPOINT]);
                assert_eq!(
                    ended.recv_async().await.unwrap(),
                    (conversation, ConversationEnd::Compacted)
                );
                return;
            }
            if let CompactionOutcome::Failed { message } = &report.outcome {
                assert_eq!(message, CHECKPOINT_ERROR);
            }
            assert_eq!(history.snapshot().messages, before.messages);
            assert_eq!(history.conversation_id(), &conversation);
            if !matches!(commit, Commit::CancelBeforePermit) {
                assert_eq!(
                    journal.snapshot().histories[&agent]
                        .conversation
                        .as_ref()
                        .map(|stored| &stored.id),
                    Some(&conversation)
                );
            }
            assert_eq!(ended.recv_async().await.ok(), None);
        });
    }

    /// A cancel fired while the replacement is being published waits for the
    /// commit, so it can never land between the last check and the journal
    /// write; the compaction completes.
    #[test]
    fn cancel_during_commit_waits_for_it() {
        smol::block_on(async {
            let journal = Arc::new(SessionJournal::default());
            let agent = AgentId::generate();
            let mut history =
                History::new(answered_history()).with_journal(agent, Arc::clone(&journal));
            let before = history.snapshot().clone();
            let (_, installed) =
                ScriptedStrategy::installed(Script::Replace(checkpoint(), ContinueMessage::None));
            let (trigger, cancel) = CancelToken::new();
            let probed = cancel.clone();
            let gate_held_during_commit = Arc::new(AtomicBool::new(false));
            let held = Arc::clone(&gate_held_during_commit);
            let (canceller_tx, canceller) = flume::bounded(1);
            journal
                .checkpoints
                .probe(JournalCheckpoint::Commit, move || {
                    held.store(probed.publication_gate_held(), Ordering::SeqCst);
                    canceller_tx
                        .send(std::thread::spawn(move || trigger.cancel()))
                        .unwrap();
                });
            let config = AgentConfig::default();
            let report = run_compaction(
                ActorHistory::new(&mut history),
                Some(installed),
                call(before, cancel.clone()),
                CompactionMode::Standalone,
                &config,
                &dyn_provider(&MockProvider::new(Vec::new())),
                None,
            )
            .await;
            canceller.recv().unwrap().join().unwrap();
            assert!(gate_held_during_commit.load(Ordering::SeqCst));
            assert!(cancel.is_cancelled());
            assert!(matches!(
                report.outcome,
                CompactionOutcome::Completed { .. }
            ));
            assert_eq!(texts(&history), [CHECKPOINT]);
        });
    }

    /// The replacement and the instructions after it are one journal commit,
    /// so a restore after it sees both and ends where the live history does.
    #[test]
    fn replacement_and_trailing_instructions_commit_together() {
        smol::block_on(async {
            let journal = Arc::new(SessionJournal::default());
            let agent = AgentId::generate();
            let mut history =
                History::new(answered_history()).with_journal(agent, Arc::clone(&journal));
            let before = history.snapshot().clone();
            let revision = journal.snapshot().revision;
            let config = AgentConfig {
                post_compaction_instructions: Some(POST.into()),
                ..AgentConfig::default()
            };
            let provider = MockProvider::new(Vec::new());
            let (_, installed) = ScriptedStrategy::installed(Script::Replace(
                checkpoint(),
                ContinueMessage::Default,
            ));
            let report = run_compaction(
                ActorHistory::new(&mut history),
                Some(installed),
                call(before, CancelToken::none()),
                CompactionMode::Standalone,
                &config,
                &dyn_provider(&provider),
                None,
            )
            .await;
            assert!(matches!(
                report.outcome,
                CompactionOutcome::Completed { .. }
            ));
            let snapshot = journal.snapshot();
            assert_eq!(snapshot.revision, revision + 1);
            let restored = History::restored_snapshot(snapshot.histories[&agent].clone());
            assert_eq!(texts(&restored), [CHECKPOINT, POST]);
            assert_eq!(restored.tip(), history.tip());
        });
    }

    #[test]
    fn missing_strategy_and_cancellation_keep_history() {
        smol::block_on(async {
            let mut history = History::new(answered_history());
            let before = history.snapshot().clone();
            let provider = dyn_provider(&MockProvider::new(Vec::new()));
            let missing = run_compaction(
                ActorHistory::new(&mut history),
                None,
                call(before.clone(), CancelToken::none()),
                CompactionMode::Standalone,
                &AgentConfig::default(),
                &provider,
                None,
            )
            .await;
            assert_eq!(
                missing.outcome,
                CompactionOutcome::from(CompactionError::NoStrategy)
            );

            let config = AgentConfig::default();
            let (trigger, cancel) = CancelToken::new();
            let (_, installed) = ScriptedStrategy::installed(Script::Hang);
            let compaction = call(before.clone(), cancel);
            let invocation = Arc::clone(&compaction.invocation);
            let (closed, was_closed) = flume::bounded(1);
            let finished = Arc::new(AtomicBool::new(false));
            for _ in 0..PRUNED_CLOSERS {
                let finished = Arc::clone(&finished);
                invocation.on_invalidate(
                    Box::new(move || !finished.load(Ordering::SeqCst)),
                    Box::new(|| unreachable!("a closer whose agent closed never runs")),
                );
            }
            finished.store(true, Ordering::SeqCst);
            invocation.on_invalidate(
                Box::new(|| true),
                Box::new(move || closed.send(()).unwrap()),
            );
            assert_eq!(invocation.pending_closers(), 1);
            let run = run_compaction(
                ActorHistory::new(&mut history),
                Some(installed),
                compaction,
                CompactionMode::Standalone,
                &config,
                &provider,
                None,
            );
            let (report, ()) = futures_lite::future::zip(run, async { trigger.cancel() }).await;
            assert_eq!(report.outcome, CompactionOutcome::Cancelled);
            assert!(invocation.is_invalidated());
            assert!(was_closed.try_recv().is_ok());
            assert_eq!(
                invocation.record(CompactionReplacement {
                    messages: checkpoint(),
                    reason: DEFAULT_REPLACE_REASON.into(),
                    continue_message: ContinueMessage::None,
                }),
                Err(CompactionError::Cancelled)
            );
            assert_eq!(history.snapshot().messages, before.messages);
        });
    }

    #[test_case(None, None, None ; "no_instructions")]
    #[test_case(Some("config"), None, Some("config") ; "config_only")]
    #[test_case(None, Some("request"), Some("request") ; "request_only")]
    #[test_case(Some("config"), Some("request"), Some("config\nrequest") ; "both_kept")]
    #[test_case(Some("config"), Some("   "), Some("config") ; "blank_request_ignored")]
    fn instructions_merge_config_and_request(
        configured: Option<&str>,
        request: Option<&str>,
        expected: Option<&str>,
    ) {
        let config = AgentConfig {
            compaction_instructions: configured.map(str::to_owned),
            ..AgentConfig::default()
        };
        assert_eq!(
            compaction_instructions(&config, request).as_deref(),
            expected
        );
    }
}
