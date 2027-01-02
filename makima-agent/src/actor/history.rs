use crate::cancel::CancelToken;
use crate::journal::{JournalChange, JournalError};
use crate::types::TurnId;
use crate::{AgentError, History, HistorySnapshot};
use async_lock::RwLockReadGuardArc;
use makima_domain::conversation::ConversationState;
use makima_domain::id::MakimaId;
use makima_providers::Message;
use std::ops::Deref;
use std::sync::Arc;

#[derive(Debug, thiserror::Error)]
pub enum HistoryMutationError {
    #[error("history publication failed: {0}")]
    Publication(#[from] JournalError),
}

impl From<HistoryMutationError> for AgentError {
    fn from(error: HistoryMutationError) -> Self {
        Self::Config {
            message: error.to_string(),
        }
    }
}

pub struct ActorHistory<'a> {
    pub(super) history: &'a mut History,
    pub(super) permitted: bool,
}

pub struct HistoryBatch<'a> {
    pub(super) history: &'a mut History,
    pub(super) _permit: Option<RwLockReadGuardArc<()>>,
}

impl<'a> ActorHistory<'a> {
    pub fn new(history: &'a mut History) -> Self {
        history.synchronize_prepared_mirror();
        Self {
            history,
            permitted: false,
        }
    }

    pub fn reborrow(&mut self) -> ActorHistory<'_> {
        ActorHistory {
            history: self.history,
            permitted: self.permitted,
        }
    }

    pub async fn input_batch(&mut self) -> HistoryBatch<'_> {
        let permit = self.permit().await;
        HistoryBatch {
            history: self.history,
            _permit: permit,
        }
    }

    pub(super) async fn permit(&self) -> Option<RwLockReadGuardArc<()>> {
        if self.permitted {
            None
        } else {
            self.history.publication_permit().await
        }
    }

    pub async fn push(&mut self, message: Message) -> Result<(), HistoryMutationError> {
        let mut batch = self.input_batch().await;
        batch.push(message);
        Ok(())
    }

    pub(crate) fn record_changes(&mut self, changes: Vec<JournalChange>) {
        self.history.record_changes(changes);
    }

    pub fn push_observation(&mut self, message: Message) -> Result<(), HistoryMutationError> {
        self.history.checked_observation(message)
    }

    pub async fn replace_snapshot(&mut self, snapshot: HistorySnapshot) {
        let _permit = self.permit().await;
        self.history.replace_snapshot(snapshot);
    }

    pub async fn replace_compacted(
        &mut self,
        messages: Vec<Message>,
    ) -> Result<Option<Arc<str>>, HistoryMutationError> {
        self.replace_compacted_with_reason(messages, None).await
    }

    pub async fn replace_compacted_with_reason(
        &mut self,
        messages: Vec<Message>,
        reason: Option<String>,
    ) -> Result<Option<Arc<str>>, HistoryMutationError> {
        let _permit = self.permit().await;
        self.history
            .replace_compacted_with_reason(messages, &[], reason)
    }

    /// Commits the compaction unless {cancel} fires first, including while
    /// the publication permit is awaited. The commit holds the token's
    /// publication gate, so a cancel either lands before it and prevents it
    /// or waits for it. `None` means it was cancelled.
    pub async fn replace_compacted_unless_cancelled(
        &mut self,
        messages: Vec<Message>,
        origins: &[MakimaId],
        reason: Option<String>,
        cancel: &CancelToken,
    ) -> Option<Result<Option<Arc<str>>, HistoryMutationError>> {
        let _permit = cancel.race(self.permit()).await.ok()?;
        let history = &mut *self.history;
        CancelToken::with_effect(&[cancel], || {
            history.replace_compacted_with_reason(messages, origins, reason)
        })
    }

    pub async fn restore_compacted(
        &mut self,
        snapshot: HistorySnapshot,
        conversation: ConversationState,
    ) {
        let _permit = self.permit().await;
        self.history.restore_compacted(snapshot, conversation);
    }

    pub async fn sanitize_cancelled(&mut self, rollback_len: usize) {
        if self.len() <= rollback_len {
            return;
        }
        let _permit = self.permit().await;
        self.history.sanitize_cancelled(rollback_len);
    }

    pub fn mark_sent(&mut self) {
        self.history.mark_sent();
    }
    pub fn continue_cancelled_conversation(&mut self) -> Option<Arc<str>> {
        self.history.continue_conversation(true)
    }
}

impl HistoryBatch<'_> {
    pub fn append_turn_input(&mut self, turn: TurnId, messages: Vec<Message>) {
        self.history.append_turn_input(turn, messages);
    }

    pub(crate) fn append_joined_input(
        &mut self,
        turn: TurnId,
        id: MakimaId,
        messages: Vec<Message>,
    ) {
        self.history.append_joined_input(turn, id, messages);
    }

    pub fn push_observation(&mut self, message: Message) -> Result<(), HistoryMutationError> {
        self.history.checked_observation(message)
    }

    pub fn push(&mut self, message: Message) {
        self.history.push(message);
    }

    pub(crate) fn push_unfinished_reply(&mut self, reply: Message, prompt: Message) {
        self.history.push_unfinished_reply(reply, prompt);
    }

    pub fn rewind_to(&mut self, end: MakimaId) -> Option<Arc<str>> {
        self.history.rewind_to(end)
    }

    pub fn restore_replaced(&mut self) -> Option<Arc<str>> {
        self.history.restore_replaced()
    }
}

impl Deref for HistoryBatch<'_> {
    type Target = History;
    fn deref(&self) -> &History {
        self.history
    }
}

impl Deref for ActorHistory<'_> {
    type Target = History;
    fn deref(&self) -> &History {
        self.history
    }
}
