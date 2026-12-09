use std::collections::BTreeMap;
use std::iter;
use std::mem;
use std::sync::{Arc, Mutex};

use arc_swap::ArcSwap;
use async_lock::RwLockReadGuardArc;
use makima_domain::LockExt;
use makima_providers::{
    ContentBlock, ConversationLink, ConversationRelation, EMPTY_RESPONSE_MARKER, Message,
    MessageKind, Role, TokenUsage,
};
use makima_storage::conversation::ConversationState;
use makima_storage::id::MakimaId;
use makima_storage::session_state::{HistoryTip, StateChange, StoredDeliveryOp};
use makima_storage::sessions::{RetainedMessage, next_epoch};
use serde_json::Value;
use tracing::warn;

use crate::actor::HistoryMutationError;
use crate::journal::{
    JournalChange, JournalCommit, JournalError, JournalIncarnation, SessionJournal,
    take_history_changes,
};
use crate::{AgentId, TurnId};

const CANCEL_MARKER: &str = "[Cancelled by user]";
pub const UNAVAILABLE_RESULT: &str = "[Tool result not available]";
/// The display text `Message::synthetic` gives a note the user never typed.
const SYNTHETIC_DISPLAY: &str = "";
pub const USER_TOOL_INTERRUPTION: &str =
    "This tool call was interrupted by the user before it finished. It may have partly run.";
pub const RESTART_TOOL_INTERRUPTION: &str = "This tool call was interrupted when makima stopped. It may have partly run. Check the current state before retrying, then continue your task.";

pub type HistorySnapshot = makima_storage::sessions::HistorySnapshot<Message>;
pub type SharedMessages = Arc<ArcSwap<HistorySnapshot>>;
/// Queued compact requests, by journal id and policy generation, that the
/// next compaction of the history settles in its own journal commit.
pub(crate) type CompactSettlements = Arc<Mutex<Vec<(MakimaId, u64)>>>;

pub struct History {
    /// The value the mirror publishes, held whole so the two can never
    /// disagree and so a new run can never inherit the last one's epoch.
    snapshot: HistorySnapshot,
    mirror: Option<SharedMessages>,
    journal: Option<(AgentId, Arc<SessionJournal>)>,
    incarnation: Option<JournalIncarnation>,
    explicit_user_input: Option<Arc<dyn Fn() -> bool + Send + Sync>>,
    /// The authority over `snapshot.conversation`, which only copies it for
    /// persistence: a rollback restores messages, never a conversation that
    /// may already have been ended.
    conversation: ConversationState,
    compact_settlements: CompactSettlements,
}

impl History {
    pub fn new(messages: Vec<Message>) -> Self {
        let conversation = ConversationState::fresh(None);
        let mut snapshot = HistorySnapshot::new(messages);
        snapshot.conversation = Some(conversation.clone());
        Self {
            snapshot,
            mirror: None,
            journal: None,
            incarnation: None,
            explicit_user_input: None,
            conversation,
            compact_settlements: CompactSettlements::default(),
        }
    }

    pub(crate) fn restored_exact(snapshot: HistorySnapshot) -> Self {
        let conversation = snapshot
            .conversation
            .clone()
            .unwrap_or_else(|| ConversationState::fresh(None));
        Self {
            snapshot,
            mirror: None,
            journal: None,
            incarnation: None,
            explicit_user_input: None,
            conversation,
            compact_settlements: CompactSettlements::default(),
        }
    }

    pub(crate) fn with_user_input_check(
        mut self,
        check: Arc<dyn Fn() -> bool + Send + Sync>,
    ) -> Self {
        self.explicit_user_input = Some(check);
        self
    }

    pub(crate) fn with_restored_mirror(mut self, mirror: SharedMessages) -> Self {
        self.mirror = Some(mirror);
        if let Some((_, journal)) = &self.journal {
            let _ = journal.commit_with_apply(
                |_| JournalCommit {
                    incarnations: self.incarnation.clone().into_iter().collect(),
                    ..Default::default()
                },
                || self.publish_mirror(),
            );
        } else {
            self.publish_mirror();
        }
        self
    }

    pub fn restored_snapshot(snapshot: HistorySnapshot) -> Self {
        let mut history = Self::restored_exact(snapshot);
        let mut messages = history.snapshot.messages.as_ref().clone();
        sanitize_restored(&mut messages);
        if messages != *history.snapshot.messages {
            history.rewrite(|current| *current = messages);
        }
        history
    }

    pub fn restored(mut messages: Vec<Message>) -> Self {
        sanitize_restored(&mut messages);
        Self::new(messages)
    }

    /// A seeded mirror is the stored session, so its conversation id carries on.
    pub fn with_mirror(mut self, mirror: SharedMessages) -> Self {
        let seed = mirror.load_full();
        self.snapshot.compacted |= seed.compacted;
        if let Some(conversation) = &seed.conversation {
            self.set_conversation(conversation.clone());
        }
        self.mirror = Some(mirror);
        self.publish();
        self
    }

    pub(crate) fn with_journal_bound(
        mut self,
        binding: JournalIncarnation,
        journal: Arc<SessionJournal>,
        publish: bool,
    ) -> Self {
        let agent = binding.agent;
        self.incarnation = Some(binding.clone());
        self.journal = Some((agent, Arc::clone(&journal)));
        if !journal.is_persistent() {
            self.publish();
            return self;
        }
        let result = journal.commit_with_apply(
            |_| {
                if publish {
                    JournalCommit {
                        incarnations: vec![binding.clone()],
                        histories: [(agent, self.snapshot.clone())].into(),
                        managed_histories: [agent].into(),
                        ..Default::default()
                    }
                } else {
                    JournalCommit {
                        incarnations: vec![binding.clone()],
                        ..Default::default()
                    }
                }
            },
            || self.publish_mirror(),
        );
        if let Err(error) = result {
            warn!(%error, agent_id = %agent, "initial history could not be journaled");
        }
        self
    }

    #[cfg(test)]
    pub(crate) fn with_journal(mut self, agent: AgentId, journal: Arc<SessionJournal>) -> Self {
        let binding = journal.incarnation(agent);
        if let Err(error) = journal.commit_for(
            binding.clone(),
            JournalCommit {
                histories: [(agent, self.snapshot.clone())].into(),
                managed_histories: [agent].into(),
                ..Default::default()
            },
        ) {
            warn!(%error, agent_id = %agent, "initial history could not be journaled");
        }
        self.incarnation = Some(binding);
        self.journal = Some((agent, journal));
        self
    }

    pub(crate) async fn publication_permit(&self) -> Option<RwLockReadGuardArc<()>> {
        match &self.journal {
            Some((_, journal)) => Some(journal.boundary_read().await),
            None => None,
        }
    }

    pub(crate) fn checked_observation(
        &mut self,
        message: Message,
    ) -> Result<(), HistoryMutationError> {
        self.push(message);
        Ok(())
    }

    pub fn snapshot(&self) -> &HistorySnapshot {
        &self.snapshot
    }

    pub fn conversation(&self) -> &ConversationState {
        &self.conversation
    }

    /// Where the history ends now; `None` while it is empty.
    pub fn tip(&self) -> Option<HistoryTip> {
        HistoryTip::of(&self.snapshot.ids)
    }

    pub fn conversation_id(&self) -> &Arc<str> {
        &self.conversation.id
    }

    /// Records that the whole history went out as a request.
    pub(crate) fn sanitize_cancelled(&mut self, rollback_len: usize) {
        sanitize_cancelled_history(self, rollback_len);
    }

    pub fn mark_sent(&mut self) {
        self.conversation.sent = Some(self.len());
        self.snapshot.conversation = Some(self.conversation.clone());
        self.publish();
    }

    /// The link a copy of the first `kept` messages carries.
    pub fn branch(&self, kept: usize) -> Option<ConversationLink> {
        self.conversation.link(ConversationRelation::Branches, kept)
    }

    /// Starts a new conversation that carries on from the current one over
    /// the messages it still holds. Returns the outgoing id when a request
    /// under it was delivered, the only case that leaves remote state to end.
    pub fn continue_conversation(&mut self, cancelled: bool) -> Option<Arc<str>> {
        let mut previous = self
            .conversation
            .link(ConversationRelation::Continues, self.len());
        if self.conversation.sent.is_some()
            && let Some(link) = &mut previous
        {
            link.cancelled = cancelled;
        }
        self.rotate(previous)
    }

    /// Starts a new conversation whose history does not come from the
    /// current one. Returns the outgoing id when a request under it was
    /// delivered.
    pub fn restart_conversation(&mut self) -> Option<Arc<str>> {
        self.rotate(None)
    }

    fn rotate(&mut self, previous: Option<ConversationLink>) -> Option<Arc<str>> {
        let ended = self.set_conversation(ConversationState::fresh(previous));
        self.publish();
        ended.sent.map(|_| ended.id)
    }

    fn set_conversation(&mut self, conversation: ConversationState) -> ConversationState {
        self.snapshot.conversation = Some(conversation.clone());
        mem::replace(&mut self.conversation, conversation)
    }

    pub fn as_slice(&self) -> &[Message] {
        &self.snapshot.messages
    }

    pub(crate) fn is_user_input_message(message: &Message) -> bool {
        matches!(message.role, Role::User)
            && matches!(message.kind, MessageKind::Turn)
            && !message.content.is_empty()
            && !message
                .content
                .iter()
                .any(|block| matches!(block, ContentBlock::ToolResult { .. }))
    }

    pub fn push(&mut self, msg: Message) {
        self.push_with_changes(msg, take_history_changes());
    }

    pub(crate) fn push_with_changes(&mut self, msg: Message, mut changes: Vec<JournalChange>) {
        let explicit_user = Self::is_user_input_message(&msg)
            && self
                .explicit_user_input
                .as_ref()
                .is_some_and(|check| check());
        if let Some((agent, journal)) = &self.journal
            && journal.is_persistent()
        {
            let mut history = self.snapshot.clone();
            Arc::make_mut(&mut history.messages).push(msg);
            Arc::make_mut(&mut history.ids).push(MakimaId::generate());
            let result = journal.commit_with_apply(
                |snapshot| {
                    if explicit_user {
                        let mut deliveries = BTreeMap::new();
                        for record in snapshot.state.iter() {
                            if record.agent == Some(*agent)
                                && let StateChange::Delivery { id, op } = &record.change
                            {
                                deliveries.insert(*id, op);
                            }
                        }
                        for (id, op) in deliveries {
                            if let StoredDeliveryOp::Queued(delivery) = op
                                && delivery.held
                            {
                                let mut delivery = delivery.clone();
                                delivery.held = false;
                                changes.push(JournalChange {
                                    agent: Some(*agent),
                                    generation: self.snapshot.epoch,
                                    change: StateChange::Delivery {
                                        id,
                                        op: StoredDeliveryOp::Queued(delivery),
                                    },
                                });
                            }
                        }
                    }
                    // Keep the input retirement last so it can share a log line with its messages.
                    if let Some(index) = changes.iter().position(|change| {
                        matches!(change.change, StateChange::JoinedInput { input: None, .. })
                    }) {
                        let retirement = changes.remove(index);
                        changes.push(retirement);
                    }
                    JournalCommit {
                        incarnations: self.incarnation.clone().into_iter().collect(),
                        changes,
                        histories: [(*agent, history.clone())].into(),
                        managed_histories: [*agent].into(),
                        ..Default::default()
                    }
                },
                || {
                    if let Some(mirror) = &self.mirror {
                        mirror.store(Arc::new(history.clone()));
                    }
                },
            );
            if let Err(error) = result {
                warn!(%error, agent_id = %agent, "history append could not be journaled");
                if matches!(error, JournalError::StaleIncarnation(_)) {
                    return;
                }
            }
            self.snapshot = history;
        } else {
            self.edit(|msgs| msgs.push(msg));
        }
    }

    pub(crate) fn append_turn_input(&mut self, turn: TurnId, messages: Vec<Message>) {
        self.append_input(turn, None, messages);
    }

    pub(crate) fn append_joined_input(
        &mut self,
        turn: TurnId,
        id: MakimaId,
        messages: Vec<Message>,
    ) {
        self.append_input(turn, Some(id), messages);
    }

    fn append_input(&mut self, turn: TurnId, joined: Option<MakimaId>, mut messages: Vec<Message>) {
        let mut changes = take_history_changes();
        if let Some((agent, _)) = &self.journal {
            changes.push(JournalChange {
                agent: Some(*agent),
                generation: self.snapshot.epoch,
                change: match joined {
                    Some(id) => StateChange::JoinedInput {
                        turn,
                        id,
                        input: None,
                    },
                    None => StateChange::TurnInput {
                        turn,
                        input: None,
                        promoted: None,
                        preambles: Vec::new(),
                    },
                },
            });
        }
        let last = messages.pop();
        let count = messages.len();
        Arc::make_mut(&mut self.snapshot.messages).extend(messages);
        Arc::make_mut(&mut self.snapshot.ids).extend((0..count).map(|_| MakimaId::generate()));
        if let Some(last) = last {
            self.push_with_changes(last, changes);
        } else if let Err(error) = self.publish_with_epoch(false, changes) {
            warn!(%error, %turn, "turn input could not be journaled");
        }
    }

    pub fn len(&self) -> usize {
        self.snapshot.messages.len()
    }

    pub fn is_empty(&self) -> bool {
        self.snapshot.messages.is_empty()
    }

    /// Skips system padding so repeated nudges cannot push tool results
    /// out of the window.
    pub fn has_recent_tool_results(&self, depth: usize) -> bool {
        self.as_slice()
            .iter()
            .rev()
            .filter(|m| !is_system_padding(m))
            .take(depth)
            .any(|m| {
                m.content
                    .iter()
                    .any(|b| matches!(b, ContentBlock::ToolResult { .. }))
            })
    }

    /// Reads the padding tail instead of keeping a counter, so any real
    /// message resets the nudge budget on its own.
    pub fn recent_nudges(&self) -> u32 {
        self.as_slice()
            .iter()
            .rev()
            .take_while(|m| is_system_padding(m))
            .filter(|m| is_empty_marker(m))
            .count() as u32
    }

    pub fn replace(&mut self, messages: Vec<Message>) {
        self.rewrite(|msgs| *msgs = messages);
    }

    pub fn replace_snapshot(&mut self, snapshot: HistorySnapshot) {
        self.snapshot = HistorySnapshot {
            conversation: Some(self.conversation.clone()),
            ..snapshot
        };
        self.publish_replacement();
    }

    /// Undoes a compaction whose checkpoint failed. The conversation it
    /// replaced was never ended, so it carries on.
    pub(crate) fn restore_compacted(
        &mut self,
        snapshot: HistorySnapshot,
        conversation: ConversationState,
    ) {
        self.conversation = conversation;
        self.snapshot = HistorySnapshot {
            conversation: Some(self.conversation.clone()),
            ..snapshot
        };
        self.publish_replacement();
    }

    pub(crate) fn synchronize_prepared_mirror(&mut self) {
        let Some(mirror) = &self.mirror else {
            return;
        };
        let snapshot = mirror.load_full();
        if self.snapshot.epoch == snapshot.epoch
            && Arc::ptr_eq(&self.snapshot.messages, &snapshot.messages)
        {
            return;
        }
        self.snapshot = snapshot.as_ref().clone();
        if let Some(conversation) = &snapshot.conversation {
            self.conversation = conversation.clone();
        }
    }

    pub(crate) fn adopt_prepared_snapshot(&mut self, snapshot: HistorySnapshot) {
        self.snapshot = HistorySnapshot {
            conversation: Some(self.conversation.clone()),
            ..snapshot
        };
        self.publish();
    }

    /// Returns the conversation id the compacted history leaves behind, when
    /// a request under it was delivered.
    pub fn replace_compacted(
        &mut self,
        messages: Vec<Message>,
    ) -> Result<Option<Arc<str>>, HistoryMutationError> {
        self.replace_compacted_with_reason(messages, &[], None)
    }

    /// [`Self::replace_compacted`] that journals why the history was replaced.
    /// The last messages are copies of {origins}, in order.
    pub fn replace_compacted_with_reason(
        &mut self,
        messages: Vec<Message>,
        origins: &[MakimaId],
        reason: Option<String>,
    ) -> Result<Option<Arc<str>>, HistoryMutationError> {
        let previous_snapshot = self.snapshot.clone();
        let previous_conversation = self.conversation.clone();
        self.snapshot.epoch = next_epoch();
        self.snapshot.covered = self.snapshot.ids.last().copied();
        let ids: Vec<_> = messages.iter().map(|_| MakimaId::generate()).collect();
        self.snapshot.retained = Arc::new(
            ids[ids.len().saturating_sub(origins.len())..]
                .iter()
                .zip(origins)
                .map(|(&id, &origin)| RetainedMessage { id, origin })
                .collect(),
        );
        self.snapshot.ids = Arc::new(ids);
        self.snapshot.messages = Arc::new(messages);
        self.snapshot.compacted = true;
        let ended = self.set_conversation(ConversationState::fresh(None));
        let settled = mem::take(&mut *self.compact_settlements.lock_unpoisoned());
        let changes = self
            .journal
            .as_ref()
            .map(|(agent, _)| {
                let compaction = JournalChange {
                    agent: Some(*agent),
                    generation: self.snapshot.epoch,
                    change: StateChange::Compaction {
                        epoch: self.snapshot.epoch,
                        reason,
                    },
                };
                let settlements = settled.iter().map(|&(id, generation)| JournalChange {
                    agent: Some(*agent),
                    generation,
                    change: StateChange::CompactSettled { id },
                });
                iter::once(compaction).chain(settlements).collect()
            })
            .unwrap_or_default();
        if let Err(error) = self.publish_with_epoch(true, changes) {
            self.snapshot = previous_snapshot;
            self.conversation = previous_conversation;
            self.compact_settlements
                .lock_unpoisoned()
                .splice(0..0, settled);
            return Err(error.into());
        }
        Ok(ended.sent.map(|_| ended.id))
    }

    pub(crate) fn compact_settlements(&self) -> CompactSettlements {
        Arc::clone(&self.compact_settlements)
    }

    pub(crate) fn journal(&self) -> Option<&Arc<SessionJournal>> {
        self.journal.as_ref().map(|(_, journal)| journal)
    }

    pub(crate) fn record_usage(&self, model: &str, usage: TokenUsage, cost: Option<f64>) {
        if let Some((_, journal)) = &self.journal {
            journal.record_usage(model, usage, cost);
        }
    }

    pub fn truncate(&mut self, len: usize) {
        self.rewrite(|msgs| msgs.truncate(len));
    }

    pub fn into_vec(self) -> Vec<Message> {
        Arc::unwrap_or_clone(self.snapshot.messages)
    }

    /// An append: whatever a consumer already holds of the list stays good.
    fn edit(&mut self, f: impl FnOnce(&mut Vec<Message>)) {
        f(Arc::make_mut(&mut self.snapshot.messages));
        Arc::make_mut(&mut self.snapshot.ids)
            .resize_with(self.snapshot.messages.len(), MakimaId::generate);
        self.publish();
    }

    /// Any other change, so a consumer has to start the list over.
    fn rewrite(&mut self, f: impl FnOnce(&mut Vec<Message>)) {
        self.snapshot.epoch = next_epoch();
        self.snapshot.covered = self.snapshot.ids.last().copied();
        self.snapshot.retained = Arc::default();
        let previous = Arc::clone(&self.snapshot.messages);
        f(Arc::make_mut(&mut self.snapshot.messages));
        let mut remaining = previous.iter().zip(self.snapshot.ids.iter());
        self.snapshot.ids = Arc::new(
            self.snapshot
                .messages
                .iter()
                .map(|message| {
                    let mut matching = remaining.clone();
                    if let Some((_, id)) = matching.find(|(before, _)| *before == message) {
                        remaining = matching;
                        *id
                    } else {
                        MakimaId::generate()
                    }
                })
                .collect(),
        );
        self.publish_replacement();
    }

    /// The mirror gets the messages as they are. Closing dangling tool calls
    /// here used to make the snapshot as long as the real results that came
    /// next, so the log never saw them. Callers that need an API-valid list
    /// close the dangling calls on their own copy.
    fn publish(&self) {
        self.publish_logged(false);
    }

    fn publish_replacement(&self) {
        self.publish_logged(true);
    }

    fn publish_logged(&self, replace: bool) {
        if let Err(error) = self.publish_with_epoch(replace, Vec::new())
            && let Some((agent, _)) = &self.journal
        {
            warn!(%error, agent_id = %agent, "history snapshot could not be journaled");
        }
    }

    fn publish_with_epoch(
        &self,
        replace: bool,
        changes: Vec<JournalChange>,
    ) -> Result<(), JournalError> {
        if let Some((agent, journal)) = &self.journal {
            journal.commit_with_apply(
                |_| JournalCommit {
                    state_epoch_agents: if replace {
                        [*agent].into()
                    } else {
                        Default::default()
                    },
                    incarnations: self.incarnation.clone().into_iter().collect(),
                    changes,
                    histories: if journal.is_persistent() {
                        [(*agent, self.snapshot.clone())].into()
                    } else {
                        Default::default()
                    },
                    managed_histories: if journal.is_persistent() {
                        [*agent].into()
                    } else {
                        Default::default()
                    },
                    ..Default::default()
                },
                || self.publish_mirror(),
            )?;
        } else {
            self.publish_mirror();
        }
        Ok(())
    }

    fn publish_mirror(&self) {
        let Some(mirror) = &self.mirror else { return };
        mirror.store(Arc::new(self.snapshot.clone()));
    }
}

pub fn remove_orphaned_tool_results(messages: &mut Vec<Message>) -> bool {
    let mut changed = false;
    let mut valid_ids = Vec::new();
    let mut i = 0;
    while i < messages.len() {
        if !matches!(messages[i].role, Role::User) {
            valid_ids.clear();
            if matches!(messages[i].role, Role::Assistant) {
                valid_ids.extend(messages[i].tool_uses().map(|(id, _, _)| id.to_owned()));
            }
            i += 1;
            continue;
        }

        let content_len = messages[i].content.len();
        let (mut had_results, mut kept_results) = (false, false);
        messages[i].content.retain(|b| match b {
            ContentBlock::ToolResult { tool_use_id, .. } => {
                had_results = true;
                let keep = valid_ids.iter().any(|id| id == tool_use_id);
                kept_results |= keep;
                keep
            }
            _ => true,
        });
        if had_results && !kept_results {
            messages[i]
                .content
                .retain(|b| !matches!(b, ContentBlock::Image { .. }));
        }
        changed |= messages[i].content.len() != content_len;

        if messages[i].content.is_empty() {
            messages.remove(i);
            changed = true;
        } else {
            if !kept_results {
                valid_ids.clear();
            }
            i += 1;
        }
    }

    changed
}

/// Empty markers and synthetic prompts (empty `display_text`) are
/// bookkeeping, not conversation.
fn is_system_padding(m: &Message) -> bool {
    is_empty_marker(m)
        || (m.display_text.as_deref() == Some("")
            && m.content
                .iter()
                .all(|b| matches!(b, ContentBlock::Text { .. })))
}

/// Role and `display_text` are part of the shape: a user who types the marker
/// text verbatim writes a real message, and it has to break the nudge streak
/// like any other.
fn is_empty_marker(m: &Message) -> bool {
    matches!(m.role, Role::Assistant)
        && m.display_text.is_none()
        && matches!(&m.content[..], [ContentBlock::Text { text }] if text == EMPTY_RESPONSE_MARKER)
}

/// Restored sessions can have orphaned tool_results or unclosed tool_uses
/// (e.g. the process was killed mid-turn). The API returns 400 if it sees those.
fn sanitize_restored(messages: &mut Vec<Message>) {
    let len_before = messages.len();
    let mut changed = remove_orphaned_tool_results(messages);
    close_dangling_tool_calls(messages, UNAVAILABLE_RESULT);
    changed |= messages.len() != len_before;

    if changed {
        warn!(
            before = len_before,
            after = messages.len(),
            "sanitized restored history"
        );
    }
}

pub(crate) fn pending_tool_calls(messages: &[Message]) -> Vec<(String, String, Value)> {
    let Some(index) = messages
        .iter()
        .rposition(|message| message.role == Role::Assistant)
    else {
        return Vec::new();
    };
    messages[index]
        .tool_uses()
        .filter(|(id, _, _)| {
            !messages[index + 1..].iter().any(|message| {
                message.content.iter().any(|block| {
                    matches!(block, ContentBlock::ToolResult { tool_use_id, .. } if tool_use_id == *id)
                })
            })
        })
        .map(|(id, name, input)| (id.to_owned(), name.to_owned(), input.clone()))
        .collect()
}

/// Splits off what the model has not answered yet: everything from the
/// first user input or observation after the last assistant message (from
/// the first at all when the model never replied) to the end of the
/// history, verbatim and in order, notes in between included. An
/// observation there never reached the model either. Tool results
/// answering the last reply's calls, and host notes before the first
/// input, stay with the reply. A last reply with a call still unanswered
/// is part of the tail, with everything after it, so the call reaches
/// [`pending_tool_calls`] after the compaction and the turn resumes it. A
/// compaction never summarizes this tail away.
pub(crate) fn split_unanswered_tail(
    mut snapshot: HistorySnapshot,
) -> (HistorySnapshot, Vec<Message>, Vec<MakimaId>) {
    let messages = &snapshot.messages;
    let last_reply = messages
        .iter()
        .rposition(|message| matches!(message.role, Role::Assistant));
    let pending_reply = last_reply.filter(|_| !pending_tool_calls(messages).is_empty());
    let after_reply = last_reply.map_or(0, |reply| reply + 1);
    let Some(unanswered) = pending_reply.or_else(|| {
        messages[after_reply..]
            .iter()
            .position(|message| {
                message.is_observation()
                    || History::is_user_input_message(message)
                        && message.display_text.as_deref() != Some(SYNTHETIC_DISPLAY)
            })
            .map(|offset| after_reply + offset)
    }) else {
        return (snapshot, Vec::new(), Vec::new());
    };
    let tail = messages[unanswered..].to_vec();
    let tail_ids = snapshot.ids[unanswered..].to_vec();
    snapshot.messages = Arc::new(messages[..unanswered].to_vec());
    snapshot.ids = Arc::new(snapshot.ids[..unanswered].to_vec());
    (snapshot, tail, tail_ids)
}

/// A mirror that seeds a spawned history with a conversation branching off
/// {lineage}, so the copy is linked to the conversation it came from.
pub fn branched_mirror(lineage: ConversationLink) -> SharedMessages {
    let mut seed = HistorySnapshot::new(Vec::new());
    seed.conversation = Some(ConversationState::fresh(Some(lineage)));
    Arc::new(ArcSwap::from_pointee(seed))
}

pub fn close_dangling_tool_calls(messages: &mut Vec<Message>, note: &str) {
    let pending = pending_tool_calls(messages);
    if pending.is_empty() {
        return;
    }
    let error_results: Vec<ContentBlock> = pending
        .into_iter()
        .map(|(id, _, _)| ContentBlock::ToolResult {
            tool_use_id: id,
            content: note.to_owned(),
            is_error: true,
        })
        .collect();
    messages.push(Message {
        role: Role::User,
        content: error_results,
        display_text: Some(String::new()),
        ..Default::default()
    });
}

pub(crate) fn sanitize_cancelled_history(history: &mut History, rollback_len: usize) {
    if history.len() <= rollback_len && pending_tool_calls(history.as_slice()).is_empty() {
        return;
    }
    history.edit(|msgs| {
        close_dangling_tool_calls(msgs, USER_TOOL_INTERRUPTION);
        msgs.push(Message::synthetic(CANCEL_MARKER.into()));
    });
}

#[cfg(test)]
mod tests {
    use makima_providers::{ContentBlock, Message, Role, TokenUsage};
    use makima_storage::id::TurnId;
    use makima_storage::session_state::StoredDeliveryOp;
    use test_case::test_case;

    use super::*;

    const ANSWERED: &str = "answered";
    const UNANSWERED: &str = "unanswered";
    const CALLED_TOOL: &str = "question";
    const ANSWERED_CALL: &str = "t1";
    const PENDING_CALL: &str = "t2";

    fn reply() -> Message {
        Message {
            role: Role::Assistant,
            content: vec![ContentBlock::Text {
                text: ANSWERED.into(),
            }],
            ..Default::default()
        }
    }

    /// A reply calling a tool once per id in {ids}.
    fn calling(ids: &[&str]) -> Message {
        Message {
            role: Role::Assistant,
            content: ids
                .iter()
                .map(|id| ContentBlock::tool_use(*id, CALLED_TOOL, Value::Null))
                .collect(),
            ..Default::default()
        }
    }

    fn tool_result() -> Message {
        Message {
            role: Role::User,
            content: vec![ContentBlock::ToolResult {
                tool_use_id: ANSWERED_CALL.into(),
                content: ANSWERED.into(),
                is_error: false,
            }],
            ..Default::default()
        }
    }

    /// The unanswered tail runs from the first user input or observation
    /// after the last reply to the end, notes in between included; tool
    /// results answering the reply and notes before the input stay with it;
    /// with no reply at all it starts at the first input or observation. A
    /// reply with a call still unanswered is carried with all that follows.
    #[test_case(vec![Message::user(ANSWERED.into()), reply(), Message::user(UNANSWERED.into()), Message::user(UNANSWERED.into())], 2 ; "inputs_after_the_last_reply")]
    #[test_case(vec![reply(), tool_result(), Message::user(UNANSWERED.into())], 1 ; "tool_result_stays")]
    #[test_case(vec![Message::user(ANSWERED.into()), calling(&[ANSWERED_CALL]), tool_result(), Message::user(UNANSWERED.into())], 1 ; "answered_call_stays")]
    #[test_case(vec![Message::user(ANSWERED.into()), calling(&[ANSWERED_CALL]), Message::user(UNANSWERED.into())], 2 ; "pending_call_is_carried_with_its_reply")]
    #[test_case(vec![Message::user(ANSWERED.into()), calling(&[ANSWERED_CALL, PENDING_CALL]), tool_result()], 2 ; "partly_answered_calls_are_carried")]
    #[test_case(vec![reply(), Message::synthetic(ANSWERED.into()), Message::user(UNANSWERED.into())], 1 ; "note_before_the_input_stays")]
    #[test_case(vec![reply(), Message::user(UNANSWERED.into()), Message::synthetic(UNANSWERED.into()), Message::user(UNANSWERED.into())], 3 ; "note_between_inputs_is_carried")]
    #[test_case(vec![reply(), Message::user(UNANSWERED.into()), Message::observation(UNANSWERED.into())], 2 ; "observation_after_input_is_carried")]
    #[test_case(vec![Message::user(ANSWERED.into()), reply()], 0 ; "answered_history_has_none")]
    #[test_case(vec![Message::user(UNANSWERED.into()), Message::user(UNANSWERED.into())], 2 ; "no_reply_carries_every_input")]
    #[test_case(vec![reply(), Message::observation(UNANSWERED.into()), Message::user(UNANSWERED.into())], 2 ; "observation_before_the_input_is_carried")]
    #[test_case(vec![reply(), tool_result(), Message::observation(UNANSWERED.into())], 1 ; "observation_without_input_is_carried")]
    #[test_case(vec![Message::synthetic(ANSWERED.into()), Message::observation(UNANSWERED.into()), Message::user(UNANSWERED.into())], 2 ; "no_reply_keeps_notes_before_input")]
    fn unanswered_tail_runs_from_first_input_after_last_reply(
        messages: Vec<Message>,
        unanswered: usize,
    ) {
        let history = History::new(messages.clone());
        let (kept, tail, _) = split_unanswered_tail(history.snapshot().clone());
        assert_eq!(tail[..], messages[messages.len() - unanswered..]);
        assert_eq!(kept.messages[..], messages[..messages.len() - unanswered]);
        assert_eq!(kept.ids.len(), kept.messages.len());
    }

    const FIRST: &str = "first";
    const SECOND: &str = "second";
    const GO: &str = "go";

    #[test]
    fn history_ids_survive_restore_append_and_compaction() {
        let mut history = History::new(vec![Message::user(FIRST.into())]);
        let first = history.snapshot().ids[0];
        history = History::restored_snapshot(history.snapshot().clone());
        assert_eq!(history.snapshot().ids[0], first);
        history.push(Message::user(SECOND.into()));
        let second = history.snapshot().ids[1];
        assert_eq!(history.snapshot().ids[0], first);
        assert_ne!(first, second);
        history
            .replace_compacted(vec![Message::user(GO.into())])
            .unwrap();
        assert_eq!(history.snapshot().covered, Some(second));
        assert_eq!(history.snapshot().ids.len(), 1);
        assert_ne!(history.snapshot().ids[0], first);
        assert_ne!(history.snapshot().ids[0], second);
    }

    #[test]
    fn truncate_and_cancelled_sanitation_preserve_retained_ids() {
        let mut history = History::new(vec![
            Message::user(FIRST.into()),
            Message::user(SECOND.into()),
            Message::user(GO.into()),
        ]);
        let original = history.snapshot().ids.clone();
        history.truncate(2);
        assert_eq!(history.snapshot().ids.as_slice(), &original[..2]);
        history.sanitize_cancelled(0);
        assert_eq!(&history.snapshot().ids[..2], &original[..2]);
        assert_eq!(history.snapshot().ids.len(), history.len());
        assert!(!original.contains(&history.snapshot().ids[2]));
    }

    #[test]
    fn restored_sanitation_keeps_surviving_message_ids() {
        let orphan = Message {
            role: Role::User,
            content: vec![ContentBlock::ToolResult {
                tool_use_id: FIRST.into(),
                content: FIRST.into(),
                is_error: false,
            }],
            ..Default::default()
        };
        let snapshot = HistorySnapshot::new(vec![
            Message::user(FIRST.into()),
            orphan,
            Message::user(SECOND.into()),
        ]);
        let original = snapshot.ids.clone();
        let history = History::restored_snapshot(snapshot);
        assert_eq!(
            history.snapshot().ids.as_slice(),
            &[original[0], original[2]]
        );
    }

    #[test_case(true, false; "explicit_user_input_releases")]
    #[test_case(false, false; "plugin_input_keeps_held")]
    #[test_case(true, true; "observation_keeps_held")]
    fn restored_deliveries_release_only_with_explicit_user_input(user: bool, observation: bool) {
        use crate::actor::{ChildDelivery, TurnProvenance, TurnResult};
        use crate::{TurnCancellationReason, TurnOutcome};
        use makima_storage::id::{MakimaId, TurnId};
        use makima_storage::session_state::StoredDelivery;

        let journal = Arc::new(SessionJournal::default());
        let parent = AgentId::generate();
        let child = AgentId::generate();
        let turn = TurnId::generate();
        let delivery = ChildDelivery {
            label: None,
            result: TurnResult {
                outcome: TurnOutcome::cancelled(
                    child,
                    turn,
                    TokenUsage::default(),
                    0,
                    TurnCancellationReason::User,
                ),
                text: FIRST.into(),
                output: Vec::new(),
                provenance: TurnProvenance::default(),
                duration_ms: 0,
            },
        };
        let stored = StoredDelivery {
            label: None,
            result: delivery
                .result
                .to_stored(MakimaId::generate(), None)
                .unwrap(),
            preview_bytes: None,
            held: true,
        };
        let mut history = History::new(Vec::new())
            .with_journal(parent, Arc::clone(&journal))
            .with_user_input_check(Arc::new(move || user));
        journal
            .commit(JournalCommit {
                changes: vec![JournalChange {
                    agent: Some(parent),
                    generation: 0,
                    change: StateChange::Delivery {
                        id: (child, turn),
                        op: StoredDeliveryOp::Queued(Box::new(stored)),
                    },
                }],
                ..Default::default()
            })
            .unwrap();
        history.push(if observation {
            Message::observation(GO.into())
        } else {
            Message::user(GO.into())
        });
        let snapshot = journal.snapshot();
        let view = snapshot.fold().unwrap();
        let StoredDeliveryOp::Queued(delivery) =
            &view.scopes[&Some(parent)].deliveries[&(child, turn)]
        else {
            panic!("queued report must remain pending");
        };
        assert_eq!(delivery.held, !user || observation);
        if user && !observation {
            assert!(
                matches!(&snapshot.state.iter().next_back().unwrap().change, StateChange::Delivery { op: StoredDeliveryOp::Queued(delivery), .. } if !delivery.held)
            );
        }
    }

    #[test]
    fn old_backend_cleanup_cannot_overwrite_replacement_history() {
        smol::block_on(async {
            let journal = Arc::new(SessionJournal::default());
            let agent = AgentId::generate();
            journal.set_incarnation(agent, 1);
            let mirror = Arc::new(ArcSwap::from_pointee(HistorySnapshot::default()));
            let old = History::new(vec![Message::user(FIRST.into())])
                .with_mirror(Arc::clone(&mirror))
                .with_journal(agent, Arc::clone(&journal));
            let (ready, blocked) = flume::bounded(1);
            let (release, wait) = flume::bounded(1);
            let cleanup = smol::spawn(async move {
                let mut history = old;
                ready.send(()).unwrap();
                wait.recv_async().await.unwrap();
                history.replace(vec![Message::user(GO.into())]);
                history.push(Message::user(GO.into()));
            });
            blocked.recv_async().await.unwrap();
            journal.set_incarnation(agent, 2);
            let mut replacement = History::new(vec![Message::user(SECOND.into())]);
            replacement = replacement
                .with_restored_mirror(Arc::clone(&mirror))
                .with_journal(agent, Arc::clone(&journal));
            let expected = replacement.snapshot().clone();
            release.send(()).unwrap();
            cleanup.await;
            let snapshot = journal.snapshot();
            assert_eq!(snapshot.histories[&agent].epoch, expected.epoch);
            assert!(Arc::ptr_eq(
                &snapshot.histories[&agent].messages,
                &expected.messages
            ));
            assert!(Arc::ptr_eq(&mirror.load().messages, &expected.messages));
            assert_eq!(mirror.load().messages[0].user_text(), Some(SECOND));
        });
    }

    #[test]
    fn journal_captures_history_and_delivery_observation_together() {
        let journal = Arc::new(SessionJournal::default());
        let root = AgentId::generate();
        let child = AgentId::generate();
        let mut root_history = History::new(Vec::new()).with_journal(root, Arc::clone(&journal));
        let _child_history = History::new(Vec::new()).with_journal(child, Arc::clone(&journal));
        root_history.push(Message::user(FIRST.into()));
        let input_snapshot = journal.snapshot();
        let turn = TurnId::generate();
        root_history.push_with_changes(
            Message::observation(SECOND.into()),
            vec![JournalChange {
                agent: Some(root),
                generation: 0,
                change: StateChange::Delivery {
                    id: (child, turn),
                    op: StoredDeliveryOp::Consumed,
                },
            }],
        );
        let observed = journal.snapshot();
        assert_eq!(observed.revision, input_snapshot.revision + 1);
        assert_eq!(
            observed.state.iter().len(),
            input_snapshot.state.iter().len() + 1
        );
        assert_eq!(observed.histories[&root].messages.len(), 2);
        assert!(observed.managed_histories.contains(&root));
        assert_eq!(input_snapshot.histories[&root].messages.len(), 1);
        assert!(matches!(
            observed.state.iter().next_back().unwrap().change,
            StateChange::Delivery { .. }
        ));
    }

    #[test]
    fn startup_history_installs_exact_actor_snapshot_in_journal() {
        let journal = Arc::new(SessionJournal::default());
        let agent = AgentId::generate();
        let stored = HistorySnapshot::new(vec![Message::user(FIRST.into())]);
        journal
            .commit(JournalCommit {
                histories: [(agent, stored)].into(),
                ..Default::default()
            })
            .unwrap();
        let mirror = Arc::new(ArcSwap::from_pointee(HistorySnapshot::default()));
        let mut history = History::new(Vec::new())
            .with_mirror(Arc::clone(&mirror))
            .with_journal(agent, Arc::clone(&journal));
        let initial = journal.snapshot();
        assert!(initial.histories[&agent].messages.is_empty());
        assert!(initial.managed_histories.contains(&agent));
        assert_eq!(initial.histories[&agent].epoch, mirror.load().epoch);
        assert_eq!(
            initial.histories[&agent].conversation,
            mirror.load().conversation
        );
        assert!(Arc::ptr_eq(
            &initial.histories[&agent].messages,
            &mirror.load().messages
        ));
        history.push(Message::user(SECOND.into()));
        let committed = journal.snapshot();
        assert!(committed.managed_histories.contains(&agent));
        assert_eq!(
            committed.histories[&agent].messages[0].user_text(),
            Some(SECOND)
        );
    }

    #[test]
    fn compaction_metadata_survives_append_and_snapshot_restoration() {
        let mirror = Arc::new(ArcSwap::from_pointee(HistorySnapshot::default()));
        let mut history =
            History::new(vec![Message::user(FIRST.into())]).with_mirror(Arc::clone(&mirror));
        history.truncate(0);
        assert!(!mirror.load().compacted);
        history
            .replace_compacted(vec![Message::observation(SECOND.into())])
            .unwrap();
        history.push(Message::user(GO.into()));
        assert!(mirror.load().compacted);
        let restored = History::restored_snapshot((*mirror.load_full()).clone());
        assert!(restored.snapshot.compacted);
        assert_eq!(restored.len(), 2);
    }

    #[test]
    fn rejected_compaction_preserves_history_mirror_and_conversation() {
        let journal = Arc::new(SessionJournal::default());
        let agent = AgentId::generate();
        let mirror = Arc::new(ArcSwap::from_pointee(HistorySnapshot::default()));
        let mut history = History::new(vec![Message::user(FIRST.into())])
            .with_mirror(Arc::clone(&mirror))
            .with_journal(agent, Arc::clone(&journal));
        history.mark_sent();
        let before = journal.snapshot();
        let snapshot = history.snapshot().clone();
        let conversation = history.conversation().clone();
        let incarnation = journal.incarnation(agent);
        journal.set_incarnation(agent, incarnation.reservation.wrapping_add(1));
        assert!(matches!(
            history.replace_compacted(vec![Message::observation(SECOND.into())]),
            Err(HistoryMutationError::Publication(JournalError::StaleIncarnation(id))) if id == agent
        ));
        assert_eq!(history.snapshot().epoch, snapshot.epoch);
        assert_eq!(history.snapshot().messages, snapshot.messages);
        assert_eq!(history.snapshot().compacted, snapshot.compacted);
        assert_eq!(history.conversation(), &conversation);
        assert_eq!(mirror.load().epoch, snapshot.epoch);
        assert_eq!(mirror.load().messages, snapshot.messages);
        assert_eq!(mirror.load().conversation.as_ref(), Some(&conversation));
        assert_eq!(journal.snapshot().revision, before.revision);
        assert_eq!(journal.snapshot().state, before.state);
        assert_eq!(
            journal.snapshot().histories[&agent].messages,
            snapshot.messages
        );
    }

    fn mirror_conversation(mirror: &SharedMessages) -> ConversationState {
        mirror.load().conversation.clone().unwrap()
    }

    #[test]
    fn conversation_resumes_from_mirror_and_never_rolls_back() {
        const STORED: &str = "stored-conversation";
        let mut seed = HistorySnapshot::new(vec![Message::user(FIRST.into())]);
        seed.conversation = Some(ConversationState::new(STORED.into()));
        let mirror = Arc::new(ArcSwap::from_pointee(seed));
        let mut history =
            History::restored(vec![Message::user(FIRST.into())]).with_mirror(Arc::clone(&mirror));
        assert_eq!(history.conversation_id().as_ref(), STORED);
        assert_eq!(mirror_conversation(&mirror).id.as_ref(), STORED);

        let previous = history.snapshot().clone();
        history.mark_sent();
        let sent = history.conversation().clone();
        assert_eq!(mirror_conversation(&mirror), sent);
        let ended = history.continue_conversation(false).unwrap();
        assert_eq!(ended.as_ref(), STORED);
        let current = history.conversation().clone();
        assert_eq!(mirror_conversation(&mirror), current);

        history.replace_snapshot(previous);
        assert_eq!(history.conversation(), &current);
        assert_eq!(mirror_conversation(&mirror), current);
    }

    #[test]
    fn fresh_history_publishes_its_minted_conversation() {
        let mirror = Arc::new(ArcSwap::from_pointee(HistorySnapshot::default()));
        let history = History::new(Vec::new()).with_mirror(Arc::clone(&mirror));
        assert_eq!(&mirror_conversation(&mirror), history.conversation());
    }

    fn sent_history(sent: usize, total: usize) -> History {
        let messages = (0..total).map(|i| Message::user(i.to_string())).collect();
        let mut history = History::new(messages);
        history.truncate(sent);
        history.mark_sent();
        for i in sent..total {
            history.push(Message::user(i.to_string()));
        }
        history
    }

    #[test_case(3, 5, 5, 3, true ; "cancel_keeps_the_sent_request")]
    #[test_case(4, 4, 2, 2, false ; "rewind_keeps_its_cut")]
    fn continue_conversation_links_to_the_last_request(
        sent: usize,
        total: usize,
        kept: usize,
        shared: usize,
        cancelled: bool,
    ) {
        let mut history = sent_history(sent, total);
        history.truncate(kept);
        let ended = history.continue_conversation(cancelled).unwrap();
        assert_eq!(
            history.conversation().previous,
            Some(ConversationLink {
                id: ended,
                relation: ConversationRelation::Continues,
                shared,
                cancelled,
            })
        );
        assert_eq!(history.conversation().sent, None);
    }

    #[test]
    fn a_conversation_that_never_sent_passes_its_link_on() {
        let mut history = sent_history(3, 3);
        let first = history.continue_conversation(true).unwrap();
        history.truncate(1);
        assert_eq!(history.continue_conversation(false), None);
        assert_eq!(
            history.conversation().previous,
            Some(ConversationLink {
                id: first,
                relation: ConversationRelation::Continues,
                shared: 1,
                cancelled: true,
            })
        );
        assert_eq!(
            history.branch(history.len()).map(|link| link.relation),
            Some(ConversationRelation::Branches)
        );
    }

    #[test]
    fn rotating_an_undelivered_conversation_ends_nothing() {
        let mut history = History::new(vec![Message::user(FIRST.into())]);
        assert_eq!(history.restart_conversation(), None);
        assert_eq!(
            history
                .replace_compacted(vec![Message::user(SECOND.into())])
                .unwrap(),
            None
        );
        history.mark_sent();
        let delivered = Arc::clone(history.conversation_id());
        assert_eq!(history.restart_conversation(), Some(delivered));
        history.mark_sent();
        let compacted = Arc::clone(history.conversation_id());
        assert_eq!(
            history
                .replace_compacted(vec![Message::user(SECOND.into())])
                .unwrap(),
            Some(compacted)
        );
    }

    #[test]
    fn restart_drops_the_link() {
        let mut history = sent_history(2, 2);
        history.continue_conversation(false);
        history.restart_conversation();
        assert_eq!(history.conversation().previous, None);
    }

    #[track_caller]
    fn assert_ends_with_cancel_marker(history: &History) {
        let last = history.as_slice().last().unwrap();
        assert!(matches!(last.role, Role::User));
        assert!(matches!(&last.content[0], ContentBlock::Text { text } if text == CANCEL_MARKER));
    }

    fn make_tool_use_msg(ids: &[&str]) -> Message {
        Message {
            role: Role::Assistant,
            content: ids
                .iter()
                .map(|id| ContentBlock::tool_use(*id, "read", serde_json::json!({})))
                .collect(),
            ..Default::default()
        }
    }

    fn make_tool_result_msg(ids: &[&str]) -> Message {
        Message {
            role: Role::User,
            content: ids
                .iter()
                .map(|id| ContentBlock::ToolResult {
                    tool_use_id: id.to_string(),
                    content: "ok".into(),
                    is_error: false,
                })
                .collect(),
            display_text: Some(String::new()),
            ..Default::default()
        }
    }

    fn make_mirror() -> SharedMessages {
        Arc::new(ArcSwap::from_pointee(HistorySnapshot::default()))
    }

    #[track_caller]
    fn extract_error_ids(msg: &Message) -> Vec<&str> {
        msg.content
            .iter()
            .filter_map(|b| match b {
                ContentBlock::ToolResult {
                    tool_use_id,
                    is_error: true,
                    ..
                } => Some(tool_use_id.as_str()),
                _ => None,
            })
            .collect()
    }

    #[test_case(
        vec![Message::user("old".into())],
        1,
        1,
        false
        ; "no_new_messages_is_noop"
    )]
    #[test_case(
        vec![Message::user("hello".into())],
        0,
        2,
        true
        ; "user_only_appends_marker"
    )]
    #[test_case(
        vec![
            Message::user("hello".into()),
            Message { role: Role::Assistant, content: vec![ContentBlock::Text { text: "hi".into() }], ..Default::default() },
        ],
        0,
        3,
        true
        ; "complete_turn_appends_marker"
    )]
    fn sanitize_cancelled_history_cases(
        messages: Vec<Message>,
        rollback_len: usize,
        expected_len: usize,
        expect_cancel_marker: bool,
    ) {
        let mut history = History::new(messages);
        sanitize_cancelled_history(&mut history, rollback_len);
        assert_eq!(history.len(), expected_len);
        if expect_cancel_marker {
            assert_ends_with_cancel_marker(&history);
        }
    }

    #[test]
    fn sanitize_dangling_tool_use_adds_error_results() {
        let mut history = History::new(vec![
            Message::user("hello".into()),
            make_tool_use_msg(&["t1", "t2"]),
        ]);
        sanitize_cancelled_history(&mut history, 0);

        assert_eq!(extract_error_ids(&history.as_slice()[2]), ["t1", "t2"]);
        assert_ends_with_cancel_marker(&history);
    }

    #[test]
    fn mirror_is_verbatim_and_epoch_tracks_appends() {
        let mirror = make_mirror();
        let mut history = History::new(Vec::new()).with_mirror(Arc::clone(&mirror));
        let append_epoch = mirror.load().epoch;

        for i in 0..10 {
            history.push(Message::user(format!("msg-{i}")));
            assert_eq!(mirror.load().messages.len(), i + 1);
            assert_eq!(mirror.load().epoch, append_epoch, "push is an append");
        }

        history.truncate(3);
        assert_eq!(mirror.load().messages.len(), 3);
        assert_ne!(
            mirror.load().epoch,
            append_epoch,
            "truncate is not an append"
        );

        history.push(make_tool_use_msg(&["t_final"]));
        assert_eq!(history.len(), 4);
        assert_eq!(
            mirror.load().messages.len(),
            4,
            "dangling tool_use is mirrored verbatim"
        );
    }

    #[test]
    fn close_dangling_tool_uses_appends_error_results() {
        let mut messages = vec![Message::user("go".into()), make_tool_use_msg(&["t1", "t2"])];
        close_dangling_tool_calls(&mut messages, UNAVAILABLE_RESULT);

        assert_eq!(messages.len(), 3);
        let closing = &messages[2];
        assert!(matches!(closing.role, Role::User));
        assert_eq!(extract_error_ids(closing), ["t1", "t2"]);
        assert_eq!(closing.display_text.as_deref(), Some(""));
    }

    #[test]
    fn interrupted_resumed_calls_close_only_missing_results() {
        let mut history = History::new(vec![
            make_tool_use_msg(&["t1", "t2"]),
            make_tool_result_msg(&["t1"]),
            Message::user("queued while restarting".into()),
        ]);
        let rollback_len = history.len();
        sanitize_cancelled_history(&mut history, rollback_len);
        assert_eq!(history.len(), rollback_len + 2);
        let results = &history.as_slice()[rollback_len];
        assert_eq!(extract_error_ids(results), ["t2"]);
        assert!(
            matches!(&results.content[0], ContentBlock::ToolResult { content, .. }
            if content == USER_TOOL_INTERRUPTION)
        );
        assert!(pending_tool_calls(history.as_slice()).is_empty());
    }

    #[test]
    fn close_dangling_is_noop_when_tool_result_already_present() {
        let mut messages = vec![
            Message::user("go".into()),
            make_tool_use_msg(&["t1"]),
            make_tool_result_msg(&["t1"]),
        ];
        close_dangling_tool_calls(&mut messages, UNAVAILABLE_RESULT);
        assert_eq!(messages.len(), 3, "no extra closing after real result");
    }

    #[test]
    fn into_vec_returns_inner_messages() {
        let mirror = make_mirror();
        let history = History::new(vec![Message::user("go".into()), make_tool_use_msg(&["t1"])])
            .with_mirror(Arc::clone(&mirror));

        assert_eq!(mirror.load().messages.len(), 2);
        assert_eq!(history.into_vec().len(), 2);
    }

    /// Cancelling closes the open tool calls and marks the turn, all onto the
    /// end of the list, so the log can keep appending instead of rewriting.
    #[test]
    fn sanitize_cancelled_history_appends_onto_the_mirror() {
        let mirror = make_mirror();
        let mut history = History::new(vec![Message::user(GO.into()), make_tool_use_msg(&["t1"])])
            .with_mirror(Arc::clone(&mirror));
        let epoch = mirror.load().epoch;

        sanitize_cancelled_history(&mut history, 0);

        let snap = mirror.load();
        assert_eq!(snap.epoch, epoch, "cancel cleanup is a pure append");
        assert_eq!(snap.messages.len(), history.len(), "mirror is verbatim");
        assert_eq!(extract_error_ids(&snap.messages[2]), ["t1"]);
        assert!(snap.messages[2].content.iter().any(|b| matches!(
            b,
            ContentBlock::ToolResult { content, .. } if content == USER_TOOL_INTERRUPTION
        )));
        assert!(matches!(
            &snap.messages[3].content[0],
            ContentBlock::Text { text } if text == CANCEL_MARKER
        ));
    }

    fn text_msg(role: Role, text: &str) -> Message {
        Message {
            role,
            content: vec![ContentBlock::Text { text: text.into() }],
            ..Default::default()
        }
    }

    #[test_case(
        vec![make_tool_result_msg(&["t1"])],
        0
        ; "orphan_at_start_removed"
    )]
    #[test_case(
        vec![
            Message::user("go".into()),
            text_msg(Role::Assistant, "done"),
            make_tool_result_msg(&["orphan1", "orphan2"]),
        ],
        2
        ; "orphans_after_non_tool_assistant_removed"
    )]
    #[test_case(
        vec![
            Message::user("go".into()),
            make_tool_use_msg(&["t1", "t2"]),
            make_tool_result_msg(&["t1", "t2"]),
        ],
        3
        ; "valid_pairing_preserved"
    )]
    #[test_case(
        vec![Message::user("go".into()), make_tool_use_msg(&["t1"])],
        3
        ; "dangling_tool_use_closed_with_synthetic_result"
    )]
    fn sanitize_restored_cases(messages: Vec<Message>, expected_len: usize) {
        let history = History::restored(messages);
        assert_eq!(history.len(), expected_len);
    }

    #[test]
    fn sanitize_restored_drops_image_when_all_results_orphaned() {
        let image_block = ContentBlock::Image {
            source: makima_providers::ImageSource::new(
                makima_providers::ImageMediaType::Png,
                std::sync::Arc::from("aGVsbG8="),
            ),
        };
        let mut orphaned = make_tool_result_msg(&["orphan"]);
        orphaned.content.push(image_block.clone());
        let history = History::restored(vec![Message::user("go".into()), orphaned]);
        assert_eq!(history.len(), 1);

        // Chat-pasted image (no tool results) is untouched.
        let history = History::restored(vec![Message {
            role: Role::User,
            content: vec![image_block],
            ..Default::default()
        }]);
        assert_eq!(history.len(), 1);
        assert!(matches!(
            history.as_slice()[0].content[0],
            ContentBlock::Image { .. }
        ));
    }

    #[test]
    fn sanitize_restored_keeps_image_when_any_result_survives() {
        let mut msg = make_tool_result_msg(&["t1", "orphan"]);
        msg.content.push(ContentBlock::Image {
            source: makima_providers::ImageSource::new(
                makima_providers::ImageMediaType::Png,
                std::sync::Arc::from("aGVsbG8="),
            ),
        });
        let history = History::restored(vec![
            Message::user("go".into()),
            make_tool_use_msg(&["t1"]),
            msg,
        ]);
        let content = &history.as_slice()[2].content;
        assert_eq!(content.len(), 2);
        assert!(matches!(
            &content[0],
            ContentBlock::ToolResult { tool_use_id, .. } if tool_use_id == "t1"
        ));
        assert!(matches!(content[1], ContentBlock::Image { .. }));
    }

    #[test]
    fn remove_orphaned_tool_results_reports_content_change() {
        let mut result = make_tool_result_msg(&["orphan"]);
        result.content.push(ContentBlock::Text {
            text: "keep me".into(),
        });
        let mut messages = vec![result];

        assert!(remove_orphaned_tool_results(&mut messages));
        assert_eq!(messages.len(), 1);
        assert!(matches!(
            &messages[0].content[..],
            [ContentBlock::Text { text }] if text == "keep me"
        ));
        assert!(!remove_orphaned_tool_results(&mut messages));
    }

    #[test_case(false; "completed_batch_is_unchanged")]
    #[test_case(true; "partial_batch_keeps_real_results")]
    fn sanitize_restored_split_results(partial: bool) {
        let mut calls = vec![FIRST, SECOND];
        if partial {
            calls.push(GO);
        }
        let mut messages = vec![
            make_tool_use_msg(&calls),
            make_tool_result_msg(&[FIRST]),
            make_tool_result_msg(&[SECOND]),
        ];
        let history = History::restored(messages.clone());
        if partial {
            let mut missing = make_tool_result_msg(&[]);
            missing.content.push(ContentBlock::ToolResult {
                tool_use_id: GO.into(),
                content: UNAVAILABLE_RESULT.into(),
                is_error: true,
            });
            messages.push(missing);
        }
        assert_eq!(history.as_slice(), messages.as_slice());
    }

    #[test]
    fn sanitize_restored_partial_orphan_keeps_matched_ids() {
        let history = History::restored(vec![
            Message::user("go".into()),
            make_tool_use_msg(&["t1"]),
            make_tool_result_msg(&["t1", "t2"]),
        ]);
        let results: Vec<&str> = history.as_slice()[2]
            .content
            .iter()
            .filter_map(|b| match b {
                ContentBlock::ToolResult { tool_use_id, .. } => Some(tool_use_id.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(results, ["t1"]);
    }

    #[test_case(
        vec![Message::user("go".into())],
        0
        ; "no_tool_results"
    )]
    #[test_case(
        vec![
            Message::user("go".into()),
            make_tool_result_msg(&["t1"]),
        ],
        1
        ; "recent_tool_result"
    )]
    #[test_case(
        vec![
            Message::user("old1".into()),
            Message::user("old2".into()),
            Message::user("old3".into()),
            Message::user("old4".into()),
            Message::user("old5".into()),
            make_tool_result_msg(&["t1"]),
        ],
        1
        ; "at_depth_boundary"
    )]
    #[test_case(
        vec![
            make_tool_result_msg(&["t1"]),
            Message::empty_marker(),
            Message::synthetic("nudge".into()),
            Message::empty_marker(),
            Message::synthetic("nudge".into()),
            Message::empty_marker(),
            Message::synthetic("continue".into()),
        ],
        1
        ; "padding_does_not_hide_tool_results"
    )]
    fn has_recent_tool_results(messages: Vec<Message>, depth: usize) {
        let history = History::new(messages);
        let result = if depth == 0 {
            history.has_recent_tool_results(0)
        } else {
            history.has_recent_tool_results(depth)
        };
        assert_eq!(result, depth > 0);
    }

    #[test_case(vec![], 0 ; "empty_history")]
    #[test_case(
        vec![
            make_tool_result_msg(&["t1"]),
            Message::empty_marker(),
            Message::synthetic("nudge".into()),
            Message::empty_marker(),
            Message::synthetic("nudge".into()),
            Message::empty_marker(),
        ],
        3
        ; "counts_markers_in_padding_tail"
    )]
    #[test_case(
        vec![
            Message::empty_marker(),
            Message::synthetic("nudge".into()),
            Message::user("continue".into()),
        ],
        0
        ; "user_message_resets_streak"
    )]
    #[test_case(
        vec![
            Message::empty_marker(),
            Message::synthetic("nudge".into()),
            Message::user(EMPTY_RESPONSE_MARKER.into()),
        ],
        0
        ; "user_typing_the_marker_text_resets_streak"
    )]
    fn recent_nudges(messages: Vec<Message>, expected: u32) {
        assert_eq!(History::new(messages).recent_nudges(), expected);
    }

    /// The writer thread serializes a snapshot while the user keeps typing, so
    /// a published snapshot must never move under it.
    #[test]
    fn published_snapshot_is_frozen_against_later_mutations() {
        let mirror = make_mirror();
        let mut history =
            History::new(vec![Message::user(FIRST.into())]).with_mirror(Arc::clone(&mirror));

        let after_new = mirror.load_full();
        history.push(Message::user(SECOND.into()));
        assert_eq!(after_new.messages.len(), 1);
        assert_eq!(after_new.messages[0].user_text(), Some(FIRST));
        assert!(!Arc::ptr_eq(&after_new.messages, &mirror.load().messages));

        let after_push = mirror.load_full();
        history.truncate(1);
        assert_eq!(after_push.messages.len(), 2);
        assert_eq!(after_push.messages[1].user_text(), Some(SECOND));
        assert!(!Arc::ptr_eq(&after_push.messages, &mirror.load().messages));
    }

    /// When a new run binds the mirror, the old run's messages must be gone
    /// right away, not only once the new run pushes something.
    #[test]
    fn with_mirror_overwrites_previous_run_snapshot_immediately() {
        let mirror = make_mirror();
        let run1 = History::new(vec![Message::user(FIRST.into())]).with_mirror(Arc::clone(&mirror));
        let run1_epoch = mirror.load().epoch;
        drop(run1);

        let _run2 = History::new(vec![Message::user(SECOND.into()), Message::user(GO.into())])
            .with_mirror(Arc::clone(&mirror));

        let snap = mirror.load();
        assert_eq!(snap.messages.len(), 2);
        assert_eq!(snap.messages[0].user_text(), Some(SECOND));
        assert_ne!(snap.epoch, run1_epoch, "run 2 is not an append onto run 1");
    }

    #[test]
    fn restored_mints_fresh_epoch_and_mirrors_sanitized_messages() {
        let mirror = make_mirror();
        let seed_epoch = mirror.load().epoch;

        let history = History::restored(vec![
            Message::user(GO.into()),
            make_tool_use_msg(&["t1"]),
            make_tool_result_msg(&["orphan"]),
        ])
        .with_mirror(Arc::clone(&mirror));

        let snap = mirror.load();
        assert_ne!(snap.epoch, seed_epoch);
        assert!(
            Arc::ptr_eq(&snap.messages, &history.snapshot.messages),
            "mirror shares the sanitized buffer verbatim"
        );
        assert_eq!(snap.messages.len(), 3);
        assert_eq!(extract_error_ids(&snap.messages[2]), ["t1"]);
    }

    #[test]
    fn sanitize_cancelled_history_noop_publishes_nothing() {
        let mirror = make_mirror();
        let mut history =
            History::new(vec![Message::user(GO.into())]).with_mirror(Arc::clone(&mirror));
        let before = mirror.load_full();
        let rollback_len = history.len();

        sanitize_cancelled_history(&mut history, rollback_len);

        let after = mirror.load_full();
        assert_eq!(before.epoch, after.epoch);
        assert!(Arc::ptr_eq(&before.messages, &after.messages));
    }

    /// Compaction can swap the whole list for one of the same length, which a
    /// length-only check would miss and quietly corrupt the log.
    #[test]
    fn replace_mints_new_epoch_even_when_length_is_unchanged() {
        let mirror = make_mirror();
        let mut history =
            History::new(vec![Message::user(FIRST.into())]).with_mirror(Arc::clone(&mirror));
        let epoch = mirror.load().epoch;

        history.replace(vec![Message::user(SECOND.into())]);

        let snap = mirror.load();
        assert_ne!(snap.epoch, epoch);
        assert_eq!(snap.messages.len(), 1);
        assert_eq!(snap.messages[0].user_text(), Some(SECOND));
    }
}
