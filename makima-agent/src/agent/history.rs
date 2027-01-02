use std::collections::BTreeMap;
use std::iter;
use std::mem;
use std::sync::{Arc, Mutex};

use arc_swap::ArcSwap;
use async_lock::RwLockReadGuardArc;
use makima_domain::LockExt;
use makima_domain::ModelId;
use makima_domain::conversation::ConversationState;
use makima_domain::id::MakimaId;
use makima_providers::{
    ContentBlock, ConversationLink, ConversationRelation, EMPTY_RESPONSE_MARKER, Message,
    MessageKind, Role, TokenUsage,
};
use makima_storage::session_state::{HistoryTip, StateChange, StoredDeliveryOp};
use makima_storage::sessions::{RetainedMessage, SessionRecord, next_epoch};
use serde_json::Value;
use tracing::warn;

use super::streaming::reply_text;
use crate::actor::HistoryMutationError;
use crate::calls::{CallIdSource, CallIds};
use crate::journal::{
    JournalChange, JournalCommit, JournalError, JournalIncarnation, SessionJournal,
    take_history_changes,
};
use crate::session::writer::payload_len;
use crate::{AgentId, TurnId};

pub const CANCEL_MARKER: &str = "[Cancelled by user]";
pub const UNAVAILABLE_RESULT: &str = "[Tool result not available]";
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
    /// The generation the current turn runs under, which its input record
    /// carries.
    policy_generation: Option<u64>,
    /// The authority over `snapshot.conversation`, which only copies it for
    /// persistence: a rollback restores messages, never a conversation that
    /// may already have been ended.
    conversation: ConversationState,
    compact_settlements: CompactSettlements,
    /// Used without a journal, which otherwise hands out the ids.
    own_call_ids: Arc<CallIds>,
    replaced: Option<Replaced>,
}

/// What [`History::rewind_to`] cut off. Until a message takes its place,
/// only this value knows of the cut: the journal and the mirror still hold
/// the whole history, so neither a crash nor [`History::restore_replaced`]
/// has anything to undo there.
struct Replaced {
    snapshot: HistorySnapshot,
    changes: Vec<JournalChange>,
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
            policy_generation: None,
            conversation,
            compact_settlements: CompactSettlements::default(),
            own_call_ids: Arc::default(),
            replaced: None,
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
            policy_generation: None,
            conversation,
            compact_settlements: CompactSettlements::default(),
            own_call_ids: Arc::default(),
            replaced: None,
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
            if let Err(error) = journal.commit_with_apply(
                |_| JournalCommit {
                    incarnations: self.incarnation.clone().into_iter().collect(),
                    ..Default::default()
                },
                || self.publish_mirror(),
            ) {
                warn!(%error, "restored history mirror not published");
            }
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

    /// The conversation a provider may still keep something for: the current
    /// one if a request carried it, else the one it continues. Never the one
    /// it branched from, which is another agent's.
    pub(crate) fn kept_conversation(&self) -> Option<&Arc<str>> {
        let ConversationState { id, previous, sent } = &self.conversation;
        if sent.is_some() {
            return Some(id);
        }
        previous
            .as_ref()
            .filter(|link| link.relation == ConversationRelation::Continues)
            .map(|link| &link.id)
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

    pub(crate) fn push_with_changes(&mut self, msg: Message, changes: Vec<JournalChange>) {
        let replaces = self.holds_replaced();
        let mut changes = self.settle_replaced(changes);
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
            self.edit_with_changes(|msgs| msgs.push(msg), replaces, changes);
        }
    }

    pub(crate) fn set_policy_generation(&mut self, generation: u64) {
        self.policy_generation = Some(generation);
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
                        after_message: self.snapshot.ids.last().copied(),
                        policy_generation: self.policy_generation,
                    },
                },
            });
        }
        let last = messages.pop();
        self.extend_unpublished(messages);
        if let Some(last) = last {
            self.push_with_changes(last, changes);
        } else if let Err(error) = self.publish_with_epoch(false, changes) {
            warn!(%error, %turn, "turn input could not be journaled");
        }
    }

    /// Adds {messages} that the next push saves together with its own.
    fn extend_unpublished(&mut self, messages: Vec<Message>) {
        let ids = messages.iter().map(|_| MakimaId::generate());
        Arc::make_mut(&mut self.snapshot.ids).extend(ids);
        Arc::make_mut(&mut self.snapshot.messages).extend(messages);
    }

    /// Saves a {reply} the turn does not end with in one commit with the
    /// {prompt} for the next one. A reply at the end of a saved history is
    /// therefore always the last one of its turn.
    pub(crate) fn push_unfinished_reply(&mut self, reply: Message, prompt: Message) {
        self.extend_unpublished(vec![reply]);
        self.push(prompt);
    }

    pub(crate) fn saved_answer(&self, turn: TurnId) -> Option<String> {
        let (_, journal) = self.journal.as_ref()?;
        saved_answer(&self.snapshot, journal, turn)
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
        self.replaced = None;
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

    pub(crate) fn call_ids(&self) -> CallIdSource {
        match &self.journal {
            Some((_, journal)) => CallIdSource::Session(Arc::clone(journal)),
            None => CallIdSource::Own {
                ids: Arc::clone(&self.own_call_ids),
                history: Arc::clone(&self.snapshot.messages),
            },
        }
    }

    pub(crate) fn record_usage(&self, model: &ModelId, usage: TokenUsage, cost: Option<f64>) {
        if let Some((_, journal)) = &self.journal {
            journal.record_usage(model, usage, cost);
        }
    }

    /// Drops what follows {end}, and carries on from there in a new
    /// conversation. Returns the outgoing id when a request under it was
    /// delivered. The next message is saved together with the cut; until
    /// then [`Self::restore_replaced`] takes the cut back.
    pub fn rewind_to(&mut self, end: MakimaId) -> Option<Arc<str>> {
        let len = self.snapshot.ids.iter().rposition(|id| *id == end)? + 1;
        if len == self.len() {
            return None;
        }
        self.replaced = Some(Replaced {
            snapshot: self.snapshot.clone(),
            changes: Vec::new(),
        });
        self.truncate(len);
        self.continue_conversation(false)
    }

    /// Whether what [`Self::rewind_to`] cut off can still be restored.
    pub fn holds_replaced(&self) -> bool {
        self.replaced.is_some()
    }

    /// The bytes of text in the record that will save the cut, counted as the
    /// session writer does. The images are left out, as it shrinks them until
    /// they fit.
    pub(crate) fn replacement_text_bytes(&self) -> usize {
        let Some((agent, _)) = self
            .journal
            .as_ref()
            .filter(|(_, journal)| self.holds_replaced() && journal.is_persistent())
        else {
            return 0;
        };
        let images: usize = self
            .as_slice()
            .iter()
            .flat_map(|message| &message.content)
            .map(|block| match block {
                ContentBlock::Image { source } => source.data.len(),
                _ => 0,
            })
            .sum();
        let record = SessionRecord::<&Message, (), ()>::Compaction {
            agent: *agent,
            messages: self.as_slice().iter().collect(),
            ids: self.snapshot.ids.to_vec(),
            covered: self.snapshot.covered,
            retained: self.snapshot.retained.to_vec(),
        };
        payload_len(&record).saturating_sub(images)
    }

    /// Takes back a cut that no message followed. The conversation the cut
    /// left has ended, so the history goes on in a new one. Returns the id
    /// of the one in between when a request under it was delivered.
    pub fn restore_replaced(&mut self) -> Option<Arc<str>> {
        self.snapshot = self.replaced.take()?.snapshot;
        self.restart_conversation()
    }

    /// The changes to save with a message that follows a cut.
    fn settle_replaced(&mut self, changes: Vec<JournalChange>) -> Vec<JournalChange> {
        match self.replaced.take() {
            Some(mut replaced) => {
                replaced.changes.extend(changes);
                replaced.changes
            }
            None => changes,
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
        let replaces = self.holds_replaced();
        let changes = self.settle_replaced(Vec::new());
        self.edit_with_changes(f, replaces, changes);
    }

    fn edit_with_changes(
        &mut self,
        f: impl FnOnce(&mut Vec<Message>),
        replaces: bool,
        changes: Vec<JournalChange>,
    ) {
        f(Arc::make_mut(&mut self.snapshot.messages));
        Arc::make_mut(&mut self.snapshot.ids)
            .resize_with(self.snapshot.messages.len(), MakimaId::generate);
        self.publish_logged(replaces, changes);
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
    fn publish(&mut self) {
        self.publish_logged(false, Vec::new());
    }

    /// Journals {changes} with the history as it is.
    pub(crate) fn record_changes(&mut self, changes: Vec<JournalChange>) {
        self.publish_logged(false, changes);
    }

    fn publish_replacement(&mut self) {
        self.publish_logged(true, Vec::new());
    }

    fn publish_logged(&mut self, replace: bool, changes: Vec<JournalChange>) {
        if let Err(error) = self.publish_with_epoch(replace, changes)
            && let Some((agent, _)) = &self.journal
        {
            warn!(%error, agent_id = %agent, "history snapshot could not be journaled");
        }
    }

    fn publish_with_epoch(
        &mut self,
        replace: bool,
        changes: Vec<JournalChange>,
    ) -> Result<(), JournalError> {
        if let Some(replaced) = &mut self.replaced {
            replaced.changes.extend(changes);
            return Ok(());
        }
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

/// The text of the answer {turn} already has in {history}, when a restart
/// came between the answer and the result of the turn. An answer at the end
/// can also belong to an earlier turn, if {turn} has added nothing yet. An
/// assistant message that no request came before is part of an MCP prompt.
pub(crate) fn saved_answer(
    history: &HistorySnapshot,
    journal: &SessionJournal,
    turn: TurnId,
) -> Option<String> {
    let answer = history.messages.last().filter(|last| is_reply(last))?;
    if history.conversation.as_ref()?.sent != Some(history.messages.len() - 1) {
        return None;
    }
    let before_turn = journal.message_before_turn(turn)?;
    (before_turn != history.ids.last().copied()).then(|| {
        if is_empty_marker(answer) {
            String::new()
        } else {
            reply_text(answer)
        }
    })
}

/// An assistant message no tool result has to follow.
fn is_reply(message: &Message) -> bool {
    message.role == Role::Assistant && !message.has_tool_calls()
}

/// Empty markers and synthetic prompts (empty `display_text`) are
/// bookkeeping, not conversation.
fn is_system_padding(m: &Message) -> bool {
    is_empty_marker(m)
        || (m.is_synthetic()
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
                    || History::is_user_input_message(message) && !message.is_synthetic()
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
    if let Some(journal) = history.journal() {
        for (id, tool, _) in pending_tool_calls(history.as_slice()) {
            journal.cut_call_short(&id, &tool, USER_TOOL_INTERRUPTION);
        }
    }
    history.edit(|msgs| {
        close_dangling_tool_calls(msgs, USER_TOOL_INTERRUPTION);
        msgs.push(Message::synthetic(CANCEL_MARKER.into()));
    });
}

#[cfg(test)]
mod tests;
