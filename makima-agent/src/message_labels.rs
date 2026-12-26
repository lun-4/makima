//! The config each history message ran under, so a message keeps the label of
//! the model that produced it after the agent switches models.
//!
//! A turn's history `TurnInput` anchors it after the last message before its
//! input and carries the policy generation the turn runs under, which names
//! the latest `Config` recorded before it at or below that generation. A turn
//! that continues after a restart is anchored again. Walking the context log
//! in order assigns every message to the anchor it followed, through
//! compactions and rewinds.
//!
//! Logs from before anchors carried a generation use the latest `Config`
//! recorded before the turn was admitted. Some of them hold two configs under
//! one generation, reused after a restart, so a config is identified by its
//! record and never by its generation.

use std::collections::{HashMap, HashSet};

use makima_domain::id::{AgentId, MakimaId, TurnId};
use makima_storage::session_state::{StateChange, StoredAgentConfig, StoredStateRecord};
use makima_storage::sessions::RetainedMessage;
use serde::Deserialize;
use serde_json::Value;

use crate::journal::SessionJournalSnapshot;

const MSG_EVENT: &str = "msg";
const COMPACTION_EVENT: &str = "compaction";
const FORK_EVENT: &str = "fork";

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum Owner {
    /// Written before turns recorded anchors.
    #[default]
    Unanchored,
    /// The config of the turn; `None` when a rewind cleared its admission.
    Turn(Option<ConfigSeq>),
    /// A compaction summary or a rewind note.
    NoTurn,
}

#[derive(Debug, Clone, Default, PartialEq)]
struct Walk {
    last: Option<MakimaId>,
    owner: Owner,
}

/// The message a turn starts behind, `None` on an empty history.
type AnchorPoint = (AgentId, Option<MakimaId>);

/// The journal sequence of a `Config` record, which identifies it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ConfigSeq(u64);

#[derive(Debug, Clone, PartialEq)]
pub struct RecordedConfig {
    pub seq: ConfigSeq,
    pub generation: u64,
    pub config: StoredAgentConfig,
}

/// Where each message's labels come from: `message` answers `None` for a
/// message that belongs to no surviving turn, which takes the default labels.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct MessageConfigs {
    configs: HashMap<AgentId, Vec<RecordedConfig>>,
    admitted: HashMap<TurnId, Option<ConfigSeq>>,
    latest_turn: HashMap<AgentId, Option<ConfigSeq>>,
    started: HashSet<AgentId>,
    anchors: HashMap<AnchorPoint, Option<ConfigSeq>>,
    /// The points a message already follows.
    followed: HashSet<AnchorPoint>,
    walks: HashMap<AgentId, Walk>,
    owners: HashMap<MakimaId, Owner>,
}

/// How far a projection has read a journal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct JournalMark {
    epoch: MakimaId,
    seq: u64,
    events: usize,
}

impl From<&SessionJournalSnapshot> for JournalMark {
    fn from(read: &SessionJournalSnapshot) -> Self {
        Self {
            epoch: read.epoch,
            seq: read.seq,
            events: read.context_events().len(),
        }
    }
}

impl MessageConfigs {
    pub fn project(snapshot: &SessionJournalSnapshot) -> Self {
        let mut projected = Self::default();
        for record in snapshot.state.iter() {
            projected.read_state(record);
        }
        for event in snapshot.context_events().iter() {
            projected.read_event(event);
        }
        projected
    }

    /// Moves a projection of {seen} on to {next}. Returns the agents whose
    /// labels may differ, or `None` when that can be any agent.
    ///
    /// The logs of one journal only grow, so the records behind {seen} are
    /// enough. Everything is projected again when {next} is no continuation
    /// of {seen}, and when a turn is anchored where a message already
    /// follows, which changes the config of messages read before.
    pub fn update(
        &mut self,
        seen: JournalMark,
        next: &SessionJournalSnapshot,
    ) -> Option<HashSet<AgentId>> {
        let changed = self.append(seen, next);
        if changed.is_none() {
            *self = Self::project(next);
        }
        changed
    }

    /// `None` leaves the projection unusable.
    fn append(
        &mut self,
        seen: JournalMark,
        next: &SessionJournalSnapshot,
    ) -> Option<HashSet<AgentId>> {
        let events = next.context_events();
        let known = seen.events;
        if seen.epoch != next.epoch || next.seq < seen.seq || events.len() < known {
            return None;
        }
        let mut changed = HashSet::new();
        for record in next.state.after(seen.seq) {
            if !self.read_state(record) {
                return None;
            }
            changed.extend(record.agent);
        }
        for index in known..events.len() {
            changed.extend(self.read_event(&events[index]));
        }
        Some(changed)
    }

    /// Answers false when {record} changes the config of a message that was
    /// already read.
    fn read_state(&mut self, record: &StoredStateRecord) -> bool {
        let Some(agent) = record.agent else {
            return true;
        };
        let recorded = self.configs.get(&agent).map_or(&[][..], Vec::as_slice);
        if let Some(turn) = record.change.admitted_turn() {
            self.admitted
                .insert(turn, recorded.last().map(|config| config.seq));
        }
        match &record.change {
            StateChange::TurnInput {
                turn,
                input: None,
                promoted: None,
                preambles,
                after_message,
                policy_generation,
            } if preambles.is_empty() => {
                let config = match policy_generation {
                    Some(generation) => recorded
                        .iter()
                        .rev()
                        .find(|config| config.generation <= *generation)
                        .map(|config| config.seq),
                    // Prompts from an old queue are admitted before their
                    // agent's first config, which then stands in.
                    None => self
                        .admitted
                        .get(turn)
                        .and_then(|config| config.or(recorded.first().map(|config| config.seq))),
                };
                self.latest_turn.insert(agent, config);
                let point = (agent, *after_message);
                // A turn begins on an empty history once per agent; logs
                // written before anchors existed record every turn that way,
                // so several such records place nothing.
                let moved = if after_message.is_some() || self.started.insert(agent) {
                    self.anchors.insert(point, config) != Some(config)
                } else {
                    self.anchors.remove(&point).is_some()
                };
                !(moved && self.followed.contains(&point))
            }
            StateChange::Config(config) => {
                self.configs.entry(agent).or_default().push(RecordedConfig {
                    seq: ConfigSeq(record.seq),
                    generation: record.generation,
                    config: config.clone(),
                });
                true
            }
            _ => true,
        }
    }

    /// Assigns the messages of {event} and returns their agent.
    fn read_event(&mut self, event: &Value) -> Option<AgentId> {
        let agent = AgentId::deserialize(&event["agent"]).ok()?;
        let walk = self.walks.entry(agent).or_default();
        match event["t"].as_str() {
            Some(MSG_EVENT) => {
                let id = MakimaId::deserialize(&event["id"]).ok()?;
                let point = (agent, walk.last);
                if let Some(config) = self.anchors.get(&point) {
                    walk.owner = Owner::Turn(*config);
                }
                self.followed.insert(point);
                self.owners.insert(id, walk.owner);
                walk.last = Some(id);
            }
            Some(COMPACTION_EVENT) => {
                let ids = Vec::<MakimaId>::deserialize(&event["ids"]).unwrap_or_default();
                let retained: HashMap<_, _> =
                    Vec::<RetainedMessage>::deserialize(&event["retained"])
                        .unwrap_or_default()
                        .into_iter()
                        .map(|RetainedMessage { id, origin }| (id, origin))
                        .collect();
                let mut previous = None;
                for id in &ids {
                    let origin = retained.get(id).unwrap_or(id);
                    // A message that a cut kept has its id and its turn. The
                    // first answer of a resend is saved together with the cut.
                    let owner = match self.owners.get(origin) {
                        Some(owner) => *owner,
                        None if retained.contains_key(id) => Owner::default(),
                        None if previous.is_none() => Owner::NoTurn,
                        None => {
                            let point = (agent, previous);
                            self.followed.insert(point);
                            match self.anchors.get(&point) {
                                Some(config) => {
                                    walk.owner = Owner::Turn(*config);
                                    walk.owner
                                }
                                None => Owner::NoTurn,
                            }
                        }
                    };
                    self.owners.insert(*id, owner);
                    previous = Some(*id);
                }
                if let Some(last) = ids.last() {
                    walk.last = Some(*last);
                }
            }
            Some(FORK_EVENT) => {
                if let Ok(note) = MakimaId::deserialize(&event["note_id"]) {
                    self.owners.insert(note, Owner::NoTurn);
                    walk.last = Some(note);
                    walk.owner = Owner::NoTurn;
                }
            }
            _ => {}
        }
        Some(agent)
    }

    /// The config whose labels {message} shows: its turn's, or the live one
    /// for a message written before turns recorded anchors.
    pub fn message(&self, agent: AgentId, message: MakimaId) -> Option<ConfigSeq> {
        match self.owners.get(&message) {
            Some(Owner::Turn(config)) => *config,
            Some(Owner::NoTurn) => None,
            Some(Owner::Unanchored) | None => self.live(agent),
        }
    }

    /// The config of the turn the agent ran last, which a reply still
    /// streaming belongs to; the agent's current one before any turn ran.
    pub fn live(&self, agent: AgentId) -> Option<ConfigSeq> {
        self.latest_turn
            .get(&agent)
            .copied()
            .flatten()
            .or_else(|| Some(self.configs.get(&agent)?.last()?.seq))
    }

    pub fn config(&self, agent: AgentId, seq: ConfigSeq) -> Option<&RecordedConfig> {
        self.configs
            .get(&agent)?
            .iter()
            .find(|config| config.seq == seq)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use makima_domain::{ModelId, conversation::ConversationState};
    use makima_providers::{ContentBlock, Message, Role, TokenUsage};
    use makima_storage::session_state::{StoredModeSnapshot, StoredTurnOrigin};
    use makima_storage::sessions::{Session, SessionRecord, next_epoch};

    use super::*;
    use crate::ToolOutput;
    use crate::agent::History;
    use crate::journal::{JournalChange, JournalCommit, SessionJournal};

    type StoredSession = Session<Message, TokenUsage, ToolOutput>;

    const FIRST_MODEL: &str = "first-model";
    const SECOND_MODEL: &str = "second-model";
    const REWIND_NOTE: &str = "rewound";
    const ANCHORED_AGAIN: &str = "turn behind the messages taken back";

    fn config(model: &str) -> StoredAgentConfig {
        StoredAgentConfig {
            cwd: String::new(),
            model: ModelId::new("p", model),
            thinking: None,
            fast: false,
            workflow: false,
            compaction: None,
            mode: StoredModeSnapshot {
                id: "build".into(),
                label: "Build".into(),
                system_prompt: None,
                restrict_write_to: None,
                tools: None,
            },
            options: Default::default(),
        }
    }

    fn admitted(turn: TurnId) -> StateChange {
        StateChange::Admitted {
            turn,
            origin: StoredTurnOrigin::User,
        }
    }

    fn anchor(turn: TurnId, after_message: Option<MakimaId>) -> StateChange {
        StateChange::TurnInput {
            turn,
            input: None,
            promoted: None,
            preambles: Vec::new(),
            after_message,
            policy_generation: None,
        }
    }

    fn reply(text: &str) -> Message {
        Message {
            role: Role::Assistant,
            content: vec![ContentBlock::Text { text: text.into() }],
            ..Default::default()
        }
    }

    fn commit(journal: &SessionJournal, agent: AgentId, generation: u64, change: StateChange) {
        journal
            .commit(JournalCommit {
                changes: vec![JournalChange {
                    agent: Some(agent),
                    generation,
                    change,
                }],
                ..Default::default()
            })
            .unwrap();
    }

    fn ids(journal: &SessionJournal, agent: AgentId) -> Vec<MakimaId> {
        journal.snapshot().histories[&agent].ids.to_vec()
    }

    fn model(configs: &MessageConfigs, agent: AgentId, seq: Option<ConfigSeq>) -> Option<&str> {
        Some(&configs.config(agent, seq?)?.config.model.id)
    }

    fn models<'a>(
        configs: &'a MessageConfigs,
        agent: AgentId,
        ids: &[MakimaId],
    ) -> Vec<Option<&'a str>> {
        ids.iter()
            .map(|id| model(configs, agent, configs.message(agent, *id)))
            .collect()
    }

    /// A queued turn keeps the config it was admitted under, steering
    /// joins the running turn, and a compaction summary belongs to no turn
    /// while a retained copy keeps its origin's.
    #[test]
    fn live_history_maps_each_message_to_its_turn_config() {
        let journal = Arc::new(SessionJournal::default());
        let agent = AgentId::generate();
        let mut history = History::new(Vec::new()).with_journal(agent, Arc::clone(&journal));
        let [first, queued, switched, after] = [(); 4].map(|_| TurnId::generate());
        commit(&journal, agent, 1, StateChange::Config(config(FIRST_MODEL)));
        commit(&journal, agent, 1, admitted(first));
        commit(&journal, agent, 1, admitted(queued));
        commit(
            &journal,
            agent,
            2,
            StateChange::Config(config(SECOND_MODEL)),
        );
        commit(&journal, agent, 2, admitted(switched));
        commit(&journal, agent, 2, admitted(after));

        history.append_turn_input(first, vec![Message::user("one".into())]);
        history.push(reply("one"));
        history.append_joined_input(
            first,
            MakimaId::generate(),
            vec![Message::user("steer".into())],
        );
        history.push(reply("steered"));
        history.append_turn_input(queued, vec![Message::user("two".into())]);
        history.push(reply("two"));
        history.append_turn_input(switched, vec![Message::user("three".into())]);
        history.push(reply("three"));
        let before = ids(&journal, agent);
        let anchors: Vec<_> = journal
            .snapshot()
            .state
            .iter()
            .filter_map(|record| match record.change {
                StateChange::TurnInput { after_message, .. } => Some(after_message),
                _ => None,
            })
            .collect();
        assert_eq!(anchors, [None, Some(before[3]), Some(before[5])]);
        let mut expected = [Some(FIRST_MODEL); 8];
        expected[6..].fill(Some(SECOND_MODEL));
        assert_eq!(
            models(
                &MessageConfigs::project(&journal.snapshot()),
                agent,
                &before
            ),
            expected
        );

        history
            .replace_compacted_with_reason(
                vec![Message::user("summary".into()), reply("two")],
                &[before[5]],
                None,
            )
            .unwrap();
        history.append_turn_input(after, vec![Message::user("four".into())]);
        history.push(reply("four"));
        let compacted = ids(&journal, agent);
        let projected = MessageConfigs::project(&journal.snapshot());
        assert_eq!(
            models(&projected, agent, &compacted),
            [
                None,
                Some(FIRST_MODEL),
                Some(SECOND_MODEL),
                Some(SECOND_MODEL)
            ]
        );
        assert_eq!(
            model(&projected, agent, projected.live(agent)),
            Some(SECOND_MODEL)
        );
    }

    /// The messages a resend keeps stay with their turns, and the new answer
    /// shows the model of the turn that sent the request again.
    #[test]
    fn a_resent_request_keeps_its_turn_and_the_new_answer_has_its_own() {
        let journal = Arc::new(SessionJournal::default());
        let agent = AgentId::generate();
        let mut history = History::new(Vec::new()).with_journal(agent, Arc::clone(&journal));
        let [first, last, resend] = [(); 3].map(|_| TurnId::generate());
        commit(&journal, agent, 1, StateChange::Config(config(FIRST_MODEL)));
        history.set_policy_generation(1);
        commit(&journal, agent, 1, admitted(first));
        history.append_turn_input(first, vec![Message::user("one".into())]);
        history.push(reply("one"));
        commit(&journal, agent, 1, admitted(last));
        history.append_turn_input(last, vec![Message::user("two".into())]);
        let request_end = history.snapshot().ids[2];
        history.push(reply("two"));

        commit(
            &journal,
            agent,
            2,
            StateChange::Config(config(SECOND_MODEL)),
        );
        history.set_policy_generation(2);
        commit(&journal, agent, 2, admitted(resend));
        history.rewind_to(request_end);
        history.append_turn_input(resend, Vec::new());
        history.push(reply("two again"));
        history.push(reply("two again, continued"));
        assert_eq!(
            models(
                &MessageConfigs::project(&journal.snapshot()),
                agent,
                &ids(&journal, agent)
            ),
            [
                FIRST_MODEL,
                FIRST_MODEL,
                FIRST_MODEL,
                SECOND_MODEL,
                SECOND_MODEL
            ]
            .map(Some)
        );
    }

    /// Commits a rewind of {history} to its first {kept} messages.
    fn rewind(journal: &Arc<SessionJournal>, agent: AgentId, history: &mut History, kept: usize) {
        let mut snapshot = history.snapshot().clone();
        let target = kept.checked_sub(1).map(|index| snapshot.ids[index]);
        let note_id = MakimaId::generate();
        let event = SessionRecord::<Message, TokenUsage, ToolOutput>::Fork {
            agent,
            target,
            note_id,
            note: REWIND_NOTE.into(),
            conversation: ConversationState::fresh(None),
            input_draft: None,
            cleared_turns: Vec::new(),
        };
        snapshot.epoch = next_epoch();
        let messages = Arc::make_mut(&mut snapshot.messages);
        messages.truncate(kept);
        messages.push(Message::observation(REWIND_NOTE.into()));
        let ids = Arc::make_mut(&mut snapshot.ids);
        ids.truncate(kept);
        ids.push(note_id);
        let commit = JournalCommit {
            histories: [(agent, snapshot.clone())].into(),
            ..Default::default()
        };
        smol::block_on(journal.prepare(commit))
            .unwrap()
            .install_fork(agent, Arc::new(serde_json::to_value(&event).unwrap()))
            .unwrap();
        history.adopt_prepared_snapshot(snapshot);
    }

    /// Whichever two revisions a frontend looks at, moving from one to the
    /// other gives what projecting the later one gives. Only a turn anchored
    /// where a message already follows needs the full pass.
    #[test]
    fn projection_moved_between_any_revisions_matches_the_full_pass() {
        let journal = Arc::new(SessionJournal::default());
        let [agent, other] = [(); 2].map(|_| AgentId::generate());
        let [mut history, mut sibling] = [agent, other]
            .map(|agent| History::new(Vec::new()).with_journal(agent, Arc::clone(&journal)));
        let mut looks = vec![journal.snapshot()];
        let mut full_passes = Vec::new();
        let mut look = |step: &'static str, agent: AgentId| {
            let next = journal.snapshot();
            let expected = MessageConfigs::project(&next);
            for seen in &looks {
                let mut moved = MessageConfigs::project(seen);
                moved.update(JournalMark::from(seen), &next);
                assert_eq!(moved, expected, "{step}");
            }
            let seen = looks.last().unwrap();
            match MessageConfigs::project(seen).append(JournalMark::from(seen), &next) {
                Some(changed) => assert_eq!(changed, [agent].into(), "{step}"),
                None => full_passes.push(step),
            }
            looks.push(next);
        };
        let turn = |history: &mut History, agent: AgentId, generation: u64| {
            let turn = TurnId::generate();
            commit(&journal, agent, generation, admitted(turn));
            history.set_policy_generation(generation);
            history.append_turn_input(turn, vec![Message::user("prompt".into())]);
            history.push(reply("answer"));
        };

        for (agent, model) in [(agent, FIRST_MODEL), (other, SECOND_MODEL)] {
            commit(&journal, agent, 1, StateChange::Config(config(model)));
            look("config", agent);
        }
        turn(&mut history, agent, 1);
        look("first turn", agent);
        turn(&mut sibling, other, 1);
        look("turn of another agent", other);
        commit(
            &journal,
            agent,
            2,
            StateChange::Config(config(SECOND_MODEL)),
        );
        look("switched model", agent);
        turn(&mut history, agent, 2);
        look("turn after the switch", agent);
        history
            .replace_compacted_with_reason(
                vec![Message::user("summary".into()), reply("answer")],
                &[ids(&journal, agent)[3]],
                None,
            )
            .unwrap();
        look("compaction", agent);
        turn(&mut history, agent, 2);
        look("turn after the compaction", agent);
        rewind(&journal, agent, &mut history, 2);
        look("rewind", agent);
        turn(&mut history, agent, 2);
        look("turn after the rewind", agent);
        commit(&journal, agent, 3, StateChange::Config(config(FIRST_MODEL)));
        history.truncate(2);
        look("messages taken back", agent);
        turn(&mut history, agent, 3);
        look(ANCHORED_AGAIN, agent);
        history.push(reply("more"));
        look("ordinary save", agent);
        assert_eq!(full_passes, [ANCHORED_AGAIN]);
    }

    /// A resend that compacts first saves its answer in the record of the
    /// compaction, so nothing but that record follows the anchor. Sending the
    /// request again moves the anchor, which needs the full pass.
    #[test]
    fn projection_follows_a_resend_saved_with_its_compaction() {
        let journal = Arc::new(SessionJournal::default());
        let agent = AgentId::generate();
        let mut history = History::new(Vec::new()).with_journal(agent, Arc::clone(&journal));
        let resend = |history: &mut History, model: &str, generation: u64, text: &str| {
            let turn = TurnId::generate();
            commit(
                &journal,
                agent,
                generation,
                StateChange::Config(config(model)),
            );
            commit(&journal, agent, generation, admitted(turn));
            history.set_policy_generation(generation);
            history.append_turn_input(turn, Vec::new());
            history.push(reply(text));
        };
        let turn = TurnId::generate();
        commit(&journal, agent, 1, StateChange::Config(config(FIRST_MODEL)));
        commit(&journal, agent, 1, admitted(turn));
        history.set_policy_generation(1);
        history.append_turn_input(turn, vec![Message::user("one".into())]);
        let first_end = history.snapshot().ids[0];
        history.push(reply("one"));

        history.rewind_to(first_end);
        history
            .replace_compacted_with_reason(vec![Message::user("summary".into())], &[], None)
            .unwrap();
        let second_end = history.snapshot().ids[0];
        resend(&mut history, SECOND_MODEL, 2, "two");
        history.push(reply("two, continued"));
        let seen = journal.snapshot();
        assert_eq!(
            models(
                &MessageConfigs::project(&seen),
                agent,
                &ids(&journal, agent)
            ),
            [None, Some(SECOND_MODEL), Some(SECOND_MODEL)]
        );
        history.rewind_to(second_end);
        resend(&mut history, FIRST_MODEL, 3, "three");

        let next = journal.snapshot();
        let mut moved = MessageConfigs::project(&seen);
        moved.update(JournalMark::from(&seen), &next);
        assert_eq!(moved, MessageConfigs::project(&next));
        assert_eq!(
            models(&moved, agent, &ids(&journal, agent)),
            [None, Some(FIRST_MODEL)]
        );
    }

    /// A message can follow the note of a rewind before any turn does, and be
    /// taken back again. The next turn is then anchored behind the note, where
    /// a message without a turn was already read.
    #[test]
    fn turn_anchored_behind_a_followed_rewind_note_needs_the_full_pass() {
        let journal = Arc::new(SessionJournal::default());
        let agent = AgentId::generate();
        let mut history = History::new(vec![Message::user("one".into())])
            .with_journal(agent, Arc::clone(&journal));
        commit(&journal, agent, 1, StateChange::Config(config(FIRST_MODEL)));
        rewind(&journal, agent, &mut history, 0);
        history.push(reply("belongs to no turn"));
        let seen = journal.snapshot();
        let mut moved = MessageConfigs::project(&seen);

        history.truncate(1);
        history.set_policy_generation(1);
        history.append_turn_input(TurnId::generate(), vec![Message::user("two".into())]);
        let next = journal.snapshot();
        assert_eq!(moved.update(JournalMark::from(&seen), &next), None);
        assert_eq!(moved, MessageConfigs::project(&next));
    }

    /// A restart opens another journal over the same records, and a tab can
    /// fall back to an older projection.
    #[test]
    fn projection_of_another_journal_or_an_older_one_starts_over() {
        let mut session = StoredSession::new(ModelId::new("p", FIRST_MODEL), "/");
        let root = AgentId::generate();
        session.bind_root_id(root).unwrap();
        session.push_message(Message::user("one".into()));
        let journal = SessionJournal::from_session(&session).unwrap();
        let older = journal.snapshot();
        commit(&journal, root, 1, StateChange::Config(config(FIRST_MODEL)));
        let one_message_older = journal.snapshot();
        let mut history = one_message_older.histories[&root].clone();
        Arc::make_mut(&mut history.messages).push(reply("one"));
        Arc::make_mut(&mut history.ids).push(MakimaId::generate());
        journal
            .commit(JournalCommit {
                histories: [(root, history)].into(),
                ..Default::default()
            })
            .unwrap();
        let newer = journal.snapshot();
        assert_eq!(one_message_older.seq, newer.seq);
        let reopened = SessionJournal::from_session(&session).unwrap();
        commit(
            &reopened,
            root,
            1,
            StateChange::Config(config(SECOND_MODEL)),
        );
        for next in [older, one_message_older, reopened.snapshot()] {
            let mut moved = MessageConfigs::project(&newer);
            assert_eq!(moved.update(JournalMark::from(&newer), &next), None);
            assert_eq!(moved, MessageConfigs::project(&next));
        }
    }

    fn resumed(session: &StoredSession) -> MessageConfigs {
        MessageConfigs::project(&SessionJournal::from_session(session).unwrap().snapshot())
    }

    fn push_state(
        session: &mut StoredSession,
        agent: AgentId,
        generation: u64,
        change: StateChange,
    ) {
        session.push_state(StoredStateRecord {
            seq: session.next_state_seq(),
            agent: Some(agent),
            generation,
            change,
        });
    }

    /// The first turn ran past its config's generation, which a restart then
    /// gave to the second config. The second turn's input consumed a preamble,
    /// so no `Admitted` record names it.
    #[test]
    fn resumed_log_with_a_reused_generation_keeps_both_models() {
        const REUSED: u64 = 1;
        let mut session = StoredSession::new(ModelId::new("p", FIRST_MODEL), "/");
        let root = AgentId::generate();
        session.bind_root_id(root).unwrap();
        let [first, second] = [(); 2].map(|_| TurnId::generate());
        let preamble = MakimaId::generate();
        for (generation, change) in [
            (0, StateChange::Config(config(FIRST_MODEL))),
            (REUSED, admitted(first)),
            (REUSED, anchor(first, None)),
        ] {
            push_state(&mut session, root, generation, change);
        }
        session.push_message(Message::user("one".into()));
        session.push_message(reply("one"));
        let last = session.message_id(1);
        for change in [
            StateChange::Config(config(SECOND_MODEL)),
            StateChange::Preamble {
                id: preamble,
                message: "shell".into(),
            },
            StateChange::TurnInput {
                turn: second,
                input: Some(Value::Null),
                promoted: None,
                preambles: vec![preamble],
                after_message: None,
                policy_generation: None,
            },
            anchor(second, last),
        ] {
            push_state(&mut session, root, REUSED, change);
        }
        session.push_message(Message::user("two".into()));
        session.push_message(reply("two"));

        let projected = resumed(&session);
        let ids: Vec<_> = (0..4)
            .map(|index| session.message_id(index).unwrap())
            .collect();
        assert_eq!(
            models(&projected, root, &ids),
            [FIRST_MODEL, FIRST_MODEL, SECOND_MODEL, SECOND_MODEL].map(Some)
        );
        assert_eq!(
            model(&projected, root, projected.live(root)),
            Some(SECOND_MODEL)
        );
    }

    /// Messages after a rewind note belong to the turn anchored on it, and
    /// lose their config when the rewind cleared that turn's admission.
    #[test]
    fn resumed_rewind_note_and_cleared_turn_take_the_defaults() {
        let mut session = StoredSession::new(ModelId::new("p", FIRST_MODEL), "/");
        let root = AgentId::generate();
        session.bind_root_id(root).unwrap();
        let [first, second, cleared] = [(); 3].map(|_| TurnId::generate());
        push_state(
            &mut session,
            root,
            1,
            StateChange::Config(config(FIRST_MODEL)),
        );
        push_state(&mut session, root, 1, admitted(first));
        push_state(&mut session, root, 1, anchor(first, None));
        session.push_message(Message::user("one".into()));
        session.push_message(reply("one"));
        let kept = session.message_id(1);
        push_state(
            &mut session,
            root,
            2,
            StateChange::Config(config(SECOND_MODEL)),
        );
        push_state(&mut session, root, 2, admitted(second));
        push_state(&mut session, root, 2, anchor(second, kept));
        session.push_message(Message::user("two".into()));
        session.push_message(reply("two"));
        session.fork(kept, REWIND_NOTE.into()).unwrap();
        let note = session.message_id(2);
        push_state(&mut session, root, 2, anchor(cleared, note));
        session.push_message(Message::user("three".into()));
        session.push_message(reply("three"));

        let projected = resumed(&session);
        let ids: Vec<_> = (0..5)
            .map(|index| session.message_id(index).unwrap())
            .collect();
        assert_eq!(
            models(&projected, root, &ids),
            [Some(FIRST_MODEL), Some(FIRST_MODEL), None, None, None]
        );
    }

    /// A log written before anchors records every turn as starting on an
    /// empty history; its messages show the live labels.
    #[test]
    fn resumed_log_without_anchors_shows_live_labels() {
        let mut session = StoredSession::new(ModelId::new("p", FIRST_MODEL), "/");
        let root = AgentId::generate();
        session.bind_root_id(root).unwrap();
        for (generation, model) in [(1, FIRST_MODEL), (2, SECOND_MODEL)] {
            let turn = TurnId::generate();
            push_state(
                &mut session,
                root,
                generation,
                StateChange::Config(config(model)),
            );
            push_state(&mut session, root, generation, admitted(turn));
            push_state(&mut session, root, generation, anchor(turn, None));
            session.push_message(Message::user(model.into()));
            session.push_message(reply(model));
        }
        let projected = resumed(&session);
        let ids: Vec<_> = (0..4)
            .map(|index| session.message_id(index).unwrap())
            .collect();
        assert_eq!(models(&projected, root, &ids), [Some(SECOND_MODEL); 4]);
    }
}
