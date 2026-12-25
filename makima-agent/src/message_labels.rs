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

use std::collections::HashMap;

use makima_domain::id::{AgentId, MakimaId};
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

#[derive(Default)]
struct Walk {
    last: Option<MakimaId>,
    owner: Owner,
}

/// The journal sequence of a `Config` record, which identifies it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ConfigSeq(u64);

#[derive(Debug, Clone)]
pub struct RecordedConfig {
    pub seq: ConfigSeq,
    pub generation: u64,
    pub config: StoredAgentConfig,
}

/// Where each message's labels come from: `message` answers `None` for a
/// message that belongs to no surviving turn, which takes the default labels.
#[derive(Debug, Clone, Default)]
pub struct MessageConfigs {
    messages: HashMap<MakimaId, Option<ConfigSeq>>,
    live: HashMap<AgentId, ConfigSeq>,
    configs: HashMap<AgentId, Vec<RecordedConfig>>,
}

impl MessageConfigs {
    pub fn project(snapshot: &SessionJournalSnapshot) -> Self {
        Self::from_records(snapshot.state.iter(), snapshot.context_events())
    }

    pub fn from_records<'a>(
        state: impl Iterator<Item = &'a StoredStateRecord>,
        events: &[Value],
    ) -> Self {
        let mut anchors = HashMap::new();
        let mut starts: HashMap<AgentId, Vec<Option<ConfigSeq>>> = HashMap::new();
        let mut admitted = HashMap::new();
        let mut latest_turn = HashMap::new();
        let mut configs: HashMap<AgentId, Vec<RecordedConfig>> = HashMap::new();
        for record in state {
            let Some(agent) = record.agent else { continue };
            let recorded = configs.get(&agent).map_or(&[][..], Vec::as_slice);
            if let Some(turn) = record.change.admitted_turn() {
                admitted.insert(turn, recorded.last().map(|config| config.seq));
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
                        None => admitted.get(turn).and_then(|config| {
                            config.or(recorded.first().map(|config| config.seq))
                        }),
                    };
                    latest_turn.insert(agent, config);
                    match after_message {
                        Some(_) => {
                            anchors.insert((agent, *after_message), config);
                        }
                        None => starts.entry(agent).or_default().push(config),
                    }
                }
                StateChange::Config(config) => {
                    configs.entry(agent).or_default().push(RecordedConfig {
                        seq: ConfigSeq(record.seq),
                        generation: record.generation,
                        config: config.clone(),
                    })
                }
                _ => {}
            }
        }
        // A turn begins on an empty history once per agent; logs written
        // before anchors existed record every turn that way, so several such
        // records place nothing.
        for (agent, configs) in starts {
            if let [config] = configs[..] {
                anchors.insert((agent, None), config);
            }
        }
        let owners = walk(events, &anchors);
        let config = |owner: Owner| match owner {
            Owner::Turn(config) => Some(config),
            Owner::NoTurn => Some(None),
            Owner::Unanchored => None,
        };
        let live = configs
            .iter()
            .filter_map(|(agent, configs)| Some((*agent, configs.last()?.seq)))
            .chain(
                latest_turn
                    .iter()
                    .filter_map(|(agent, config)| Some((*agent, (*config)?))),
            )
            .collect();
        Self {
            messages: owners
                .into_iter()
                .filter_map(|(id, owner)| Some((id, config(owner)?)))
                .collect(),
            live,
            configs,
        }
    }

    /// The config whose labels {message} shows: its turn's, or the live one
    /// for a message written before turns recorded anchors.
    pub fn message(&self, agent: AgentId, message: MakimaId) -> Option<ConfigSeq> {
        self.messages
            .get(&message)
            .copied()
            .unwrap_or_else(|| self.live(agent))
    }

    /// The config of the turn the agent ran last, which a reply still
    /// streaming belongs to; the agent's current one before any turn ran.
    pub fn live(&self, agent: AgentId) -> Option<ConfigSeq> {
        self.live.get(&agent).copied()
    }

    pub fn config(&self, agent: AgentId, seq: ConfigSeq) -> Option<&RecordedConfig> {
        self.configs
            .get(&agent)?
            .iter()
            .find(|config| config.seq == seq)
    }
}

fn walk(
    events: &[Value],
    anchors: &HashMap<(AgentId, Option<MakimaId>), Option<ConfigSeq>>,
) -> HashMap<MakimaId, Owner> {
    let mut owners = HashMap::new();
    let mut walks: HashMap<AgentId, Walk> = HashMap::new();
    for event in events {
        let Ok(agent) = AgentId::deserialize(&event["agent"]) else {
            continue;
        };
        let walk = walks.entry(agent).or_default();
        match event["t"].as_str() {
            Some(MSG_EVENT) => {
                let Ok(id) = MakimaId::deserialize(&event["id"]) else {
                    continue;
                };
                if let Some(config) = anchors.get(&(agent, walk.last)) {
                    walk.owner = Owner::Turn(*config);
                }
                owners.insert(id, walk.owner);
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
                    let owner = match owners.get(origin) {
                        Some(owner) => *owner,
                        None if retained.contains_key(id) => Owner::default(),
                        None => match anchors.get(&(agent, previous)) {
                            Some(config) if previous.is_some() => {
                                walk.owner = Owner::Turn(*config);
                                walk.owner
                            }
                            _ => Owner::NoTurn,
                        },
                    };
                    owners.insert(*id, owner);
                    previous = Some(*id);
                }
                if let Some(last) = ids.last() {
                    walk.last = Some(*last);
                }
            }
            Some(FORK_EVENT) => {
                if let Ok(note) = MakimaId::deserialize(&event["note_id"]) {
                    owners.insert(note, Owner::NoTurn);
                    walk.last = Some(note);
                    walk.owner = Owner::NoTurn;
                }
            }
            _ => {}
        }
    }
    owners
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use makima_domain::{ModelId, id::TurnId};
    use makima_providers::{ContentBlock, Message, Role, TokenUsage};
    use makima_storage::session_state::{StoredModeSnapshot, StoredTurnOrigin};
    use makima_storage::sessions::Session;

    use super::*;
    use crate::ToolOutput;
    use crate::agent::History;
    use crate::journal::{JournalChange, JournalCommit, SessionJournal};

    type StoredSession = Session<Message, TokenUsage, ToolOutput>;

    const FIRST_MODEL: &str = "first-model";
    const SECOND_MODEL: &str = "second-model";
    const REWIND_NOTE: &str = "rewound";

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
