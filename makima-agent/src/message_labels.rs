//! The policy generation each history message ran under, so a message keeps
//! the label of the model that produced it after the agent switches models.
//!
//! A turn's history `TurnInput` anchors it after the last message before its
//! input; its `Admitted` record carries the generation; the agent's `Config`
//! records map the generation to a model. Walking the context log in order
//! assigns every message to the turn it followed, through compactions and
//! rewinds.

use std::collections::HashMap;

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
    Turn(TurnId),
    /// A compaction summary or a rewind note.
    NoTurn,
}

#[derive(Default)]
struct Walk {
    last: Option<MakimaId>,
    owner: Owner,
}

/// Where each message's labels come from: `generation` answers `None` for a
/// message that belongs to no surviving turn, which takes the default labels.
#[derive(Debug, Clone, Default)]
pub struct MessageGenerations {
    messages: HashMap<MakimaId, Option<u64>>,
    live: HashMap<AgentId, u64>,
    configs: HashMap<AgentId, Vec<(u64, StoredAgentConfig)>>,
}

impl MessageGenerations {
    pub fn project(snapshot: &SessionJournalSnapshot) -> Self {
        Self::from_records(snapshot.state.iter(), snapshot.context_events())
    }

    pub fn from_records<'a>(
        state: impl Iterator<Item = &'a StoredStateRecord>,
        events: &[Value],
    ) -> Self {
        let mut anchors = HashMap::new();
        let mut starts: HashMap<AgentId, Vec<TurnId>> = HashMap::new();
        let mut admitted = HashMap::new();
        let mut latest_turn = HashMap::new();
        let mut configs: HashMap<AgentId, Vec<(u64, StoredAgentConfig)>> = HashMap::new();
        for record in state {
            let Some(agent) = record.agent else { continue };
            match &record.change {
                StateChange::Admitted { turn, .. } => {
                    admitted.insert(*turn, record.generation);
                }
                StateChange::TurnInput {
                    turn,
                    input: None,
                    promoted: None,
                    preambles,
                    after_message,
                } if preambles.is_empty() => {
                    latest_turn.insert(agent, *turn);
                    match after_message {
                        Some(_) => {
                            anchors.insert((agent, *after_message), *turn);
                        }
                        None => starts.entry(agent).or_default().push(*turn),
                    }
                }
                StateChange::Config(config) => configs
                    .entry(agent)
                    .or_default()
                    .push((record.generation, config.clone())),
                _ => {}
            }
        }
        // A turn begins on an empty history once per agent; logs written
        // before anchors existed record every turn that way, so several such
        // records place nothing.
        for (agent, turns) in starts {
            if let [turn] = turns[..] {
                anchors.insert((agent, None), turn);
            }
        }
        let owners = walk(events, &anchors);
        let generation = |owner: Owner| match owner {
            Owner::Turn(turn) => Some(admitted.get(&turn).copied()),
            Owner::NoTurn => Some(None),
            Owner::Unanchored => None,
        };
        let live = configs
            .iter()
            .filter_map(|(agent, configs)| Some((*agent, configs.last()?.0)))
            .chain(
                latest_turn
                    .iter()
                    .filter_map(|(agent, turn)| Some((*agent, admitted.get(turn).copied()?))),
            )
            .collect();
        Self {
            messages: owners
                .into_iter()
                .filter_map(|(id, owner)| Some((id, generation(owner)?)))
                .collect(),
            live,
            configs,
        }
    }

    /// The generation whose labels {message} shows: its turn's, or the live
    /// one for a message written before turns recorded anchors.
    pub fn generation(&self, agent: AgentId, message: MakimaId) -> Option<u64> {
        self.messages
            .get(&message)
            .copied()
            .unwrap_or_else(|| self.live(agent))
    }

    /// The generation of the turn the agent ran last, which a reply still
    /// streaming belongs to; the agent's current one before any turn ran.
    pub fn live(&self, agent: AgentId) -> Option<u64> {
        self.live.get(&agent).copied()
    }

    /// The config in effect at {generation}: an unchanged config writes no
    /// record, so the latest one at or below it.
    pub fn config(&self, agent: AgentId, generation: u64) -> Option<&StoredAgentConfig> {
        self.configs
            .get(&agent)?
            .iter()
            .rev()
            .find(|(at, _)| *at <= generation)
            .map(|(_, config)| config)
    }
}

fn walk(
    events: &[Value],
    anchors: &HashMap<(AgentId, Option<MakimaId>), TurnId>,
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
                if let Some(turn) = anchors.get(&(agent, walk.last)) {
                    walk.owner = Owner::Turn(*turn);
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
                for id in &ids {
                    let owner = match retained.get(id) {
                        Some(origin) => owners.get(origin).copied().unwrap_or_default(),
                        // A message that a cut kept has its id and its turn.
                        None => owners.get(id).copied().unwrap_or(Owner::NoTurn),
                    };
                    owners.insert(*id, owner);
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

    use makima_domain::ModelId;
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

    fn generations(journal: &SessionJournal, agent: AgentId, ids: &[MakimaId]) -> Vec<Option<u64>> {
        let projected = MessageGenerations::project(&journal.snapshot());
        ids.iter()
            .map(|id| projected.generation(agent, *id))
            .collect()
    }

    /// A queued turn keeps the generation it was admitted under, steering
    /// joins the running turn, and a compaction summary belongs to no turn
    /// while a retained copy keeps its origin's.
    #[test]
    fn live_history_maps_each_message_to_its_turn_generation() {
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
        assert_eq!(
            generations(&journal, agent, &before),
            [1, 1, 1, 1, 1, 1, 2, 2].map(Some)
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
        assert_eq!(
            generations(&journal, agent, &compacted),
            [None, Some(1), Some(2), Some(2)]
        );
        let projected = MessageGenerations::project(&journal.snapshot());
        assert_eq!(projected.live(agent), Some(2));
        assert_eq!(
            projected.config(agent, 1).unwrap().model.id.as_ref(),
            FIRST_MODEL
        );
        assert_eq!(
            projected.config(agent, 3).unwrap().model.id.as_ref(),
            SECOND_MODEL
        );
    }

    /// The messages a resend keeps stay with their turns, and the new answer
    /// belongs to the turn that sent the request again.
    #[test]
    fn a_resent_request_keeps_its_turn_and_the_new_answer_has_its_own() {
        let journal = Arc::new(SessionJournal::default());
        let agent = AgentId::generate();
        let mut history = History::new(Vec::new()).with_journal(agent, Arc::clone(&journal));
        let [first, last, resend] = [(); 3].map(|_| TurnId::generate());
        for (generation, turn) in [(1, first), (2, last), (3, resend)] {
            commit(&journal, agent, generation, admitted(turn));
        }
        history.append_turn_input(first, vec![Message::user("one".into())]);
        history.push(reply("one"));
        history.append_turn_input(last, vec![Message::user("two".into())]);
        let request_end = history.snapshot().ids[2];
        history.push(reply("two"));

        history.rewind_to(request_end);
        history.append_turn_input(resend, Vec::new());
        history.push(reply("two again"));
        assert_eq!(
            generations(&journal, agent, &ids(&journal, agent)),
            [1, 1, 2, 3].map(Some)
        );
    }

    fn resumed(session: &StoredSession) -> MessageGenerations {
        MessageGenerations::project(&SessionJournal::from_session(session).unwrap().snapshot())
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

    /// Messages after a rewind note belong to the turn anchored on it, and
    /// lose their generation when the rewind cleared that turn's admission.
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
        let labels: Vec<_> = (0..5)
            .map(|index| projected.generation(root, session.message_id(index).unwrap()))
            .collect();
        assert_eq!(labels, [Some(1), Some(1), None, None, None]);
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
        assert!((0..4).all(
            |index| projected.generation(root, session.message_id(index).unwrap()) == Some(2)
        ));
    }
}
