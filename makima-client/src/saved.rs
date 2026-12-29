//! What a session has saved that no [`Journal`] keeps, since it is not on screen: messages as the model gets
//! them, outputs as tools gave them, records of agents, their setups, drafts. It is for a holder that draws
//! from those itself and gives them to plugins, and only [keeps them](crate::Session::keeping_all) for one.
//! JSON stays as the worker wrote it, and its shape is that of the crates that wrote it.
//!
//! [`Journal`]: super::journal::Journal

use std::collections::{BTreeMap, BTreeSet};

use makima_json::{FromJson, RawRef, Read, Reader, from_str, record, tagged};

use crate::{
    out::Out,
    transcript::Transcript,
    values::Raw,
    wire::{AgentRecord, Maybe},
};

/// Of `makima_storage::sessions::DEFAULT_TITLE`.
const NO_TITLE: &str = "New session";
const NO_CALLS: &[String] = &[];

/// What the user typed in the chat of an agent and did not send.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Draft {
    text: String,
    pictures: Vec<Raw>,
}

impl Draft {
    #[must_use]
    pub fn text(&self) -> &str {
        &self.text
    }

    /// As the client wrote them that has them from the user.
    #[must_use]
    pub fn pictures(&self) -> &[Raw] {
        &self.pictures
    }

    fn is_empty(&self) -> bool {
        self.text.is_empty() && self.pictures.is_empty()
    }
}

/// A call, in the shapes of `makima_storage::calls::CallOp`.
#[derive(Clone, Debug, Default)]
pub struct SavedCall {
    /// Absent in the journals of old makimas.
    pub start: Option<Raw>,
    /// Absent while it runs.
    pub end: Option<Raw>,
    /// Only an old makima wrote it by itself.
    pub output: Option<Raw>,
    by: Option<String>,
    made: Vec<String>,
}

#[derive(Clone, Default)]
struct Turns {
    /// Let in, and not over.
    waiting: BTreeSet<String>,
    /// In their order, each with how much of the context was full then, if it ran.
    ended: Vec<(String, Option<u32>)>,
}

#[derive(Clone, Default)]
pub struct Saved {
    /// Goes up with every record.
    version: u64,
    /// The same, for those that tell how an agent stands.
    state_version: u64,
    title: Option<String>,
    transcript: Transcript,
    cwd: String,
    updated_at: u64,
    /// Whose draft was written last. One without an agent takes its place.
    shared: Option<String>,
    /// By agent, or for the main one.
    drafts: BTreeMap<Option<String>, Draft>,
    calls: BTreeMap<String, SavedCall>,
    /// In the order they began. Each is a `StoredAgentRecord`.
    agents: Vec<(String, Raw)>,
    root: Option<String>,
    /// The newest of each agent, as a `StateChange`.
    configs: BTreeMap<String, Raw>,
    /// Of plugins, by the agent that they belong to and their key.
    plugins: BTreeMap<(Option<String>, String), Raw>,
    /// Of each agent.
    turns: BTreeMap<String, Turns>,
    /// That of the main agent before any turn that is known.
    context_size: u32,
    /// What commands of the user said and no agent got yet.
    preambles: BTreeSet<String>,
    /// There is something else than messages that no user could simply enter again.
    has_more: bool,
    /// All of them, until there is something to lose.
    records: Vec<Raw>,
    /// There was something to lose, also if it is gone now. Later records alone make no session.
    was_begun: bool,
    is_unread: bool,
}

impl Saved {
    /// For the same journal from its beginning.
    pub(crate) fn anew(&self) -> Self {
        Self {
            version: self.version + 1,
            state_version: self.state_version + 1,
            ..Self::default()
        }
    }

    #[must_use]
    pub fn version(&self) -> u64 {
        self.version
    }

    #[must_use]
    pub fn state_version(&self) -> u64 {
        self.state_version
    }

    /// The main agent, if a record names it.
    #[must_use]
    pub fn root(&self) -> Option<&str> {
        self.root.as_deref()
    }

    /// Absent until the session has one of its own.
    #[must_use]
    pub fn title(&self) -> Option<&str> {
        self.title.as_deref()
    }

    /// How much of the context was full after the last turn of an agent, in tokens.
    #[must_use]
    pub fn context_size(&self, agent: &str) -> u32 {
        let is_main = self.root().is_none_or(|root| root == agent);
        let before = if is_main { self.context_size } else { 0 };
        let ended = self.turns.get(agent).map(|turns| &turns.ended);
        let mut ran = ended.into_iter().flatten().rev();
        ran.find_map(|(_, size)| *size).unwrap_or(before)
    }

    #[must_use]
    pub fn last_turn(&self, agent: &str) -> Option<&str> {
        let Turns { waiting, ended } = self.turns.get(agent)?;
        let turns = waiting.iter().chain(ended.iter().map(|(turn, _)| turn));
        turns.max().map(String::as_str)
    }

    /// By agent, where the main one has none.
    #[must_use]
    pub fn draft(&self, agent: Option<&str>) -> Option<&Draft> {
        self.drafts.get(&agent.map(str::to_owned))
    }

    /// Of the main agent, or of the session until that has a setup.
    #[must_use]
    pub fn cwd(&self) -> &str {
        &self.cwd
    }

    /// When it was written as a whole, in seconds. Nobody says when a record was.
    #[must_use]
    pub fn updated_at(&self) -> u64 {
        self.updated_at
    }

    #[must_use]
    pub fn transcript(&self) -> &Transcript {
        &self.transcript
    }

    #[must_use]
    pub fn call(&self, id: &str) -> Option<&SavedCall> {
        self.calls.get(id)
    }

    pub fn calls(&self) -> impl Iterator<Item = &str> {
        self.calls.keys().map(String::as_str)
    }

    /// The calls that this one made, in their order.
    pub fn made_by<'a>(&'a self, id: &str) -> impl Iterator<Item = &'a str> + use<'a> {
        let made = self.calls.get(id).map_or(NO_CALLS, |call| &call.made);
        made.iter().map(String::as_str)
    }

    /// The newest record of each agent, in the order they began.
    pub fn agents(&self) -> impl Iterator<Item = &Raw> {
        self.agents.iter().map(|(_, record)| record)
    }

    #[must_use]
    pub fn agent(&self, id: &str) -> Option<&Raw> {
        let mut agents = self.agents.iter();
        agents.find_map(|(it, record)| (it == id).then_some(record))
    }

    /// The setups of the agents.
    pub fn configs(&self) -> impl Iterator<Item = (&str, &Raw)> {
        self.configs
            .iter()
            .map(|(id, config)| (id.as_str(), config))
    }

    /// What the plugins keep of the session as a whole under this key, as a `StateChange`.
    #[must_use]
    pub fn plugin(&self, key: &str) -> Option<&Raw> {
        self.plugins.get(&(None, key.to_owned()))
    }

    /// Whether anything is in it that its user could not simply enter again. Drafts and settings are not.
    /// `plans` is the key that the plans have, which are settings too.
    #[must_use]
    pub fn has_content(&self, plans: &str) -> bool {
        self.transcript.has_messages()
            || self.has_more
            || !self.preambles.is_empty()
            || self.turns.values().any(|turns| !turns.waiting.is_empty())
            || self.plugins.keys().any(|(_, key)| key != plans)
    }

    /// Everything that was read, unless something was said since.
    #[must_use]
    pub fn records(&self) -> &[Raw] {
        &self.records
    }

    /// Whether there was a record that nobody could read.
    #[must_use]
    pub fn is_unread(&self) -> bool {
        self.is_unread
    }

    /// A record, in the order of the journal.
    pub fn read(&mut self, out: &mut Out, record: Raw) {
        self.version += 1;
        if !self.transcript.read(out, record.text()) {
            self.has_gap();
        }
        self.take(&record);
        self.was_begun |= self.has_more || self.transcript.has_messages();
        match self.was_begun {
            true => self.records = Vec::new(),
            false => self.records.push(record),
        }
    }

    /// There was one that nobody could read.
    pub(crate) fn has_gap(&mut self) {
        self.is_unread = true;
    }

    /// The name of the chat of an agent.
    fn chat(&self, agent: Option<String>) -> Option<String> {
        agent.filter(|agent| self.root.as_ref() != Some(agent))
    }

    fn write(&mut self, chat: Option<String>, change: impl FnOnce(&mut Draft)) {
        let draft = self.drafts.entry(chat.clone()).or_default();
        change(draft);
        if draft.is_empty() {
            self.drafts.remove(&chat);
        }
    }

    fn take(&mut self, record: &Raw) {
        let Ok(record) = from_str(record.text()) else {
            return self.has_gap();
        };
        match record {
            Kept::Group { records } => {
                self.is_unread |= records.is_empty();
                records.iter().for_each(|record| self.take(record));
            }
            Kept::Header { cwd, parent } => {
                self.cwd = cwd;
                self.has_more |= parent.is_some();
            }
            Kept::Meta {
                title,
                parent,
                updated_at,
                context_size,
                draft,
                pictures,
                drafts,
                all_pictures,
            } => {
                self.title = title.filter(|title| title != NO_TITLE);
                self.has_more |= parent.is_some();
                self.updated_at = updated_at;
                self.context_size = context_size;
                self.shared = None;
                self.drafts.clear();
                self.write(None, |it| {
                    it.text = draft.unwrap_or_default();
                    it.pictures = pictures;
                });
                for (agent, text) in drafts {
                    self.write(Some(agent), |it| it.text = text);
                }
                for (agent, pictures) in all_pictures {
                    self.write(Some(agent), |it| it.pictures = pictures);
                }
            }
            Kept::Title { title } => self.title = Some(title),
            Kept::Agent { agent } => self.meets(agent),
            Kept::Input { state } | Kept::State { state } => self.stands(state),
            Kept::Post {} => self.has_more = true,
            Kept::Fork {
                agent,
                draft,
                cleared,
            } => {
                if let Some(turns) = self.turns.get_mut(&agent) {
                    turns.waiting.retain(|turn| !cleared.contains(turn));
                    turns.ended.retain(|(turn, _)| !cleared.contains(turn));
                }
                if let Some(text) = draft {
                    let chat = self.chat(Some(agent));
                    self.shared = chat.clone().filter(|_| !text.is_empty());
                    self.write(chat, |it| {
                        it.text = text;
                        it.pictures = Vec::new();
                    });
                }
            }
            Kept::Draft {
                agent,
                text,
                pictures,
                keeps_pictures,
            } => {
                let pictures = (!keeps_pictures).then_some(pictures);
                self.types(agent, text, pictures);
            }
            Kept::Call { id, op } => self.called(id, op),
            Kept::Out { id, output } => {
                let call = SavedCall {
                    output: Some(output),
                    ..SavedCall::default()
                };
                self.calls.insert(id, call);
            }
            Kept::Message {} | Kept::Compaction {} | Kept::History {} | Kept::Usage {} => {}
            Kept::Unknown => self.has_gap(),
        }
    }

    fn meets(&mut self, agent: WithRaw<AgentRecord>) {
        self.state_version += 1;
        let WithRaw { it, raw } = agent;
        match it.parent {
            Some(_) => self.has_more = true,
            None => self.root = Some(it.id.clone()),
        }
        let mut agents = self.agents.iter_mut();
        match agents.find(|(id, _)| *id == it.id) {
            Some((_, record)) => *record = raw,
            None => self.agents.push((it.id, raw)),
        }
        self.follow_folder();
    }

    /// Without `pictures`, those stay that are there.
    fn types(&mut self, agent: Option<String>, text: Option<String>, pictures: Option<Vec<Raw>>) {
        // An old makima had one draft for all chats.
        let chat = match agent {
            Some(agent) => self.chat(Some(agent)),
            None => self.shared.clone(),
        };
        self.shared = chat.clone().filter(|_| text.is_some());
        self.write(chat, |it| {
            it.text = text.unwrap_or_default();
            if let Some(pictures) = pictures {
                it.pictures = pictures;
            }
        });
    }

    fn called(&mut self, id: String, op: WithRaw<KeptOp>) {
        let WithRaw { it, raw } = op;
        match it {
            KeptOp::Opened { parent } => {
                // It runs again.
                self.forget_call(&id);
                // One that names itself would be below itself without end.
                let parent = parent.filter(|parent| *parent != id);
                if let Some(parent) = &parent {
                    let by = self.calls.entry(parent.clone()).or_default();
                    by.made.push(id.clone());
                }
                let call = self.calls.entry(id).or_default();
                (call.start, call.by) = (Some(raw), parent);
            }
            KeptOp::Ended {} => {
                if let Some(call) = self.calls.get_mut(&id) {
                    call.end = Some(raw);
                }
            }
            KeptOp::Unknown => self.has_gap(),
        }
    }

    fn forget_call(&mut self, id: &str) {
        let by = self.calls.get(id).and_then(|call| call.by.clone());
        if let Some(by) = by.and_then(|by| self.calls.get_mut(&by)) {
            by.made.retain(|made| made != id);
        }
        let mut gone = vec![id.to_owned()];
        while let Some(id) = gone.pop() {
            let call = self.calls.remove(&id);
            gone.extend(call.into_iter().flat_map(|call| call.made));
        }
    }

    fn stands(&mut self, state: StateOf) {
        self.state_version += 1;
        let StateOf { agent, change } = state;
        let Maybe(Some(WithRaw { it, raw })) = change else {
            return self.has_gap();
        };
        match it {
            KeptChange::Config {} => {
                if let Some(agent) = agent {
                    self.configs.insert(agent, raw);
                    self.follow_folder();
                }
            }
            KeptChange::Plugin { key, value } => {
                let key = (agent, key);
                match value {
                    Some(_) => self.plugins.insert(key, raw),
                    None => self.plugins.remove(&key),
                };
            }
            KeptChange::Admitted { turn } => self.lets_in(agent, turn),
            KeptChange::Preamble { id } => {
                self.preambles.insert(id);
            }
            KeptChange::TurnInput {
                turn,
                input,
                preambles,
            } => {
                for id in &preambles {
                    self.preambles.remove(id);
                }
                if input.is_some() && !preambles.is_empty() {
                    self.lets_in(agent, turn);
                }
            }
            KeptChange::Turn { result } => {
                if let Some(agent) = agent {
                    let size = result.ran().then_some(result.outcome.context_size);
                    let turn = result.outcome.turn_id;
                    let turns = self.turns.entry(agent).or_default();
                    turns.waiting.remove(&turn);
                    turns.ended.push((turn, size));
                }
            }
            KeptChange::Hold {}
            | KeptChange::Joined {}
            | KeptChange::Rules {}
            | KeptChange::Context {}
            | KeptChange::Delivery {}
            | KeptChange::Compaction {}
            | KeptChange::CompactQueued {}
            | KeptChange::CompactSettled {}
            | KeptChange::Job {} => {}
            KeptChange::Unknown => self.has_gap(),
        }
    }

    fn lets_in(&mut self, agent: Option<String>, turn: String) {
        if let Some(agent) = agent {
            let turns = self.turns.entry(agent).or_default();
            if turns.ended.iter().all(|(ended, _)| *ended != turn) {
                turns.waiting.insert(turn);
            }
        }
    }

    fn follow_folder(&mut self) {
        let config = self.root.as_ref().and_then(|root| self.configs.get(root));
        let folder = config.and_then(|config| from_str(config.text()).ok());
        if let Some(Folder { cwd }) = folder {
            self.cwd = cwd;
        }
    }
}

tagged! {
    /// Of `makima_storage::sessions::SessionRecord`, all that there are.
    enum Kept by "t" {
        "header" => Header { cwd: String, parent: Option<Raw> },
        "group" => Group { records: Vec<Raw> },
        "agent" => Agent { agent = "d": WithRaw<AgentRecord> },
        "msg" => Message {},
        "input" => Input { state = "d": StateOf },
        "compaction" => Compaction {},
        "fork" => Fork {
            agent: String,
            draft = "input_draft": Option<String>,
            cleared = "cleared_turns": Vec<String> = default,
        },
        "history" => History {},
        "post" => Post {},
        "state" => State { state = "d": StateOf },
        "out" => Out { id: String, output = "d": Raw },
        "call" => Call { id: String, op = "d": WithRaw<KeptOp> },
        "draft" => Draft {
            agent: Option<String>,
            text: Option<String>,
            pictures = "images": Vec<Raw> = default,
            keeps_pictures = "keeps_images": bool = default,
        },
        "title" => Title { title: String },
        "usage" => Usage {},
        "meta" => Meta {
            title: Option<String>,
            parent: Option<Raw>,
            updated_at: u64 = default,
            context_size: u32 = default,
            draft = "input_draft": Option<String>,
            pictures = "draft_images": Vec<Raw> = default,
            drafts = "child_drafts": BTreeMap<String, String> = default,
            all_pictures = "child_draft_images": BTreeMap<String, Vec<Raw>> = default,
        },
    }
}

record! {
    /// Of `makima_protocol::subscribe::JournalEvent`, for who wants the record as it is.
    pub(crate) struct RawEntry {
        pub(crate) record: Raw,
    }
}

/// Something with the JSON that it was read from.
struct WithRaw<T> {
    it: T,
    raw: Raw,
}

impl<'json, T: FromJson<'json>> FromJson<'json> for WithRaw<T> {
    fn read(reader: &mut Reader<'json>) -> Read<Self> {
        let raw = RawRef::<'json>::read(reader)?;
        let it = from_str(raw.text())?;
        Ok(Self {
            it,
            raw: raw.into(),
        })
    }
}

record! {
    struct StateOf {
        agent: Option<String>,
        change: Maybe<WithRaw<KeptChange>>,
    }
}

tagged! {
    /// Of `makima_storage::calls::CallOp`.
    enum KeptOp by "op" {
        "opened" => Opened { parent: Option<String> },
        "ended" => Ended {},
    }
}

tagged! {
    /// Of `makima_storage::session_state::StateChange`, all that there are.
    enum KeptChange by "kind" {
        "input_hold" => Hold {},
        "preamble" => Preamble { id: String },
        "admitted" => Admitted { turn: String },
        "turn_input" => TurnInput {
            turn: String,
            input: Option<Raw>,
            preambles: Vec<String> = default,
        },
        "joined_input" => Joined {},
        "config" => Config {},
        "rules" => Rules {},
        "context" => Context {},
        "plugin" => Plugin { key: String, value: Option<Raw> },
        "turn" => Turn { result: Ended },
        "delivery" => Delivery {},
        "compaction" => Compaction {},
        "compact_queued" => CompactQueued {},
        "compact_settled" => CompactSettled {},
        "background_call" => Job {},
    }
}

record! {
    /// Of `makima_storage::session_state::StoredTurnResult`.
    struct Ended {
        outcome: EndedAs,
        duration = "duration_ms": u64 = default,
    }
}

record! {
    /// Of `makima_storage::session_state::StoredTurnOutcome`.
    struct EndedAs {
        turn_id: String,
        context_size: u32 = default,
        status: Option<String>,
        reason: Option<String>,
    }
}

impl Ended {
    /// As `makima_storage::session_state::turn_ran`.
    fn ran(&self) -> bool {
        const CANCELLED: &str = "cancelled";
        const INTERRUPTED: &str = "interrupted";
        let EndedAs { status, reason, .. } = &self.outcome;
        let was_cancelled = status.as_deref() == Some(CANCELLED);
        self.duration > 0 || !was_cancelled || reason.as_deref() == Some(INTERRUPTED)
    }
}

record! {
    /// Of `makima_storage::session_state::StoredAgentConfig`.
    struct Folder {
        cwd: String,
    }
}

#[cfg(test)]
mod tests {
    use makima_agent::ToolOutput;
    use makima_providers::{Message, TokenUsage};
    use makima_storage::plans::PLAN_STATE_KEY;
    use makima_storage::session_state::StateChange;
    use makima_storage::sessions::SessionRecord;
    use serde_json::{Value, json};
    use test_case::test_case;

    use super::*;

    const ROOT: &str = "root";
    const CHILD: &str = "child";
    const NO_KIND: &str = "?";

    fn read(records: &[Value]) -> Saved {
        let mut saved = Saved::default();
        for record in records {
            let record = serde_json::from_value(record.clone()).unwrap();
            saved.read(&mut Out::default(), record);
        }
        saved
    }

    fn agent(id: &str, parent: Option<&str>) -> Value {
        json!({ "t": "agent", "seq": 1, "d": { "id": id, "parent": parent, "label": null } })
    }

    fn draft(agent: Option<&str>, text: &str, pictures: &[u32]) -> Value {
        json!({ "t": "draft", "agent": agent, "text": text, "images": pictures })
    }

    fn state(agent: &str, change: &Value) -> Value {
        json!({ "t": "state", "d": { "agent": agent, "change": change } })
    }

    fn typed(saved: &Saved, agent: Option<&str>) -> Option<(String, usize)> {
        let draft = saved.draft(agent)?;
        Some((draft.text().to_owned(), draft.pictures().len()))
    }

    /// The names that serde lists when it meets another one.
    fn kinds(error: &serde_json::Error) -> Vec<String> {
        let error = error.to_string();
        let (_, expected) = error.split_once("expected one of ").unwrap();
        let names = expected.split('`').skip(1).step_by(2);
        names.map(str::to_owned).collect()
    }

    /// Whoever adds one would otherwise have users told that something could not be read.
    #[test]
    fn every_kind_that_makima_writes_is_known() {
        type Record = SessionRecord<Message, TokenUsage, ToolOutput>;
        let record = serde_json::from_value::<Record>(json!({ "t": NO_KIND }));
        for kind in kinds(&record.err().unwrap()) {
            let read = from_str::<Kept>(&json!({ "t": kind }).to_string());
            assert!(!matches!(read, Ok(Kept::Unknown)), "{kind}");
        }
        let change = serde_json::from_value::<StateChange>(json!({ "kind": NO_KIND }));
        for kind in kinds(&change.unwrap_err()) {
            let read = from_str::<KeptChange>(&json!({ "kind": kind }).to_string());
            assert!(!matches!(read, Ok(KeptChange::Unknown)), "{kind}");
        }
    }

    #[test]
    fn a_draft_keeps_its_pictures_while_only_the_text_changes() {
        let mut kept = draft(Some(CHILD), "more", &[]);
        kept["keeps_images"] = true.into();
        let records = [
            agent(ROOT, None),
            draft(Some(ROOT), "main", &[]),
            draft(Some(CHILD), "some", &[1, 2]),
            kept,
        ];
        let saved = read(&records);
        assert_eq!(typed(&saved, None), Some(("main".to_owned(), 0)));
        assert_eq!(typed(&saved, Some(CHILD)), Some(("more".to_owned(), 2)));
        let taken = [&records[..], &[draft(Some(CHILD), "", &[])]].concat();
        assert_eq!(typed(&read(&taken), Some(CHILD)), None);
    }

    /// An old makima had one draft for all chats, and names no agent.
    #[test]
    fn a_draft_without_an_agent_is_that_of_the_chat_that_had_one_last() {
        let records = [
            agent(ROOT, None),
            draft(Some(CHILD), "child", &[]),
            draft(None, "typed there too", &[]),
        ];
        let saved = read(&records);
        assert_eq!(typed(&saved, None), None);
        let expected = ("typed there too".to_owned(), 0);
        assert_eq!(typed(&saved, Some(CHILD)), Some(expected));
    }

    #[test_case(&json!({ "input_draft": "main", "child_drafts": { CHILD: "text" }, "child_draft_images": { CHILD: [1] } }) ; "in_a_copy")]
    fn drafts_are_there(meta: &Value) {
        let mut record = json!({ "t": "meta", "title": NO_TITLE, "token_usage": {} });
        let fields = meta.as_object().unwrap().clone();
        record.as_object_mut().unwrap().extend(fields);
        let saved = read(&[record]);
        assert_eq!(saved.title(), None);
        assert_eq!(typed(&saved, None), Some(("main".to_owned(), 0)));
        assert_eq!(typed(&saved, Some(CHILD)), Some(("text".to_owned(), 1)));
    }

    #[test_case(&draft(None, "typed", &[]), false ; "a_draft")]
    #[test_case(&state(ROOT, &json!({ "kind": "plugin", "key": PLAN_STATE_KEY, "value": {} })), false ; "a_plan")]
    #[test_case(&state(ROOT, &json!({ "kind": "plugin", "key": "other", "value": {} })), true ; "what_a_plugin_keeps")]
    #[test_case(&state(ROOT, &json!({ "kind": "admitted", "turn": "t" })), true ; "a_prompt_that_waits")]
    #[test_case(&agent(CHILD, Some(ROOT)), true ; "a_subagent")]
    #[test_case(&json!({ "t": "msg", "id": "m", "agent": ROOT, "d": {} }), true ; "a_message")]
    #[test_case(&json!({ "t": "post", "d": { "after_message": null, "post": { "text": "" } } }), true ; "a_post")]
    fn a_session_has_content_that_nobody_can_enter_again(record: &Value, has_content: bool) {
        let records = [agent(ROOT, None), record.clone()];
        let saved = read(&records);
        assert!(!saved.is_unread());
        assert_eq!(saved.has_content(PLAN_STATE_KEY), has_content);
    }

    /// A stop took it back before it began.
    #[test]
    fn a_prompt_that_no_agent_got_leaves_nothing() {
        let outcome = json!({ "turn_id": "t", "status": "cancelled", "reason": "user" });
        let ended = json!({ "kind": "turn", "turn": "t", "result": { "outcome": outcome } });
        let saved = read(&[
            state(ROOT, &json!({ "kind": "admitted", "turn": "t" })),
            state(ROOT, &ended),
        ]);
        assert!(!saved.has_content(PLAN_STATE_KEY));
        assert_eq!(
            saved.records().len(),
            2,
            "and it can be opened again by them"
        );
    }

    /// The rest of the records would open as another session.
    #[test]
    fn a_session_that_was_emptied_is_not_opened_again_by_a_part_of_its_records() {
        let message = json!({ "t": "msg", "id": "m", "agent": ROOT, "d": {} });
        let emptied = json!({ "t": "compaction", "agent": ROOT, "ids": [], "messages": [] });
        let saved = read(&[
            agent(ROOT, None),
            message,
            emptied,
            draft(None, "typed", &[]),
        ]);
        assert!(!saved.has_content(PLAN_STATE_KEY));
        assert!(saved.records().is_empty());
    }

    /// Whoever draws it goes on to the calls below.
    #[test]
    fn a_call_that_names_itself_as_its_parent_is_not_below_itself() {
        let opened = json!({ "op": "opened", "parent": "own", "tool": "bash" });
        let saved = read(&[json!({ "t": "call", "id": "own", "d": opened })]);
        assert!(saved.call("own").is_some());
        assert_eq!(saved.made_by("own").count(), 0);
    }

    #[test]
    fn a_call_that_runs_again_has_nothing_of_its_first_run() {
        let opened = |id: &str, parent: Option<&str>| json!({ "t": "call", "id": id, "d": { "op": "opened", "parent": parent, "tool": "" } });
        let ended = json!({ "t": "call", "id": "outer", "d": { "op": "ended" } });
        let records = [opened("outer", None), opened("inner", Some("outer")), ended];
        let saved = read(&records);
        assert_eq!(saved.made_by("outer").collect::<Vec<_>>(), ["inner"]);
        assert!(saved.call("outer").unwrap().end.is_some());

        let again = [&records[..], &[opened("outer", None)]].concat();
        let saved = read(&again);
        assert_eq!(saved.made_by("outer").count(), 0);
        assert!(saved.call("outer").unwrap().end.is_none());
        assert!(saved.call("inner").is_none());
    }
}
