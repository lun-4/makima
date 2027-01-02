//! The system prompt and tool list an agent sends on every request, kept as
//! they were first sent so the provider can reuse what it cached, and the
//! notes that tell the model what changed since.
//!
//! A prefix is recorded at the first request and at each rebuild point: a
//! compaction, a switch to another provider, `/reload-context`, and opening
//! the session (which starts without one). Between those, a prompt value
//! that changes (the date, the working directory, the mode, instructions,
//! prompt hints, the model of the same provider) reaches the model as one
//! system note with only what changed, each at its latest value. The values
//! a note gives are digests in the note itself, so what the model was told
//! is read from the history, and a rewind that drops a note drops what it
//! told.
//!
//! Tools that leave stay in the list and are refused when called. New ones
//! wait for a rebuild, except those that join live: the tools a plugin
//! attaches, and those of MCP, whose servers connect and whose deferred
//! tools `tool_search` loads while a session runs. They follow the
//! recorded tools.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use makima_domain::LockExt;
use makima_domain::id::MakimaId;
use makima_providers::{Message, ModelId, ObservationSource};
use makima_storage::session_state::{StoredForkTool, stable_digest};
use serde::Serialize;
use serde_json::Value;

use super::request_inputs::RequestInputs;
use crate::AgentMode;
use crate::agent::Instructions;
use crate::prompt::ResolvedSlots;
use crate::template::Vars;
use crate::tools::TOOL_NAME_FIELD;

pub const NOTE_PREFIX: &str = "[system] ";
pub const REQUEST_PREFIX_SOURCE: &str = "makima/request-prefix";
pub const TOOLS_CHANGED_NOTICE: &str =
    "tools changed since this conversation began, run /reload-context to give them to the model";
const FRAME_HEADER: &str = "These values changed since your system prompt was written. Each replaces what the system prompt says about it.";
pub const GONE_VALUE: &str = "(no longer set)";
const TOOLS_HEADER: &str = "Your tool list changed.";
const ADDED_TOOLS: &str = "Added";
const REMOVED_TOOLS: &str = "Removed";
const MODEL_KEY: &str = "model";
const MODE_KEY: &str = "mode";
const INSTRUCTION_KEY: &str = "instructions";
const SLOT_KEY: &str = "prompt hint";
const VAR_BRACES: [char; 2] = ['{', '}'];

/// The values a system prompt was built from, by a key that also names
/// them to the model.
#[derive(Clone, Default, PartialEq, Debug)]
pub struct PromptFrame(BTreeMap<String, String>);

impl PromptFrame {
    pub fn vars(mut self, vars: &Vars) -> Self {
        for (key, value) in vars.entries() {
            self.0
                .insert(key.trim_matches(VAR_BRACES).to_owned(), value.to_owned());
        }
        self
    }

    /// {prompt} is the mode's own section of the system prompt.
    pub fn mode(mut self, mode: &AgentMode, prompt: &str) -> Self {
        let key = mode.id().key().to_owned();
        let value = if prompt.is_empty() {
            key
        } else {
            format!("{key}\n{prompt}")
        };
        self.0.insert(MODE_KEY.into(), value);
        self
    }

    pub fn instructions(mut self, instructions: &Instructions) -> Self {
        for source in &instructions.sources {
            self.0.insert(
                format!("{INSTRUCTION_KEY} {}", source.path.display()),
                source.content.clone(),
            );
        }
        self
    }

    pub fn slots(mut self, slots: &ResolvedSlots) -> Self {
        for source in slots.sources() {
            if let Some(content) = &source.content {
                self.0.insert(
                    format!(
                        "{SLOT_KEY} {}.{} ({} {})",
                        source.plugin, source.name, source.template, source.slot
                    ),
                    content.clone(),
                );
            }
        }
        self
    }

    pub(crate) fn with_model(&self, model: &ModelId) -> Self {
        let mut frame = self.clone();
        frame.0.insert(MODEL_KEY.into(), model.to_string());
        frame
    }

    fn digests(&self) -> BTreeMap<String, String> {
        self.0
            .iter()
            .map(|(key, value)| (key.clone(), digest(value.as_bytes())))
            .collect()
    }
}

/// What a turn's system prompt holds, and what those values are now. They
/// differ where a root agent keeps the instructions and hints it recorded
/// until `/reload-context`.
#[derive(Clone, Default)]
pub struct PromptFrames {
    pub system: PromptFrame,
    pub current: PromptFrame,
}

/// A recorded system prompt and tool list. `schemas` leaves out the tools a
/// plugin attaches, which come and go with their activation. Tools that
/// [join live](super::request_inputs::RequestTool::joins_live) and are not
/// recorded follow the recorded ones.
pub struct RequestPrefix {
    id: String,
    pub(crate) system: String,
    pub(crate) schemas: Value,
    tools: BTreeSet<String>,
    frame: BTreeMap<String, String>,
    provider: Arc<str>,
    /// Where the history's last replacement ended; another one is a
    /// compaction since.
    covered: Option<MakimaId>,
    /// The tools that left and the new ones that wait for a rebuild, as the
    /// user was last told of them.
    told: Mutex<Option<ToolChange>>,
}

#[derive(PartialEq)]
struct ToolChange {
    retired: BTreeSet<String>,
    waiting: BTreeSet<String>,
}

#[derive(Serialize)]
struct RecordedPrefix<'a> {
    system: &'a str,
    tools: Vec<StoredForkTool>,
    frame: &'a BTreeMap<String, String>,
}

impl RequestPrefix {
    pub(crate) fn new(
        inputs: &RequestInputs,
        frame: &PromptFrame,
        covered: Option<MakimaId>,
    ) -> Self {
        let schemas = base_schemas(inputs);
        Self {
            id: MakimaId::generate().to_string(),
            system: inputs.system.clone(),
            tools: tool_names(&schemas),
            schemas,
            frame: frame.digests(),
            provider: Arc::clone(&inputs.model.id.provider),
            covered,
            told: Mutex::new(None),
        }
    }

    /// Whether requests under {fresh} still send this prefix: another
    /// provider is a rebuild point.
    pub(crate) fn holds_for(&self, fresh: &RequestInputs) -> bool {
        self.provider == fresh.model.id.provider
    }

    /// Whether no compaction replaced the history since, which now ends its
    /// last replacement at {covered}.
    pub(crate) fn covers(&self, covered: Option<MakimaId>) -> bool {
        self.covered == covered
    }

    /// {fresh} with this prefix's system prompt and tools, and after them
    /// the tools of {fresh} that join live and are not recorded. Each
    /// schema is pinned to the binding its name has now, so a tool that is
    /// gone has none.
    pub(crate) fn inputs(&self, fresh: RequestInputs) -> RequestInputs {
        let mut schemas = self.schemas.clone();
        if let (Some(fresh_schemas), Some(list)) =
            (fresh.schemas.as_array(), schemas.as_array_mut())
        {
            list.extend(
                fresh_schemas
                    .iter()
                    .zip(&fresh.tools)
                    .filter(|(schema, tool)| {
                        tool.joins_live() && !self.tools.contains(schema_name(schema))
                    })
                    .map(|(schema, _)| schema.clone()),
            );
        }
        let mut inputs = RequestInputs::new(
            self.system.clone(),
            schemas,
            fresh.bindings,
            fresh.attachments,
            fresh.local_tools,
            fresh.mcp,
            fresh.provider,
            fresh.model,
            fresh.options,
        );
        inputs.attachment_owner = fresh.attachment_owner;
        inputs
    }

    /// The tools this prefix names that {fresh} no longer offers.
    pub(crate) fn retired(&self, fresh: &RequestInputs) -> BTreeSet<String> {
        let offered = tool_names(&fresh.schemas);
        self.tools.difference(&offered).cloned().collect()
    }

    /// Whether the tools of {fresh} differ from this prefix's in a way the
    /// user was not told of yet: tools that left, or new ones that only a
    /// rebuild brings.
    pub(crate) fn untold_tool_change(&self, fresh: &RequestInputs) -> bool {
        let waiting = fresh
            .schemas
            .as_array()
            .into_iter()
            .flatten()
            .zip(&fresh.tools)
            .filter(|(schema, tool)| {
                !tool.joins_live() && !self.tools.contains(schema_name(schema))
            })
            .map(|(schema, _)| schema_name(schema).to_owned())
            .collect();
        let change = ToolChange {
            retired: self.retired(fresh),
            waiting,
        };
        let mut told = self.told.lock_unpoisoned();
        if change.retired.is_empty() && change.waiting.is_empty() {
            *told = None;
            return false;
        }
        if told.as_ref() == Some(&change) {
            return false;
        }
        *told = Some(change);
        true
    }

    /// The note with each value of {current} that {history} and this prefix
    /// do not hold yet.
    pub(crate) fn note(&self, history: &[Message], current: &PromptFrame) -> Option<Message> {
        let mut known = self.frame.clone();
        for message in history {
            if let Some(ObservationSource::Frame { prefix, values }) = &message.observation_source
                && *prefix == self.id
            {
                for (key, value) in values {
                    if value.is_empty() {
                        known.remove(key);
                    } else {
                        known.insert(key.clone(), value.clone());
                    }
                }
            }
        }
        let mut values = BTreeMap::new();
        let mut text = format!("{NOTE_PREFIX}{FRAME_HEADER}");
        for (key, value) in &current.0 {
            let digest = digest(value.as_bytes());
            if known.get(key) != Some(&digest) {
                text.push_str(&section(key, value));
                values.insert(key.clone(), digest);
            }
        }
        for key in known.keys().filter(|key| !current.0.contains_key(*key)) {
            text.push_str(&section(key, GONE_VALUE));
            values.insert(key.clone(), String::new());
        }
        (!values.is_empty()).then(|| Message::system_note(text, Some((self.id.clone(), values))))
    }

    /// The note that tells the model how this prefix's tools differ from
    /// those of the {previous} one.
    pub(crate) fn tool_note(&self, previous: &Self) -> Option<Message> {
        let added: Vec<_> = self.tools.difference(&previous.tools).cloned().collect();
        let removed: Vec<_> = previous.tools.difference(&self.tools).cloned().collect();
        if added.is_empty() && removed.is_empty() {
            return None;
        }
        let mut text = format!("{NOTE_PREFIX}{TOOLS_HEADER}");
        for (label, names) in [(ADDED_TOOLS, added), (REMOVED_TOOLS, removed)] {
            if !names.is_empty() {
                text.push_str(&format!("\n{label}: {}", names.join(", ")));
            }
        }
        Some(Message::system_note(text, None))
    }

    /// What the journal keeps of this prefix, recorded from {inputs}.
    pub(crate) fn record(&self, inputs: &RequestInputs) -> Option<String> {
        let tools = inputs
            .stored_tools()
            .into_iter()
            .filter(|tool| self.tools.contains(&tool.descriptor.name))
            .collect();
        serde_json::to_string(&RecordedPrefix {
            system: &self.system,
            tools,
            frame: &self.frame,
        })
        .ok()
    }
}

/// Holds the prefix of one agent across its turns. An agent opened from a
/// saved session starts with none.
#[derive(Clone, Default)]
pub struct PrefixSlot(Arc<Mutex<Held>>);

#[derive(Default)]
struct Held {
    prefix: Option<Arc<RequestPrefix>>,
    /// The next request records a new prefix, and the model hears how its
    /// tools differ from this one's.
    stale: bool,
}

impl PrefixSlot {
    /// The prefix requests send, until a rebuild.
    pub(crate) fn get(&self) -> Option<Arc<RequestPrefix>> {
        let held = self.0.lock_unpoisoned();
        held.prefix.clone().filter(|_| !held.stale)
    }

    /// The last prefix recorded, stale or not.
    pub(crate) fn last(&self) -> Option<Arc<RequestPrefix>> {
        self.0.lock_unpoisoned().prefix.clone()
    }

    pub(crate) fn set(&self, prefix: Arc<RequestPrefix>) {
        *self.0.lock_unpoisoned() = Held {
            prefix: Some(prefix),
            stale: false,
        };
    }

    /// The next request records a new prefix.
    pub fn rebuild(&self) {
        self.0.lock_unpoisoned().stale = true;
    }
}

fn section(key: &str, value: &str) -> String {
    if value.contains('\n') {
        format!("\n\n{key}:\n{value}")
    } else {
        format!("\n\n{key}: {value}")
    }
}

fn schema_name(schema: &Value) -> &str {
    schema[TOOL_NAME_FIELD].as_str().unwrap_or_default()
}

fn base_schemas(inputs: &RequestInputs) -> Value {
    let Some(schemas) = inputs.schemas.as_array() else {
        return inputs.schemas.clone();
    };
    Value::Array(
        schemas
            .iter()
            .filter(|schema| {
                inputs
                    .attachments
                    .as_ref()
                    .is_none_or(|attached| !attached.contains_key(schema_name(schema)))
            })
            .cloned()
            .collect(),
    )
}

fn tool_names(schemas: &Value) -> BTreeSet<String> {
    schemas
        .as_array()
        .into_iter()
        .flatten()
        .map(|schema| schema_name(schema).to_owned())
        .collect()
}

pub(crate) fn digest(bytes: &[u8]) -> String {
    format!("{:016x}", stable_digest(bytes))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent::test_support::{MockProvider, dyn_provider};
    use makima_providers::{Model, ModelSettings};

    const MODEL: &str = "anthropic/claude-sonnet-4-20250514";
    const DATE_VAR: &str = "{date}";
    const CWD_VAR: &str = "{cwd}";
    const DATE: &str = "date";
    const CWD: &str = "cwd";
    const FIRST_DATE: &str = "2027-01-01";
    const SECOND_DATE: &str = "2027-01-02";
    const THIRD_DATE: &str = "2027-01-03";
    const PROJECT: &str = "/project";
    const KEPT_TOOL: &str = "read";
    const DROPPED_TOOL: &str = "write";
    const NEW_TOOL: &str = "grep";

    fn frame(date: &str) -> PromptFrame {
        PromptFrame::default().vars(&Vars::new().set(DATE_VAR, date).set(CWD_VAR, PROJECT))
    }

    fn inputs(tools: &[&str]) -> RequestInputs {
        let schemas = tools
            .iter()
            .map(|name| serde_json::json!({ TOOL_NAME_FIELD: name }))
            .collect();
        RequestInputs::new(
            String::new(),
            Value::Array(schemas),
            Arc::default(),
            None,
            Arc::default(),
            None,
            dyn_provider(&MockProvider::new(Vec::new())),
            Arc::new(Model::from_id(ModelId::parse(MODEL).unwrap())),
            ModelSettings::default(),
        )
    }

    fn prefix(frame: &PromptFrame, tools: &[&str]) -> RequestPrefix {
        RequestPrefix::new(&inputs(tools), frame, None)
    }

    fn told(note: &Message) -> Vec<&str> {
        match &note.observation_source {
            Some(ObservationSource::Frame { values, .. }) => {
                values.keys().map(String::as_str).collect()
            }
            _ => Vec::new(),
        }
    }

    /// Each note gives only what changed since the prefix and the notes
    /// before it, at its latest value, and a value told is not told again.
    #[test]
    fn note_gives_each_changed_value_once_at_its_latest() {
        let prefix = prefix(&frame(FIRST_DATE), &[]);
        assert!(prefix.note(&[], &frame(FIRST_DATE)).is_none());
        let first = prefix.note(&[], &frame(SECOND_DATE)).unwrap();
        assert!(first.is_system_note());
        assert_eq!(told(&first), [DATE]);
        assert!(first.first_text_content().unwrap().contains(SECOND_DATE));
        assert!(!first.first_text_content().unwrap().contains(PROJECT));
        let history = vec![first];
        assert!(prefix.note(&history, &frame(SECOND_DATE)).is_none());
        let latest = prefix.note(&history, &frame(THIRD_DATE)).unwrap();
        assert_eq!(told(&latest), [DATE]);
        assert!(latest.first_text_content().unwrap().contains(THIRD_DATE));
    }

    /// What a note told is read from the history, so a note that a rewind
    /// dropped, or that amends another prefix, told nothing.
    #[test]
    fn only_notes_in_the_history_for_this_prefix_count() {
        let prefix = prefix(&frame(FIRST_DATE), &[]);
        let other = self::prefix(&frame(FIRST_DATE), &[]);
        let foreign = other.note(&[], &frame(SECOND_DATE)).unwrap();
        assert_eq!(
            told(&prefix.note(&[foreign], &frame(SECOND_DATE)).unwrap()),
            [DATE]
        );
        assert_eq!(
            told(&prefix.note(&[], &frame(SECOND_DATE)).unwrap()),
            [DATE]
        );
    }

    #[test]
    fn a_value_that_is_gone_is_told_gone_once() {
        let prefix = prefix(&frame(FIRST_DATE), &[]);
        let without_cwd = PromptFrame::default().vars(&Vars::new().set(DATE_VAR, FIRST_DATE));
        let note = prefix.note(&[], &without_cwd).unwrap();
        assert_eq!(told(&note), [CWD]);
        assert!(note.first_text_content().unwrap().contains(GONE_VALUE));
        assert!(prefix.note(&[note], &without_cwd).is_none());
    }

    #[test]
    fn tool_note_names_added_and_removed_tools() {
        let before = prefix(&PromptFrame::default(), &[KEPT_TOOL, DROPPED_TOOL]);
        let after = prefix(&PromptFrame::default(), &[KEPT_TOOL, NEW_TOOL]);
        let text = after
            .tool_note(&before)
            .unwrap()
            .first_text_content()
            .unwrap()
            .to_owned();
        assert!(text.starts_with(NOTE_PREFIX));
        assert!(text.contains(&format!("{ADDED_TOOLS}: {NEW_TOOL}")));
        assert!(text.contains(&format!("{REMOVED_TOOLS}: {DROPPED_TOOL}")));
        assert!(after.tool_note(&after).is_none());
    }

    /// A tool list that differs is reported once for each new difference,
    /// and again after it went back to the prefix's.
    #[test]
    fn a_tool_change_is_told_once_per_new_list() {
        let prefix = prefix(&PromptFrame::default(), &[KEPT_TOOL, DROPPED_TOOL]);
        let changed = inputs(&[KEPT_TOOL]);
        assert!(prefix.untold_tool_change(&changed));
        assert!(!prefix.untold_tool_change(&changed));
        assert_eq!(
            prefix.retired(&changed),
            BTreeSet::from([DROPPED_TOOL.to_owned()])
        );
        assert!(!prefix.untold_tool_change(&inputs(&[KEPT_TOOL, DROPPED_TOOL])));
        assert!(prefix.untold_tool_change(&changed));
    }
}
