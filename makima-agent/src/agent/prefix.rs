//! The system prompt and tool list an agent sends on every request, kept as
//! they were first sent so the provider can reuse what it cached, and the
//! notes that tell the model what changed since.
//!
//! A prefix is recorded at the first request and at each rebuild point: a
//! compaction, a switch to another provider, `/reload-context`, and opening
//! the session (which starts without one). Between those, a prompt value
//! that changes (the date, the working directory, the mode, instructions,
//! the prompt template and its slots, the model of the same provider)
//! reaches the model as one system note with only what changed, each at its
//! latest value. The values a note gives are digests in the note itself, so
//! what the model was told is read from the history, and a rewind that
//! drops a note drops what it told.
//!
//! Tools that leave stay in the list and are refused when called. New ones
//! wait for a rebuild, except those that join live: the tools a plugin
//! attaches, and those of MCP, whose servers connect and whose deferred
//! tools `tool_search` loads while a session runs. They follow the
//! recorded tools. The list is recorded before a mode leaves tools out,
//! and a call to one of those is refused until the mode changes.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use makima_domain::LockExt;
use makima_domain::id::MakimaId;
use makima_providers::{Message, ModelId, ObservationSource};
use makima_storage::session_state::{StoredForkTool, stable_digest};
use serde::Serialize;
use serde_json::Value;

use super::request_inputs::{RequestInputs, mode_lists};
use crate::AgentMode;
use crate::agent::Instructions;
use crate::mcp::TOOL_SEARCH_TOOL_NAME;
use crate::prompt::{ResolvedSlots, render_slot};
use crate::template::Vars;
use crate::tools::{TOOL_NAME_FIELD, ToolFilter, TurnToolRoute};

pub const NOTE_PREFIX: &str = "[system] ";
pub const REQUEST_PREFIX_SOURCE: &str = "makima/request-prefix";
pub const TOOLS_CHANGED_NOTICE: &str =
    "tools changed since this conversation began, run /reload-context to give them to the model";
pub const GONE_VALUE: &str = "(no longer set)";
pub const RETIRED_TOOL_REFUSAL: &str = "This tool was removed from this session after your tool list was written. It stays in the list until the context is reloaded, but it no longer runs.";
pub const OUTSIDE_MODE_REFUSAL: &str = "This tool is not available in the current mode.";
pub const AWAY_TOOL_REFUSAL: &str =
    "This tool is not available right now: what provides it is not connected.";
const TOOLS_HEADER: &str = "Your tool list changed.";
const ADDED_TOOLS: &str = "Added";
const REMOVED_TOOLS: &str = "Removed";
const CHANGED_TOOLS: &str = "Changed";
const MODEL_KEY: &str = "model";
const MODE_KEY: &str = "mode";
const INSTRUCTION_KEY: &str = "instructions";
const TEMPLATE_KEY: &str = "prompt template";
const SLOT_KEY: &str = "prompt slot";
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

    /// The text of {template} and each of its slots as an assembled prompt
    /// holds it. A slot that holds nothing is not set.
    pub fn template(mut self, slots: &ResolvedSlots, template: &str, vars: &Vars) -> Self {
        let Some(entry) = slots.template(template) else {
            return self;
        };
        self.0.insert(
            format!("{TEMPLATE_KEY} {template}"),
            entry.template.text.clone(),
        );
        for slot in &entry.template.slots {
            let content = render_slot(slots, template, slot, vars);
            if !content.is_empty() {
                self.0.insert(format!("{SLOT_KEY} {}", slot.name), content);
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

/// Why a tool that the recorded list names does not run.
#[derive(Clone, PartialEq, Debug)]
pub enum Withheld {
    /// It left the session.
    Retired,
    /// It joined live, as MCP tools do, and its server is gone for now.
    Away,
    /// The current mode leaves it out.
    OutsideMode,
}

pub type WithheldTools = BTreeMap<String, Withheld>;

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
    /// The digest of each recorded tool's schema, by its name.
    tools: BTreeMap<String, String>,
    /// The recorded tools that joined live, whose source can come back.
    live: BTreeSet<String>,
    frame: BTreeMap<String, String>,
    provider: Arc<str>,
    /// The id of the history's first message. A compaction gives every
    /// message a new one, and a rewind keeps it.
    origin: Option<MakimaId>,
    /// The tools that left, the new ones that wait for a rebuild and those
    /// whose schema changed, as the user was last told of them.
    told: Mutex<Option<ToolChange>>,
}

#[derive(PartialEq)]
struct ToolChange {
    retired: BTreeSet<String>,
    waiting: BTreeSet<String>,
    changed: BTreeSet<String>,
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
        origin: Option<MakimaId>,
    ) -> Self {
        let schemas = base_schemas(inputs);
        let live = inputs
            .schemas
            .as_array()
            .into_iter()
            .flatten()
            .zip(&inputs.tools)
            .filter(|(_, tool)| tool.joins_live())
            .map(|(schema, _)| schema_name(schema).to_owned())
            .collect();
        Self {
            id: MakimaId::generate().to_string(),
            system: inputs.system.clone(),
            tools: tool_digests(&schemas),
            live,
            schemas,
            frame: frame.digests(),
            provider: Arc::clone(&inputs.model.id.provider),
            origin,
            told: Mutex::new(None),
        }
    }

    /// Whether requests under {fresh} still send this prefix: another
    /// provider is a rebuild point.
    pub(crate) fn holds_for(&self, fresh: &RequestInputs) -> bool {
        self.provider == fresh.model.id.provider
    }

    /// Whether no compaction replaced the history since, whose first
    /// message is now {origin}.
    pub(crate) fn holds_history(&self, origin: Option<MakimaId>) -> bool {
        self.origin == origin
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
                        tool.joins_live() && !self.tools.contains_key(schema_name(schema))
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

    /// The tools this prefix names that do not run, each with why: those
    /// that {mode_tools} leave out are outside the mode, and of the others
    /// those that {fresh}, which no mode filtered, no longer offers left.
    /// A tool that joined live runs while its binding resolves and {filter}
    /// lets it through, though {fresh} may not list it: an MCP tool that
    /// is deferred now, or `tool_search` once nothing is left to load.
    pub(crate) fn withheld(
        &self,
        fresh: &RequestInputs,
        mode_tools: Option<&[String]>,
        filter: &ToolFilter,
    ) -> WithheldTools {
        let offered = tool_digests(&fresh.schemas);
        self.tools
            .keys()
            .filter_map(|name| {
                let why = if mode_tools.is_some_and(|allowed| !mode_lists(allowed, name)) {
                    Withheld::OutsideMode
                } else if offered.contains_key(name) {
                    return None;
                } else if self.live.contains(name) {
                    if live_binding_runs(fresh, name, filter) {
                        return None;
                    }
                    Withheld::Away
                } else {
                    Withheld::Retired
                };
                Some((name.clone(), why))
            })
            .collect()
    }

    /// Whether the tools of {fresh}, which no mode filtered, differ from
    /// this prefix's in a way the user was not told of yet: tools that
    /// left, new ones that only a rebuild brings, or recorded ones whose
    /// schema changed. Tools the mode leaves out come back with the mode,
    /// so they are no change, and neither is `tool_search`, whose schema
    /// lists the tools still deferred and so changes with each load.
    pub(crate) fn untold_tool_change(
        &self,
        fresh: &RequestInputs,
        mode_tools: Option<&[String]>,
        filter: &ToolFilter,
    ) -> bool {
        let offered = tool_digests(&fresh.schemas);
        let waiting = fresh
            .schemas
            .as_array()
            .into_iter()
            .flatten()
            .zip(&fresh.tools)
            .filter(|(schema, tool)| {
                !tool.joins_live() && !self.tools.contains_key(schema_name(schema))
            })
            .map(|(schema, _)| schema_name(schema).to_owned())
            .collect();
        let change = ToolChange {
            retired: self
                .withheld(fresh, mode_tools, filter)
                .into_iter()
                .filter(|(_, why)| *why != Withheld::OutsideMode)
                .map(|(name, _)| name)
                .collect(),
            waiting,
            changed: self
                .tools
                .iter()
                .filter(|(name, digest)| {
                    offered.get(*name).is_some_and(|now| now != *digest)
                        && !matches!(fresh.bindings.get(name), Some(TurnToolRoute::ToolSearch))
                })
                .map(|(name, _)| name.clone())
                .collect(),
        };
        let mut told = self.told.lock_unpoisoned();
        if change.retired.is_empty() && change.waiting.is_empty() && change.changed.is_empty() {
            *told = None;
            return false;
        }
        if told.as_ref() == Some(&change) {
            return false;
        }
        *told = Some(change);
        true
    }

    /// The note with each value of {current} that differs from what the
    /// model read last: this prefix's frame, and after it every note in
    /// {history}, those given under an earlier prefix too. {header}, a
    /// plugin's text, says how to read it.
    pub(crate) fn note(
        &self,
        history: &[Message],
        current: &PromptFrame,
        header: Option<&str>,
    ) -> Option<Message> {
        let mut known = self.frame.clone();
        for message in history {
            if let Some(ObservationSource::Frame { values, .. }) = &message.observation_source {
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
        let mut sections = String::new();
        for (key, value) in &current.0 {
            let digest = digest(value.as_bytes());
            if known.get(key) != Some(&digest) {
                sections.push_str(&section(key, value));
                values.insert(key.clone(), digest);
            }
        }
        for key in known.keys().filter(|key| !current.0.contains_key(*key)) {
            sections.push_str(&section(key, GONE_VALUE));
            values.insert(key.clone(), String::new());
        }
        if values.is_empty() {
            return None;
        }
        let text = match header {
            Some(header) => format!("{NOTE_PREFIX}{header}{sections}"),
            None => format!("{NOTE_PREFIX}{}", sections.trim_start_matches('\n')),
        };
        Some(Message::system_note(text, Some((self.id.clone(), values))))
    }

    /// The note that tells the model how this prefix's tools differ from
    /// those of the {previous} one.
    pub(crate) fn tool_note(&self, previous: &Self) -> Option<Message> {
        let only_in = |these: &Self, those: &Self| -> Vec<String> {
            these
                .tools
                .keys()
                .filter(|name| !those.tools.contains_key(*name))
                .cloned()
                .collect()
        };
        let added = only_in(self, previous);
        let removed = only_in(previous, self);
        let changed: Vec<_> = self
            .tools
            .iter()
            .filter(|(name, digest)| previous.tools.get(*name).is_some_and(|was| was != *digest))
            .map(|(name, _)| name.clone())
            .collect();
        if added.is_empty() && removed.is_empty() && changed.is_empty() {
            return None;
        }
        let mut text = format!("{NOTE_PREFIX}{TOOLS_HEADER}");
        for (label, names) in [
            (ADDED_TOOLS, added),
            (REMOVED_TOOLS, removed),
            (CHANGED_TOOLS, changed),
        ] {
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
            .filter(|tool| self.tools.contains_key(&tool.descriptor.name))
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

/// Whether the tool {name}, which joined live, still runs under {fresh}
/// and {filter}.
fn live_binding_runs(fresh: &RequestInputs, name: &str, filter: &ToolFilter) -> bool {
    match fresh.bindings.get(name) {
        Some(TurnToolRoute::Mcp(binding)) => filter.matches_mcp(binding.qualified_name()),
        Some(TurnToolRoute::ToolSearch) => filter.matches_mcp(TOOL_SEARCH_TOOL_NAME),
        _ => false,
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

fn tool_digests(schemas: &Value) -> BTreeMap<String, String> {
    schemas
        .as_array()
        .into_iter()
        .flatten()
        .map(|schema| {
            (
                schema_name(schema).to_owned(),
                digest(schema.to_string().as_bytes()),
            )
        })
        .collect()
}

pub(crate) fn digest(bytes: &[u8]) -> String {
    format!("{:016x}", stable_digest(bytes))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent::test_support::{MockProvider, dyn_provider};
    use crate::prompt::test_support::{
        TEST_PLUGIN, TEST_TEMPLATE, test_template, with_test_template,
    };
    use crate::prompt::{PromptTemplate, SlotEntry, TemplateEntry};
    use makima_providers::{Model, ModelSettings};
    use test_case::test_case;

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
    const MCP_WIRE_TOOL: &str = "srv__probe";
    const MCP_DOTTED_TOOL: &str = "srv.probe";
    const PLAN_PATH: &str = "/project/plan.md";
    const PLAN_PROMPT: &str = "plan before you build";
    const RESEARCH_TEMPLATE: &str = "research";
    const SINGLE_SLOT: &str = "tone";
    const MANY_SLOT: &str = "tool_usage";
    const OTHER_SLOT: &str = "conventions";
    const SHARED_NAME: &str = "shared";
    const OWN_NAME: &str = "own";
    const SHADOWED_NAME: &str = "shadowed";
    const SHARED_HINT: &str = "a hint both templates take";
    const RESEARCH_HINT: &str = "a hint only research takes";
    const SHADOWED_HINT: &str = "a single hint that loses";
    const WINNING_HINT: &str = "a single hint that wins";
    const EDITED_TAIL: &str = "a line the template gained";

    fn frame(date: &str) -> PromptFrame {
        PromptFrame::default().vars(&Vars::new().set(DATE_VAR, date).set(CWD_VAR, PROJECT))
    }

    fn inputs(tools: &[&str]) -> RequestInputs {
        inputs_of(
            tools
                .iter()
                .map(|name| serde_json::json!({ TOOL_NAME_FIELD: name }))
                .collect(),
        )
    }

    fn inputs_of(schemas: Vec<Value>) -> RequestInputs {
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
        assert!(prefix.note(&[], &frame(FIRST_DATE), None).is_none());
        let first = prefix.note(&[], &frame(SECOND_DATE), None).unwrap();
        assert!(first.is_system_note());
        assert_eq!(told(&first), [DATE]);
        assert!(first.first_text_content().unwrap().contains(SECOND_DATE));
        assert!(!first.first_text_content().unwrap().contains(PROJECT));
        let history = vec![first];
        assert!(prefix.note(&history, &frame(SECOND_DATE), None).is_none());
        let latest = prefix.note(&history, &frame(THIRD_DATE), None).unwrap();
        assert_eq!(told(&latest), [DATE]);
        assert!(latest.first_text_content().unwrap().contains(THIRD_DATE));
    }

    /// What a note told is read from the history: a note that a rewind
    /// dropped told nothing, and one given under an earlier prefix still
    /// stands after the system prompt, so it counts.
    #[test]
    fn every_note_in_the_history_counts() {
        let prefix = prefix(&frame(FIRST_DATE), &[]);
        let earlier = self::prefix(&frame(FIRST_DATE), &[]);
        let before_rebuild = earlier.note(&[], &frame(SECOND_DATE), None).unwrap();
        assert!(
            prefix
                .note(&[before_rebuild], &frame(SECOND_DATE), None)
                .is_none()
        );
        assert_eq!(
            told(&prefix.note(&[], &frame(SECOND_DATE), None).unwrap()),
            [DATE]
        );
    }

    /// A session noted plan mode, went back to build and was rebuilt in
    /// build: the new system prompt says build, but the plan note after it
    /// is what the model read last, so build is told again.
    #[test]
    fn a_rebuild_restates_what_an_older_note_overrides() {
        let build = frame(FIRST_DATE).mode(&AgentMode::Build, "");
        let plan = frame(FIRST_DATE).mode(&AgentMode::Plan(PLAN_PATH.into()), PLAN_PROMPT);
        let planned = prefix(&build, &[]).note(&[], &plan, None).unwrap();
        assert_eq!(told(&planned), [MODE_KEY]);
        let rebuilt = prefix(&build, &[]);
        let restated = rebuilt.note(&[planned], &build, None).unwrap();
        assert_eq!(told(&restated), [MODE_KEY]);
        assert!(!restated.first_text_content().unwrap().contains(PLAN_PROMPT));
    }

    fn two_templates() -> ResolvedSlots {
        let mut slots = with_test_template();
        slots.add_template(
            Arc::from(RESEARCH_TEMPLATE),
            TemplateEntry {
                plugin: Arc::from(TEST_PLUGIN),
                template: Arc::new(test_template()),
            },
            false,
        );
        slots
    }

    fn hint(slots: &mut ResolvedSlots, template: &str, slot: &str, name: &str, content: &str) {
        slots.insert(
            template,
            slot,
            SlotEntry {
                plugin: Arc::from(TEST_PLUGIN),
                name: Arc::from(name),
                content: content.into(),
            },
        );
    }

    fn template_frame(slots: &ResolvedSlots) -> PromptFrame {
        PromptFrame::default().template(slots, TEST_TEMPLATE, &Vars::new())
    }

    /// The frame holds the agent's own template as assembly renders it: a
    /// hint of two templates once, a hint of another template not at all,
    /// and of a single slot only the contribution that wins.
    #[test]
    fn the_frame_holds_what_the_agents_own_template_renders() {
        let mut slots = two_templates();
        for template in [TEST_TEMPLATE, RESEARCH_TEMPLATE] {
            hint(&mut slots, template, MANY_SLOT, SHARED_NAME, SHARED_HINT);
        }
        hint(
            &mut slots,
            RESEARCH_TEMPLATE,
            OTHER_SLOT,
            OWN_NAME,
            RESEARCH_HINT,
        );
        hint(
            &mut slots,
            TEST_TEMPLATE,
            SINGLE_SLOT,
            SHADOWED_NAME,
            SHADOWED_HINT,
        );
        hint(
            &mut slots,
            TEST_TEMPLATE,
            SINGLE_SLOT,
            OWN_NAME,
            WINNING_HINT,
        );
        let frame = template_frame(&slots);
        let values: Vec<&str> = frame.0.values().map(String::as_str).collect();
        assert_eq!(
            values
                .iter()
                .filter(|value| value.contains(SHARED_HINT))
                .count(),
            1
        );
        assert!(!values.iter().any(|value| value.contains(RESEARCH_HINT)));
        assert!(!values.iter().any(|value| value.contains(SHADOWED_HINT)));
        assert_eq!(
            frame
                .0
                .get(&format!("{SLOT_KEY} {SINGLE_SLOT}"))
                .map(String::as_str),
            Some(WINNING_HINT)
        );
        let mut shadowed_changed = two_templates();
        for template in [TEST_TEMPLATE, RESEARCH_TEMPLATE] {
            hint(
                &mut shadowed_changed,
                template,
                MANY_SLOT,
                SHARED_NAME,
                SHARED_HINT,
            );
        }
        hint(
            &mut shadowed_changed,
            TEST_TEMPLATE,
            SINGLE_SLOT,
            SHADOWED_NAME,
            WINNING_HINT,
        );
        hint(
            &mut shadowed_changed,
            TEST_TEMPLATE,
            SINGLE_SLOT,
            OWN_NAME,
            WINNING_HINT,
        );
        let prefix = prefix(&frame, &[]);
        assert!(
            prefix
                .note(&[], &template_frame(&shadowed_changed), None)
                .is_none()
        );
    }

    /// A template that changes with no hint changing reaches the model: its
    /// text under the template's key, a slot default under the slot's.
    #[test_case(|template: &mut PromptTemplate| template.text.push_str(EDITED_TAIL), TEMPLATE_KEY, TEST_TEMPLATE ; "edited_text")]
    #[test_case(|template: &mut PromptTemplate| template.slots[1].default = Some(EDITED_TAIL.into()), SLOT_KEY, SINGLE_SLOT ; "edited_slot_default")]
    fn a_template_change_alone_is_told(edit: fn(&mut PromptTemplate), key: &str, name: &str) {
        let prefix = prefix(&template_frame(&with_test_template()), &[]);
        let mut edited = test_template();
        edit(&mut edited);
        let mut slots = ResolvedSlots::default();
        slots.add_template(
            Arc::from(TEST_TEMPLATE),
            TemplateEntry {
                plugin: Arc::from(TEST_PLUGIN),
                template: Arc::new(edited),
            },
            true,
        );
        let note = prefix.note(&[], &template_frame(&slots), None).unwrap();
        assert_eq!(told(&note), [format!("{key} {name}")]);
        assert!(note.first_text_content().unwrap().contains(EDITED_TAIL));
    }

    #[test]
    fn a_value_that_is_gone_is_told_gone_once() {
        let prefix = prefix(&frame(FIRST_DATE), &[]);
        let without_cwd = PromptFrame::default().vars(&Vars::new().set(DATE_VAR, FIRST_DATE));
        let note = prefix.note(&[], &without_cwd, None).unwrap();
        assert_eq!(told(&note), [CWD]);
        assert!(note.first_text_content().unwrap().contains(GONE_VALUE));
        assert!(prefix.note(&[note], &without_cwd, None).is_none());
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
        assert!(prefix.untold_tool_change(&changed, None, &ToolFilter::All));
        assert!(!prefix.untold_tool_change(&changed, None, &ToolFilter::All));
        assert_eq!(
            prefix.withheld(&changed, None, &ToolFilter::All),
            WithheldTools::from([(DROPPED_TOOL.to_owned(), Withheld::Retired)])
        );
        assert!(!prefix.untold_tool_change(
            &inputs(&[KEPT_TOOL, DROPPED_TOOL]),
            None,
            &ToolFilter::All
        ));
        assert!(prefix.untold_tool_change(&changed, None, &ToolFilter::All));
    }

    /// A tool the mode leaves out is refused as outside the mode, and comes
    /// back with the mode, so the user is not told to reload. The mode may
    /// name an MCP tool with a dot, as the recorded list never does.
    #[test_case(KEPT_TOOL, KEPT_TOOL ; "plain_name")]
    #[test_case(MCP_WIRE_TOOL, MCP_WIRE_TOOL ; "mcp_tool_as_offered")]
    #[test_case(MCP_DOTTED_TOOL, MCP_WIRE_TOOL ; "mcp_tool_with_a_dot")]
    fn a_tool_outside_the_mode_is_no_tool_change(listed: &str, offered: &str) {
        let prefix = prefix(&PromptFrame::default(), &[offered, DROPPED_TOOL]);
        let mode_tools = [listed.to_owned()];
        let every_mode = inputs(&[offered, DROPPED_TOOL]);
        assert!(!prefix.untold_tool_change(&every_mode, Some(&mode_tools), &ToolFilter::All));
        assert_eq!(
            prefix.withheld(&every_mode, Some(&mode_tools), &ToolFilter::All),
            WithheldTools::from([(DROPPED_TOOL.to_owned(), Withheld::OutsideMode)])
        );
    }

    /// A recorded tool whose schema changed, as an MCP server may change
    /// one, is a change the user hears of and the rebuild names.
    #[test]
    fn a_changed_schema_is_a_tool_change() {
        let described = |description: &str| {
            inputs_of(vec![
                serde_json::json!({ TOOL_NAME_FIELD: KEPT_TOOL, "description": description }),
            ])
        };
        let before = RequestPrefix::new(&described(FIRST_DATE), &PromptFrame::default(), None);
        assert!(!before.untold_tool_change(&described(FIRST_DATE), None, &ToolFilter::All));
        assert!(before.untold_tool_change(&described(SECOND_DATE), None, &ToolFilter::All));
        assert!(!before.untold_tool_change(&described(SECOND_DATE), None, &ToolFilter::All));
        let after = RequestPrefix::new(&described(SECOND_DATE), &PromptFrame::default(), None);
        let text = after
            .tool_note(&before)
            .unwrap()
            .first_text_content()
            .unwrap()
            .to_owned();
        assert!(text.contains(&format!("{CHANGED_TOOLS}: {KEPT_TOOL}")));
    }
}
