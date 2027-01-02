//! Prompt templates and the texts the host sends to the model. Plugins own
//! every word of them; the host keeps only their names and the assembly:
//! it fills each `{{slot}}` marker of a template with its contributions and
//! `{{instructions}}` with the project instructions.

use std::collections::HashMap;
use std::sync::Arc;

use makima_providers::Model;
use serde::{Deserialize, Serialize};
use strum::{Display, EnumIter, EnumString, IntoEnumIterator};

use crate::template::{IDENTITY_NAME_VAR, Vars};

pub const INSTRUCTIONS_SLOT: &str = "instructions";
pub const MODEL_VAR: &str = "{model}";
pub const PROVIDER_VAR: &str = "{provider}";
pub const NO_DEFAULT_TEMPLATE_AFTER_FAILED_LOAD: &str =
    "no default prompt template is registered, so the system prompt would be empty";
pub const PROMPT_NOT_COLLECTED: &str = "the plugins could not be asked for the prompt";
const DEFAULT_SEPARATOR: &str = "\n";
const MARKER_OPEN: &str = "{{";
const MARKER_CLOSE: &str = "}}";

/// `single`: the last contribution wins, else the default.
/// `many`: the default (when there is one) and then every contribution.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, EnumString, Display, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum SlotKind {
    Single,
    Many,
}

/// The texts the host sends to the model at moments it decides itself. A
/// plugin registers each by name; the host sends nothing for one that is
/// missing.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, EnumString, Display, EnumIter,
)]
#[strum(serialize_all = "snake_case")]
pub enum TextId {
    /// Before the project instructions of the default template: `{cwd}`,
    /// `{platform}`, `{date}`.
    Environment,
    /// After the system prompt of each request: `{model}`, `{provider}`.
    ModelIdentity,
    /// After a reply without text that followed tool results. No variables.
    EmptyResponse,
    /// After a reply that the output token limit cut off. No variables.
    OutputLimit,
    /// Inside `<user-interrupt>`, before a message the user sent while the
    /// agent worked. No variables.
    Interrupt,
    /// Before the reports of work that finished after the agent's last
    /// answer. No variables.
    LateReports,
    /// In the footer of a tool output that was cut, after the path where the
    /// whole output was saved. No variables.
    SavedOutput,
    /// After the history a compaction inside a turn installed, before the
    /// user's `post_compaction_instructions`. No variables.
    CompactionContinue,
    /// At the top of a system note, before the prompt values that changed
    /// since the system prompt was written. No variables.
    ChangedValues,
    /// After the refusal of a call to a tool that left the session but is
    /// still in the recorded tool list. No variables.
    RetiredTool,
    /// After the refusal of a call to a tool the current mode leaves out.
    /// No variables.
    OutsideModeTool,
    /// After the refusal of a call to a tool whose source, as an MCP
    /// server, is not connected right now. No variables.
    AwayTool,
}

impl TextId {
    pub fn valid_names() -> String {
        Self::iter()
            .map(|id| id.to_string())
            .collect::<Vec<_>>()
            .join(", ")
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TemplateSlot {
    pub name: String,
    pub kind: SlotKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub separator: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PromptTemplate {
    pub text: String,
    pub slots: Vec<TemplateSlot>,
}

impl PromptTemplate {
    pub fn slot(&self, name: &str) -> Option<&TemplateSlot> {
        self.slots.iter().find(|slot| slot.name == name)
    }

    /// Every slot has a name of its own, other than `instructions`, and a
    /// marker in the text.
    pub fn validate(&self) -> Result<(), String> {
        for (index, slot) in self.slots.iter().enumerate() {
            if slot.name.is_empty() {
                return Err("a slot needs a name".into());
            }
            if slot.name == INSTRUCTIONS_SLOT {
                return Err(format!(
                    "'{INSTRUCTIONS_SLOT}' is where the project instructions go, not a slot"
                ));
            }
            if self.slots[..index]
                .iter()
                .any(|other| other.name == slot.name)
            {
                return Err(format!("slot '{}' is declared twice", slot.name));
            }
            if !self.text.contains(&marker(&slot.name)) {
                return Err(format!(
                    "slot '{}' has no {} marker in the text",
                    slot.name,
                    marker(&slot.name)
                ));
            }
        }
        Ok(())
    }
}

#[derive(Clone)]
pub struct TemplateEntry {
    pub plugin: Arc<str>,
    pub template: Arc<PromptTemplate>,
}

#[derive(Clone)]
pub struct SlotEntry {
    pub plugin: Arc<str>,
    pub name: Arc<str>,
    pub content: String,
}

#[derive(Clone)]
pub struct PromptSource {
    pub template: Arc<str>,
    pub slot: Arc<str>,
    pub plugin: Arc<str>,
    pub name: Arc<str>,
    pub content: Option<String>,
}

/// A plugin whose last load failed, with the error.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FailedLoad {
    pub plugin: Arc<str>,
    pub error: String,
}

/// Everything a turn assembles prompts from: the templates, which one is the
/// default, the contributions to their slots and the host's texts.
#[derive(Clone, Default)]
pub struct ResolvedSlots {
    entries: HashMap<(Arc<str>, Arc<str>), Vec<SlotEntry>>,
    observations: Vec<PromptSource>,
    templates: Vec<(Arc<str>, TemplateEntry)>,
    default_template: Option<Arc<str>>,
    texts: HashMap<TextId, Arc<str>>,
    failed_loads: Vec<FailedLoad>,
    /// Why the plugins could not be asked, so nothing here is what they hold.
    collection_error: Option<String>,
    /// Hints that failed before they ever answered: what they hold is not
    /// known, and what a session recorded stands for them.
    unanswered: Vec<PromptSource>,
}

impl ResolvedSlots {
    /// Nothing, because the plugins could not be asked: {error} says why.
    pub fn uncollected(error: String) -> Self {
        Self {
            collection_error: Some(error),
            ..Self::default()
        }
    }

    pub fn get(&self, template: &str, slot: &str) -> &[SlotEntry] {
        self.entries
            .get(&(Arc::from(template), Arc::from(slot)))
            .map(|v| v.as_slice())
            .unwrap_or_default()
    }

    pub fn insert(&mut self, template: &str, slot: &str, entry: SlotEntry) {
        self.observe(PromptSource {
            template: Arc::from(template),
            slot: Arc::from(slot),
            plugin: entry.plugin,
            name: entry.name,
            content: Some(entry.content),
        });
    }

    pub fn observe(&mut self, source: PromptSource) {
        if let Some(content) = &source.content {
            self.entries
                .entry((source.template.clone(), source.slot.clone()))
                .or_default()
                .push(SlotEntry {
                    plugin: source.plugin.clone(),
                    name: source.name.clone(),
                    content: content.clone(),
                });
        }
        self.observations.push(source);
    }

    pub fn sources(&self) -> &[PromptSource] {
        &self.observations
    }

    /// The first template of a name stays; a later one is ignored.
    pub fn add_template(&mut self, name: Arc<str>, entry: TemplateEntry, default: bool) {
        if self.template(&name).is_some() {
            return;
        }
        if default && self.default_template.is_none() {
            self.default_template = Some(Arc::clone(&name));
        }
        self.templates.push((name, entry));
    }

    pub fn templates(&self) -> impl Iterator<Item = (&Arc<str>, &TemplateEntry)> {
        self.templates.iter().map(|(name, entry)| (name, entry))
    }

    pub fn template(&self, name: &str) -> Option<&TemplateEntry> {
        self.templates
            .iter()
            .find(|(candidate, _)| **candidate == *name)
            .map(|(_, entry)| entry)
    }

    pub fn default_template(&self) -> Option<&str> {
        self.default_template.as_deref()
    }

    pub fn set_text(&mut self, id: TextId, text: Arc<str>) {
        self.texts.insert(id, text);
    }

    pub fn text(&self, id: TextId) -> Option<&str> {
        self.texts.get(&id).map(|text| &**text)
    }

    /// Takes the texts, failed loads and collection error of {live}, which
    /// a session never records.
    pub fn with_texts_of(mut self, live: &ResolvedSlots) -> Self {
        self.texts = live.texts.clone();
        self.failed_loads = live.failed_loads.clone();
        self.collection_error = live.collection_error.clone();
        self
    }

    pub fn mark_unanswered(&mut self, source: PromptSource) {
        self.unanswered.push(source);
    }

    pub fn unanswered(&self) -> &[PromptSource] {
        &self.unanswered
    }

    /// Whether every hint answered, so these slots say what the plugins
    /// hold.
    pub fn fully_observed(&self) -> bool {
        self.unanswered.is_empty()
    }

    pub fn set_failed_loads(&mut self, failed: Vec<FailedLoad>) {
        self.failed_loads = failed;
    }

    /// Why a turn must not start: there is no default template because a
    /// plugin failed to load or the plugins could not be asked, and the
    /// agent would work without its prompt.
    pub fn missing_default_template(&self) -> Option<String> {
        if self.default_template.is_some() {
            return None;
        }
        if let Some(error) = &self.collection_error {
            return Some(format!(
                "{NO_DEFAULT_TEMPLATE_AFTER_FAILED_LOAD}; {PROMPT_NOT_COLLECTED}: {error}"
            ));
        }
        if self.failed_loads.is_empty() {
            return None;
        }
        let failures = self
            .failed_loads
            .iter()
            .map(|failed| format!("{}: {}", failed.plugin, failed.error))
            .collect::<Vec<_>>()
            .join("; ");
        Some(format!(
            "{NO_DEFAULT_TEMPLATE_AFTER_FAILED_LOAD}; plugins that failed to load: {failures}"
        ))
    }

    /// {name} assembled, or `None` when no such template is registered.
    pub fn assemble(&self, name: &str, instructions: &str, vars: &Vars) -> Option<String> {
        let entry = self.template(name)?;
        Some(assemble(name, &entry.template, self, instructions, vars))
    }

    /// The default template assembled, empty without one.
    pub fn assemble_default(&self, instructions: &str, vars: &Vars) -> String {
        self.default_template()
            .and_then(|name| self.assemble(name, instructions, vars))
            .unwrap_or_default()
    }

    pub fn model_identity(&self, model: &Model) -> Option<String> {
        let text = self.text(TextId::ModelIdentity)?;
        let vars = Vars::new()
            .set(MODEL_VAR, model.id.id.to_string())
            .set(PROVIDER_VAR, model.id.provider.to_string());
        Some(vars.apply(text).into_owned())
    }
}

pub fn marker(slot: &str) -> String {
    format!("{MARKER_OPEN}{slot}{MARKER_CLOSE}")
}

/// What {slot} of {template} holds in an assembled prompt.
pub fn render_slot(
    slots: &ResolvedSlots,
    template: &str,
    slot: &TemplateSlot,
    vars: &Vars,
) -> String {
    let entries = slots.get(template, &slot.name);
    let default = slot
        .default
        .as_deref()
        .map(|default| default.replace(IDENTITY_NAME_VAR, vars.identity_name()));
    match slot.kind {
        SlotKind::Single => entries
            .last()
            .map(|entry| entry.content.clone())
            .or(default)
            .unwrap_or_default(),
        SlotKind::Many => default
            .into_iter()
            .chain(
                entries
                    .iter()
                    .map(|entry| entry.content.trim_matches('\n').to_owned()),
            )
            .collect::<Vec<_>>()
            .join(slot.separator.as_deref().unwrap_or(DEFAULT_SEPARATOR)),
    }
}

/// Fill each slot marker of {template} with its rendered content and drop
/// the project instructions into `{{instructions}}`, in one pass over the
/// template's own text, so a contribution that holds a marker stays as it
/// is. That text takes {vars} and a slot's default the configured name; a
/// plugin's text stays verbatim. A slot that holds nothing also drops the
/// line break after its marker, so it leaves no blank gap.
pub fn assemble(
    name: &str,
    template: &PromptTemplate,
    slots: &ResolvedSlots,
    instructions: &str,
    vars: &Vars,
) -> String {
    let filled: Vec<(String, String)> = template
        .slots
        .iter()
        .map(|slot| (marker(&slot.name), render_slot(slots, name, slot, vars)))
        .collect();
    let instructions_marker = marker(INSTRUCTIONS_SLOT);
    let mut out = String::with_capacity(template.text.len());
    let mut rest = template.text.as_str();
    while let Some(start) = rest.find(MARKER_OPEN) {
        let Some(end) = rest[start..].find(MARKER_CLOSE) else {
            break;
        };
        let end = start + end + MARKER_CLOSE.len();
        out.push_str(&vars.apply(&rest[..start]));
        let found = &rest[start..end];
        rest = &rest[end..];
        if let Some((_, content)) = filled.iter().find(|(marker, _)| marker == found) {
            out.push_str(content);
            if content.is_empty() {
                rest = rest.strip_prefix('\n').unwrap_or(rest);
            }
        } else if found == instructions_marker {
            out.push_str(instructions.trim_end());
        } else {
            out.push_str(found);
        }
    }
    out.push_str(&vars.apply(rest));
    out.truncate(out.trim_end().len());
    out
}

#[cfg(test)]
pub(crate) mod test_support {
    use super::*;

    pub(crate) const TEST_TEMPLATE: &str = "system";
    pub(crate) const TEST_PLUGIN: &str = "prompts";
    const MODEL_IDENTITY_TEXT: &str = "# Model identity\n- Model: {model}\n- Provider: {provider}";
    pub(crate) const EMPTY_RESPONSE_TEXT: &str = "You just executed tool calls but returned an empty response. Please process the tool results above and continue with the task.";
    pub(crate) const OUTPUT_LIMIT_TEXT: &str = "Your previous response was cut off at the output token limit. Continue from where it stopped.";
    pub(crate) const INTERRUPT_TEXT: &str =
        "The user sent a new message while you were working. Address it and continue.";
    pub(crate) const LATE_REPORTS_TEXT: &str = "[system: work you started finished after your last answer; its results follow. Reply with your complete final answer, updated with these results.]";
    pub(crate) const SAVED_OUTPUT_TEXT: &str = "inspect with read or grep; use bash for long lines";
    pub(crate) const COMPACTION_CONTINUE_TEXT: &str = "Continue with the next step; do not stop just because the turn ended, and only ask for clarification if you are genuinely blocked. If the summary contains a todo list, restore it with todo_write and keep it updated. If you learned important project context during this session, consider saving it to memory before it's lost.";
    pub(crate) const CHANGED_VALUES_TEXT: &str = "These values changed since your system prompt was written. Each replaces what the system prompt says about it.";
    pub(crate) const RETIRED_TOOL_TEXT: &str = "Do not call it again.";
    pub(crate) const OUTSIDE_MODE_TOOL_TEXT: &str = "Use only the tools this mode allows.";
    pub(crate) const AWAY_TOOL_TEXT: &str = "It may come back later; until then, work without it.";
    /// The texts that the host sends at moments of its own, as the bundled
    /// plugins word them.
    pub(crate) const HOST_TEXTS: [(TextId, &str); 10] = [
        (TextId::EmptyResponse, EMPTY_RESPONSE_TEXT),
        (TextId::OutputLimit, OUTPUT_LIMIT_TEXT),
        (TextId::Interrupt, INTERRUPT_TEXT),
        (TextId::LateReports, LATE_REPORTS_TEXT),
        (TextId::SavedOutput, SAVED_OUTPUT_TEXT),
        (TextId::CompactionContinue, COMPACTION_CONTINUE_TEXT),
        (TextId::ChangedValues, CHANGED_VALUES_TEXT),
        (TextId::RetiredTool, RETIRED_TOOL_TEXT),
        (TextId::OutsideModeTool, OUTSIDE_MODE_TOOL_TEXT),
        (TextId::AwayTool, AWAY_TOOL_TEXT),
    ];
    const TEXT: &str = "{{identity}}\n\n# Tone\n{{tone}}\n\n# Tools\n{{tool_usage}}\n\nMost efficient tools: {{efficient_tools}}.\n\n# Conventions\n{{conventions}}\n{{instructions}}\n\n{{after_instructions}}";

    fn slot(name: &str, kind: SlotKind, default: Option<&str>) -> TemplateSlot {
        TemplateSlot {
            name: name.into(),
            kind,
            default: default.map(String::from),
            separator: None,
        }
    }

    pub(crate) fn test_template() -> PromptTemplate {
        PromptTemplate {
            text: TEXT.into(),
            slots: vec![
                slot(
                    "identity",
                    SlotKind::Single,
                    Some("You are {identity_name}, an agent."),
                ),
                slot("tone", SlotKind::Single, Some("- Be brief.")),
                slot("tool_usage", SlotKind::Many, None),
                TemplateSlot {
                    separator: Some(", ".into()),
                    ..slot("efficient_tools", SlotKind::Many, Some("batch"))
                },
                slot("conventions", SlotKind::Many, None),
                slot("after_instructions", SlotKind::Many, None),
            ],
        }
    }

    /// {with_test_template}, and the model identity and [`HOST_TEXTS`] as
    /// the bundled plugins word them.
    pub(crate) fn with_test_prompts() -> ResolvedSlots {
        let mut slots = with_test_template();
        slots.set_text(TextId::ModelIdentity, Arc::from(MODEL_IDENTITY_TEXT));
        set_host_texts(&mut slots);
        slots
    }

    /// No template, only [`HOST_TEXTS`].
    pub(crate) fn with_test_texts() -> ResolvedSlots {
        let mut slots = ResolvedSlots::default();
        set_host_texts(&mut slots);
        slots
    }

    fn set_host_texts(slots: &mut ResolvedSlots) {
        for (id, text) in HOST_TEXTS {
            slots.set_text(id, Arc::from(text));
        }
    }

    /// Slots with {TEST_TEMPLATE} as the default template.
    pub(crate) fn with_test_template() -> ResolvedSlots {
        let mut slots = ResolvedSlots::default();
        slots.add_template(
            Arc::from(TEST_TEMPLATE),
            TemplateEntry {
                plugin: Arc::from(TEST_PLUGIN),
                template: Arc::new(test_template()),
            },
            true,
        );
        slots
    }
}

#[cfg(test)]
mod tests {
    use super::test_support::{TEST_TEMPLATE, test_template, with_test_template};
    use super::*;
    use makima_domain::ModelId;
    use test_case::test_case;

    const OTHER_TEMPLATE: &str = "research";
    const CUSTOM_IDENTITY: &str = "Custom identity naming {identity_name}";
    const FAILED_PLUGIN: &str = "my_prompts";
    const FAILED_ERROR: &str = "syntax error";
    const IDENTITY_TEXT: &str = "# Model identity\n- Model: {model}\n- Provider: {provider}";
    const INSTRUCTIONS_WITH_MARKER: &str = "Write {{after_instructions}} literally.";

    fn entry(plugin: &str, content: &str) -> SlotEntry {
        SlotEntry {
            plugin: Arc::from(plugin),
            name: "default".into(),
            content: content.into(),
        }
    }

    fn slots(entries: &[(&str, &str)]) -> ResolvedSlots {
        let mut slots = with_test_template();
        for &(slot, content) in entries {
            slots.insert(TEST_TEMPLATE, slot, entry("p", content));
        }
        slots
    }

    fn system(slots: &ResolvedSlots, instructions: &str, vars: &Vars) -> String {
        slots.assemble(TEST_TEMPLATE, instructions, vars).unwrap()
    }

    fn at(out: &str, needle: &str) -> usize {
        out.find(needle)
            .unwrap_or_else(|| panic!("missing: {needle}"))
    }

    #[test_case(Vars::new(), "You are makima," ; "default_name")]
    #[test_case(Vars::new().set(IDENTITY_NAME_VAR, "Ada"), "You are Ada," ; "configured_name")]
    fn defaults_fill_empty_slots(vars: Vars, opening: &str) {
        let out = system(&with_test_template(), "", &vars);
        assert!(out.starts_with(opening), "{out}");
        assert!(!out.contains(MARKER_OPEN), "unfilled marker:\n{out}");
        assert!(out.contains("Most efficient tools: batch."), "{out}");
    }

    #[test]
    fn sections_land_in_layout_order() {
        let s = slots(&[
            ("tool_usage", "TOOL_USAGE"),
            ("efficient_tools", "EXTRA_TOOL"),
            ("conventions", "CONVENTIONS"),
            ("after_instructions", "AFTER"),
        ]);
        let out = system(&s, "INSTR", &Vars::new());
        let positions = ["TOOL_USAGE", "EXTRA_TOOL", "CONVENTIONS", "INSTR", "AFTER"]
            .map(|needle| at(&out, needle));
        assert!(positions.is_sorted(), "{positions:?}:\n{out}");
    }

    #[test]
    fn many_slot_joins_default_and_contributions_with_its_separator() {
        let s = slots(&[("efficient_tools", "index"), ("efficient_tools", "foo")]);
        let out = system(&s, "", &Vars::new());
        assert!(
            out.contains("Most efficient tools: batch, index, foo."),
            "{out}"
        );
    }

    /// A contribution and the project instructions that hold a marker keep
    /// it: only the template's own text has markers.
    #[test_case("tool_usage", "{{conventions}} and {{instructions}}" ; "in_a_contribution")]
    #[test_case("conventions", "{{after_instructions}}" ; "naming_a_later_slot")]
    fn markers_in_contributions_stay_verbatim(slot: &str, content: &str) {
        let s = slots(&[(slot, content), ("after_instructions", "AFTER")]);
        let out = system(&s, INSTRUCTIONS_WITH_MARKER, &Vars::new());
        assert!(out.contains(content), "{out}");
        assert!(out.contains(INSTRUCTIONS_WITH_MARKER), "{out}");
        assert_eq!(out.matches("AFTER").count(), 1, "{out}");
    }

    #[test]
    fn same_slot_preserves_insertion_order() {
        let s = slots(&[("tool_usage", "FIRST"), ("tool_usage", "SECOND")]);
        let out = system(&s, "", &Vars::new());
        assert!(at(&out, "FIRST") < at(&out, "SECOND"));
    }

    #[test]
    fn empty_many_slot_leaves_no_blank_line() {
        let out = system(&with_test_template(), "", &Vars::new());
        assert!(out.contains("# Tools\n\nMost efficient"), "{out}");
    }

    #[test]
    fn single_slot_last_entry_replaces_default_verbatim() {
        let s = slots(&[("identity", "FIRST"), ("identity", CUSTOM_IDENTITY)]);
        let out = system(&s, "", &Vars::new().set(IDENTITY_NAME_VAR, "Ada"));
        assert!(out.starts_with(CUSTOM_IDENTITY), "{out}");
        assert!(!out.contains("FIRST"));
    }

    #[test]
    fn contributions_reach_only_their_template() {
        let mut s = with_test_template();
        s.add_template(
            Arc::from(OTHER_TEMPLATE),
            TemplateEntry {
                plugin: Arc::from("p"),
                template: Arc::new(test_template()),
            },
            false,
        );
        s.insert(OTHER_TEMPLATE, "conventions", entry("p", "ONLY_OTHER"));
        assert!(!system(&s, "", &Vars::new()).contains("ONLY_OTHER"));
        assert!(
            s.assemble(OTHER_TEMPLATE, "", &Vars::new())
                .unwrap()
                .contains("ONLY_OTHER")
        );
        assert_eq!(s.default_template(), Some(TEST_TEMPLATE));
    }

    #[test]
    fn restored_sources_assemble_the_same() {
        let mut s = slots(&[("identity", "ID"), ("tool_usage", "HINT")]);
        s.observe(PromptSource {
            template: Arc::from(TEST_TEMPLATE),
            slot: Arc::from("tone"),
            plugin: Arc::from("gone"),
            name: "default".into(),
            content: None,
        });
        let mut restored = with_test_template();
        for source in s.sources() {
            restored.observe(source.clone());
        }
        assert_eq!(restored.sources().len(), 3);
        assert_eq!(
            system(&restored, "", &Vars::new()),
            system(&s, "", &Vars::new())
        );
    }

    /// A template's own text takes the variables, a marker named like one
    /// stays a marker, and a plugin's text stays verbatim.
    #[test]
    fn template_text_takes_vars_and_contributions_stay_verbatim() {
        let mut slots = ResolvedSlots::default();
        slots.add_template(
            Arc::from(TEST_TEMPLATE),
            TemplateEntry {
                plugin: Arc::from("p"),
                template: Arc::new(PromptTemplate {
                    text: "In {cwd}:\n{{cwd}}".into(),
                    slots: vec![TemplateSlot {
                        name: "cwd".into(),
                        kind: SlotKind::Many,
                        default: None,
                        separator: None,
                    }],
                }),
            },
            true,
        );
        slots.insert(TEST_TEMPLATE, "cwd", entry("p", "verbatim {cwd}"));
        let vars = Vars::new().set("{cwd}", "/project");
        assert_eq!(
            slots.assemble_default("", &vars),
            "In /project:\nverbatim {cwd}"
        );
    }

    #[test]
    fn without_templates_nothing_is_assembled() {
        let slots = ResolvedSlots::default();
        assert!(slots.assemble(TEST_TEMPLATE, "", &Vars::new()).is_none());
        assert!(slots.assemble_default("INSTR", &Vars::new()).is_empty());
    }

    #[test_case(false, false, false ; "nothing_failed")]
    #[test_case(true, true, false ; "default_present")]
    #[test_case(true, false, true ; "failed_without_default")]
    fn missing_default_template_needs_a_failed_load(failed: bool, default: bool, refused: bool) {
        let mut slots = if default {
            with_test_template()
        } else {
            ResolvedSlots::default()
        };
        if failed {
            slots.set_failed_loads(vec![FailedLoad {
                plugin: Arc::from(FAILED_PLUGIN),
                error: FAILED_ERROR.into(),
            }]);
        }
        let reason = slots.missing_default_template();
        assert_eq!(reason.is_some(), refused);
        if let Some(reason) = reason {
            assert!(reason.starts_with(NO_DEFAULT_TEMPLATE_AFTER_FAILED_LOAD));
            assert!(reason.contains(FAILED_PLUGIN) && reason.contains(FAILED_ERROR));
        }
    }

    /// Plugins that could not be asked refuse a turn that has no default
    /// template, and not one whose session recorded it.
    #[test_case(false ; "nothing_recorded")]
    #[test_case(true ; "template_recorded")]
    fn an_uncollected_prompt_refuses_only_without_a_default(recorded: bool) {
        let live = ResolvedSlots::uncollected(FAILED_ERROR.into());
        let slots = if recorded {
            with_test_template().with_texts_of(&live)
        } else {
            live
        };
        let reason = slots.missing_default_template();
        assert_eq!(reason.is_some(), !recorded);
        if let Some(reason) = reason {
            assert!(reason.contains(PROMPT_NOT_COLLECTED) && reason.contains(FAILED_ERROR));
        }
    }

    #[test]
    fn model_identity_needs_its_text() {
        let model = Model::from_id(ModelId::new("acme", "m-1"));
        let mut slots = ResolvedSlots::default();
        assert_eq!(slots.model_identity(&model), None);
        slots.set_text(TextId::ModelIdentity, Arc::from(IDENTITY_TEXT));
        assert_eq!(
            slots.model_identity(&model).as_deref(),
            Some("# Model identity\n- Model: m-1\n- Provider: acme")
        );
    }

    #[test_case(INSTRUCTIONS_SLOT, "{{instructions}}" ; "reserved_name")]
    #[test_case("missing", "nothing" ; "no_marker")]
    #[test_case("", "{{}}" ; "empty_name")]
    fn invalid_templates_are_rejected(slot: &str, text: &str) {
        let template = PromptTemplate {
            text: text.into(),
            slots: vec![TemplateSlot {
                name: slot.into(),
                kind: SlotKind::Many,
                default: None,
                separator: None,
            }],
        };
        assert!(template.validate().is_err());
    }

    #[test]
    fn duplicate_slot_is_rejected() {
        let mut template = test_template();
        template.slots.push(template.slots[0].clone());
        assert!(template.validate().is_err());
        assert!(test_template().validate().is_ok());
    }
}
