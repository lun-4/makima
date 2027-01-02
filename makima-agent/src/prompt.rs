use std::collections::HashMap;
use std::sync::Arc;

use makima_providers::Model;
use serde::{Deserialize, Serialize};
use strum::{Display, EnumIter, EnumString, IntoEnumIterator};

use crate::template::{IDENTITY_NAME_VAR, Vars};

pub trait ValidNames: IntoEnumIterator + std::fmt::Display {
    fn valid_names() -> String {
        Self::iter()
            .map(|v| v.to_string())
            .collect::<Vec<_>>()
            .join(", ")
    }
}

pub const SYSTEM_PROMPT: &str = include_str!("prompts/system.md");
pub const PLAN_PROMPT: &str = include_str!("prompts/plan.md");
pub const RESEARCH_PROMPT: &str = include_str!("prompts/research.md");
pub const GENERAL_PROMPT: &str = include_str!("prompts/general.md");

pub const DEFAULT_IDENTITY: &str = r#"You are {identity_name}, an interactive CLI coding agent. Use the tools available to complete the task, then verify it.

Never generate or guess a URL unless it helps with the user's programming task."#;

pub const DEFAULT_TONE: &str = r#"- Be concise. Your output is shown in a terminal in monospace. Use GitHub-flavored markdown.
- Only use emojis if explicitly requested.
- Do not add comments to code unless asked.
- Output text to communicate with the user; text outside tool use is shown to the user."#;

const INSTRUCTIONS_MARKER: &str = "{{instructions}}";

/// Singleton: alphabetically last plugin wins, discarding all prior content
/// and built-in defaults.  Used for slots with opinionated defaults where
/// multiple contributors would conflict (identity, tone).
///
/// Aggregate: all entries are joined.  Used for genuinely additive slots
/// where multiple plugins contributing is the point (tool usage hints,
/// efficient tools, after-instructions).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, EnumString, Display)]
#[strum(serialize_all = "snake_case")]
pub enum SlotKind {
    Singleton,
    Aggregate,
}

#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Hash, EnumString, Display, EnumIter, Serialize, Deserialize,
)]
pub enum Slot {
    #[serde(rename = "identity")]
    #[strum(serialize = "identity")]
    Identity,
    #[serde(rename = "tone")]
    #[strum(serialize = "tone")]
    Tone,
    #[serde(rename = "tool_usage")]
    #[strum(serialize = "tool_usage")]
    ToolUsage,
    #[serde(rename = "efficient_tools")]
    #[strum(serialize = "efficient_tools")]
    EfficientTools,
    #[serde(rename = "conventions")]
    #[strum(serialize = "conventions")]
    Conventions,
    #[serde(rename = "after_instructions")]
    #[strum(serialize = "after_instructions")]
    AfterInstructions,
}

impl Slot {
    fn marker(self) -> &'static str {
        match self {
            Slot::Identity => "{{identity}}",
            Slot::Tone => "{{tone}}",
            Slot::ToolUsage => "{{tool_usage}}",
            Slot::EfficientTools => "{{efficient_tools}}",
            Slot::Conventions => "{{conventions}}",
            Slot::AfterInstructions => "{{after_instructions}}",
        }
    }

    pub fn kind(self) -> SlotKind {
        match self {
            Slot::Identity | Slot::Tone => SlotKind::Singleton,
            Slot::ToolUsage
            | Slot::EfficientTools
            | Slot::Conventions
            | Slot::AfterInstructions => SlotKind::Aggregate,
        }
    }

    /// Built-in default content for singleton slots.  When no plugin
    /// registers content for a singleton slot, the default is used.
    /// Aggregate slots have no default (the template carries the static
    /// text around the marker).
    pub fn default_content(self) -> Option<&'static str> {
        match self {
            Slot::Identity => Some(DEFAULT_IDENTITY),
            Slot::Tone => Some(DEFAULT_TONE),
            _ => None,
        }
    }

    pub fn names_for_kind(kind: SlotKind) -> String {
        Self::iter()
            .filter(|s| s.kind() == kind)
            .map(|s| s.to_string())
            .collect::<Vec<_>>()
            .join(", ")
    }
}

#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Hash, EnumString, Display, EnumIter, Serialize, Deserialize,
)]
pub enum PromptId {
    #[serde(rename = "system")]
    #[strum(serialize = "system")]
    System,
    #[serde(rename = "research")]
    #[strum(serialize = "research")]
    Research,
    #[serde(rename = "general")]
    #[strum(serialize = "general")]
    General,
}

impl PromptId {
    pub const ALL: &[PromptId] = &[PromptId::System, PromptId::Research, PromptId::General];
}

impl ValidNames for Slot {}
impl ValidNames for PromptId {}

#[derive(Clone)]
pub struct SlotEntry {
    pub plugin: Arc<str>,
    pub name: Arc<str>,
    pub content: String,
}

#[derive(Clone)]
pub struct PromptSource {
    pub prompt: PromptId,
    pub slot: Slot,
    pub plugin: Arc<str>,
    pub name: Arc<str>,
    pub content: Option<String>,
}

#[derive(Clone, Default)]
pub struct ResolvedSlots {
    entries: HashMap<(PromptId, Slot), Vec<SlotEntry>>,
    observations: Vec<PromptSource>,
}

impl ResolvedSlots {
    pub fn get(&self, prompt: PromptId, slot: Slot) -> &[SlotEntry] {
        self.entries
            .get(&(prompt, slot))
            .map(|v| v.as_slice())
            .unwrap_or_default()
    }

    pub fn insert(&mut self, prompt: PromptId, slot: Slot, entry: SlotEntry) {
        self.observe(PromptSource {
            prompt,
            slot,
            plugin: entry.plugin,
            name: entry.name,
            content: Some(entry.content),
        });
    }

    pub fn observe(&mut self, source: PromptSource) {
        let address = (source.prompt, source.slot);
        if let Some(content) = &source.content {
            self.entries.entry(address).or_default().push(SlotEntry {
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
}

impl PromptId {
    fn template(self) -> &'static str {
        match self {
            PromptId::System => SYSTEM_PROMPT,
            PromptId::Research => RESEARCH_PROMPT,
            PromptId::General => GENERAL_PROMPT,
        }
    }

    /// A slot exists for this prompt iff its marker is present in the template.
    /// Markers that are absent get no content (and we warn at collection time
    /// when a plugin targets them explicitly).
    pub fn has_slot(self, slot: Slot) -> bool {
        self.template().contains(slot.marker())
    }
}

fn render_slot(slots: &ResolvedSlots, prompt: PromptId, slot: Slot, vars: &Vars) -> String {
    if slot == Slot::EfficientTools {
        return render_efficient_tools(slots, prompt);
    }
    let entries = slots.get(prompt, slot);
    match slot.kind() {
        SlotKind::Singleton => {
            if let Some(last) = entries.last() {
                last.content.clone()
            } else if let Some(default) = slot.default_content() {
                default.replace(IDENTITY_NAME_VAR, vars.identity_name())
            } else {
                String::new()
            }
        }
        // Aggregate slots have no built-in defaults; content comes entirely from plugins.
        SlotKind::Aggregate => {
            let mut parts = Vec::new();
            for entry in entries {
                parts.push(entry.content.trim_matches('\n'));
            }
            parts.join("\n")
        }
    }
}

fn render_efficient_tools(slots: &ResolvedSlots, prompt: PromptId) -> String {
    let names = slots
        .get(prompt, Slot::EfficientTools)
        .iter()
        .map(|entry| entry.content.as_str())
        .collect::<Vec<_>>()
        .join(", ");
    if names.is_empty() {
        return String::new();
    }
    format!("Most efficient tools: {names}.")
}

/// Fill each `{{slot}}` marker in the template with its rendered content and
/// drop the project instructions (AGENTS.md and friends) into `{{instructions}}`.
/// Only the built-in identity takes the configured name; a plugin's slot text
/// stays verbatim.
pub fn assemble(id: PromptId, slots: &ResolvedSlots, instructions: &str, vars: &Vars) -> String {
    let mut out = id.template().to_string();
    for slot in Slot::iter() {
        out = fill_marker(&out, slot.marker(), &render_slot(slots, id, slot, vars));
    }
    out.replace(INSTRUCTIONS_MARKER, instructions.trim_end())
        .trim_end()
        .to_owned()
}

pub(crate) fn append_model_identity(system: &mut String, model: &Model) {
    if !system.is_empty() {
        system.push_str("\n\n");
    }
    system.push_str(&format!(
        "# Model identity\n- Model: {}\n- Provider: {}",
        model.id.id, model.id.provider
    ));
}

/// Replace a slot marker with its content. When the content is empty, also drop
/// the marker's own line (the trailing newline) so empty slots leave no blank
/// gap, without touching any other whitespace in the prompt.
fn fill_marker(template: &str, marker: &str, content: &str) -> String {
    if content.is_empty() {
        return template
            .replace(&format!("{marker}\n"), "")
            .replace(marker, "");
    }
    template.replace(marker, content)
}

#[cfg(test)]
mod tests {
    use super::*;
    use test_case::test_case;

    const DEFAULT_IDENTITY_OPENING: &str = "You are makima,";
    const CUSTOM_IDENTITY: &str = "Custom identity naming {identity_name}";
    const EFFICIENT_TOOLS_LABEL: &str = "Most efficient tools: ";
    const EMPHATIC_CAPS: &[&str] = &[
        "NEVER",
        "ALWAYS",
        "MUST",
        "CRITICAL",
        "STRICTLY",
        "FORBIDDEN",
        "REQUIRED",
        "IMPORTANT",
        "ZERO",
    ];

    fn slots(prompt: PromptId, entries: &[(Slot, &str)]) -> ResolvedSlots {
        let mut slots = ResolvedSlots::default();
        for &(slot, content) in entries {
            slots.insert(
                prompt,
                slot,
                SlotEntry {
                    plugin: Arc::from("p"),
                    name: "default".into(),
                    content: content.into(),
                },
            );
        }
        slots
    }

    fn at(out: &str, needle: &str) -> usize {
        out.find(needle)
            .unwrap_or_else(|| panic!("missing: {needle}"))
    }

    #[test_case(Vars::new(), DEFAULT_IDENTITY_OPENING ; "default_name")]
    #[test_case(Vars::new().set(IDENTITY_NAME_VAR, "Ada"), "You are Ada," ; "configured_name")]
    fn empty_slots_emit_template_without_efficient_line(vars: Vars, opening: &str) {
        let out = assemble(PromptId::System, &ResolvedSlots::default(), "", &vars);
        assert!(out.starts_with(opening), "{out}");
        assert!(
            !out.contains("{{"),
            "unfilled marker left in output:\n{out}"
        );
        assert!(!out.contains(EFFICIENT_TOOLS_LABEL), "{out}");
    }

    /// One test to pin the whole System layout: every slot shows up, in order,
    /// around the instructions. Covers presence and ordering for all of them.
    #[test]
    fn system_sections_land_in_layout_order() {
        let s = slots(
            PromptId::System,
            &[
                (Slot::ToolUsage, "TOOL_USAGE"),
                (Slot::EfficientTools, "EXTRA_TOOL"),
                (Slot::Conventions, "CONVENTIONS"),
                (Slot::AfterInstructions, "AFTER"),
            ],
        );
        let out = assemble(PromptId::System, &s, "INSTR", &Vars::new());
        let positions = ["TOOL_USAGE", "EXTRA_TOOL", "CONVENTIONS", "INSTR", "AFTER"]
            .map(|needle| at(&out, needle));
        assert!(
            positions.is_sorted(),
            "sections out of layout order ({positions:?}):\n{out}"
        );
    }

    /// Regression: a `tool_usage` hint must land inside the `# Tool usage`
    /// section, not be appended after the rest of the prompt.
    #[test]
    fn tool_usage_hint_lands_inside_tool_usage_section() {
        const HINT: &str = "- HINT_LINE";
        let s = slots(PromptId::System, &[(Slot::ToolUsage, HINT)]);
        let out = assemble(PromptId::System, &s, "", &Vars::new());
        let hint = at(&out, HINT);
        assert!(
            at(&out, "# Tool usage") < hint,
            "hint before its section:\n{out}"
        );
        assert!(
            hint < at(&out, "# Conventions"),
            "hint leaked past section:\n{out}"
        );
    }

    #[test]
    fn efficient_tools_join_plugin_entries() {
        let s = slots(
            PromptId::System,
            &[
                (Slot::EfficientTools, "index"),
                (Slot::EfficientTools, "foo"),
            ],
        );
        let out = assemble(PromptId::System, &s, "", &Vars::new());
        assert!(out.contains(&format!("{EFFICIENT_TOOLS_LABEL}index, foo.")));
    }

    #[test]
    fn sources_preserve_registration_order_for_reconstruction() {
        let entries = [
            (PromptId::General, Slot::ToolUsage, "z", "hint_4", "general"),
            (
                PromptId::System,
                Slot::ToolUsage,
                "z",
                "hint_3",
                "first hint",
            ),
            (
                PromptId::System,
                Slot::Identity,
                "z",
                "hint_1",
                "first identity",
            ),
            (
                PromptId::Research,
                Slot::ToolUsage,
                "a",
                "hint_2",
                "research",
            ),
            (
                PromptId::System,
                Slot::Identity,
                "a",
                "hint_0",
                "second identity",
            ),
            (
                PromptId::System,
                Slot::ToolUsage,
                "a",
                "hint_5",
                "second hint",
            ),
            (
                PromptId::System,
                Slot::Identity,
                "z",
                "hint_7",
                "last identity",
            ),
            (
                PromptId::System,
                Slot::ToolUsage,
                "z",
                "hint_8",
                "last hint",
            ),
            (PromptId::System, Slot::Tone, "a", "hint_6", "tone"),
        ];
        let mut slots = ResolvedSlots::default();
        for (prompt, slot, plugin, name, content) in entries {
            slots.insert(
                prompt,
                slot,
                SlotEntry {
                    plugin: Arc::from(plugin),
                    name: name.into(),
                    content: content.into(),
                },
            );
        }
        let sources = slots.sources();
        let projected: Vec<_> = sources
            .iter()
            .map(|source| {
                (
                    source.prompt,
                    source.slot,
                    source.plugin.as_ref(),
                    source.name.as_ref(),
                    source.content.as_deref().unwrap(),
                )
            })
            .collect();
        assert_eq!(projected, entries);

        let mut restored = ResolvedSlots::default();
        for source in sources {
            restored.observe(source.clone());
        }
        for &prompt in PromptId::ALL {
            assert_eq!(
                assemble(prompt, &restored, "", &Vars::new()),
                assemble(prompt, &slots, "", &Vars::new())
            );
        }
        assert_eq!(
            render_slot(&restored, PromptId::System, Slot::Identity, &Vars::new()),
            entries[6].4
        );
        assert_eq!(
            render_slot(&restored, PromptId::System, Slot::ToolUsage, &Vars::new()),
            [entries[1].4, entries[5].4, entries[7].4].join("\n")
        );
    }

    #[test]
    fn observations_retain_omissions_without_rendering_or_duplicate_successes() {
        let mut slots = ResolvedSlots::default();
        let identity = "recorded identity";
        slots.observe(PromptSource {
            prompt: PromptId::General,
            slot: Slot::ToolUsage,
            plugin: Arc::from("missing"),
            name: "default".into(),
            content: None,
        });
        for (name, content) in [("first", None), ("second", Some(identity)), ("third", None)] {
            slots.observe(PromptSource {
                prompt: PromptId::System,
                slot: Slot::Identity,
                plugin: Arc::from("plugin"),
                name: name.into(),
                content: content.map(String::from),
            });
        }
        let sources = slots.sources();
        assert_eq!(
            sources
                .iter()
                .map(|source| source.name.as_ref())
                .collect::<Vec<_>>(),
            ["default", "first", "second", "third"]
        );
        assert_eq!(
            sources
                .iter()
                .map(|source| source.content.as_deref())
                .collect::<Vec<_>>(),
            [None, None, Some(identity), None]
        );
        assert_eq!(slots.get(PromptId::System, Slot::Identity).len(), 1);
        assert!(slots.get(PromptId::General, Slot::ToolUsage).is_empty());
        assert_eq!(
            render_slot(&slots, PromptId::System, Slot::Identity, &Vars::new()),
            identity
        );
        let mut restored = ResolvedSlots::default();
        for source in sources {
            restored.observe(source.clone());
        }
        assert_eq!(restored.sources().len(), 4);
        for &prompt in PromptId::ALL {
            assert_eq!(
                assemble(prompt, &restored, "", &Vars::new()),
                assemble(prompt, &slots, "", &Vars::new())
            );
        }
    }

    #[test]
    fn same_slot_preserves_insertion_order() {
        let s = slots(
            PromptId::System,
            &[(Slot::ToolUsage, "FIRST"), (Slot::ToolUsage, "SECOND")],
        );
        let out = assemble(PromptId::System, &s, "", &Vars::new());
        assert!(at(&out, "FIRST") < at(&out, "SECOND"));
    }

    /// Only System carries AfterInstructions, so the same content shows up there
    /// but never leaks into the subagent prompts.
    #[test]
    fn after_instructions_only_reaches_system() {
        let mut s = ResolvedSlots::default();
        for &pid in PromptId::ALL {
            s.insert(
                pid,
                Slot::AfterInstructions,
                SlotEntry {
                    plugin: Arc::from("p"),
                    name: "default".into(),
                    content: "AFTER".into(),
                },
            );
        }
        assert!(assemble(PromptId::System, &s, "", &Vars::new()).contains("AFTER"));
        assert!(!assemble(PromptId::Research, &s, "", &Vars::new()).contains("AFTER"));
        assert!(!assemble(PromptId::General, &s, "", &Vars::new()).contains("AFTER"));
    }

    #[test]
    fn research_drops_conventions_but_keeps_efficient_extras() {
        let s = slots(
            PromptId::Research,
            &[
                (Slot::Conventions, "DROPPED"),
                (Slot::EfficientTools, "EXTRA"),
            ],
        );
        let out = assemble(PromptId::Research, &s, "", &Vars::new());
        assert!(!out.contains("DROPPED"));
        assert!(out.contains(&format!("{EFFICIENT_TOOLS_LABEL}EXTRA.")));
    }

    #[test_case(PromptId::System, Slot::ToolUsage, true ; "system_tool_usage")]
    #[test_case(PromptId::System, Slot::EfficientTools, true ; "system_efficient")]
    #[test_case(PromptId::System, Slot::Conventions, true ; "system_conventions")]
    #[test_case(PromptId::System, Slot::AfterInstructions, true ; "system_after")]
    #[test_case(PromptId::System, Slot::Identity, true ; "system_identity")]
    #[test_case(PromptId::System, Slot::Tone, true ; "system_tone")]
    #[test_case(PromptId::Research, Slot::Conventions, false ; "research_no_conventions")]
    #[test_case(PromptId::Research, Slot::AfterInstructions, false ; "research_no_after")]
    #[test_case(PromptId::Research, Slot::Identity, false ; "research_no_identity")]
    #[test_case(PromptId::Research, Slot::Tone, false ; "research_no_tone")]
    #[test_case(PromptId::General, Slot::AfterInstructions, false ; "general_no_after")]
    #[test_case(PromptId::General, Slot::Identity, false ; "general_no_identity")]
    #[test_case(PromptId::General, Slot::Tone, false ; "general_no_tone")]
    fn has_slot(prompt: PromptId, slot: Slot, expected: bool) {
        assert_eq!(prompt.has_slot(slot), expected);
    }

    #[test_case("after_instructions", Some(Slot::AfterInstructions) ; "valid_slot")]
    #[test_case("tool_usagee", None ; "typo_slot")]
    #[test_case("identity", Some(Slot::Identity) ; "identity_slot")]
    #[test_case("tone", Some(Slot::Tone) ; "tone_slot")]
    fn slot_parse_is_plugin_contract(input: &str, expected: Option<Slot>) {
        assert_eq!(input.parse::<Slot>().ok(), expected);
    }

    #[test_case("system", Some(PromptId::System) ; "valid_prompt")]
    #[test_case("systm", None ; "typo_prompt")]
    fn prompt_parse_is_plugin_contract(input: &str, expected: Option<PromptId>) {
        assert_eq!(input.parse::<PromptId>().ok(), expected);
    }

    #[test_case(Slot::Identity, SlotKind::Singleton ; "identity_singleton")]
    #[test_case(Slot::Tone, SlotKind::Singleton ; "tone_singleton")]
    #[test_case(Slot::Conventions, SlotKind::Aggregate ; "conventions_aggregate")]
    #[test_case(Slot::ToolUsage, SlotKind::Aggregate ; "tool_usage_aggregate")]
    #[test_case(Slot::EfficientTools, SlotKind::Aggregate ; "efficient_aggregate")]
    #[test_case(Slot::AfterInstructions, SlotKind::Aggregate ; "after_aggregate")]
    fn slot_kind_matches_expectations(slot: Slot, expected: SlotKind) {
        assert_eq!(slot.kind(), expected);
    }

    #[test]
    fn singleton_entry_replaces_default() {
        let mut s = ResolvedSlots::default();
        s.insert(
            PromptId::System,
            Slot::Identity,
            SlotEntry {
                plugin: Arc::from("user"),
                name: "default".into(),
                content: CUSTOM_IDENTITY.into(),
            },
        );
        let out = assemble(
            PromptId::System,
            &s,
            "",
            &Vars::new().set(IDENTITY_NAME_VAR, "Ada"),
        );
        assert!(out.contains(CUSTOM_IDENTITY));
        assert!(!out.contains("You are"));
    }

    #[test]
    fn singleton_last_entry_wins() {
        let mut s = ResolvedSlots::default();
        s.insert(
            PromptId::System,
            Slot::Identity,
            SlotEntry {
                plugin: Arc::from("first"),
                name: "default".into(),
                content: "FIRST".into(),
            },
        );
        s.insert(
            PromptId::System,
            Slot::Identity,
            SlotEntry {
                plugin: Arc::from("second"),
                name: "default".into(),
                content: "SECOND".into(),
            },
        );
        let out = assemble(PromptId::System, &s, "", &Vars::new());
        assert!(out.contains("SECOND"));
        assert!(!out.contains("FIRST"));
        assert!(!out.contains(DEFAULT_IDENTITY_OPENING));
    }

    #[test]
    fn host_prompt_text_names_no_plugin_tool() {
        let texts = [
            ("system", SYSTEM_PROMPT),
            ("research", RESEARCH_PROMPT),
            ("general", GENERAL_PROMPT),
            ("plan", PLAN_PROMPT),
            ("identity", DEFAULT_IDENTITY),
            ("tone", DEFAULT_TONE),
        ];
        for (label, text) in texts {
            for name in crate::tools::BUILTIN_TOOLS {
                assert!(
                    !contains_word(text, name),
                    "{label} prompt names plugin tool `{name}`:\n{text}"
                );
            }
        }
    }

    #[test]
    fn host_prompt_text_has_no_emphatic_capitals() {
        let texts = [
            ("system", SYSTEM_PROMPT),
            ("research", RESEARCH_PROMPT),
            ("general", GENERAL_PROMPT),
            ("plan", PLAN_PROMPT),
            ("identity", DEFAULT_IDENTITY),
            ("tone", DEFAULT_TONE),
        ];
        for (label, text) in texts {
            for word in EMPHATIC_CAPS {
                assert!(
                    !contains_word(text, word),
                    "{label} prompt shouts `{word}`:\n{text}"
                );
            }
        }
    }

    fn contains_word(text: &str, word: &str) -> bool {
        let boundary = |c: char| !c.is_alphanumeric() && c != '_';
        text.match_indices(word).any(|(start, _)| {
            let before = text[..start].chars().next_back().is_none_or(boundary);
            let after = text[start + word.len()..]
                .chars()
                .next()
                .is_none_or(boundary);
            before && after
        })
    }

    #[test]
    fn conventions_entry_appends_to_template_defaults() {
        let mut s = ResolvedSlots::default();
        s.insert(
            PromptId::System,
            Slot::Conventions,
            SlotEntry {
                plugin: Arc::from("plugin"),
                name: "default".into(),
                content: "- Extra rule".into(),
            },
        );
        let out = assemble(PromptId::System, &s, "", &Vars::new());
        assert!(out.contains("Never assume a library is available"));
        assert!(out.contains("- Extra rule"));
    }
}
