use crate::{
    AgentEvent, AgentId, EventSender,
    agent::{InstructionSource, Instructions},
    journal::{JournalChange, SessionJournalSnapshot},
    prompt::{PromptSource, PromptTemplate, ResolvedSlots, TemplateEntry},
    state::{StateAccess, StateError, StateScope, validate_access},
};
use makima_domain::{Post, PostLevel};
use makima_storage::session_state::{StateChange, StoredAgentLifecycle};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    path::PathBuf,
    sync::Arc,
};

pub const CONTEXT_CHANGED_NOTICE: &str = "instructions changed on disk, run /reload-context";
pub(crate) const CONTEXT_MANIFEST: &str = "makima/context-manifest";
const MANIFEST_VERSION: u32 = 1;

#[derive(Clone)]
pub enum ContextPolicy {
    Admission,
    Reload,
}

#[derive(Clone)]
pub struct RootContext {
    pub instructions: Instructions,
    pub slots: Arc<ResolvedSlots>,
}

#[derive(Clone)]
pub struct ContextBinding {
    pub(crate) access: StateAccess,
    recorded: RecordedContext,
}

#[derive(Clone, Debug)]
pub struct ContextUpdate {
    pub(crate) access: StateAccess,
    pub(crate) expected: Option<String>,
    pub(crate) changes: Vec<JournalChange>,
    pub(crate) notice: bool,
}

#[derive(Clone, Serialize, Deserialize)]
struct Manifest {
    #[serde(rename = "version")]
    version: u32,
    #[serde(rename = "sources")]
    sources: Vec<Source>,
    #[serde(rename = "hashes")]
    hashes: BTreeMap<String, String>,
    #[serde(rename = "seen_observations", default)]
    seen_observations: Vec<String>,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind")]
enum Source {
    #[serde(rename = "instruction")]
    Instruction {
        #[serde(rename = "path")]
        path: PathBuf,
        #[serde(rename = "label")]
        label: String,
    },
    #[serde(rename = "prompt")]
    Prompt {
        #[serde(rename = "prompts")]
        prompts: Vec<String>,
        #[serde(rename = "slot")]
        slot: String,
        #[serde(rename = "plugin")]
        plugin: String,
        #[serde(rename = "name")]
        name: String,
    },
    /// The text of a prompt template, so a resumed session keeps its prompt
    /// after the plugin that registered it is gone.
    #[serde(rename = "template")]
    Template {
        #[serde(rename = "name")]
        name: String,
        #[serde(rename = "plugin")]
        plugin: String,
        #[serde(rename = "default")]
        default: bool,
    },
}

#[derive(Serialize)]
#[serde(tag = "kind")]
enum Observation<'a> {
    #[serde(rename = "source")]
    Source {
        #[serde(rename = "key")]
        key: &'a str,
        #[serde(rename = "observed")]
        observed: Option<(&'a Source, &'a Option<String>)>,
    },
    #[serde(rename = "order")]
    Order {
        #[serde(rename = "group")]
        group: &'a str,
        #[serde(rename = "keys")]
        keys: &'a [String],
    },
}

#[derive(Clone)]
struct RecordedContext {
    expected: Option<String>,
    manifest: Manifest,
    content: BTreeMap<String, Option<String>>,
}

impl Source {
    fn key(&self) -> Result<String, StateError> {
        match self {
            Self::Instruction { path, .. } => path
                .to_str()
                .map(|path| format!("instruction:{path}"))
                .ok_or_else(|| StateError::InvalidValue("instruction path is not UTF-8".into())),
            Self::Prompt {
                slot, plugin, name, ..
            } => {
                let plugin = escape_key_component(plugin);
                let name = escape_key_component(name);
                Ok(format!("prompt:{plugin}:{slot}:{name}"))
            }
            Self::Template { name, plugin, .. } => {
                let plugin = escape_key_component(plugin);
                let name = escape_key_component(name);
                Ok(format!("template:{plugin}:{name}"))
            }
        }
    }

    /// Collected from the plugins, so only compared when that collection
    /// is complete.
    fn is_from_plugins(&self) -> bool {
        matches!(self, Self::Prompt { .. } | Self::Template { .. })
    }

    /// Its recorded payload is JSON that may be null (a contribution whose
    /// callback returned nothing).
    fn optional_payload(&self) -> bool {
        matches!(self, Self::Prompt { .. })
    }
}

impl ContextBinding {
    pub fn capture(access: StateAccess) -> Result<Self, StateError> {
        let recorded = {
            let state = access.journal.lock();
            validate_access(
                &state.plugin_state,
                &state.snapshot,
                &access,
                StateScope::Agent,
                false,
                None,
            )?;
            if root_agent(&state.snapshot, access.target)? != access.target {
                return Err(StateError::InvalidValue(
                    "only root agents can reconcile context".into(),
                ));
            }
            RecordedContext::read(&state.snapshot, access.target)?
        };
        Ok(Self { access, recorded })
    }

    pub fn prepare(
        &self,
        instructions: &Instructions,
        slots: &ResolvedSlots,
        slots_complete: bool,
        policy: ContextPolicy,
    ) -> Result<(Arc<RootContext>, ContextUpdate), StateError> {
        let observed = collect_sources(instructions, slots, slots_complete)?;
        let unknown = unanswered_keys(slots)?;
        let (effective, changes, notice) = self.recorded.reconcile(
            observed,
            &unknown,
            slots_complete,
            policy,
            self.access.target,
        )?;
        let effective = RootContext {
            slots: Arc::new(ResolvedSlots::clone(&effective.slots).with_texts_of(slots)),
            ..effective
        };
        Ok((
            Arc::new(effective),
            ContextUpdate {
                access: self.access.clone(),
                expected: self.recorded.expected.clone(),
                changes,
                notice,
            },
        ))
    }
}

impl ContextUpdate {
    pub fn notify(&self, sender: &EventSender) {
        if self.notice {
            let post = Post {
                text: CONTEXT_CHANGED_NOTICE.into(),
                level: PostLevel::Warn,
                agent: None,
            };
            self.access
                .journal
                .record_post(self.access.target, post.clone());
            let _ = sender.send(AgentEvent::Post(post));
        }
    }
}

pub(crate) fn manifest_hash(snapshot: &SessionJournalSnapshot, root: AgentId) -> Option<String> {
    snapshot.state.iter().rev().find_map(|record| {
        if record.agent == Some(root)
            && let StateChange::Context { source, hash, .. } = &record.change
            && source == CONTEXT_MANIFEST
        {
            return Some(hash.clone());
        }
        None
    })
}

pub fn root_context(access: &StateAccess) -> Result<Option<Arc<RootContext>>, StateError> {
    let state = access.journal.lock();
    validate_access(
        &state.plugin_state,
        &state.snapshot,
        access,
        StateScope::Agent,
        false,
        None,
    )?;
    let root = root_agent(&state.snapshot, access.target)?;
    let recorded = RecordedContext::read(&state.snapshot, root)?;
    recorded
        .expected
        .as_ref()
        .map(|_| recorded.effective().map(Arc::new))
        .transpose()
}

fn root_agent(snapshot: &SessionJournalSnapshot, target: AgentId) -> Result<AgentId, StateError> {
    let mut current = target;
    let mut visited = BTreeSet::new();
    loop {
        if !visited.insert(current) {
            return Err(StateError::InvalidValue("cyclic context ancestry".into()));
        }
        let record = snapshot
            .agent_revisions
            .iter()
            .rev()
            .find(|(_, record)| record.id == current)
            .map(|(_, record)| record)
            .ok_or(StateError::StaleAccess)?;
        if record.lifecycle == StoredAgentLifecycle::Retired {
            return Err(StateError::StaleAccess);
        }
        match record.parent {
            Some(parent) => current = parent,
            None => return Ok(current),
        }
    }
}

impl RecordedContext {
    fn read(snapshot: &SessionJournalSnapshot, root: AgentId) -> Result<Self, StateError> {
        let mut records = BTreeMap::new();
        for record in snapshot.state.iter() {
            if record.agent == Some(root)
                && let StateChange::Context {
                    source,
                    hash,
                    content,
                } = &record.change
            {
                records.insert(source.as_str(), (hash, content));
            }
        }
        let Some((hash, content)) = records.get(CONTEXT_MANIFEST) else {
            return Ok(Self {
                expected: None,
                manifest: Manifest {
                    version: MANIFEST_VERSION,
                    sources: Vec::new(),
                    hashes: BTreeMap::new(),
                    seen_observations: Vec::new(),
                },
                content: BTreeMap::new(),
            });
        };
        validate_hash(hash, content)?;
        let manifest: Manifest = serde_json::from_str(content).map_err(invalid_value)?;
        if manifest.version != MANIFEST_VERSION {
            return Err(StateError::InvalidValue(format!(
                "unsupported context manifest version {}",
                manifest.version
            )));
        }
        let mut active = BTreeMap::new();
        for source in &manifest.sources {
            let key = source.key()?;
            let (hash, content) = records.get(key.as_str()).ok_or_else(|| {
                StateError::InvalidValue(format!("missing recorded context source {key}"))
            })?;
            validate_hash(hash, content)?;
            if manifest.hashes.get(&key) != Some(*hash) {
                return Err(StateError::InvalidValue(
                    "recorded context source differs from manifest hash".into(),
                ));
            }
            let payload = if source.optional_payload() {
                serde_json::from_str::<Option<String>>(content).map_err(invalid_value)?
            } else {
                Some((*content).clone())
            };
            if active.insert(key, payload).is_some() {
                return Err(StateError::InvalidValue(
                    "duplicate recorded context source".into(),
                ));
            }
        }
        if manifest.hashes.len() != active.len() {
            return Err(StateError::InvalidValue(
                "context manifest hash set differs from active sources".into(),
            ));
        }
        Ok(Self {
            expected: Some((*hash).clone()),
            manifest,
            content: active,
        })
    }

    fn effective(&self) -> Result<RootContext, StateError> {
        let mut instructions = Vec::new();
        let mut slots = ResolvedSlots::default();
        for source in &self.manifest.sources {
            let key = source.key()?;
            let content = self.content.get(&key).ok_or_else(|| {
                StateError::InvalidValue(format!("missing recorded context source {key}"))
            })?;
            match source {
                Source::Instruction { path, label } => instructions.push(InstructionSource {
                    path: path.clone(),
                    label: label.clone(),
                    content: content.clone().ok_or_else(|| {
                        StateError::InvalidValue("missing instruction content".into())
                    })?,
                }),
                Source::Prompt {
                    prompts,
                    slot,
                    plugin,
                    name,
                } => {
                    let plugin: Arc<str> = Arc::from(plugin.as_str());
                    let name: Arc<str> = Arc::from(name.as_str());
                    let slot: Arc<str> = Arc::from(slot.as_str());
                    for prompt in prompts {
                        slots.observe(PromptSource {
                            template: Arc::from(prompt.as_str()),
                            slot: slot.clone(),
                            plugin: plugin.clone(),
                            name: name.clone(),
                            content: content.clone(),
                        });
                    }
                }
                Source::Template {
                    name,
                    plugin,
                    default,
                } => {
                    let text = content.as_deref().ok_or_else(|| {
                        StateError::InvalidValue("missing template content".into())
                    })?;
                    let template: PromptTemplate =
                        serde_json::from_str(text).map_err(invalid_value)?;
                    slots.add_template(
                        Arc::from(name.as_str()),
                        TemplateEntry {
                            plugin: Arc::from(plugin.as_str()),
                            template: Arc::new(template),
                        },
                        *default,
                    );
                }
            }
        }
        Ok(RootContext {
            instructions: Instructions::from_sources(instructions),
            slots: Arc::new(slots),
        })
    }

    fn observe(&mut self, observation: Observation<'_>) -> Result<bool, StateError> {
        let hash = digest(&encode(&observation)?);
        if self.manifest.seen_observations.contains(&hash) {
            return Ok(false);
        }
        self.manifest.seen_observations.push(hash);
        Ok(true)
    }

    fn reconcile(
        &self,
        observed: Vec<(Source, Option<String>)>,
        unknown: &BTreeSet<String>,
        slots_complete: bool,
        policy: ContextPolicy,
        root: AgentId,
    ) -> Result<(RootContext, Vec<JournalChange>, bool), StateError> {
        let unknown_or_uncollected = |source: &Source| -> Result<bool, StateError> {
            Ok(source.is_from_plugins() && (!slots_complete || unknown.contains(&source.key()?)))
        };
        let keys: Vec<_> = observed
            .iter()
            .map(|(source, _)| source.key())
            .collect::<Result<_, _>>()?;
        let observed_keys: BTreeSet<_> = keys.iter().cloned().collect();
        if observed_keys.len() != keys.len() {
            return Err(StateError::InvalidValue(
                "duplicate observed context source".into(),
            ));
        }
        let reload = matches!(policy, ContextPolicy::Reload);
        let mut next = self.clone();
        let mut changes = Vec::new();
        let mut notice = false;
        match policy {
            ContextPolicy::Reload => {
                next.manifest.sources = observed
                    .iter()
                    .filter(|(_, content)| content.is_some())
                    .map(|(source, _)| source.clone())
                    .collect();
                for source in &self.manifest.sources {
                    if unknown_or_uncollected(source)? {
                        next.manifest.sources.push(source.clone());
                    }
                }
                next.manifest.seen_observations.clear();
            }
            ContextPolicy::Admission => {
                let old: BTreeMap<_, _> = self
                    .manifest
                    .sources
                    .iter()
                    .map(|source| Ok((source.key()?, source)))
                    .collect::<Result<_, StateError>>()?;
                for ((source, content), key) in observed.iter().zip(&keys) {
                    if old.get(key).is_some_and(|previous| {
                        *previous != source || self.content.get(key) != Some(content)
                    }) {
                        notice |= next.observe(Observation::Source {
                            key,
                            observed: Some((source, content)),
                        })?;
                    }
                }
                for (key, source) in &old {
                    if !unknown_or_uncollected(source)? && !observed_keys.contains(key) {
                        notice |= next.observe(Observation::Source {
                            key,
                            observed: None,
                        })?;
                    }
                }
                let common: BTreeSet<_> = keys
                    .iter()
                    .filter(|key| old.contains_key(*key))
                    .cloned()
                    .collect();
                let recorded_order = source_order(self.manifest.sources.iter(), &common)?;
                let observed_order =
                    source_order(observed.iter().map(|(source, _)| source), &common)?;
                for (group, keys) in &observed_order {
                    if recorded_order.get(group) != Some(keys) {
                        notice |= next.observe(Observation::Order { group, keys })?;
                    }
                }
                if observed
                    .iter()
                    .zip(&keys)
                    .any(|((_, content), key)| content.is_some() && !old.contains_key(key))
                {
                    let all = observed
                        .iter()
                        .zip(&keys)
                        .filter(|((_, content), key)| content.is_some() || old.contains_key(*key))
                        .map(|(_, key)| key.clone())
                        .collect();
                    for (group, keys) in
                        source_order(observed.iter().map(|(source, _)| source), &all)?
                    {
                        next.observe(Observation::Order {
                            group: &group,
                            keys: &keys,
                        })?;
                    }
                }
                next.manifest.sources.extend(
                    observed
                        .iter()
                        .zip(&keys)
                        .filter(|((_, content), key)| content.is_some() && !old.contains_key(*key))
                        .map(|((source, _), _)| source.clone()),
                );
            }
        }
        for ((source, content), key) in observed.iter().zip(keys) {
            if content.is_some() && (reload || !self.content.contains_key(&key)) {
                if self.content.get(&key) != Some(content) {
                    let payload = source_payload(source, content)?;
                    changes.push(context_change(root, key.clone(), payload));
                }
                next.content.insert(key, content.clone());
            }
        }
        next.manifest.hashes = next
            .manifest
            .sources
            .iter()
            .map(|source| {
                let key = source.key()?;
                let content = next.content.get(&key).ok_or_else(|| {
                    StateError::InvalidValue(format!("missing recorded context source {key}"))
                })?;
                Ok((key, digest(&source_payload(source, content)?)))
            })
            .collect::<Result<_, StateError>>()?;
        let content = encode(&next.manifest)?;
        if self.expected.as_ref() != Some(&digest(&content)) {
            changes.push(context_change(root, CONTEXT_MANIFEST.into(), content));
        }
        Ok((next.effective()?, changes, notice))
    }
}

fn escape_key_component(component: &str) -> String {
    component.replace('%', "%25").replace(':', "%3A")
}

/// The keys of the hints that never answered, whose recorded content
/// stands and which are never taken as gone.
fn unanswered_keys(slots: &ResolvedSlots) -> Result<BTreeSet<String>, StateError> {
    slots
        .unanswered()
        .iter()
        .map(|source| {
            Source::Prompt {
                prompts: Vec::new(),
                slot: source.slot.to_string(),
                plugin: source.plugin.to_string(),
                name: source.name.to_string(),
            }
            .key()
        })
        .collect()
}

fn collect_sources(
    instructions: &Instructions,
    slots: &ResolvedSlots,
    slots_complete: bool,
) -> Result<Vec<(Source, Option<String>)>, StateError> {
    let mut sources: Vec<_> = instructions
        .sources
        .iter()
        .map(|source| {
            (
                Source::Instruction {
                    path: source.path.clone(),
                    label: source.label.clone(),
                },
                Some(source.content.clone()),
            )
        })
        .collect();
    if slots_complete {
        for (name, entry) in slots.templates() {
            sources.push((
                Source::Template {
                    name: name.to_string(),
                    plugin: entry.plugin.to_string(),
                    default: slots.default_template() == Some(&**name),
                },
                Some(encode(&*entry.template)?),
            ));
        }
        let mut by_key = HashMap::new();
        for source in slots.sources() {
            let address = (&source.plugin, &source.slot, &source.name);
            let index = *by_key.entry(address).or_insert(sources.len());
            if index == sources.len() {
                sources.push((
                    Source::Prompt {
                        prompts: vec![source.template.to_string()],
                        slot: source.slot.to_string(),
                        plugin: source.plugin.to_string(),
                        name: source.name.to_string(),
                    },
                    source.content.clone(),
                ));
            } else if let (Source::Prompt { prompts, .. }, content) = &mut sources[index] {
                if *content != source.content
                    || prompts.iter().any(|prompt| **prompt == *source.template)
                {
                    return Err(StateError::InvalidValue(
                        "duplicate observed context source".into(),
                    ));
                }
                prompts.push(source.template.to_string());
            }
        }
        for (source, _) in &mut sources {
            if let Source::Prompt { prompts, .. } = source {
                prompts.sort();
            }
        }
    }
    Ok(sources)
}

fn source_order<'a>(
    sources: impl Iterator<Item = &'a Source>,
    common: &BTreeSet<String>,
) -> Result<BTreeMap<String, Vec<String>>, StateError> {
    let mut order = BTreeMap::<String, Vec<String>>::new();
    for source in sources {
        let key = source.key()?;
        if common.contains(&key) {
            match source {
                Source::Instruction { .. } => order.entry(String::new()).or_default().push(key),
                Source::Prompt { prompts, slot, .. } => {
                    for prompt in prompts {
                        let group = format!("{prompt}:{slot}");
                        order.entry(group).or_default().push(key.clone());
                    }
                }
                Source::Template { .. } => {}
            }
        }
    }
    Ok(order)
}

fn source_payload(source: &Source, content: &Option<String>) -> Result<String, StateError> {
    if source.optional_payload() {
        encode(content)
    } else {
        content
            .clone()
            .ok_or_else(|| StateError::InvalidValue("missing instruction content".into()))
    }
}

fn context_change(root: AgentId, source: String, content: String) -> JournalChange {
    JournalChange {
        agent: Some(root),
        generation: 0,
        change: StateChange::Context {
            source,
            hash: digest(&content),
            content,
        },
    }
}

fn encode(value: &impl Serialize) -> Result<String, StateError> {
    serde_json::to_string(value).map_err(invalid_value)
}

fn digest(content: &str) -> String {
    format!("{:x}", Sha256::digest(content.as_bytes()))
}

fn validate_hash(hash: &str, content: &str) -> Result<(), StateError> {
    if hash != digest(content) {
        return Err(StateError::InvalidValue(
            "recorded context hash mismatch".into(),
        ));
    }
    Ok(())
}

fn invalid_value(error: serde_json::Error) -> StateError {
    StateError::InvalidValue(format!("invalid context manifest: {error}"))
}

#[cfg(test)]
mod journal_tests;
#[cfg(test)]
mod tests;
