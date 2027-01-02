use super::{
    CONTEXT_CHANGED_NOTICE, CONTEXT_MANIFEST, ContextBinding, ContextPolicy, ContextUpdate,
    MANIFEST_VERSION, Manifest, RootContext, Source, context_change, encode, manifest_hash,
    root_context,
};
use crate::{
    AgentEvent, AgentId, EventSender,
    agent::{InstructionSource, Instructions},
    journal::{JournalCommit, JournalError, SessionJournal, StoredSession},
    prompt::test_support::{TEST_PLUGIN, TEST_TEMPLATE, test_template, with_test_template},
    prompt::{PromptSource, ResolvedSlots, SlotEntry, TemplateEntry, TextId},
    session::recovery::tests::for_each_durable_prefix,
    session::writer::SessionWriter,
    state::StateError,
    template::Vars,
};
use makima_domain::ModelId;
use makima_domain::PostLevel;
use makima_storage::StateDir;
use makima_storage::session_state::{StateChange, StoredAgentLifecycle, StoredAgentRecord};
use makima_storage::test_util::test_record;
use serde_json::{Value, json};
use std::{collections::BTreeMap, path::PathBuf, sync::Arc};
use test_case::test_case;

const FIRST: &str = "first";
const SECOND: &str = "second";
const THIRD: &str = "third";
const CHANGED: &str = "changed";
const LABEL: &str = "Project instructions";
const OTHER_LABEL: &str = "Other instructions";
const PLUGIN: &str = "fixture/plugin";
const INVALID_HASH: &str = "invalid hash";
const EDITED_TEMPLATE_LINE: &str = "EDITED TEMPLATE";

struct Fixture {
    journal: Arc<SessionJournal>,
    root: AgentId,
}

fn record(id: AgentId, parent: Option<AgentId>) -> StoredAgentRecord {
    StoredAgentRecord {
        transcript_key: id.to_string(),
        ..test_record(id, parent)
    }
}

impl Fixture {
    fn new() -> Self {
        let journal = Arc::new(SessionJournal::nonpersistent());
        let root = AgentId::generate();
        journal
            .commit(JournalCommit {
                agents: vec![record(root, None)],
                ..Default::default()
            })
            .unwrap();
        Self { journal, root }
    }

    fn prepare(
        &self,
        instructions: &Instructions,
        slots: &ResolvedSlots,
        complete: bool,
        policy: ContextPolicy,
    ) -> (Arc<RootContext>, ContextUpdate) {
        ContextBinding::capture(self.journal.state_access(self.root, None))
            .unwrap()
            .prepare(instructions, slots, complete, policy)
            .unwrap()
    }

    fn commit(&self, update: ContextUpdate) {
        self.journal
            .commit(JournalCommit {
                context_updates: vec![update],
                ..Default::default()
            })
            .unwrap();
    }

    fn read(&self) -> Arc<RootContext> {
        root_context(&self.journal.state_access(self.root, None))
            .unwrap()
            .unwrap()
    }
}

fn instructions(sources: &[(&str, &str, &str)]) -> Instructions {
    Instructions::from_sources(
        sources
            .iter()
            .map(|(path, label, content)| InstructionSource {
                path: PathBuf::from(path),
                label: (*label).into(),
                content: (*content).into(),
            })
            .collect(),
    )
}

fn slots(sources: &[(&str, Option<&str>)]) -> ResolvedSlots {
    let mut slots = ResolvedSlots::default();
    for (name, content) in sources {
        slots.observe(PromptSource {
            template: Arc::from("system"),
            slot: Arc::from("conventions"),
            plugin: Arc::from(PLUGIN),
            name: (*name).into(),
            content: content.map(Into::into),
        });
    }
    slots
}

#[test]
fn empty_manifest_is_recorded_and_prepare_does_not_publish() {
    let fixture = Fixture::new();
    let access = fixture.journal.state_access(fixture.root, None);
    assert!(root_context(&access).unwrap().is_none());
    let (effective, update) = fixture.prepare(
        &Instructions::default(),
        &ResolvedSlots::default(),
        true,
        ContextPolicy::Admission,
    );
    assert!(effective.instructions.text.is_empty());
    assert!(!update.notice);
    assert_eq!(update.expected, None);
    assert_eq!(update.changes.len(), 1);
    assert!(root_context(&access).unwrap().is_none());
    fixture.commit(update);
    assert!(fixture.read().instructions.text.is_empty());
    let (_, update) = fixture.prepare(
        &Instructions::default(),
        &ResolvedSlots::default(),
        true,
        ContextPolicy::Admission,
    );
    assert!(update.expected.is_some());
    assert!(update.changes.is_empty());
}

#[test_case("a:tool_usage:b", "c%" => "prompt:a%3Atool_usage%3Ab:tool_usage:c%25"; "escape_plugin")]
#[test_case("a", "b:tool_usage:c%" => "prompt:a:tool_usage:b%3Atool_usage%3Ac%25"; "escape_name")]
fn prompt_key_escapes_separators(plugin: &str, name: &str) -> String {
    Source::Prompt {
        prompts: vec!["system".into()],
        slot: "tool_usage".into(),
        plugin: plugin.into(),
        name: name.into(),
    }
    .key()
    .unwrap()
}

#[test]
fn context_wire_keys_share_one_source_across_prompt_targets() {
    const PATH: &str = "/project/AGENTS.md";
    const INSTRUCTION_KEY: &str = "instruction:/project/AGENTS.md";
    const PROMPT_KEY: &str = "prompt:fixture/plugin:conventions:first";
    let fixture = Fixture::new();
    let instructions = instructions(&[(PATH, LABEL, FIRST)]);
    let mut prompt_slots = slots(&[("first", Some(SECOND))]);
    let mut shared = prompt_slots.sources()[0].clone();
    shared.template = Arc::from("general");
    prompt_slots.observe(shared);
    let (_, update) = fixture.prepare(&instructions, &prompt_slots, true, ContextPolicy::Admission);
    let records: BTreeMap<_, _> = update
        .changes
        .iter()
        .map(|record| match &record.change {
            StateChange::Context {
                source,
                hash,
                content,
            } => (source.as_str(), (hash, content)),
            _ => unreachable!(),
        })
        .collect();
    assert_eq!(records.len(), 3);
    assert_eq!(records[INSTRUCTION_KEY].1.as_str(), FIRST);
    assert_eq!(records[PROMPT_KEY].1.as_str(), r#""second""#);
    let mut manifest: Value = serde_json::from_str(records[CONTEXT_MANIFEST].1).unwrap();
    let observations = manifest
        .as_object_mut()
        .unwrap()
        .remove("seen_observations")
        .unwrap();
    assert_eq!(observations.as_array().unwrap().len(), 3);
    assert_eq!(
        manifest,
        json!({
            "version": 1,
            "sources": [
                {"kind": "instruction", "path": PATH, "label": LABEL},
                {"kind": "prompt", "prompts": ["general", "system"], "slot": "conventions",
                 "plugin": PLUGIN, "name": "first"}
            ],
            "hashes": {
                (INSTRUCTION_KEY): records[INSTRUCTION_KEY].0,
                (PROMPT_KEY): records[PROMPT_KEY].0,
            },
        })
    );
    fixture.commit(update);
    fixture
        .journal
        .commit(JournalCommit {
            changes: vec![context_change(
                fixture.root,
                CONTEXT_MANIFEST.into(),
                manifest.to_string(),
            )],
            ..Default::default()
        })
        .unwrap();
    let restored = fixture.read();
    for prompt in ["system", "general"] {
        assert_eq!(restored.slots.get(prompt, "conventions")[0].content, SECOND);
    }
    let (_, unchanged) =
        fixture.prepare(&instructions, &prompt_slots, true, ContextPolicy::Admission);
    assert!(!unchanged.notice);
    assert_eq!(unchanged.changes.len(), 1);
    assert!(matches!(
        &unchanged.changes[0].change,
        StateChange::Context { source, .. } if source == CONTEXT_MANIFEST
    ));
}

#[test]
fn changed_and_removed_sources_keep_recorded_text_and_labels() {
    let fixture = Fixture::new();
    let original = instructions(&[(FIRST, LABEL, FIRST), (SECOND, LABEL, SECOND)]);
    let (_, initial) = fixture.prepare(
        &original,
        &slots(&[("first", Some(FIRST))]),
        true,
        ContextPolicy::Admission,
    );
    fixture.commit(initial);
    let observed = instructions(&[(FIRST, OTHER_LABEL, CHANGED), (THIRD, LABEL, THIRD)]);
    let (effective, update) = fixture.prepare(
        &observed,
        &ResolvedSlots::default(),
        true,
        ContextPolicy::Admission,
    );
    assert!(update.notice);
    assert_eq!(effective.instructions.sources.len(), 3);
    assert_eq!(effective.instructions.sources[0].content, FIRST);
    assert_eq!(effective.instructions.sources[0].label, LABEL);
    assert_eq!(effective.instructions.sources[1].content, SECOND);
    assert_eq!(effective.instructions.sources[2].content, THIRD);
    assert_eq!(effective.slots.sources()[0].content.as_deref(), Some(FIRST));
    assert!(
        effective
            .instructions
            .loaded
            .contains_or_insert(FIRST.into())
    );
    fixture.commit(update);
    let (_, repeated) = fixture.prepare(
        &observed,
        &ResolvedSlots::default(),
        true,
        ContextPolicy::Admission,
    );
    assert!(!repeated.notice);
    assert!(repeated.changes.is_empty());
    assert_eq!(
        fixture.read().instructions.text,
        effective.instructions.text
    );
}

#[test]
fn notice_dedup_is_per_source_and_observed_hash_across_recapture() {
    let fixture = Fixture::new();
    let original = instructions(&[(FIRST, LABEL, FIRST)]);
    let (_, update) = fixture.prepare(
        &original,
        &ResolvedSlots::default(),
        true,
        ContextPolicy::Admission,
    );
    fixture.commit(update);
    for (observed, expected_notice) in [
        (vec![(FIRST, LABEL, CHANGED)], true),
        (
            vec![(FIRST, LABEL, CHANGED), (SECOND, LABEL, SECOND)],
            false,
        ),
        (vec![(FIRST, LABEL, THIRD), (SECOND, LABEL, SECOND)], true),
        (
            vec![(FIRST, LABEL, CHANGED), (SECOND, LABEL, SECOND)],
            false,
        ),
    ] {
        let (_, update) = fixture.prepare(
            &instructions(&observed),
            &ResolvedSlots::default(),
            true,
            ContextPolicy::Admission,
        );
        assert_eq!(update.notice, expected_notice);
        fixture.commit(update);
    }
    assert_eq!(fixture.read().instructions.sources[0].content, FIRST);
}

#[test]
fn appended_first_sight_sources_do_not_create_later_order_notices() {
    let fixture = Fixture::new();
    for order in [
        vec![(FIRST, LABEL, FIRST), (THIRD, LABEL, THIRD)],
        vec![
            (FIRST, LABEL, FIRST),
            (SECOND, LABEL, SECOND),
            (THIRD, LABEL, THIRD),
        ],
        vec![
            (FIRST, LABEL, FIRST),
            (SECOND, LABEL, SECOND),
            (THIRD, LABEL, THIRD),
        ],
    ] {
        let (_, update) = fixture.prepare(
            &instructions(&order),
            &ResolvedSlots::default(),
            true,
            ContextPolicy::Admission,
        );
        assert!(!update.notice);
        fixture.commit(update);
    }
    let recorded = fixture.read();
    assert_eq!(recorded.instructions.sources[1].content, THIRD);
    assert_eq!(recorded.instructions.sources[2].content, SECOND);
    let (_, reordered) = fixture.prepare(
        &instructions(&[
            (SECOND, LABEL, SECOND),
            (FIRST, LABEL, FIRST),
            (THIRD, LABEL, THIRD),
        ]),
        &ResolvedSlots::default(),
        true,
        ContextPolicy::Admission,
    );
    assert!(reordered.notice);
    fixture.commit(reordered);
    let (_, repeated) = fixture.prepare(
        &instructions(&[
            (SECOND, LABEL, SECOND),
            (FIRST, LABEL, FIRST),
            (THIRD, LABEL, THIRD),
        ]),
        &ResolvedSlots::default(),
        true,
        ContextPolicy::Admission,
    );
    assert!(!repeated.notice);
}

#[test_case(Some(""); "empty_first_content")]
#[test_case(Some(FIRST); "nonempty_first_content")]
fn unseen_absence_is_not_recorded_and_first_content_is_admitted(content: Option<&str>) {
    let fixture = Fixture::new();
    let (_, initial) = fixture.prepare(
        &Instructions::default(),
        &slots(&[("first", None)]),
        true,
        ContextPolicy::Admission,
    );
    assert!(!initial.notice);
    assert!(initial.changes.iter().all(|change| matches!(
        &change.change,
        StateChange::Context { source, .. } if source == CONTEXT_MANIFEST
    )));
    fixture.commit(initial);
    assert!(fixture.read().slots.sources().is_empty());
    let (_, repeated) = fixture.prepare(
        &Instructions::default(),
        &slots(&[("first", None)]),
        true,
        ContextPolicy::Admission,
    );
    assert!(!repeated.notice);
    assert!(repeated.changes.is_empty());
    let (effective, first_content) = fixture.prepare(
        &Instructions::default(),
        &slots(&[("first", content)]),
        true,
        ContextPolicy::Admission,
    );
    assert!(!first_content.notice);
    assert_eq!(effective.slots.sources()[0].content.as_deref(), content);
    fixture.commit(first_content);
    let (effective, absent) = fixture.prepare(
        &Instructions::default(),
        &slots(&[("first", None)]),
        true,
        ContextPolicy::Admission,
    );
    assert!(absent.notice);
    assert_eq!(effective.slots.sources()[0].content.as_deref(), content);
}

#[test_case(false; "instructions")]
#[test_case(true; "prompts")]
fn content_only_reload_changes_manifest_and_rejects_stale_no_write_update(prompt: bool) {
    let fixture = Fixture::new();
    let baseline_instructions = if prompt {
        Instructions::default()
    } else {
        instructions(&[(FIRST, LABEL, FIRST)])
    };
    let baseline_slots = if prompt {
        slots(&[("first", Some(FIRST))])
    } else {
        ResolvedSlots::default()
    };
    let (_, initial) = fixture.prepare(
        &baseline_instructions,
        &baseline_slots,
        true,
        ContextPolicy::Reload,
    );
    fixture.commit(initial);
    let binding =
        ContextBinding::capture(fixture.journal.state_access(fixture.root, None)).unwrap();
    let (_, unchanged_reload) = binding
        .prepare(
            &baseline_instructions,
            &baseline_slots,
            true,
            ContextPolicy::Reload,
        )
        .unwrap();
    assert!(unchanged_reload.changes.is_empty());
    let (_, stale) = binding
        .prepare(
            &baseline_instructions,
            &baseline_slots,
            true,
            ContextPolicy::Admission,
        )
        .unwrap();
    assert!(stale.changes.is_empty());
    let changed_instructions = if prompt {
        Instructions::default()
    } else {
        instructions(&[(FIRST, LABEL, CHANGED)])
    };
    let changed_slots = if prompt {
        slots(&[("first", Some(CHANGED))])
    } else {
        ResolvedSlots::default()
    };
    let (_, competing) = binding
        .prepare(
            &changed_instructions,
            &changed_slots,
            true,
            ContextPolicy::Reload,
        )
        .unwrap();
    assert_eq!(competing.expected, stale.expected);
    assert!(competing.changes.iter().any(|change| matches!(
        &change.change,
        StateChange::Context { source, .. } if source == CONTEXT_MANIFEST
    )));
    fixture.commit(competing);
    assert_ne!(
        manifest_hash(&fixture.journal.snapshot(), fixture.root),
        stale.expected
    );
    assert!(matches!(
        fixture.journal.commit(JournalCommit {
            context_updates: vec![stale],
            ..Default::default()
        }),
        Err(JournalError::State(StateError::Conflict))
    ));
    let recorded = fixture.read();
    if prompt {
        assert_eq!(
            recorded.slots.sources()[0].content.as_deref(),
            Some(CHANGED)
        );
    } else {
        assert_eq!(recorded.instructions.sources[0].content, CHANGED);
    }
}

#[test]
fn reload_context_recovers_complete_context_at_each_durable_prefix() {
    const MODEL: &str = "test/model";
    const CWD: &str = "/tmp";
    let directory = tempfile::tempdir().unwrap();
    let state = StateDir::from_path(directory.path().to_path_buf());
    let mut session = StoredSession::new(ModelId::parse(MODEL).unwrap(), CWD);
    let root = AgentId::generate();
    session.bind_root_id(root).unwrap();
    let writer = SessionWriter::open_session(&state, &session).unwrap();
    let fixture = Fixture {
        journal: Arc::new(SessionJournal::from_session(&session).unwrap()),
        root,
    };
    fixture.journal.bind_writer(writer.clone()).unwrap();

    let (_, initial) = fixture.prepare(
        &instructions(&[(FIRST, LABEL, FIRST)]),
        &slots(&[(FIRST, Some(FIRST))]),
        true,
        ContextPolicy::Admission,
    );
    fixture.commit(initial);
    let baseline = manifest_hash(&fixture.journal.snapshot(), root).unwrap();
    smol::block_on(writer.append(Vec::new())).unwrap();
    let (_, reload) = fixture.prepare(
        &instructions(&[(FIRST, LABEL, CHANGED)]),
        &slots(&[(FIRST, Some(CHANGED))]),
        true,
        ContextPolicy::Reload,
    );
    fixture.commit(reload);
    let reloaded = manifest_hash(&fixture.journal.snapshot(), root).unwrap();
    assert_ne!(baseline, reloaded);
    smol::block_on(writer.append(Vec::new())).unwrap();
    smol::block_on(writer.close()).unwrap();

    let (mut saw_baseline, mut saw_reload) = (false, false);
    for_each_durable_prefix(&state, session.id, false, |candidate| {
        let session = candidate.session();
        if session.root_agent_id() != Some(root) {
            return;
        }
        let state = session.latest_state().unwrap();
        let manifest = state
            .scopes
            .get(&Some(root))
            .and_then(|scope| scope.context.get(CONTEXT_MANIFEST));
        let context = root_context(&candidate.journal().state_access(root, None)).unwrap();
        let Some(manifest) = manifest else {
            assert!(context.is_none());
            return;
        };
        let expected = if manifest.hash == baseline {
            saw_baseline = true;
            FIRST
        } else {
            assert_eq!(manifest.hash, reloaded);
            saw_reload = true;
            CHANGED
        };
        let context = context.unwrap();
        assert_eq!(context.instructions.sources.len(), 1);
        assert_eq!(context.instructions.sources[0].content, expected);
        assert_eq!(context.slots.sources().len(), 1);
        assert_eq!(
            context.slots.sources()[0].content.as_deref(),
            Some(expected)
        );
    });
    assert!(saw_baseline && saw_reload);
}

#[test]
fn internally_valid_source_replacement_must_match_manifest_payload_hash() {
    let fixture = Fixture::new();
    let (_, initial) = fixture.prepare(
        &instructions(&[(FIRST, LABEL, FIRST)]),
        &ResolvedSlots::default(),
        true,
        ContextPolicy::Admission,
    );
    fixture.commit(initial);
    let source = Source::Instruction {
        path: FIRST.into(),
        label: LABEL.into(),
    };
    fixture
        .journal
        .commit(JournalCommit {
            changes: vec![context_change(
                fixture.root,
                source.key().unwrap(),
                CHANGED.into(),
            )],
            ..Default::default()
        })
        .unwrap();
    assert!(matches!(
        root_context(&fixture.journal.state_access(fixture.root, None)),
        Err(StateError::InvalidValue(_))
    ));
}

#[test_case(Some(""), None; "empty_to_absent")]
#[test_case(Some(FIRST), None; "content_to_absent")]
fn prompt_absence_is_frozen_distinct_from_empty_and_reloadable(
    recorded: Option<&str>,
    observed: Option<&str>,
) {
    let fixture = Fixture::new();
    let (_, initial) = fixture.prepare(
        &Instructions::default(),
        &slots(&[("first", recorded)]),
        true,
        ContextPolicy::Admission,
    );
    fixture.commit(initial);
    let (effective, changed) = fixture.prepare(
        &Instructions::default(),
        &slots(&[("first", observed)]),
        true,
        ContextPolicy::Admission,
    );
    assert!(changed.notice);
    assert_eq!(effective.slots.sources()[0].content.as_deref(), recorded);
    assert_eq!(
        effective.slots.get("system", "conventions").len(),
        usize::from(recorded.is_some())
    );
    fixture.commit(changed);
    let (effective, reload) = fixture.prepare(
        &Instructions::default(),
        &slots(&[("first", observed)]),
        true,
        ContextPolicy::Reload,
    );
    assert!(!reload.notice);
    assert!(effective.slots.sources().is_empty());
    fixture.commit(reload);
    assert!(fixture.read().slots.sources().is_empty());
    let (_, changed_again) = fixture.prepare(
        &Instructions::default(),
        &slots(&[("first", recorded)]),
        true,
        ContextPolicy::Admission,
    );
    assert!(!changed_again.notice);
}

#[test_case(ContextPolicy::Admission; "admission")]
#[test_case(ContextPolicy::Reload; "reload")]
fn incomplete_collection_preserves_all_prompt_sources(policy: ContextPolicy) {
    let fixture = Fixture::new();
    let (_, update) = fixture.prepare(
        &Instructions::default(),
        &slots(&[("first", Some(FIRST)), ("second", None)]),
        true,
        ContextPolicy::Admission,
    );
    fixture.commit(update);
    let (effective, update) = fixture.prepare(
        &instructions(&[(FIRST, LABEL, FIRST)]),
        &slots(&[("first", Some(CHANGED)), ("third", Some(SECOND))]),
        false,
        policy,
    );
    assert!(!update.notice);
    assert_eq!(effective.instructions.sources.len(), 1);
    let sources = effective.slots.sources();
    assert_eq!(sources.len(), 1);
    assert_eq!(sources[0].content.as_deref(), Some(FIRST));
    fixture.commit(update);
    assert_eq!(fixture.read().slots.sources().len(), 1);
}

/// A hint that never answered keeps what was recorded for it, and
/// nothing else waits for it: an admission does not take it as gone, and
/// a reload takes every other source as it is now.
#[test_case(ContextPolicy::Admission; "admission")]
#[test_case(ContextPolicy::Reload; "reload")]
fn an_unanswered_hint_keeps_only_its_own_record(policy: ContextPolicy) {
    let fixture = Fixture::new();
    let (_, update) = fixture.prepare(
        &Instructions::default(),
        &slots(&[("first", Some(FIRST)), ("second", Some(SECOND))]),
        true,
        ContextPolicy::Admission,
    );
    fixture.commit(update);
    let mut live = slots(&[("second", Some(CHANGED))]);
    live.mark_unanswered(PromptSource {
        template: Arc::from("system"),
        slot: Arc::from("conventions"),
        plugin: Arc::from(PLUGIN),
        name: "first".into(),
        content: None,
    });
    let reload = matches!(policy, ContextPolicy::Reload);
    let (effective, update) = fixture.prepare(&Instructions::default(), &live, true, policy);
    assert_eq!(update.notice, !reload);
    let contents: BTreeMap<_, _> = effective
        .slots
        .sources()
        .iter()
        .map(|source| (source.name.to_string(), source.content.clone()))
        .collect();
    let second = if reload { CHANGED } else { SECOND };
    assert_eq!(
        contents,
        BTreeMap::from([
            ("first".to_string(), Some(FIRST.to_string())),
            ("second".to_string(), Some(second.to_string())),
        ])
    );
}

#[test]
fn reload_exact_empty_manifest_drops_orphans_and_resets_notice_dedup() {
    let fixture = Fixture::new();
    let (_, initial) = fixture.prepare(
        &instructions(&[(FIRST, LABEL, FIRST)]),
        &slots(&[("first", Some(FIRST))]),
        true,
        ContextPolicy::Admission,
    );
    fixture.commit(initial);
    let (_, reload) = fixture.prepare(
        &Instructions::default(),
        &ResolvedSlots::default(),
        true,
        ContextPolicy::Reload,
    );
    fixture.commit(reload);
    assert!(fixture.read().instructions.sources.is_empty());
    assert!(fixture.read().slots.sources().is_empty());
    let (_, first_sight) = fixture.prepare(
        &instructions(&[(FIRST, OTHER_LABEL, CHANGED)]),
        &slots(&[("first", None)]),
        true,
        ContextPolicy::Admission,
    );
    assert!(!first_sight.notice);
    fixture.commit(first_sight);
    assert_eq!(fixture.read().instructions.sources[0].content, CHANGED);
    assert!(fixture.read().slots.sources().is_empty());
}

#[test]
fn descendant_reads_root_after_validating_own_access_and_latest_ancestry() {
    let fixture = Fixture::new();
    let child = AgentId::generate();
    fixture
        .journal
        .commit(JournalCommit {
            agents: vec![record(child, Some(fixture.root))],
            ..Default::default()
        })
        .unwrap();
    let (_, update) = fixture.prepare(
        &instructions(&[(FIRST, LABEL, FIRST)]),
        &ResolvedSlots::default(),
        true,
        ContextPolicy::Admission,
    );
    fixture.commit(update);
    let child_access = fixture.journal.state_access(child, None);
    assert_eq!(
        root_context(&child_access)
            .unwrap()
            .unwrap()
            .instructions
            .sources[0]
            .content,
        FIRST
    );
    assert!(matches!(
        ContextBinding::capture(child_access.clone()),
        Err(StateError::InvalidValue(_))
    ));
    let read_only = child_access.clone().read_only();
    assert!(root_context(&read_only).unwrap().is_some());
    fixture
        .journal
        .commit(JournalCommit {
            state_epoch_agents: [child].into(),
            ..Default::default()
        })
        .unwrap();
    assert!(matches!(
        root_context(&child_access),
        Err(StateError::StaleAccess)
    ));
    let refreshed = fixture.journal.state_access(child, None);
    let mut retired = record(child, Some(fixture.root));
    retired.lifecycle = StoredAgentLifecycle::Retired;
    fixture
        .journal
        .commit(JournalCommit {
            agents: vec![retired],
            ..Default::default()
        })
        .unwrap();
    assert!(matches!(
        root_context(&refreshed),
        Err(StateError::StaleAccess)
    ));
}

#[test_case(true; "manifest")]
#[test_case(false; "source")]
fn corrupted_active_hashes_are_rejected_but_raw_baseline_remains_available(manifest: bool) {
    let fixture = Fixture::new();
    let (_, update) = fixture.prepare(
        &instructions(&[(FIRST, LABEL, FIRST)]),
        &ResolvedSlots::default(),
        true,
        ContextPolicy::Admission,
    );
    fixture.commit(update);
    let mut state = fixture.journal.lock();
    let mut record = state
        .snapshot
        .state
        .iter()
        .rev()
        .find(|record| {
            matches!(&record.change, StateChange::Context { source, .. }
                    if (source == CONTEXT_MANIFEST) == manifest)
        })
        .unwrap()
        .clone();
    let StateChange::Context { hash, .. } = &mut record.change else {
        unreachable!()
    };
    *hash = INVALID_HASH.into();
    state.snapshot.state.push(record);
    drop(state);
    assert!(matches!(
        root_context(&fixture.journal.state_access(fixture.root, None)),
        Err(StateError::InvalidValue(_))
    ));
    if manifest {
        assert_eq!(
            manifest_hash(&fixture.journal.lock().snapshot, fixture.root).as_deref(),
            Some(INVALID_HASH)
        );
    }
}

#[test]
fn unknown_manifest_versions_and_missing_active_sources_are_rejected() {
    let fixture = Fixture::new();
    let access = fixture.journal.state_access(fixture.root, None);
    for manifest in [
        Manifest {
            version: u32::MAX,
            sources: Vec::new(),
            hashes: BTreeMap::new(),
            seen_observations: Vec::new(),
        },
        Manifest {
            version: MANIFEST_VERSION,
            sources: vec![Source::Instruction {
                path: FIRST.into(),
                label: LABEL.into(),
            }],
            hashes: BTreeMap::new(),
            seen_observations: Vec::new(),
        },
    ] {
        fixture
            .journal
            .commit(JournalCommit {
                changes: vec![context_change(
                    fixture.root,
                    CONTEXT_MANIFEST.into(),
                    encode(&manifest).unwrap(),
                )],
                ..Default::default()
            })
            .unwrap();
        assert!(matches!(
            root_context(&access),
            Err(StateError::InvalidValue(_))
        ));
    }
}

#[test]
fn prompt_order_is_compared_per_bucket_and_retains_named_identity() {
    let fixture = Fixture::new();
    let mut initial = slots(&[("first", Some(FIRST)), ("second", Some(SECOND))]);
    initial.observe(PromptSource {
        template: Arc::from("general"),
        slot: Arc::from("tone"),
        plugin: Arc::from(PLUGIN),
        name: "default".into(),
        content: Some(SECOND.into()),
    });
    let (_, update) = fixture.prepare(
        &Instructions::default(),
        &initial,
        true,
        ContextPolicy::Admission,
    );
    fixture.commit(update);
    let mut with_new_bucket = initial.clone();
    with_new_bucket.observe(PromptSource {
        template: Arc::from("system"),
        slot: Arc::from("identity"),
        plugin: Arc::from(PLUGIN),
        name: "default".into(),
        content: Some(THIRD.into()),
    });
    for _ in 0..2 {
        let (_, update) = fixture.prepare(
            &Instructions::default(),
            &with_new_bucket,
            true,
            ContextPolicy::Admission,
        );
        assert!(!update.notice);
        fixture.commit(update);
    }
    let mut reversed = slots(&[("second", Some(SECOND)), ("first", Some(FIRST))]);
    for source in with_new_bucket.sources() {
        if &*source.slot != "conventions" {
            reversed.observe(source.clone());
        }
    }
    let (effective, update) = fixture.prepare(
        &Instructions::default(),
        &reversed,
        true,
        ContextPolicy::Admission,
    );
    assert!(update.notice);
    let conventions: Vec<_> = effective
        .slots
        .sources()
        .iter()
        .filter(|source| &*source.slot == "conventions")
        .collect();
    assert_eq!(conventions[0].name.as_ref(), "first");
    assert_eq!(conventions[1].name.as_ref(), "second");
    assert_eq!(conventions[1].content.as_deref(), Some(SECOND));
    fixture.commit(update);
    let (_, repeated) = fixture.prepare(
        &Instructions::default(),
        &reversed,
        true,
        ContextPolicy::Admission,
    );
    assert!(!repeated.notice);
}

#[test]
fn aborted_preparation_does_not_consume_notice_and_duplicates_are_rejected() {
    let fixture = Fixture::new();
    let (_, initial) = fixture.prepare(
        &Instructions::default(),
        &slots(&[("first", Some(FIRST))]),
        true,
        ContextPolicy::Admission,
    );
    fixture.commit(initial);
    let binding =
        ContextBinding::capture(fixture.journal.state_access(fixture.root, None)).unwrap();
    let (_, first) = binding
        .prepare(
            &Instructions::default(),
            &slots(&[("first", Some(CHANGED))]),
            true,
            ContextPolicy::Admission,
        )
        .unwrap();
    let (_, repeated) = binding
        .prepare(
            &Instructions::default(),
            &slots(&[("first", Some(CHANGED))]),
            true,
            ContextPolicy::Admission,
        )
        .unwrap();
    assert!(first.notice);
    assert!(repeated.notice);
    assert_eq!(first.expected, repeated.expected);
    assert!(matches!(
        binding.prepare(
            &Instructions::default(),
            &slots(&[("first", Some(FIRST)), ("first", None)]),
            true,
            ContextPolicy::Admission,
        ),
        Err(StateError::InvalidValue(_))
    ));
}

#[test]
fn unreferenced_context_records_are_ignored_even_with_invalid_hashes() {
    let fixture = Fixture::new();
    let (_, initial) = fixture.prepare(
        &Instructions::default(),
        &ResolvedSlots::default(),
        true,
        ContextPolicy::Admission,
    );
    fixture.commit(initial);
    let mut orphan = context_change(fixture.root, FIRST.into(), CHANGED.into());
    if let StateChange::Context { hash, .. } = &mut orphan.change {
        *hash = INVALID_HASH.into();
    }
    fixture
        .journal
        .commit(JournalCommit {
            changes: vec![orphan],
            ..Default::default()
        })
        .unwrap();
    assert!(fixture.read().instructions.sources.is_empty());
    assert!(fixture.read().slots.sources().is_empty());
}

#[test]
fn notice_is_an_unscoped_root_post_and_silent_updates_emit_nothing() {
    let fixture = Fixture::new();
    let (_, initial) = fixture.prepare(
        &instructions(&[(FIRST, LABEL, FIRST)]),
        &ResolvedSlots::default(),
        true,
        ContextPolicy::Admission,
    );
    let (tx, rx) = flume::unbounded();
    let sender = EventSender::new(tx);
    initial.notify(&sender);
    assert!(rx.try_recv().is_err());
    fixture.commit(initial);
    let (_, changed) = fixture.prepare(
        &instructions(&[(FIRST, LABEL, CHANGED)]),
        &ResolvedSlots::default(),
        true,
        ContextPolicy::Admission,
    );
    changed.notify(&sender);
    let envelope = rx.try_recv().unwrap();
    assert!(envelope.subagent.is_none());
    let AgentEvent::Post(post) = envelope.event else {
        panic!("expected context notice post");
    };
    assert_eq!(post.text, CONTEXT_CHANGED_NOTICE);
    assert_eq!(post.level, PostLevel::Warn);
    assert!(post.agent.is_none());
    assert!(rx.try_recv().is_err());
}

fn system_prompt(context: &RootContext) -> String {
    context.slots.assemble_default("", &Vars::new())
}

fn edited_template() -> ResolvedSlots {
    let mut slots = ResolvedSlots::default();
    let mut template = test_template();
    template.text = format!("{EDITED_TEMPLATE_LINE}\n{}", template.text);
    slots.add_template(
        Arc::from(TEST_TEMPLATE),
        TemplateEntry {
            plugin: Arc::from(TEST_PLUGIN),
            template: Arc::new(template),
        },
        true,
    );
    slots
}

#[test]
fn recorded_template_outlives_its_plugin_until_reload() {
    let fixture = Fixture::new();
    let live = with_test_template();
    let (started, update) = fixture.prepare(
        &Instructions::default(),
        &live,
        true,
        ContextPolicy::Admission,
    );
    let prompt = system_prompt(&started);
    assert!(!prompt.is_empty());
    fixture.commit(update);

    let gone = ResolvedSlots::default();
    let (resumed, update) = fixture.prepare(
        &Instructions::default(),
        &gone,
        true,
        ContextPolicy::Admission,
    );
    assert!(update.notice);
    assert_eq!(resumed.slots.default_template(), Some(TEST_TEMPLATE));
    assert_eq!(system_prompt(&resumed), prompt);
    fixture.commit(update);
    assert_eq!(system_prompt(&fixture.read()), prompt);

    let (reloaded, update) =
        fixture.prepare(&Instructions::default(), &gone, true, ContextPolicy::Reload);
    assert_eq!(reloaded.slots.default_template(), None);
    assert!(system_prompt(&reloaded).is_empty());
    fixture.commit(update);
}

#[test]
fn edited_template_waits_for_reload() {
    let fixture = Fixture::new();
    let (started, update) = fixture.prepare(
        &Instructions::default(),
        &with_test_template(),
        true,
        ContextPolicy::Admission,
    );
    let prompt = system_prompt(&started);
    fixture.commit(update);

    let (kept, update) = fixture.prepare(
        &Instructions::default(),
        &edited_template(),
        true,
        ContextPolicy::Admission,
    );
    assert!(update.notice);
    assert_eq!(system_prompt(&kept), prompt);
    fixture.commit(update);

    let (reloaded, _) = fixture.prepare(
        &Instructions::default(),
        &edited_template(),
        true,
        ContextPolicy::Reload,
    );
    assert!(system_prompt(&reloaded).starts_with(EDITED_TEMPLATE_LINE));
}

#[test]
fn session_saved_before_templates_takes_the_current_default() {
    let fixture = Fixture::new();
    let (_, update) = fixture.prepare(
        &Instructions::default(),
        &slots(&[(FIRST, Some(SECOND))]),
        true,
        ContextPolicy::Admission,
    );
    fixture.commit(update);
    assert_eq!(fixture.read().slots.default_template(), None);

    let mut current = with_test_template();
    current.insert(
        TEST_TEMPLATE,
        "conventions",
        SlotEntry {
            plugin: Arc::from(PLUGIN),
            name: FIRST.into(),
            content: SECOND.into(),
        },
    );
    let (resumed, update) = fixture.prepare(
        &Instructions::default(),
        &current,
        true,
        ContextPolicy::Admission,
    );
    assert!(!update.notice);
    assert_eq!(resumed.slots.default_template(), Some(TEST_TEMPLATE));
    assert!(system_prompt(&resumed).contains(SECOND));
}

#[test]
fn texts_come_from_the_live_plugins() {
    let fixture = Fixture::new();
    let mut live = with_test_template();
    live.set_text(TextId::Environment, Arc::from(SECOND));
    let (effective, update) = fixture.prepare(
        &Instructions::default(),
        &live,
        true,
        ContextPolicy::Admission,
    );
    assert_eq!(effective.slots.text(TextId::Environment), Some(SECOND));
    fixture.commit(update);
    assert_eq!(fixture.read().slots.text(TextId::Environment), None);
}
