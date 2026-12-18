use super::{
    APPROVED_SHA_MISMATCH, PLAN_PATH_MISMATCH, content_sha256, plan_entries, restore_plan_file,
};
use crate::{
    ToolOutput,
    journal::{JournalCommit, SessionJournal},
    state::StateError,
};
#[cfg(windows)]
use crate::{journal::SessionJournalSnapshot, test_util::test_symlink};
use makima_domain::id::AgentId;
use makima_domain::{ModelId, ModelSelectionPatch, ModelSettingsPatch, ThinkingConfig};
use makima_providers::{Message, TokenUsage};
use makima_storage::StateDir;
use makima_storage::session_state::StoredAgentConfig;
use makima_storage::session_state::{MAX_PLUGIN_VALUE_BYTES, StoredAgentRecord};
use makima_storage::sessions::Session;
use makima_storage::test_util::test_record;
use makima_storage::{
    plans::ApprovedPlan, plans::PLAN_STATE_KEY, plans::PLAN_STATE_VERSION, plans::PlanEntry,
    plans::PlanSlot, session_state::SessionStateView, session_state::StoredPluginValue,
    session_state::StoredScopeState,
};
#[cfg(windows)]
use std::path::Path;
use std::{collections::BTreeMap, fs, sync::Arc};
use test_case::test_case;

#[cfg(windows)]
const WINDOWS_TEST_MODEL: &str = "test/model";

const APPROVED_CONTENT: &str = "# Approved\nPreserve these exact bytes.\n";
const MUTATED_CONTENT: &str = "disk changed after approval";

#[cfg(windows)]
fn approved_plan_snapshot(path: &Path) -> (SessionJournalSnapshot, AgentId) {
    let agent = AgentId::generate();
    let registry = crate::ModeRegistry::builtin();
    let mode = crate::AgentMode::Plan(path.to_path_buf());
    let config = StoredAgentConfig {
        cwd: path.parent().unwrap().display().to_string(),
        model: ModelId::parse(WINDOWS_TEST_MODEL).unwrap(),
        thinking: None,
        fast: false,
        workflow: false,
        compaction: None,
        mode: registry.current(&mode).stored_snapshot(&mode),
        options: Default::default(),
    };
    let entry = PlanEntry {
        path: path.to_path_buf(),
        written: true,
        approved: Some(ApprovedPlan {
            content: APPROVED_CONTENT.into(),
            sha256: content_sha256(APPROVED_CONTENT),
        }),
        staged_model: None,
        model_picked: false,
    };
    let mut session =
        Session::<Message, TokenUsage, ToolOutput>::new(config.model.clone(), &config.cwd);
    session.bind_root_id(agent).unwrap();
    session.push_state(makima_storage::session_state::StoredStateRecord {
        seq: 1,
        agent: Some(agent),
        generation: 0,
        change: makima_storage::session_state::StateChange::Config(config),
    });
    session.push_state(makima_storage::session_state::StoredStateRecord {
        seq: 2,
        agent: None,
        generation: 0,
        change: makima_storage::session_state::StateChange::Plugin {
            key: PLAN_STATE_KEY.into(),
            version: PLAN_STATE_VERSION,
            value: Some(serde_json::to_value(PlanSlot::from([(agent, entry)])).unwrap()),
        },
    });
    (
        SessionJournal::from_session(&session).unwrap().snapshot(),
        agent,
    )
}

#[cfg(windows)]
#[test_case(Some(APPROVED_CONTENT); "matching_readonly_plan_is_not_rewritten")]
#[test_case(None; "missing_approved_plan_is_recreated")]
#[test_case(Some(MUTATED_CONTENT); "changed_approved_plan_is_restored")]
fn windows_resume_preserves_approved_plan_authority(existing: Option<&str>) {
    let directory = tempfile::tempdir().unwrap();
    let base = directory.path().canonicalize().unwrap();
    let path = base.join("nested/plan.md");
    if let Some(content) = existing {
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, content).unwrap();
    }
    let matching = existing == Some(APPROVED_CONTENT);
    let before = matching.then(|| {
        let metadata = fs::metadata(&path).unwrap();
        let original = metadata.permissions();
        let mut permissions = original.clone();
        permissions.set_readonly(true);
        fs::set_permissions(&path, permissions).unwrap();
        (metadata.created().unwrap(), original)
    });
    let (snapshot, agent) = approved_plan_snapshot(&path);
    let view = snapshot.fold().unwrap();
    let config = view.scopes[&Some(agent)].config.as_ref().unwrap();
    let restored = super::prepare_restore_for_agent(
        &view,
        agent,
        &config.mode,
        &crate::ModeRegistry::builtin(),
    )
    .unwrap();
    assert_eq!(restored.mode.plan_path(), Some(path.as_path()));
    assert!(restored.warning.is_none());
    assert_eq!(fs::read_to_string(&path).unwrap(), APPROVED_CONTENT);
    if let Some((created, original)) = before {
        let metadata = fs::metadata(&path).unwrap();
        assert!(metadata.permissions().readonly());
        assert_eq!(metadata.created().unwrap(), created);
        fs::set_permissions(&path, original).unwrap();
    }
}

#[cfg(windows)]
#[test_case(false; "invalid_approval_hash")]
#[test_case(true; "configured_plan_path_disagrees")]
fn windows_invalid_plan_projection_preserves_existing_files(path_mismatch: bool) {
    let directory = tempfile::tempdir().unwrap();
    let base = directory.path().canonicalize().unwrap();
    let path = base.join("plan.md");
    let other = base.join("other.md");
    fs::write(&path, MUTATED_CONTENT).unwrap();
    let (snapshot, agent) = approved_plan_snapshot(&path);
    let mut view = snapshot.fold().unwrap();
    if path_mismatch {
        view.scopes
            .get_mut(&Some(agent))
            .unwrap()
            .config
            .as_mut()
            .unwrap()
            .mode
            .restrict_write_to = Some(other.clone());
    } else {
        let mut entries = plan_entries(&view).unwrap();
        entries
            .get_mut(&agent)
            .unwrap()
            .approved
            .as_mut()
            .unwrap()
            .sha256 = content_sha256(MUTATED_CONTENT);
        view.scopes
            .get_mut(&None)
            .unwrap()
            .plugins
            .get_mut(PLAN_STATE_KEY)
            .unwrap()
            .value = Some(serde_json::to_value(entries).unwrap());
    }
    let mode = view.scopes[&Some(agent)]
        .config
        .as_ref()
        .unwrap()
        .mode
        .clone();
    let restored =
        super::prepare_restore_for_agent(&view, agent, &mode, &crate::ModeRegistry::builtin())
            .unwrap();
    assert!(crate::modes::is_read_only_fallback(&restored.mode));
    assert!(restored.warning.is_some());
    assert_eq!(fs::read_to_string(&path).unwrap(), MUTATED_CONTENT);
    assert!(!other.exists());
}

#[cfg(windows)]
#[test_case(false; "destination_symlink")]
#[test_case(true; "parent_directory_symlink")]
fn windows_plan_projection_rejects_reparse_paths(parent: bool) {
    use std::os::windows::fs::{symlink_dir, symlink_file};
    let directory = tempfile::tempdir().unwrap();
    let base = directory.path().canonicalize().unwrap();
    let outside = base.join("outside");
    fs::create_dir(&outside).unwrap();
    let sentinel = outside.join("plan.md");
    fs::write(&sentinel, MUTATED_CONTENT).unwrap();
    let destination = base.join("plans");
    let path = destination.join("plan.md");
    let linked = if parent {
        test_symlink(
            |target, path| symlink_dir(target, path),
            &outside,
            &destination,
        )
    } else {
        fs::create_dir(&destination).unwrap();
        test_symlink(|target, path| symlink_file(target, path), &sentinel, &path)
    };
    if !linked {
        return;
    }
    let (snapshot, agent) = approved_plan_snapshot(&path);
    let view = snapshot.fold().unwrap();
    let mode = &view.scopes[&Some(agent)].config.as_ref().unwrap().mode;
    let restored =
        super::prepare_restore_for_agent(&view, agent, mode, &crate::ModeRegistry::builtin())
            .unwrap();
    assert!(crate::modes::is_read_only_fallback(&restored.mode));
    assert!(restored.warning.is_some());
    assert_eq!(fs::read_to_string(sentinel).unwrap(), MUTATED_CONTENT);
}

#[cfg(unix)]
#[test_case(false; "rewrites_mutated_file")]
#[test_case(true; "recreates_missing_file")]
fn restores_exact_approved_bytes(missing: bool) {
    let directory = tempfile::tempdir().unwrap();
    let base = directory.path().canonicalize().unwrap();
    let path = base.join("nested/plan.md");
    if !missing {
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, MUTATED_CONTENT).unwrap();
    }
    let entry = PlanEntry {
        path: path.clone(),
        written: true,
        approved: Some(ApprovedPlan {
            content: APPROVED_CONTENT.into(),
            sha256: content_sha256(APPROVED_CONTENT),
        }),
        staged_model: None,
        model_picked: false,
    };
    restore_plan_file(&entry).unwrap();
    assert_eq!(fs::read_to_string(path).unwrap(), APPROVED_CONTENT);
}

#[test]
fn invalid_hash_does_not_replace_disk_content() {
    let directory = tempfile::tempdir().unwrap();
    let base = directory.path().canonicalize().unwrap();
    let path = base.join("plan.md");
    fs::write(&path, MUTATED_CONTENT).unwrap();
    let entry = PlanEntry {
        path: path.clone(),
        written: true,
        approved: Some(ApprovedPlan {
            content: APPROVED_CONTENT.into(),
            sha256: content_sha256(MUTATED_CONTENT),
        }),
        staged_model: None,
        model_picked: false,
    };
    assert!(restore_plan_file(&entry).is_err());
    assert_eq!(fs::read_to_string(path).unwrap(), MUTATED_CONTENT);
}

#[test_case(false; "missing_active_plan_slot")]
#[test_case(true; "missing_inactive_plan_slot")]
fn missing_plan_slot_never_restores_plan_authority(build: bool) {
    let registry = crate::ModeRegistry::builtin();
    let mode = if build {
        crate::AgentMode::Build
    } else {
        crate::AgentMode::Plan("plan.md".into())
    };
    let snapshot = registry.current(&mode).stored_snapshot(&mode);
    let view = SessionStateView::default();
    let restored =
        super::prepare_restore_for_agent(&view, AgentId::generate(), &snapshot, &registry).unwrap();
    assert_eq!(crate::modes::is_read_only_fallback(&restored.mode), !build);
    assert_eq!(restored.warning.is_some(), !build);
}

#[test_case(false, PLAN_PATH_MISMATCH; "active_plan_path_mismatch")]
#[test_case(true, APPROVED_SHA_MISMATCH; "build_with_tampered_approved_plan")]
fn restore_failure_falls_back_to_read_only_without_replacing_slot(build: bool, reason: &str) {
    let directory = tempfile::tempdir().unwrap();
    let base = directory.path().canonicalize().unwrap();
    let root = AgentId::generate();
    let path = base.join("plan.md");
    fs::write(&path, MUTATED_CONTENT).unwrap();
    let entry = PlanEntry {
        path: path.clone(),
        written: true,
        approved: Some(ApprovedPlan {
            content: APPROVED_CONTENT.into(),
            sha256: content_sha256(MUTATED_CONTENT),
        }),
        staged_model: None,
        model_picked: false,
    };
    let view = SessionStateView {
        scopes: BTreeMap::from([(
            None,
            StoredScopeState {
                plugins: BTreeMap::from([(
                    PLAN_STATE_KEY.into(),
                    StoredPluginValue {
                        revision: 1,
                        version: PLAN_STATE_VERSION,
                        value: Some(serde_json::to_value(PlanSlot::from([(root, entry)])).unwrap()),
                    },
                )]),
                ..Default::default()
            },
        )]),
        ..Default::default()
    };
    let registry = crate::ModeRegistry::builtin();
    let mode = if build {
        crate::AgentMode::Build
    } else {
        crate::AgentMode::Plan(base.join("other.md"))
    };
    let snapshot = registry.current(&mode).stored_snapshot(&mode);
    let before = view.clone();
    let restored = super::prepare_restore_for_agent(&view, root, &snapshot, &registry).unwrap();
    assert!(crate::modes::is_read_only_fallback(&restored.mode));
    let warning = restored.warning.unwrap();
    assert!(warning.contains(reason), "{warning}");
    assert_eq!(fs::read_to_string(path).unwrap(), MUTATED_CONTENT);
    assert_eq!(view, before);
}

#[test_case(false, true; "approved_relative_root")]
#[test_case(true, true; "approved_relative_child")]
#[test_case(false, false; "missing_unapproved_root")]
#[test_case(true, false; "missing_unapproved_child")]
fn disk_resume_resolves_agent_cwd_and_never_admits_missing_written_plan(
    child: bool,
    approved: bool,
) {
    let directory = tempfile::tempdir().unwrap();
    let base = directory.path().canonicalize().unwrap();
    let cwd = base.join("agent-cwd");
    fs::create_dir_all(&cwd).unwrap();
    let root = AgentId::generate();
    let agent = if child { AgentId::generate() } else { root };
    let relative = "nested/relative-plan.md";
    let mode = crate::AgentMode::Plan(relative.into());
    let registry = crate::ModeRegistry::builtin();
    let stored = StoredAgentConfig {
        cwd: cwd.display().to_string(),
        model: ModelId::new("test", "model"),
        thinking: None,
        fast: false,
        workflow: false,
        compaction: None,
        mode: registry.current(&mode).stored_snapshot(&mode),
        options: Default::default(),
    };
    let entry = PlanEntry {
        path: relative.into(),
        written: true,
        approved: approved.then(|| ApprovedPlan {
            content: APPROVED_CONTENT.into(),
            sha256: content_sha256(APPROVED_CONTENT),
        }),
        staged_model: None,
        model_picked: false,
    };
    let mut session =
        Session::<Message, TokenUsage, ToolOutput>::new(ModelId::new("test", "model"), &stored.cwd);
    session.bind_root_id(root).unwrap();
    if child {
        session.push_agent_revision(
            1,
            StoredAgentRecord {
                created_seq: 1,
                updated_seq: 1,
                ..test_record(agent, Some(root))
            },
        );
    }
    session.push_state(makima_storage::session_state::StoredStateRecord {
        seq: 2,
        agent: Some(agent),
        generation: 0,
        change: makima_storage::session_state::StateChange::Config(stored.clone()),
    });
    session.push_state(makima_storage::session_state::StoredStateRecord {
        seq: 3,
        agent: None,
        generation: 0,
        change: makima_storage::session_state::StateChange::Plugin {
            key: PLAN_STATE_KEY.into(),
            version: PLAN_STATE_VERSION,
            value: Some(serde_json::to_value(PlanSlot::from([(agent, entry.clone())])).unwrap()),
        },
    });
    let state = StateDir::from_path(base.as_path().to_path_buf());
    session.save(&state).unwrap();
    let resumed = Session::<Message, TokenUsage, ToolOutput>::load(session.id, &state).unwrap();
    let view = resumed.latest_state().unwrap();
    let restored = super::prepare_restore_for_agent(&view, agent, &stored.mode, &registry).unwrap();
    let absolute = cwd.join(relative);
    if approved {
        assert_eq!(restored.mode.plan_path(), Some(absolute.as_path()));
        assert_eq!(fs::read_to_string(&absolute).unwrap(), APPROVED_CONTENT);
        assert!(restored.warning.is_none());
    } else {
        assert!(crate::modes::is_read_only_fallback(&restored.mode));
        assert!(restored.warning.is_some());
        assert!(!absolute.exists());
    }
    assert_eq!(plan_entries(&view).unwrap()[&agent], entry);
}

#[cfg(unix)]
#[test_case(false; "substituted_plan_symlink")]
#[test_case(true; "substituted_ancestor_symlink")]
fn symlink_substitution_returns_read_only_without_overwriting_unrelated_file(ancestor: bool) {
    use std::os::unix::fs::symlink;
    let directory = tempfile::tempdir().unwrap();
    let base = directory.path().canonicalize().unwrap();
    let unrelated = base.join("unrelated");
    fs::create_dir(&unrelated).unwrap();
    let sentinel = unrelated.join("plan.md");
    fs::write(&sentinel, MUTATED_CONTENT).unwrap();
    let destination = base.join("plans");
    let path = destination.join("plan.md");
    if ancestor {
        symlink(&unrelated, &destination).unwrap();
    } else {
        fs::create_dir(&destination).unwrap();
        symlink(&sentinel, &path).unwrap();
    }
    let root = AgentId::generate();
    let mode = crate::AgentMode::Plan(path.clone());
    let registry = crate::ModeRegistry::builtin();
    let snapshot = registry.current(&mode).stored_snapshot(&mode);
    let view = SessionStateView {
        scopes: BTreeMap::from([(
            None,
            StoredScopeState {
                plugins: BTreeMap::from([(
                    PLAN_STATE_KEY.into(),
                    StoredPluginValue {
                        revision: 1,
                        version: PLAN_STATE_VERSION,
                        value: Some(
                            serde_json::to_value(PlanSlot::from([(
                                root,
                                PlanEntry {
                                    path,
                                    written: true,
                                    approved: Some(ApprovedPlan {
                                        content: APPROVED_CONTENT.into(),
                                        sha256: content_sha256(APPROVED_CONTENT),
                                    }),
                                    staged_model: None,
                                    model_picked: false,
                                },
                            )]))
                            .unwrap(),
                        ),
                    },
                )]),
                ..Default::default()
            },
        )]),
        ..Default::default()
    };
    let before = view.clone();
    let restored = super::prepare_restore_for_agent(&view, root, &snapshot, &registry).unwrap();
    assert!(crate::modes::is_read_only_fallback(&restored.mode));
    assert!(restored.warning.is_some());
    assert_eq!(fs::read_to_string(sentinel).unwrap(), MUTATED_CONTENT);
    assert_eq!(view, before);
}

#[test]
fn oversized_full_plan_slot_is_rejected_without_mutation() {
    let journal = Arc::new(SessionJournal::default());
    let root = AgentId::generate();
    journal
        .commit(JournalCommit {
            agents: vec![test_record(root, None)],
            ..Default::default()
        })
        .unwrap();
    let access = journal.state_access(root, None);
    let slot = super::slot(&access).unwrap();
    let content = "x".repeat(MAX_PLUGIN_VALUE_BYTES);
    let plans = PlanSlot::from([(
        root,
        PlanEntry {
            path: "plan.md".into(),
            written: true,
            approved: Some(ApprovedPlan {
                sha256: content_sha256(&content),
                content,
            }),
            staged_model: None,
            model_picked: false,
        },
    )]);
    let before = journal.snapshot().revision;
    assert!(matches!(
        slot.edit(&access, Some(plans), None),
        Err(StateError::InvalidValue(_))
    ));
    assert_eq!(journal.snapshot().revision, before);
    assert!(slot.get(&access).unwrap().value.is_none());
}

#[test]
fn root_and_child_stages_roundtrip_independently() {
    let root = AgentId::generate();
    let child = AgentId::generate();
    let plans = PlanSlot::from([
        (
            root,
            PlanEntry {
                path: "root.md".into(),
                written: true,
                approved: None,
                staged_model: Some(ModelSelectionPatch {
                    model: ModelId::new("provider", "root").into(),
                    settings: ModelSettingsPatch {
                        thinking: Some(ThinkingConfig::Off),
                        fast: Some(false),
                    },
                }),
                model_picked: true,
            },
        ),
        (
            child,
            PlanEntry {
                path: "child.md".into(),
                written: false,
                approved: None,
                staged_model: Some(ModelSelectionPatch {
                    settings: ModelSettingsPatch {
                        thinking: None,
                        fast: Some(true),
                    },
                    ..Default::default()
                }),
                model_picked: false,
            },
        ),
    ]);
    let view = SessionStateView {
        scopes: BTreeMap::from([(
            None,
            StoredScopeState {
                plugins: BTreeMap::from([(
                    PLAN_STATE_KEY.into(),
                    StoredPluginValue {
                        revision: 1,
                        version: PLAN_STATE_VERSION,
                        value: Some(serde_json::to_value(&plans).unwrap()),
                    },
                )]),
                ..Default::default()
            },
        )]),
        ..Default::default()
    };
    assert_eq!(plan_entries(&view).unwrap(), plans);
}
