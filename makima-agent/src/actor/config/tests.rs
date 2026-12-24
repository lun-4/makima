use makima_providers::{Model, PreparedProvider};
use std::path::PathBuf;
use std::sync::Arc;

use super::{ConfigChange, ModeCeiling, equivalent};
use crate::AgentMode;
use crate::actor::{AgentContextSnapshot, EffectiveAgentConfig};
use crate::modes::{ModeDef, ModeId};
use makima_storage::session_state::StoredModeCeiling;
use test_case::test_case;

const SAVED_STRATEGY: &str = "instruct";

#[test_case(None; "unrestricted_tools")]
#[test_case(Some(Vec::new()); "no_tools")]
#[test_case(Some(vec!["read".into()]); "read_only_tools")]
fn restored_ceiling_preserves_tool_authority(tools: Option<Vec<String>>) {
    let stored = StoredModeCeiling {
        restrict_write_to: Some(PathBuf::from("/allowed")),
        tools: tools.clone(),
    };
    let ceiling = ModeCeiling::from(stored.clone());
    assert_eq!(StoredModeCeiling::from(&ceiling), stored);
    let mut definition = ModeDef::default_for(ModeId::parse("build"));
    definition.restrict_write_to = Some(PathBuf::from("/allowed"));
    definition.tools = tools;
    assert!(
        ceiling
            .validate(&AgentMode::Build, Some(&definition))
            .is_ok()
    );
    definition.restrict_write_to = Some(PathBuf::from("/outside"));
    assert!(
        ceiling
            .validate(&AgentMode::Build, Some(&definition))
            .is_err()
    );
    definition.restrict_write_to = Some(PathBuf::from("/allowed"));
    definition.tools = Some(vec!["write".into()]);
    assert_eq!(
        ceiling
            .validate(&AgentMode::Build, Some(&definition))
            .is_ok(),
        stored.tools.is_none()
    );
}

#[test_case(false; "root")]
#[test_case(true; "child")]
fn post_spawn_policy_commit_records_once_before_observation(child: bool) {
    use crate::actor::tests::{ScriptedBackend, policy};
    use crate::manager::AgentManagerHandle;
    use crate::session::checkpoint::stored_agent_config;
    use makima_storage::session_state::{StateChange, StoredOptions};
    use std::collections::BTreeMap;

    smol::block_on(async {
        let manager = AgentManagerHandle::new(Default::default()).unwrap();
        let config = EffectiveAgentConfig::new(policy(false), AgentMode::Build)
            .with_context(AgentContextSnapshot::new(PathBuf::from("/original")))
            .with_mode_def(Some(ModeDef::default_for(ModeId::parse("build"))));
        let root = manager
            .create_root_with_config(Some(config.clone()), Vec::new(), None, |_| {
                Ok::<Box<dyn crate::actor::ActorBackend>, String>(Box::new(ScriptedBackend::new()))
            })
            .await
            .unwrap();
        let target = if child {
            manager
                .spawn_child_trusted_with_config(
                    &root,
                    config,
                    Default::default(),
                    Vec::new(),
                    None,
                    |_| {
                        Ok::<Box<dyn crate::actor::ActorBackend>, String>(Box::new(
                            ScriptedBackend::new(),
                        ))
                    },
                )
                .await
                .unwrap()
        } else {
            root.clone()
        };
        let actor = target.actor().unwrap();
        let journal = manager.journal();
        let options = StoredOptions {
            values: BTreeMap::from([("plugin.transient".into(), "selected".into())]),
            pending_fast_model: None,
        };
        let original =
            stored_agent_config(&actor.effective_config().unwrap(), options.clone()).unwrap();
        journal
            .record_config(target.id(), 0, original, Some(options.clone()))
            .unwrap();
        let before = journal.snapshot();
        let observer = actor.subscribe_config_commits();
        while observer.try_recv().is_ok() {}
        let committed = actor
            .reserve_prepared_operation(None)
            .unwrap()
            .commit_when_ready(Some(ConfigChange::ToggleFast))
            .await
            .unwrap();
        assert!(committed.config.config.fast);
        let changed = journal.snapshot();
        assert_eq!(changed.state.iter().len(), before.state.iter().len() + 1);
        let folded = changed.fold().unwrap();
        let saved = folded.scopes[&Some(target.id())].config.as_ref().unwrap();
        assert!(saved.fast);
        assert_eq!(saved.options, options);
        assert_eq!(saved.cwd, "/original");
        assert_eq!(saved.mode.id, "build");
        assert_eq!(
            observer.try_recv().unwrap().generation,
            committed.config.generation
        );
        actor
            .reserve_prepared_operation(None)
            .unwrap()
            .commit_when_ready(None)
            .await
            .unwrap();
        assert_eq!(journal.snapshot().state, changed.state);
        let cancelled = actor.reserve_prepared_operation(None).unwrap();
        drop(cancelled);
        assert_eq!(journal.snapshot().state, changed.state);
        assert!(matches!(
            changed.state.iter().next_back().unwrap().change,
            StateChange::Config(_)
        ));
        root.close_subtree().unwrap();
    });
}

#[test_case(true; "supported")]
#[test_case(false; "unsupported")]
fn discovery_consumes_model_pinned_fast_intent_atomically(supported: bool) {
    use crate::actor::tests::{ScriptedBackend, policy};
    use crate::manager::AgentManagerHandle;
    use crate::session::checkpoint::stored_agent_config;
    use makima_providers::model::FastSupport;
    use makima_storage::session_state::{StateChange, StoredOptions};

    smol::block_on(async {
        let manager = AgentManagerHandle::new(Default::default()).unwrap();
        let mut settings = policy(false);
        settings.model.fast_support = Some(FastSupport::Pending);
        let config = EffectiveAgentConfig::new(settings, AgentMode::Build)
            .with_mode_def(Some(ModeDef::default_for(ModeId::Build)));
        let root = manager
            .create_root_with_config(Some(config), Vec::new(), None, |_| {
                Ok::<Box<dyn crate::actor::ActorBackend>, String>(Box::new(ScriptedBackend::new()))
            })
            .await
            .unwrap();
        let actor = root.actor().unwrap();
        let before = actor.effective_config().unwrap();
        let options = StoredOptions {
            pending_fast_model: Some(before.model.id.clone()),
            ..Default::default()
        };
        manager
            .journal()
            .record_config(
                root.id(),
                0,
                stored_agent_config(&before, options.clone()).unwrap(),
                Some(options),
            )
            .unwrap();
        let mut replacement = before.model.clone();
        replacement.fast_support = Some(if supported {
            FastSupport::Supported
        } else {
            FastSupport::Unsupported
        });
        let commit = actor
            .reserve_prepared_operation(None)
            .unwrap()
            .commit_when_ready(Some(ConfigChange::Refresh {
                expected: PreparedProvider {
                    provider: Arc::clone(&before.provider),
                    model: before.model.clone(),
                },
                replacement: PreparedProvider {
                    provider: Arc::clone(&before.provider),
                    model: replacement,
                },
            }))
            .await
            .unwrap();
        assert_eq!(commit.config.config.fast, supported);
        let snapshot = manager.journal().snapshot();
        let StateChange::Config(stored) = &snapshot.state.iter().next_back().unwrap().change else {
            panic!("expected configuration record")
        };
        assert_eq!(stored.fast, supported);
        assert!(stored.options.pending_fast_model.is_none());
        root.close_subtree().unwrap();
    });
}

#[test_case(true; "supported")]
#[test_case(false; "unsupported")]
fn restored_config_uses_stored_values_and_clamps_capabilities(supported: bool) {
    use crate::actor::tests::policy;
    use crate::session::checkpoint::stored_agent_config;
    use makima_providers::model::FastSupport;
    use makima_providers::{Effort, ThinkingConfig, ThinkingSupport};

    let mut definition = ModeDef::default_for(ModeId::parse("saved_custom"));
    definition.system_prompt = Some("exact saved prompt".into());
    definition.tools = Some(Vec::new());
    let mode = AgentMode::Custom(definition.id.clone());
    let cwd = std::env::temp_dir().join("saved");
    let original = EffectiveAgentConfig::new(policy(true), mode.clone())
        .with_context(AgentContextSnapshot::new(cwd.clone()))
        .with_mode_def(Some(definition.clone()))
        .with_compaction(Some(SAVED_STRATEGY.into()));
    let mut stored = stored_agent_config(&original, Default::default()).unwrap();
    let mut legacy = serde_json::to_value(&stored).unwrap();
    assert_eq!(legacy["compaction"], SAVED_STRATEGY);
    legacy.as_object_mut().unwrap().remove("compaction");
    let legacy: makima_storage::session_state::StoredAgentConfig =
        serde_json::from_value(legacy).unwrap();
    assert_eq!(legacy.compaction, None);
    assert!(
        serde_json::to_value(&legacy)
            .unwrap()
            .get("compaction")
            .is_none()
    );
    stored.thinking = Some(ThinkingConfig::Effort(Effort::High).into());
    stored.workflow = true;
    let mut model = original.model.clone();
    model.fast_support = Some(if supported {
        FastSupport::Supported
    } else {
        FastSupport::Unsupported
    });
    model.thinking_support = Some(if supported {
        ThinkingSupport::Yes
    } else {
        ThinkingSupport::No
    });
    let restored = EffectiveAgentConfig::from_stored(
        &stored,
        PreparedProvider {
            provider: Arc::clone(&original.provider),
            model,
        },
        (mode.clone(), definition.clone()),
    )
    .unwrap();
    assert_eq!(restored.context.cwd(), cwd.as_path());
    assert_eq!(restored.model.id, stored.model);
    assert_eq!(restored.fast, supported);
    assert_eq!(
        restored.thinking,
        if supported {
            ThinkingConfig::Effort(Effort::High)
        } else {
            ThinkingConfig::Off
        }
    );
    assert!(restored.workflow);
    assert_eq!(restored.compaction.as_deref(), Some(SAVED_STRATEGY));
    assert_eq!(restored.mode, mode);
    assert_eq!(restored.mode_def, Some(definition));
}

#[test_case(None, Some(SAVED_STRATEGY); "unchanged")]
#[test_case(Some(None), None; "cleared")]
#[test_case(Some(Some("auto")), Some("auto"); "replaced")]
fn compaction_strategy_patch_is_tri_state(patch: Option<Option<&str>>, expected: Option<&str>) {
    use super::ConfigPatch;

    let current = EffectiveAgentConfig::new(crate::actor::tests::policy(false), AgentMode::Build)
        .with_compaction(Some(SAVED_STRATEGY.into()));
    let next = ConfigChange::Patch(ConfigPatch {
        compaction: patch.map(|name| name.map(str::to_owned)),
        ..Default::default()
    })
    .apply(&current)
    .unwrap();
    assert_eq!(next.compaction.as_deref(), expected);
    assert_eq!(equivalent(&current, &next), patch.is_none());
}

#[test]
fn cwd_config_captures_context_generation_and_rejects_relative_paths() {
    let original_cwd = std::env::temp_dir().join("original");
    let changed_cwd = std::env::temp_dir().join("changed");
    let original = EffectiveAgentConfig::new(crate::actor::tests::policy(false), AgentMode::Build)
        .with_context(AgentContextSnapshot::new(original_cwd.clone()));
    let changed = ConfigChange::WorkingDirectory(changed_cwd.clone())
        .apply(&original)
        .unwrap();
    assert_eq!(original.context.cwd(), original_cwd.as_path());
    assert_eq!(original.context.generation(), 0);
    assert_eq!(changed.context.cwd(), changed_cwd.as_path());
    assert_eq!(changed.context.generation(), 1);
    assert!(!equivalent(&original, &changed));
    assert!(
        ConfigChange::WorkingDirectory(PathBuf::from("relative"))
            .apply(&original)
            .is_err()
    );
}

fn limit_images(model: &mut Model) {
    model.image_limits.max_images = 1;
}

fn schedule_pricing(model: &mut Model) {
    model.pricing_schedule = Some(
        serde_json::from_value(serde_json::json!({
            "windows": [{ "start": 1, "end": 4 }],
            "multiplier": 2.0,
        }))
        .unwrap(),
    );
}

fn make_free(model: &mut Model) {
    model.free = true;
}

/// Discovery hands a live agent its model again, and what counts as unchanged
/// is dropped: the agent would go on with the old descriptor.
#[test_case(|_| (), false ; "nothing")]
#[test_case(limit_images, true ; "image_limits")]
#[test_case(schedule_pricing, true ; "pricing_schedule")]
#[test_case(make_free, true ; "free")]
fn a_refresh_counts_as_a_change_when_the_model_differs(change: fn(&mut Model), changed: bool) {
    let current = EffectiveAgentConfig::new(crate::actor::tests::policy(false), AgentMode::Build);
    let expected = PreparedProvider {
        provider: Arc::clone(&current.provider),
        model: current.model.clone(),
    };
    let mut replacement = expected.clone();
    change(&mut replacement.model);
    let next = ConfigChange::Refresh {
        expected,
        replacement,
    }
    .apply(&current)
    .unwrap();
    assert_eq!(!equivalent(&current, &next), changed);
}
