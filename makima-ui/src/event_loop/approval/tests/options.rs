use makima_providers::PreparedProvider;
use std::fs;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use makima_agent::ModeId;
use makima_agent::actor::{AgentActorHandle, ConfigChange, ConfigCommit, ConfigPatch};
use makima_agent::session::checkpoint::stored_agent_config;
use makima_agent::session::options::SessionOptionError;
use makima_domain::id::MakimaId;
use makima_domain::{Effort, ModelSelectionPatch, ModelSettingsPatch, ThinkingConfig};
use makima_providers::model::FastSupport;
use makima_providers::{ModelSettings, ThinkingSupport};
use makima_storage::checkpoint::CheckpointError;
use test_case::test_case;

use crate::model_id;

use super::{
    APPROVAL_CHANGED, ActorStatus, AppSession, EventLoop, HISTORY, Mode, PLAN, RecordingProvider,
    RootCheckpoint, SOURCE_MODEL, Status, TARGET_MODEL, WAIT, approve, assert_preserved,
    capable_model, checkpoint, hold_preparation, hook_root_checkpoint, implementation_options,
    implementation_selection, preparer, pump_until, saved_defaults, set_preparer, settle, setup,
    stored_recents, sync_preparer, with_event_loop,
};

const CHECKPOINT_FAILURE: &str = "approval checkpoint failed";

pub(super) fn apply_source_patch(
    event_loop: &mut EventLoop<'_>,
    index: usize,
    patch: ConfigPatch,
) -> ConfigCommit {
    let runtime = &event_loop.sessions[index];
    let (manager, root) = runtime.handles.manager_and_root();
    let ticket = super::reserve_config_change(
        &manager.lookup(root).unwrap(),
        None,
        &runtime.coordinator,
        None,
    )
    .unwrap();
    let commit = smol::block_on(ticket.commit_change(ConfigChange::Patch(patch))).unwrap();
    assert_eq!(
        super::root_stored_config(event_loop, index),
        stored_agent_config(
            &commit.config,
            runtime.coordinator.read().options().config_values(),
        )
        .unwrap()
    );
    event_loop.sessions[index].follow_config();
    commit
}

pub(super) fn implementation_index(
    event_loop: &EventLoop<'_>,
    source: MakimaId,
    linked: bool,
) -> Option<usize> {
    event_loop.sessions.iter().position(|runtime| {
        if linked {
            runtime
                .app
                .typed_journal()
                .parent()
                .is_some_and(|parent| parent.session == source)
        } else {
            runtime.id() == source
        }
    })
}

pub(super) fn assert_linked_parent(
    event_loop: &EventLoop<'_>,
    implementation: usize,
    source: MakimaId,
    source_actor: &AgentActorHandle,
    message_count: usize,
) {
    let runtime = &event_loop.sessions[implementation];
    assert_ne!(runtime.id(), source);
    let journal = runtime.app.typed_journal();
    let parent = journal.parent().unwrap();
    assert_eq!(parent.session, source);
    assert_eq!(source_actor.committed_message_count(), message_count);
    let saved = AppSession::load(source, &event_loop.ctx.storage).unwrap();
    let root = saved.root_agent_id().unwrap();
    assert_eq!(root, source_actor.agent_id());
    assert_eq!(
        saved.messages(),
        source_actor.committed_history().as_slice()
    );
    assert_eq!(parent.message, saved.last_message_id());
    assert_ne!(runtime.handles.manager_and_root().1, root);
}

#[test_case(false, false, false, false; "model_only")]
#[test_case(true, true, false, false; "options_only_clear_context")]
#[test_case(false, false, true, false; "explicit_disabled")]
#[test_case(true, false, true, true; "required_thinking_clear_context")]
fn approval_selection_uses_predecessor_and_explicit_disables(
    clear: bool,
    options_only: bool,
    disable: bool,
    required: bool,
) {
    with_event_loop(|event_loop| {
        let (index, _, requests, _host) = setup(event_loop);
        let selection = ModelSelectionPatch {
            model: if options_only {
                Default::default()
            } else {
                model_id(TARGET_MODEL).into()
            },
            settings: ModelSettingsPatch {
                thinking: disable.then_some(ThinkingConfig::Off),
                fast: (disable || options_only).then_some(false),
            },
        };
        event_loop.sessions[index]
            .app
            .stage_plan_selection(selection.clone());
        let (manager, root) = event_loop.sessions[index].handles.manager_and_root();
        let actor = manager.actor(root).unwrap();
        let (record, recorded) = flume::unbounded();
        apply_source_patch(
            event_loop,
            index,
            ConfigPatch {
                thinking: Some(ThinkingConfig::Effort(Effort::High)),
                fast: Some(true),
                model: Some(PreparedProvider {
                    model: capable_model(model_id(SOURCE_MODEL)),
                    provider: Arc::new(RecordingProvider {
                        requests: record.clone(),
                        release: None,
                    }),
                }),
                ..Default::default()
            },
        );
        let preparations = Arc::new(AtomicUsize::new(0));
        let preparation_count = Arc::clone(&preparations);
        set_preparer(
            &event_loop.ctx,
            sync_preparer(move |model| {
                preparation_count.fetch_add(1, Ordering::SeqCst);
                let mut model = capable_model(model.id);
                if required {
                    model.thinking_support = Some(ThinkingSupport::Required);
                }
                Ok(PreparedProvider {
                    model,
                    provider: Arc::new(RecordingProvider {
                        requests: record.clone(),
                        release: None,
                    }),
                })
            }),
        );
        let source = event_loop.sessions[index].id();
        let source_config = actor.effective_config().unwrap();
        let source_history = actor.committed_history();
        let source_stored_config = super::root_stored_config(event_loop, index);
        approve(event_loop, index, clear);
        pump_until(event_loop, |event_loop| {
            implementation_index(event_loop, source, clear).is_some_and(|implementation| {
                let runtime = &event_loop.sessions[implementation];
                let (manager, root) = runtime.handles.manager_and_root();
                !runtime.app.plan_approval_pending
                    && runtime.app.status == Status::Idle
                    && manager.actor(root).unwrap().snapshot().status == ActorStatus::Idle
                    && !recorded.is_empty()
            })
        });
        let implementation = implementation_index(event_loop, source, clear).unwrap();
        let (implementation_manager, implementation_root) = event_loop.sessions[implementation]
            .handles
            .manager_and_root();
        let implementation_actor = implementation_manager.actor(implementation_root).unwrap();
        let (model, options, messages, _) = recorded.recv_timeout(WAIT).unwrap();
        let expected = ModelSettings {
            thinking: if required {
                ThinkingConfig::Effort(Effort::Minimal)
            } else if disable {
                ThinkingConfig::Off
            } else {
                ThinkingConfig::Effort(Effort::High)
            },
            fast: !disable && !options_only,
        };
        let expected_spec = if options_only {
            SOURCE_MODEL
        } else {
            TARGET_MODEL
        };
        assert_eq!(model, model_id(expected_spec));
        assert_eq!(options, expected);
        super::assert_actor_selection(&implementation_actor, expected_spec, expected);
        if clear {
            assert_linked_parent(
                event_loop,
                implementation,
                source,
                &actor,
                source_history.len(),
            );
            assert!(Arc::ptr_eq(
                &source_config,
                &actor.effective_config().unwrap()
            ));
            assert!(Arc::ptr_eq(&source_history, &actor.committed_history()));
            let parent = AppSession::load(source, &event_loop.ctx.storage).unwrap();
            let view = parent.latest_state().unwrap();
            let config = view.scopes[&Some(root)].config.as_ref().unwrap();
            assert_eq!(config, &source_stored_config);
        }
        assert_eq!(
            messages
                .iter()
                .any(|message| message.user_text() == Some(HISTORY)),
            !clear
        );
        assert_eq!(
            preparations.load(Ordering::SeqCst),
            usize::from(!options_only)
        );
        checkpoint(event_loop, implementation);
        let restored = AppSession::load(
            event_loop.sessions[implementation].id(),
            &event_loop.ctx.storage,
        )
        .unwrap();
        let view = restored.latest_state().unwrap();
        let config = view.scopes[&Some(implementation_root)]
            .config
            .as_ref()
            .unwrap();
        assert_eq!(config.model, model_id(expected_spec));
        assert_eq!(config.thinking, Some(expected.thinking.into()));
        assert_eq!(config.fast, expected.fast);
        assert_eq!(config.mode.id, ModeId::Build.key());
        assert!(recorded.is_empty());
        assert!(requests.is_empty());
    });
}

#[test]
fn approval_option_only_change_makes_request_stale() {
    with_event_loop(|event_loop| {
        let (index, path, requests, _host) = setup(event_loop);
        let (manager, root) = event_loop.sessions[index].handles.manager_and_root();
        let actor = manager.actor(root).unwrap();
        let config = actor.effective_config().unwrap();
        let history = actor.committed_history();
        let recents = stored_recents(&event_loop.ctx.storage).unwrap();
        let defaults = saved_defaults(event_loop);
        let preparation = hold_preparation(event_loop);
        approve(event_loop, index, false);
        preparation.entered();
        let mut selection = implementation_selection();
        selection.settings.fast = Some(true);
        event_loop.sessions[index]
            .app
            .stage_plan_selection(selection.clone());
        preparation.release();
        settle(event_loop, index);
        assert_eq!(
            event_loop.sessions[index].app.last_notice(),
            Some(APPROVAL_CHANGED)
        );
        assert_eq!(
            event_loop.sessions[index]
                .app
                .plan_form
                .implementation_selection(),
            &selection
        );
        assert!(!event_loop.sessions[index].app.plan_approval_pending);
        assert!(Arc::ptr_eq(&config, &actor.effective_config().unwrap()));
        assert!(Arc::ptr_eq(&history, &actor.committed_history()));
        assert_eq!(
            event_loop.sessions[index].app.state.plan.path(),
            Some(path.as_path())
        );
        assert_eq!(stored_recents(&event_loop.ctx.storage).unwrap(), recents);
        assert_eq!(saved_defaults(event_loop), defaults);
        assert!(requests.is_empty());
    });
}

#[test_case(false, false; "thinking")]
#[test_case(true, false; "fast")]
#[test_case(false, true; "linked_thinking")]
#[test_case(true, true; "linked_fast")]
fn approval_rejects_unsupported_explicit_options(fast: bool, clear: bool) {
    with_event_loop(|event_loop| {
        let (index, path, requests, _host) = setup(event_loop);
        let (manager, root) = event_loop.sessions[index].handles.manager_and_root();
        let actor = manager.actor(root).unwrap();
        let config = actor.effective_config().unwrap();
        let history = actor.committed_history();
        let recents = stored_recents(&event_loop.ctx.storage).unwrap();
        let defaults = saved_defaults(event_loop);
        let mut selection = implementation_selection();
        if fast {
            selection.settings.fast = Some(true);
        }
        event_loop.sessions[index]
            .app
            .stage_plan_selection(selection.clone());
        let prepare = preparer(&event_loop.ctx);
        set_preparer(
            &event_loop.ctx,
            Arc::new(move |model| {
                let prepared = prepare(model);
                Box::pin(async move {
                    let mut prepared = prepared.await?;
                    if fast {
                        prepared.model.fast_support = Some(FastSupport::Unsupported);
                    } else {
                        prepared.model.thinking_support = Some(ThinkingSupport::No);
                    }
                    Ok(prepared)
                })
            }),
        );
        let source = event_loop.sessions[index].id();
        approve(event_loop, index, clear);
        pump_until(event_loop, |event_loop| {
            !event_loop.sessions[index].app.plan_approval_pending
        });
        assert!(implementation_index(event_loop, source, true).is_none());
        let expected = if fast {
            SessionOptionError::FastUnsupported
        } else {
            SessionOptionError::ThinkingUnsupported
        }
        .to_string();
        assert!(
            event_loop.sessions[index]
                .app
                .last_notice()
                .unwrap()
                .contains(&expected)
        );
        assert_eq!(
            event_loop.sessions[index]
                .app
                .plan_form
                .implementation_selection(),
            &selection
        );
        assert!(Arc::ptr_eq(&config, &actor.effective_config().unwrap()));
        assert!(Arc::ptr_eq(&history, &actor.committed_history()));
        assert_eq!(
            event_loop.sessions[index].app.state.plan.path(),
            Some(path.as_path())
        );
        assert_eq!(stored_recents(&event_loop.ctx.storage).unwrap(), recents);
        assert_eq!(saved_defaults(event_loop), defaults);
        assert!(requests.is_empty());
    });
}

#[test_case(false; "keep_context")]
#[test_case(true; "clear_context")]
fn approval_checkpoint_failure_retains_stage_for_retry(clear: bool) {
    with_event_loop(|event_loop| {
        let (index, path, requests, host) = setup(event_loop);
        let (manager, root) = event_loop.sessions[index].handles.manager_and_root();
        let actor = manager.actor(root).unwrap();
        let config = actor.effective_config().unwrap();
        let history = actor.committed_history();
        let source = event_loop.sessions[index].id();
        let run = event_loop.sessions[index].app.run_id;
        hook_root_checkpoint(event_loop, index, RootCheckpoint::Fail(CHECKPOINT_FAILURE));
        approve(event_loop, index, clear);
        settle(event_loop, index);
        let flash = format!(
            "history checkpoint failed: {}",
            CheckpointError::Save {
                session_id: source,
                message: CHECKPOINT_FAILURE.into(),
            }
        );
        assert_preserved(event_loop, &host, index, &path, run, Some(&flash));
        assert!(Arc::ptr_eq(&config, &actor.effective_config().unwrap()));
        assert!(Arc::ptr_eq(&history, &actor.committed_history()));
        assert!(requests.is_empty());
        assert!(implementation_index(event_loop, source, true).is_none());
        approve(event_loop, index, clear);
        pump_until(event_loop, |event_loop| {
            implementation_index(event_loop, source, clear).is_some_and(|implementation| {
                let app = &event_loop.sessions[implementation].app;
                app.root_mode() == Mode::Build && app.status == Status::Idle && !requests.is_empty()
            })
        });
        let implementation = implementation_index(event_loop, source, clear).unwrap();
        if clear {
            assert_linked_parent(event_loop, implementation, source, &actor, history.len());
            assert!(Arc::ptr_eq(&config, &actor.effective_config().unwrap()));
            assert!(Arc::ptr_eq(&history, &actor.committed_history()));
        }
        let (_, options, _, _) = requests.recv_timeout(WAIT).unwrap();
        assert_eq!(options, implementation_options());
        assert_eq!(fs::read_to_string(path).unwrap(), PLAN);
        assert!(requests.is_empty());
    });
}
