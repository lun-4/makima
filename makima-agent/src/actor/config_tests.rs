use crate::SubmitWhen;
use makima_domain::{ModelId, ThinkingLevels};
use std::sync::Arc;
use std::sync::atomic::Ordering;

use makima_domain::id::MakimaId;
use makima_providers::login::{AuthSpec, AuthState, AuthStatus, InteractionService};
use makima_providers::model::ThinkingSupport;
use makima_providers::provider::{self, BoxFuture};
use makima_providers::{
    AgentError, Effort, Model, ModelInfo, ModelTiers, PreparedProvider, ProviderBackend,
    ProviderRegistry, RegisteredProvider, ThinkingConfig,
};
use makima_storage::StateDir;
use makima_storage::checkpoint::{CheckpointPublication, CheckpointWriter, accept_all};
use makima_storage::defaults::DefaultsStore;
use serde_json::Value;
use test_case::test_case;

use super::{Gate, ScriptedBackend, input, policy, spawn, until};
use crate::actor::ActorCheckpoint;
use crate::actor::{
    ActorError, ActorEvent, ConfigChange, ConfigPatch, EffectiveAgentConfig, PendingQueueEntry,
    QueueProjection,
};
use crate::session::coordinator::{
    SessionCheckpoint, SessionCoordinatorHandle, SessionCoordinatorParams,
    builtin_option_definitions,
};
use crate::types::TurnCancellationReason;
use crate::{AgentMode, CancelToken, EventSender, Instructions, SessionMailbox, TurnOutcome};

const DISCOVERY_PROVIDER: &str = "rediscovery-test";
const DISCOVERED_MODEL_ID: &str = "rediscovered-config-known";
const UNDISCOVERED_MODEL_ID: &str = "rediscovered-config-unknown";
const DISCOVERED_WINDOW: u32 = 524_000;

#[test]
fn admitted_prompt_dependencies_remain_pinned() {
    smol::block_on(async {
        let gate = super::Gate::new();
        let source = Arc::new(std::sync::Mutex::new(String::from("before")));
        let (resolved_tx, resolved_rx) = flume::bounded(1);
        let mut backend = ScriptedBackend::gated(Arc::clone(&gate));
        backend.preparation = Some(Arc::new({
            let source = Arc::clone(&source);
            move |_, _| {
                let value = source.lock().unwrap().clone();
                let mut snapshot = empty_snapshot();
                snapshot.prompt_inputs = Some(Arc::new(crate::agent::TurnPromptInputs {
                    cwd: value.clone().into(),
                    instructions: Instructions {
                        text: value,
                        ..Default::default()
                    },
                    mcp_prompt: None,
                    resolved: Some(resolved_rx.clone()),
                    ready: None,
                    context: None,
                }));
                snapshot
            }
        }));
        let (actor, task) = spawn(backend);
        let active = actor
            .submit(
                input("active"),
                None,
                "active".into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        super::until(|| super::turn_popped(&actor)).await;
        let queued = actor
            .submit(
                input("queued"),
                None,
                "queued".into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        let barrier = actor.reserve_prepared_operation(None).unwrap();
        assert!(barrier.commit_when_ready(None).await.is_err());
        *source.lock().unwrap() = "after".into();
        let work = actor.inner.queue.remove_turn(queued.turn_id()).unwrap();
        let prompt = work
            .admission
            .as_ref()
            .unwrap()
            .prompt_inputs
            .as_ref()
            .unwrap();
        assert_eq!(prompt.cwd, std::path::PathBuf::from("before"));
        assert_eq!(prompt.instructions.text, "before");
        resolved_tx
            .send(crate::agent::ResolvedPromptInputs {
                slots: Arc::default(),
                slots_error: Some("pinned dependency failure".into()),
            })
            .unwrap();
        assert_eq!(
            prompt
                .resolved
                .as_ref()
                .unwrap()
                .recv()
                .unwrap()
                .slots_error
                .as_deref(),
            Some("pinned dependency failure")
        );
        actor
            .inner
            .queue
            .push(crate::actor::ActorWork::Turn(Box::new(work)));
        gate.open();
        active.wait().await;
        queued.wait().await;
        actor.close();
        task.await;
    });
}

#[test_case::test_case(AgentMode::Build; "build")]
#[test_case::test_case(AgentMode::Plan("plan.md".into()); "plan")]
#[test_case::test_case(AgentMode::Custom(crate::modes::ModeId::parse("custom")); "custom")]
fn mode_change_without_definition_preserves_config(mode: AgentMode) {
    smol::block_on(async {
        let (actor, task) = spawn(ScriptedBackend::new());
        actor
            .initialize_config(EffectiveAgentConfig::new(policy(false), AgentMode::Build))
            .unwrap();
        let before = actor.config_snapshot().unwrap();
        let change = actor.reserve_prepared_operation(None).unwrap();
        let Err(ActorError::InvalidConfig(message)) = change
            .commit_when_ready(Some(ConfigChange::Mode {
                mode,
                mode_def: None,
            }))
            .await
        else {
            panic!("unresolved mode change must fail")
        };
        const MISSING_DEFINITION: &str = "mode change requires a resolved definition";
        assert_eq!(message, MISSING_DEFINITION);
        let after = actor.config_snapshot().unwrap();
        assert_eq!(after.generation, before.generation);
        assert!(Arc::ptr_eq(&after.config, &before.config));
        actor.close();
        task.await;
    });
}

#[test_case::test_case(false, false; "root_mode")]
#[test_case::test_case(false, true; "root_patch_and_mode")]
#[test_case::test_case(true, false; "child_mode")]
#[test_case::test_case(true, true; "child_patch_and_mode")]
fn mode_ceiling_is_captured_at_creation(child: bool, combined: bool) {
    smol::block_on(async {
        let mut narrow = crate::ModeDef::default_for(crate::modes::ModeId::Plan);
        narrow.tools = Some(vec!["read".into()]);
        let initial = EffectiveAgentConfig::new(policy(false), AgentMode::Plan("plan.md".into()))
            .with_mode_def(Some(narrow.clone()))
            .with_mode_authority(crate::actor::ModeCeiling::default());
        let mut managed = crate::actor::ManagedTurnAdmission::new(
            std::sync::Weak::new(),
            crate::AgentId::generate(),
        );
        managed.is_child = child;
        let (actor, task) = crate::AgentActorHandle::spawn_managed(
            managed.agent_id,
            Vec::new(),
            None,
            Box::new(ScriptedBackend::new()),
            managed,
            Some(initial),
            None,
        );
        for (mode, mode_def) in [
            (AgentMode::Plan("plan.md".into()), narrow),
            (
                AgentMode::Build,
                crate::ModeDef::default_for(crate::modes::ModeId::Build),
            ),
        ] {
            actor.validate_mode_change(&mode, &mode_def).unwrap();
            let change = actor.reserve_prepared_operation(None).unwrap();
            let change_value = if combined {
                ConfigChange::PatchAndMode {
                    patch: ConfigPatch {
                        workflow: Some(true),
                        ..Default::default()
                    },
                    mode: mode.clone(),
                    mode_def,
                }
            } else {
                ConfigChange::Mode {
                    mode: mode.clone(),
                    mode_def: Some(mode_def),
                }
            };
            let committed = change.commit_when_ready(Some(change_value)).await;
            assert_eq!(committed.unwrap().config.config.mode, mode);
        }
        actor.close();
        task.await;
    });
}

#[test_case::test_case(false, false, false; "write_mode")]
#[test_case::test_case(false, true, false; "write_patch_and_mode")]
#[test_case::test_case(true, false, false; "tools_mode")]
#[test_case::test_case(true, true, false; "tools_patch_and_mode")]
#[test_case::test_case(true, false, true; "inherit_tools_mode")]
#[test_case::test_case(true, true, true; "inherit_tools_patch_and_mode")]
fn child_mode_ceiling_rejects_widening(tools: bool, combined: bool, inherit: bool) {
    smol::block_on(async {
        let initial_mode = AgentMode::Plan("plan.md".into());
        let mut initial_def = crate::ModeDef::default_for(crate::modes::ModeId::Plan);
        initial_def.tools = Some(vec!["read".into()]);
        let initial = EffectiveAgentConfig::new(policy(false), initial_mode.clone())
            .with_mode_def(Some(initial_def.clone()))
            .with_mode_authority(crate::actor::ModeCeiling::from_mode(
                &initial_mode,
                Some(&initial_def),
            ));
        let mut managed = crate::actor::ManagedTurnAdmission::new(
            std::sync::Weak::new(),
            crate::AgentId::generate(),
        );
        managed.is_child = true;
        let (actor, task) = crate::AgentActorHandle::spawn_managed(
            managed.agent_id,
            Vec::new(),
            None,
            Box::new(ScriptedBackend::new()),
            managed,
            Some(initial),
            None,
        );
        let mut mode_def = initial_def;
        let mode = if tools {
            mode_def.tools = if inherit {
                None
            } else {
                Some(vec!["read".into(), "write".into()])
            };
            initial_mode
        } else {
            AgentMode::Build
        };
        const WRITE_CEILING: &str = "mode exceeds the child's initial write restriction";
        const TOOL_CEILING: &str = "mode exceeds the child's initial tool permissions";
        let expected =
            ActorError::InvalidConfig(if tools { TOOL_CEILING } else { WRITE_CEILING }.into());
        assert_eq!(
            actor.validate_mode_change(&mode, &mode_def),
            Err(expected.clone())
        );
        let before = actor.config_snapshot().unwrap();
        let commits = actor.subscribe_config_commits();
        let change = actor.reserve_prepared_operation(None).unwrap();
        let change_value = if combined {
            ConfigChange::PatchAndMode {
                patch: ConfigPatch {
                    workflow: Some(true),
                    ..Default::default()
                },
                mode,
                mode_def,
            }
        } else {
            ConfigChange::Mode {
                mode,
                mode_def: Some(mode_def),
            }
        };
        assert!(
            matches!(change.commit_when_ready(Some(change_value)).await, Err(error) if error == expected)
        );
        let after = actor.config_snapshot().unwrap();
        assert_eq!(after.generation, before.generation);
        assert!(Arc::ptr_eq(&after.config, &before.config));
        assert!(commits.is_empty());
        actor.close();
        task.await;
    });
}

#[test_case(true, None, ThinkingConfig::Effort(Effort::High) ; "refresh_keeps_choice_while_support_is_unknown")]
#[test_case(false, None, ThinkingConfig::Effort(Effort::High) ; "empty_patch_keeps_choice_while_support_is_unknown")]
#[test_case(true, Some(ThinkingSupport::No), ThinkingConfig::Off ; "refresh_turns_off_on_a_model_known_not_to_think")]
fn commit_reconciles_thinking_with_known_support(
    refresh: bool,
    support: Option<ThinkingSupport>,
    expected: ThinkingConfig,
) {
    let mut settings = policy(false);
    settings.model.thinking_support = support;
    settings.thinking = ThinkingConfig::Effort(Effort::High);
    let current = EffectiveAgentConfig::new(settings, AgentMode::Build);
    let prepared = PreparedProvider {
        provider: Arc::clone(&current.settings.provider),
        model: current.settings.model.clone(),
    };
    let change = if refresh {
        ConfigChange::Refresh {
            expected: prepared.clone(),
            replacement: prepared,
        }
    } else {
        ConfigChange::Patch(ConfigPatch::default())
    };
    assert_eq!(change.apply(&current).unwrap().settings.thinking, expected);
}

#[test]
fn combined_model_options_and_metadata_refresh() {
    smol::block_on(async {
        let (actor, task) = spawn(ScriptedBackend::new());
        actor
            .initialize_config(EffectiveAgentConfig::new(policy(false), AgentMode::Build))
            .unwrap();
        let replacement = policy(false);
        let prepared = PreparedProvider {
            provider: replacement.provider,
            model: replacement.model,
        };
        let change = actor.reserve_prepared_operation(None).unwrap();
        let committed = change
            .commit_when_ready(Some(ConfigChange::Patch(ConfigPatch {
                model: Some(prepared.clone()),
                fast: Some(true),
                workflow: Some(true),
                ..Default::default()
            })))
            .await
            .unwrap()
            .config;
        assert_eq!(committed.generation, 1);
        assert!(committed.config.fast && committed.config.workflow);
        assert!(Arc::ptr_eq(&committed.config.provider, &prepared.provider));
        let mut metadata = prepared.clone();
        metadata.model.context_window += 1;
        let refresh = actor.reserve_prepared_operation(None).unwrap();
        let refreshed = refresh
            .commit_when_ready(Some(ConfigChange::Refresh {
                expected: prepared.clone(),
                replacement: metadata.clone(),
            }))
            .await
            .unwrap()
            .config;
        assert_eq!(refreshed.generation, 2);
        assert_eq!(
            refreshed.config.model.context_window,
            metadata.model.context_window
        );
        let obsolete = actor.reserve_prepared_operation(None).unwrap();
        let stale = policy(false);
        let unchanged = obsolete
            .commit_when_ready(Some(ConfigChange::Refresh {
                expected: PreparedProvider {
                    provider: stale.provider,
                    model: stale.model,
                },
                replacement: prepared,
            }))
            .await
            .unwrap();
        assert_eq!(unchanged.config.generation, 2);
        actor.close();
        task.await;
    });
}

#[test]
fn cancel_during_preparation_terminalizes_once() {
    smol::block_on(async {
        let (entered_tx, entered_rx) = flume::bounded(1);
        let (release_tx, release_rx) = flume::bounded(1);
        let mut backend = ScriptedBackend::new();
        backend.preparation = Some(Arc::new(move |_, _| {
            entered_tx.send(()).unwrap();
            release_rx.recv().unwrap();
            empty_snapshot()
        }));
        let (actor, task) = spawn(backend);
        let (events_tx, events_rx) = flume::unbounded();
        let ticket = actor
            .submit(
                input("cancel"),
                Some(EventSender::new(events_tx)),
                "cancel".into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        entered_rx.recv_async().await.unwrap();
        let stale_rx = actor
            .checkpoints()
            .signal(ActorCheckpoint::StalePreparation);
        actor.cancel_turn(ticket.turn_id()).unwrap();
        assert!(matches!(ticket.wait().await, TurnOutcome::Cancelled { .. }));
        release_tx.send(()).unwrap();
        stale_rx.recv_async().await.unwrap();
        assert_eq!(events_rx.drain().count(), 1);
        assert_eq!(actor.inner.outcomes.lock().unwrap().len(), 1);
        assert!(actor.inner.tickets.lock().unwrap().is_empty());
        actor.close();
        task.await;
    });
}

#[test_case::test_case(None; "child_defaults_undisplayed")]
#[test_case::test_case(Some(true); "root_already_displayed")]
#[test_case::test_case(Some(false); "explicitly_undisplayed")]
fn prepared_turn_commit_pins_config_and_allocates_one_ticket(displayed: Option<bool>) {
    const WORK: &str = "prepared turn";
    smol::block_on(async {
        let gate = super::Gate::new();
        let (actor, task) = spawn(ScriptedBackend::gated(Arc::clone(&gate)));
        actor
            .initialize_config(EffectiveAgentConfig::new(policy(false), AgentMode::Build))
            .unwrap();
        let before = actor.config_snapshot().unwrap();
        let reservation = actor
            .reserve_prepared_operation(Some(crate::actor::PreparedTurn {
                input: input(WORK),
                event_sender: None,
                correlation: WORK.into(),
            }))
            .unwrap();
        reservation
            .resolve(Some(ConfigChange::ToggleWorkflow))
            .unwrap();
        reservation.wait_ready().await.unwrap();
        if let Some(displayed) = displayed {
            reservation.set_turn_displayed(!displayed).unwrap();
            reservation.set_turn_displayed(displayed).unwrap();
        }
        assert!(actor.inner.tickets.lock().unwrap().is_empty());
        let (popped, release) = actor.checkpoints().pause(ActorCheckpoint::AfterPop);
        let committed = reservation.commit().unwrap();
        assert_eq!(committed.config.generation, before.generation + 1);
        let ticket = committed.ticket.unwrap();
        assert_eq!(actor.inner.tickets.lock().unwrap().len(), 1);
        popped.recv_async().await.unwrap();
        {
            let state = actor.inner.state.lock().unwrap();
            let initial = state.instructions[&ticket.turn_id()]
                .initial
                .as_ref()
                .unwrap();
            assert_eq!(initial.already_displayed, displayed.unwrap_or(false));
            assert_eq!(initial.text, WORK);
        }
        assert_eq!(
            actor.config_snapshot().unwrap().generation,
            committed.config.generation
        );
        release.send(()).unwrap();
        gate.open();
        ticket.wait().await;
        actor.close();
        task.await;
    });
}

#[test_case::test_case("drop")]
#[test_case::test_case("cancel")]
#[test_case::test_case("clear")]
#[test_case::test_case("close")]
fn prepared_retirement_releases_fifo_without_allocating_turn(action: &str) {
    const WORK: &str = "uncommitted";
    smol::block_on(async {
        let (actor, task) = spawn(ScriptedBackend::new());
        actor
            .initialize_config(EffectiveAgentConfig::new(policy(false), AgentMode::Build))
            .unwrap();
        let reservation = actor
            .reserve_prepared_operation(Some(crate::actor::PreparedTurn {
                input: input(WORK),
                event_sender: None,
                correlation: WORK.into(),
            }))
            .unwrap();
        let publication = CheckpointPublication::default();
        reservation.register_publication(&publication).unwrap();
        let successor = smol::spawn(
            actor
                .reserve_prepared_operation(None)
                .unwrap()
                .commit_when_ready(Some(ConfigChange::ToggleWorkflow)),
        );
        match action {
            "drop" => drop(reservation),
            "cancel" => {
                reservation.cancel();
                assert_eq!(
                    reservation.wait_ready().await,
                    Err(ActorError::PolicyCancelled)
                );
            }
            "clear" => {
                assert_eq!(actor.clear(), 1);
                assert_eq!(
                    reservation.wait_ready().await,
                    Err(ActorError::PolicyCancelled)
                );
            }
            "close" => {
                actor.close();
                assert_eq!(reservation.wait_ready().await, Err(ActorError::Closed));
            }
            _ => unreachable!(),
        }
        assert!(publication.is_cancelled());
        if action != "close" {
            successor.await.unwrap();
        }
        assert!(actor.inner.tickets.lock().unwrap().is_empty());
        actor.close();
        task.await;
    });
}

#[test_case::test_case("resolve"; "input_fixed_before_readiness")]
#[test_case::test_case("clear"; "clear_preserves_turn_intent")]
#[test_case::test_case("cancel_existing"; "cancel_preserves_turn_intent")]
fn prepared_turn_input_replacement_keeps_intent(action: &str) {
    const PLACEHOLDER: &str = "pending approved content";
    const APPROVED: &str = "captured approved content";
    smol::block_on(async {
        let (actor, task) = spawn(ScriptedBackend::new());
        actor
            .initialize_config(EffectiveAgentConfig::new(policy(false), AgentMode::Build))
            .unwrap();
        let reservation = actor
            .reserve_prepared_operation(Some(crate::actor::PreparedTurn {
                input: input(PLACEHOLDER),
                event_sender: None,
                correlation: PLACEHOLDER.into(),
            }))
            .unwrap();
        reservation.replace_turn_input(input(APPROVED)).unwrap();
        {
            let state = actor.inner.state.lock().unwrap();
            assert!(
                matches!(state.operations.front(), Some(super::super::ActorOperation::Prepared(pending)) if pending.turn.as_ref().unwrap().input.message == APPROVED)
            );
        }
        match action {
            "clear" => {
                assert_eq!(actor.clear(), 1);
            }
            "cancel_existing" => actor.cancel_existing(),
            "resolve" => {
                reservation.resolve(None).unwrap();
                assert_eq!(
                    reservation.replace_turn_input(input(PLACEHOLDER)),
                    Err(ActorError::PolicyPending)
                );
                reservation.wait_ready().await.unwrap();
                reservation.commit().unwrap().ticket.unwrap().wait().await;
                actor.close();
                task.await;
                return;
            }
            _ => unreachable!(),
        }
        assert_eq!(
            reservation.replace_turn_input(input(PLACEHOLDER)),
            Err(ActorError::PolicyCancelled)
        );
        assert_eq!(
            reservation.set_turn_displayed(true),
            Err(ActorError::PolicyCancelled)
        );
        assert!(matches!(
            reservation.wait_predecessor().await,
            Err(ActorError::PolicyCancelled)
        ));
        let snapshot = actor.reserve_prepared_operation(None).unwrap();
        assert_eq!(
            snapshot.replace_turn_input(input(APPROVED)),
            Err(ActorError::PolicyCancelled)
        );
        assert_eq!(
            snapshot.set_turn_displayed(true),
            Err(ActorError::PolicyCancelled)
        );
        drop(snapshot);
        actor.close();
        task.await;
    });
}

#[test_case::test_case(false; "config_only_commit")]
#[test_case::test_case(true; "invalid_initial_config")]
fn prepared_config_terminal_transition_publishes_single_idle(invalid: bool) {
    const FAILURE: &str = "actor configuration is not initialized";
    smol::block_on(async {
        let (actor, task) = spawn(ScriptedBackend::new());
        if !invalid {
            actor
                .initialize_config(EffectiveAgentConfig::new(policy(false), AgentMode::Build))
                .unwrap();
        }
        let events = actor.subscribe_events();
        let prepared = actor.reserve_prepared_operation(None).unwrap();
        prepared
            .resolve((!invalid).then_some(ConfigChange::ToggleWorkflow))
            .unwrap();
        if invalid {
            assert_eq!(
                prepared.wait_ready().await,
                Err(ActorError::InvalidConfig(FAILURE.into()))
            );
            drop(prepared);
        } else {
            prepared.wait_ready().await.unwrap();
            assert!(events.is_empty());
            assert!(prepared.commit().unwrap().ticket.is_none());
            assert!(matches!(
                events.try_recv().unwrap(),
                crate::actor::ActorEvent::Config(_)
            ));
        }
        assert!(matches!(
            events.recv_async().await.unwrap(),
            crate::actor::ActorEvent::Idle { .. }
        ));
        assert!(events.is_empty());
        actor.cancel_existing();
        assert_eq!(actor.clear(), 0);
        assert!(events.is_empty());
        actor.close();
        task.await;
        assert!(matches!(
            events.try_recv().unwrap(),
            crate::actor::ActorEvent::Close { .. }
        ));
        assert!(events.is_empty());
    });
}

#[test]
fn prepared_config_waits_for_commit_and_uses_fifo_predecessor() {
    smol::block_on(async {
        let (actor, task) = spawn(ScriptedBackend::new());
        actor
            .initialize_config(EffectiveAgentConfig::new(policy(false), AgentMode::Build))
            .unwrap();
        let first = actor.reserve_prepared_operation(None).unwrap();
        let prepared = actor.reserve_prepared_operation(None).unwrap();
        let predecessor = {
            let waiting = prepared.wait_predecessor();
            futures_lite::pin!(waiting);
            assert!(
                futures_lite::future::poll_once(waiting.as_mut())
                    .await
                    .is_none()
            );
            let predecessor = first
                .commit_when_ready(Some(ConfigChange::ToggleWorkflow))
                .await
                .unwrap()
                .config;
            let config = waiting.await.unwrap();
            assert!(Arc::ptr_eq(&config, &predecessor.config));
            predecessor
        };
        prepared
            .resolve(Some(ConfigChange::ToggleWorkflow))
            .unwrap();
        prepared.wait_ready().await.unwrap();
        assert_eq!(
            actor.config_snapshot().unwrap().generation,
            predecessor.generation
        );
        assert_eq!(
            actor.effective_config().unwrap().workflow,
            predecessor.config.workflow
        );
        let result = prepared.commit().unwrap();
        assert_ne!(result.config.config.workflow, predecessor.config.workflow);
        assert_eq!(result.config.generation, predecessor.generation + 1);
        assert!(result.ticket.is_none());
        let noop = actor.reserve_prepared_operation(None).unwrap();
        noop.resolve(None).unwrap();
        noop.wait_ready().await.unwrap();
        assert_eq!(
            noop.commit().unwrap().config.generation,
            result.config.generation
        );
        actor.close();
        task.await;
    });
}

#[test_case::test_case(false; "readiness_failure")]
#[test_case::test_case(true; "cancel_during_readiness")]
fn prepared_readiness_never_publishes_before_commit(cancel: bool) {
    const WORK: &str = "prepared";
    const FAILURE: &str = "readiness failed";
    smol::block_on(async {
        let (entered_tx, entered_rx) = flume::bounded(1);
        let (release_tx, release_rx) = flume::bounded(1);
        let mut backend = ScriptedBackend::new();
        backend.preparation = Some(Arc::new(|_, _| empty_snapshot()));
        backend.readiness = Some(Arc::new(move |_| {
            let entered = entered_tx.clone();
            let release = release_rx.clone();
            Box::pin(async move {
                entered.send(()).unwrap();
                let _ = release.recv_async().await;
                Err(ActorError::InvalidConfig(FAILURE.into()))
            })
        }));
        let (actor, task) = spawn(backend);
        actor
            .initialize_config(EffectiveAgentConfig::new(policy(false), AgentMode::Build))
            .unwrap();
        let before = actor.config_snapshot().unwrap();
        let events = actor.subscribe_events();
        let reservation = actor
            .reserve_prepared_operation(Some(crate::actor::PreparedTurn {
                input: input(WORK),
                event_sender: None,
                correlation: WORK.into(),
            }))
            .unwrap();
        reservation
            .resolve(Some(ConfigChange::ToggleWorkflow))
            .unwrap();
        entered_rx.recv_async().await.unwrap();
        assert!(events.is_empty());
        assert_eq!(actor.snapshot().queued, 1);
        assert!(actor.inner.tickets.lock().unwrap().is_empty());
        assert_eq!(
            actor.config_snapshot().unwrap().generation,
            before.generation
        );
        if cancel {
            reservation.cancel();
        }
        let _ = release_tx.send(());
        let error = reservation.wait_ready().await.unwrap_err();
        assert_eq!(
            error,
            if cancel {
                ActorError::PolicyCancelled
            } else {
                ActorError::InvalidConfig(FAILURE.into())
            }
        );
        assert_eq!(
            actor.config_snapshot().unwrap().generation,
            before.generation
        );
        assert_eq!(actor.snapshot().queued, 0);
        assert!(actor.inner.tickets.lock().unwrap().is_empty());
        assert!(matches!(
            events.recv_async().await.unwrap(),
            crate::actor::ActorEvent::Idle { .. }
        ));
        drop(reservation);
        assert!(events.is_empty());
        actor.close();
        task.await;
        assert!(matches!(
            events.try_recv().unwrap(),
            crate::actor::ActorEvent::Close { .. }
        ));
        assert!(events.is_empty());
    });
}

#[test_case::test_case(false, "cancel")]
#[test_case::test_case(true, "cancel")]
#[test_case::test_case(true, "clear")]
#[test_case::test_case(true, "cancel_existing")]
#[test_case::test_case(false, "close")]
#[test_case::test_case(true, "close")]
#[test_case::test_case(false, "shutdown")]
#[test_case::test_case(true, "shutdown")]
#[test_case::test_case(false, "drop")]
#[test_case::test_case(true, "drop")]
fn prepared_ready_retirement_settles_snapshot_and_turn(turn: bool, action: &str) {
    const WORK: &str = "ready reservation";
    smol::block_on(async {
        let (actor, task) = spawn(ScriptedBackend::new());
        actor
            .initialize_config(EffectiveAgentConfig::new(policy(false), AgentMode::Build))
            .unwrap();
        let before = actor.config_snapshot().unwrap();
        let reservation = actor
            .reserve_prepared_operation(turn.then(|| crate::actor::PreparedTurn {
                input: input(WORK),
                event_sender: None,
                correlation: WORK.into(),
            }))
            .unwrap();
        reservation
            .resolve(Some(ConfigChange::ToggleWorkflow))
            .unwrap();
        reservation.wait_ready().await.unwrap();
        assert_eq!(actor.snapshot().queued, usize::from(turn));
        assert_eq!(actor.snapshot().queue.len(), usize::from(turn));
        assert!(has_pending_work(&actor));
        let candidate = reservation.ready_config().unwrap();
        assert_eq!(
            actor.config_snapshot().unwrap().generation,
            before.generation
        );
        assert_ne!(candidate.workflow, before.config.workflow);
        if action == "drop" {
            drop(reservation);
        } else {
            match action {
                "cancel" => reservation.cancel(),
                "clear" => {
                    assert_eq!(actor.clear(), usize::from(turn));
                }
                "cancel_existing" => actor.cancel_existing(),
                "close" => actor.close(),
                "shutdown" => actor.shutdown(),
                _ => unreachable!(),
            }
            let expected = match action {
                "close" => ActorError::Closed,
                "shutdown" => ActorError::Shutdown,
                _ => ActorError::PolicyCancelled,
            };
            assert_eq!(reservation.wait_ready().await, Err(expected.clone()));
            assert!(matches!(reservation.ready_config(), Err(error) if error == expected));
            assert!(matches!(reservation.commit(), Err(error) if error == expected));
        }
        assert_eq!(actor.snapshot().queued, 0);
        assert_eq!(
            actor.config_snapshot().unwrap().generation,
            before.generation
        );
        assert!(actor.inner.tickets.lock().unwrap().is_empty());
        assert!(!has_pending_work(&actor));
        if !matches!(action, "close" | "shutdown") {
            let next = actor.reserve_prepared_operation(None).unwrap();
            next.resolve(None).unwrap();
            next.wait_ready().await.unwrap();
            next.commit().unwrap();
        }
        actor.close();
        task.await;
    });
}

#[test_case::test_case(false, 0; "clear_unresolved")]
#[test_case::test_case(false, 1; "clear_preparing")]
#[test_case::test_case(false, 2; "clear_ready")]
#[test_case::test_case(true, 0; "cancel_unresolved")]
#[test_case::test_case(true, 1; "cancel_preparing")]
#[test_case::test_case(true, 2; "cancel_ready")]
fn prepared_snapshot_survives_work_cancellation(cancel: bool, phase: u8) {
    const WORK: &str = "cancelled successor";
    smol::block_on(async {
        let (actor, task) = spawn(ScriptedBackend::new());
        actor
            .initialize_config(EffectiveAgentConfig::new(policy(false), AgentMode::Build))
            .unwrap();
        let before = actor.config_snapshot().unwrap();
        let snapshot = actor.reserve_prepared_operation(None).unwrap();
        if phase > 0 {
            snapshot
                .resolve(Some(ConfigChange::ToggleWorkflow))
                .unwrap();
        }
        if phase == 2 {
            snapshot.wait_ready().await.unwrap();
        }
        let turn = actor
            .reserve_prepared_operation(Some(crate::actor::PreparedTurn {
                input: input(WORK),
                event_sender: None,
                correlation: WORK.into(),
            }))
            .unwrap();
        let setter = smol::spawn(
            actor
                .reserve_prepared_operation(None)
                .unwrap()
                .commit_when_ready(Some(ConfigChange::ToggleWorkflow)),
        );
        if cancel {
            actor.cancel_existing();
        } else {
            assert_eq!(actor.clear(), 1);
        }
        assert_eq!(turn.wait_ready().await, Err(ActorError::PolicyCancelled));
        assert_eq!(actor.snapshot().queued, 0);
        assert!(actor.snapshot().queue.is_empty());
        assert!(has_pending_work(&actor));
        assert_eq!(
            actor.config_snapshot().unwrap().generation,
            before.generation
        );
        if phase == 0 {
            snapshot
                .resolve(Some(ConfigChange::ToggleWorkflow))
                .unwrap();
        }
        snapshot.wait_ready().await.unwrap();
        assert_ne!(
            snapshot.ready_config().unwrap().workflow,
            before.config.workflow
        );
        let committed = snapshot.commit().unwrap();
        assert_eq!(committed.config.generation, before.generation + 1);
        let after = setter.await.unwrap().config;
        assert_eq!(after.generation, before.generation + 2);
        assert_eq!(after.config.workflow, before.config.workflow);
        assert!(!has_pending_work(&actor));
        actor.close();
        task.await;
    });
}

#[test_case::test_case(false; "cancel_wins")]
#[test_case::test_case(true; "commit_wins")]
fn prepared_commit_and_correlation_cancel_are_serialized(commit_first: bool) {
    const WORK: &str = "racing prepared turn";
    smol::block_on(async {
        let (actor, task) = spawn(ScriptedBackend::new());
        actor
            .initialize_config(EffectiveAgentConfig::new(policy(false), AgentMode::Build))
            .unwrap();
        let before = actor.config_snapshot().unwrap();
        let reservation = actor
            .reserve_prepared_operation(Some(crate::actor::PreparedTurn {
                input: input(WORK),
                event_sender: None,
                correlation: WORK.into(),
            }))
            .unwrap();
        reservation
            .resolve(Some(ConfigChange::ToggleWorkflow))
            .unwrap();
        reservation.wait_ready().await.unwrap();
        let (commit_go, commit_wait) = flume::bounded(1);
        let (cancel_go, cancel_wait) = flume::bounded(1);
        let (done_tx, done_rx) = flume::bounded(1);
        let (result_tx, result_rx) = flume::bounded(1);
        std::thread::scope(|scope| {
            scope.spawn(move || {
                commit_wait.recv().unwrap();
                result_tx.send(reservation.commit()).unwrap();
            });
            scope.spawn(|| {
                cancel_wait.recv().unwrap();
                actor.cancel_correlation(WORK, TurnCancellationReason::User);
                done_tx.send(()).unwrap();
            });
            let result = if commit_first {
                commit_go.send(()).unwrap();
                let result = result_rx.recv().unwrap();
                cancel_go.send(()).unwrap();
                done_rx.recv().unwrap();
                result
            } else {
                cancel_go.send(()).unwrap();
                done_rx.recv().unwrap();
                commit_go.send(()).unwrap();
                result_rx.recv().unwrap()
            };
            if commit_first {
                assert_eq!(result.unwrap().config.generation, before.generation + 1);
            } else {
                assert!(matches!(result, Err(ActorError::PolicyCancelled)));
                assert_eq!(
                    actor.config_snapshot().unwrap().generation,
                    before.generation
                );
                assert!(actor.inner.tickets.lock().unwrap().is_empty());
            }
        });
        actor.close();
        task.await;
    });
}

#[test]
fn prepared_raw_and_visible_removal_keep_snapshot_reservation() {
    const WORK: &str = "raw prepared turn";
    smol::block_on(async {
        let (actor, task) = spawn(ScriptedBackend::new());
        actor
            .initialize_config(EffectiveAgentConfig::new(policy(false), AgentMode::Build))
            .unwrap();
        let snapshot = actor.reserve_prepared_operation(None).unwrap();
        let turn = actor
            .reserve_prepared_operation(Some(crate::actor::PreparedTurn {
                input: input(WORK),
                event_sender: None,
                correlation: WORK.into(),
            }))
            .unwrap();
        actor.push_compact(1, None).unwrap();
        assert_eq!(
            actor.snapshot().queue,
            [
                QueueProjection::Turn(WORK.into()),
                QueueProjection::Compact(None)
            ]
        );
        let PendingQueueEntry::Compact { operation_id, .. } = actor.pending_queue()[0] else {
            unreachable!()
        };
        assert!(actor.remove_pending_compact(operation_id).is_some());
        turn.cancel();
        assert_eq!(turn.wait_ready().await, Err(ActorError::PolicyCancelled));
        assert!(actor.pending_queue().is_empty());
        snapshot.resolve(None).unwrap();
        snapshot.wait_ready().await.unwrap();
        snapshot.commit().unwrap();
        actor.close();
        task.await;
    });
}

#[test_case::test_case(false; "blocking_callback")]
#[test_case::test_case(true; "readiness_callback")]
fn prepared_callback_panic_settles_and_releases_successor(readiness: bool) {
    const WORK: &str = "panicking prepared turn";
    const PANIC: &str = "test preparation panic";
    smol::block_on(async {
        let mut backend = ScriptedBackend::new();
        backend.preparation = Some(Arc::new(move |_, _| {
            assert!(readiness, "{PANIC}");
            empty_snapshot()
        }));
        backend.readiness = Some(Arc::new(|_| Box::pin(async { panic!("{PANIC}") })));
        let (actor, task) = spawn(backend);
        actor
            .initialize_config(EffectiveAgentConfig::new(policy(false), AgentMode::Build))
            .unwrap();
        let reservation = actor
            .reserve_prepared_operation(Some(crate::actor::PreparedTurn {
                input: input(WORK),
                event_sender: None,
                correlation: WORK.into(),
            }))
            .unwrap();
        let successor = smol::spawn(
            actor
                .reserve_prepared_operation(None)
                .unwrap()
                .commit_when_ready(Some(ConfigChange::ToggleWorkflow)),
        );
        reservation.resolve(None).unwrap();
        assert!(matches!(
            reservation.wait_ready().await,
            Err(ActorError::InvalidConfig(_))
        ));
        successor.await.unwrap();
        assert!(actor.inner.tickets.lock().unwrap().is_empty());
        actor.close();
        task.await;
    });
}

#[test]
fn prepared_late_async_readiness_is_disposed_without_replacing_successor() {
    const WORK: &str = "blocked readiness turn";
    smol::block_on(async {
        let (entered_tx, entered_rx) = flume::bounded(1);
        let (release_tx, release_rx) = flume::bounded(1);
        let (returned_tx, returned_rx) = flume::bounded(1);
        let (disposed_tx, disposed_rx) = flume::bounded(1);
        let mut backend = ScriptedBackend::new();
        let observed = Arc::clone(&backend.state);
        backend.preparation = Some(Arc::new(|_, _| empty_snapshot()));
        backend.readiness = Some(Arc::new(move |snapshot| {
            let entered = entered_tx.clone();
            let release = release_rx.clone();
            let returned = returned_tx.clone();
            let disposed = disposed_tx.clone();
            let (result_tx, result_rx) = flume::bounded(0);
            let (readiness_dropped, readiness_disposed) = CancelToken::new();
            smol::spawn(async move {
                entered.send(readiness_disposed).unwrap();
                release.recv_async().await.unwrap();
                returned.send(()).unwrap();
                disposed
                    .send(result_tx.send_async(Ok(snapshot)).await.is_err())
                    .unwrap();
            })
            .detach();
            Box::pin(async move {
                let _readiness_dropped = readiness_dropped;
                result_rx.recv_async().await.unwrap()
            })
        }));
        let (actor, task) = spawn(backend);
        actor
            .initialize_config(EffectiveAgentConfig::new(policy(false), AgentMode::Build))
            .unwrap();
        let before = actor.config_snapshot().unwrap();
        let (events_tx, events_rx) = flume::unbounded();
        let reservation = actor
            .reserve_prepared_operation(Some(crate::actor::PreparedTurn {
                input: input(WORK),
                event_sender: Some(EventSender::new(events_tx)),
                correlation: WORK.into(),
            }))
            .unwrap();
        let successor = smol::spawn(
            actor
                .reserve_prepared_operation(None)
                .unwrap()
                .commit_when_ready(Some(ConfigChange::ToggleFast)),
        );
        reservation
            .resolve(Some(ConfigChange::ToggleWorkflow))
            .unwrap();
        let readiness_disposed = entered_rx.recv_async().await.unwrap();
        assert_eq!(actor.snapshot().queued, 1);
        assert!(actor.inner.tickets.lock().unwrap().is_empty());
        let mut waiting = Box::pin(reservation.wait_ready());
        assert!(smol::future::poll_once(waiting.as_mut()).await.is_none());
        reservation.cancel();
        let expected = ActorError::PolicyCancelled;
        assert_eq!(waiting.await, Err(expected.clone()));
        let committed = successor.await.unwrap().config;
        assert_eq!(committed.generation, before.generation + 1);
        assert_ne!(committed.config.fast, before.config.fast);
        assert_eq!(committed.config.workflow, before.config.workflow);
        assert!(returned_rx.try_recv().is_err());
        readiness_disposed.cancelled().await;
        release_tx.send(()).unwrap();
        returned_rx.recv_async().await.unwrap();
        assert!(disposed_rx.recv_async().await.unwrap());
        assert_eq!(reservation.wait_ready().await, Err(expected.clone()));
        assert!(matches!(reservation.ready_config(), Err(error) if error == expected));
        assert!(matches!(reservation.commit(), Err(error) if error == expected));
        let after = actor.config_snapshot().unwrap();
        assert_eq!(after.generation, committed.generation);
        assert!(Arc::ptr_eq(&after.config, &committed.config));
        assert_eq!(actor.snapshot().queued, 0);
        assert!(actor.snapshot().queue.is_empty());
        assert!(actor.inner.tickets.lock().unwrap().is_empty());
        assert!(actor.inner.outcomes.lock().unwrap().is_empty());
        assert!(observed.runs.lock().unwrap().is_empty());
        assert!(events_rx.try_recv().is_err());
        assert!(!has_pending_work(&actor));
        actor.close();
        task.await;
    });
}

fn has_pending_work(actor: &crate::actor::AgentActorHandle) -> bool {
    !actor.inner.state.lock().unwrap().operations.is_empty() || !actor.inner.queue.is_empty()
}

fn empty_snapshot() -> crate::agent::TurnAdmissionSnapshot {
    crate::agent::TurnAdmissionSnapshot {
        mode_def: None,
        prompt_inputs: None,
        bindings: Arc::default(),
    }
}

#[test_case::test_case(false; "turn_preparation")]
#[test_case::test_case(true; "root_preparation")]
fn compact_waits_for_earlier_preparation(root: bool) {
    const WORK: &str = "work";
    smol::block_on(async {
        let (entered_tx, entered_rx) = flume::bounded(1);
        let (release_tx, release_rx) = flume::bounded(1);
        let backend_gate = super::Gate::new();
        let mut backend = ScriptedBackend::gated(Arc::clone(&backend_gate));
        let observed = Arc::clone(&backend.state);
        backend.preparation = Some(Arc::new(move |_, _| {
            entered_tx.send(()).unwrap();
            release_rx.recv().unwrap();
            empty_snapshot()
        }));
        let (actor, task) = spawn(backend);
        if root {
            actor
                .submit(
                    input(WORK),
                    None,
                    WORK.into(),
                    crate::actor::TurnAdmissionOptions::default(),
                )
                .unwrap();
        } else {
            actor
                .submit(input(WORK), None, WORK.into(), SubmitWhen::Queue.into())
                .unwrap();
        }
        entered_rx.recv_async().await.unwrap();
        actor.push_compact(1, None).unwrap();
        assert!(actor.inner.queue.is_empty());
        let snapshot = actor.snapshot();
        assert_eq!(snapshot.queue.len(), 2);
        assert_eq!(snapshot.queue[1], QueueProjection::Compact(None));
        let (popped, release_pop) = actor.checkpoints().pause(ActorCheckpoint::AfterPop);
        release_tx.send(()).unwrap();
        popped.recv_async().await.unwrap();
        assert_eq!(actor.snapshot().queue, [QueueProjection::Compact(None)]);
        release_pop.send(()).unwrap();
        until(|| !observed.runs.lock().unwrap().is_empty()).await;
        assert_eq!(observed.compacts.load(Ordering::SeqCst), 0);
        backend_gate.open();
        until(|| observed.compacts.load(Ordering::SeqCst) == 1).await;
        actor.close();
        task.await;
    });
}

#[test_case::test_case("clear")]
#[test_case::test_case("cancel_existing")]
#[test_case::test_case("close")]
#[test_case::test_case("shutdown")]
#[test_case::test_case("cancel_turn")]
#[test_case::test_case("cancel_correlation")]
fn deferred_compact_queue_operations(action: &str) {
    const WORK: &str = "work";
    smol::block_on(async {
        let (entered_tx, entered_rx) = flume::bounded(1);
        let (release_tx, release_rx) = flume::bounded(1);
        let mut backend = ScriptedBackend::new();
        let observed = Arc::clone(&backend.state);
        backend.preparation = Some(Arc::new(move |_, _| {
            entered_tx.send(()).unwrap();
            release_rx.recv().unwrap();
            empty_snapshot()
        }));
        let (actor, task) = spawn(backend);
        let ticket = actor
            .submit(input(WORK), None, WORK.into(), SubmitWhen::Queue.into())
            .unwrap();
        entered_rx.recv_async().await.unwrap();
        actor.push_compact(1, None).unwrap();
        assert!(actor.inner.queue.is_empty());
        assert!(
            matches!(&actor.pending_queue()[..], [PendingQueueEntry::Message(pending), PendingQueueEntry::Compact { .. }] if pending.turn_id == ticket.turn_id())
        );
        let stale_rx = actor
            .checkpoints()
            .signal(ActorCheckpoint::StalePreparation);
        match action {
            "clear" => assert_eq!(actor.clear(), 2),
            "cancel_existing" => actor.cancel_existing(),
            "close" => {
                actor.close();
                assert_eq!(
                    actor.push_compact(2, None).map(drop),
                    Err(ActorError::Closed)
                );
            }
            "shutdown" => {
                actor.shutdown();
                assert_eq!(
                    actor.push_compact(2, None).map(drop),
                    Err(ActorError::Shutdown)
                );
            }
            "cancel_turn" => actor.cancel_turn(ticket.turn_id()).unwrap(),
            "cancel_correlation" => actor.cancel_correlation(WORK, TurnCancellationReason::User),
            _ => unreachable!(),
        }
        assert!(matches!(ticket.wait().await, TurnOutcome::Cancelled { .. }));
        release_tx.send(()).unwrap();
        stale_rx.recv_async().await.unwrap();
        if matches!(action, "cancel_turn" | "cancel_correlation") {
            until(|| observed.compacts.load(Ordering::SeqCst) == 1).await;
        } else {
            assert_eq!(observed.compacts.load(Ordering::SeqCst), 0);
        }
        assert!(actor.snapshot().queue.is_empty());
        assert!(observed.runs.lock().unwrap().is_empty());
        actor.close();
        task.await;
    });
}

#[test_case::test_case(false; "config_cannot_overtake_turn_preparation")]
#[test_case::test_case(true; "config_cannot_overtake_rush_preparation")]
fn acceptance_does_not_run_blocking_preparation_inline(root: bool) {
    smol::block_on(async {
        let (entered_tx, entered_rx) = flume::bounded(1);
        let (release_tx, release_rx) = flume::bounded(1);
        let mut backend = ScriptedBackend::new();
        let observed = Arc::clone(&backend.state);
        backend.preparation = Some(Arc::new(move |_, config| {
            assert!(!config.unwrap().workflow);
            entered_tx.send(()).unwrap();
            release_rx.recv().unwrap();
            empty_snapshot()
        }));
        let (actor, task) = spawn(backend);
        actor
            .initialize_config(EffectiveAgentConfig::new(policy(false), AgentMode::Build))
            .unwrap();
        let ticket = if root {
            actor
                .submit(
                    input("work"),
                    None,
                    "work".into(),
                    crate::actor::TurnAdmissionOptions::default(),
                )
                .unwrap();
            None
        } else {
            Some(
                actor
                    .submit(input("work"), None, "work".into(), SubmitWhen::Queue.into())
                    .unwrap(),
            )
        };
        entered_rx.recv_async().await.unwrap();
        let change = smol::spawn(
            actor
                .reserve_prepared_operation(None)
                .unwrap()
                .commit_when_ready(Some(ConfigChange::ToggleWorkflow)),
        );
        assert!(!actor.effective_config().unwrap().workflow);
        release_tx.send(()).unwrap();
        assert!(change.await.unwrap().config.config.workflow);
        if let Some(ticket) = ticket {
            ticket.wait().await;
        } else {
            super::until(|| observed.entered.load(std::sync::atomic::Ordering::SeqCst) == 1).await;
        }
        assert_eq!(observed.policies.lock().unwrap()[0].2, 0);
        actor.close();
        task.await;
    });
}

#[test]
fn submitted_preparation_failure_is_visible_once_and_successors_progress() {
    smol::block_on(async {
        const FAILED: &str = "panic";
        const NEXT: &str = "next";
        let mut backend = ScriptedBackend::new();
        backend.preparation = Some(Arc::new(|input, _| {
            assert_ne!(input.message, FAILED);
            empty_snapshot()
        }));
        let (actor, task) = spawn(backend);
        let events = actor.subscribe_events();
        let failed = actor
            .submit(
                input(FAILED),
                None,
                FAILED.into(),
                crate::actor::TurnAdmissionOptions::default(),
            )
            .unwrap();
        let next = actor
            .submit(input(NEXT), None, NEXT.into(), SubmitWhen::Queue.into())
            .unwrap();
        assert!(matches!(failed.wait().await, TurnOutcome::Failed { .. }));
        assert!(matches!(next.wait().await, TurnOutcome::Completed { .. }));
        let mut failed_ends = 0;
        while let Ok(event) = events.try_recv() {
            if let ActorEvent::End { result, .. } = event
                && result.outcome.turn_id() == failed.turn_id()
            {
                failed_ends += 1;
            }
        }
        assert_eq!(failed_ends, 1);
        assert_eq!(actor.inner.outcomes.lock().unwrap().len(), 2);
        actor.close();
        task.await;
    });
}

#[test]
fn final_submitted_preparation_panic_publishes_end_before_idle_once() {
    smol::block_on(async {
        const FAILED: &str = "panic";
        let (entered_tx, entered_rx) = flume::bounded(1);
        let (release_tx, release_rx) = flume::bounded(1);
        let mut backend = ScriptedBackend::new();
        let observed = Arc::clone(&backend.state);
        backend.preparation = Some(Arc::new(move |_, _| {
            entered_tx.send(()).unwrap();
            release_rx.recv().unwrap();
            panic!("preparation panic");
        }));
        let (actor, task) = spawn(backend);
        let events = actor.subscribe_events();
        let failed = actor
            .submit(
                input(FAILED),
                None,
                FAILED.into(),
                crate::actor::TurnAdmissionOptions::default(),
            )
            .unwrap();
        entered_rx.recv_async().await.unwrap();
        assert!(events.is_empty());
        assert!(failed.peek_result().is_none());
        release_tx.send(()).unwrap();
        assert!(matches!(
            events.recv_async().await.unwrap(),
            ActorEvent::End { result, .. }
                if result.outcome.turn_id() == failed.turn_id() && matches!(result.outcome, TurnOutcome::Failed { .. })
        ));
        assert!(matches!(
            events.recv_async().await.unwrap(),
            ActorEvent::Idle { agent_id, .. } if agent_id == actor.agent_id()
        ));
        assert!(matches!(failed.wait().await, TurnOutcome::Failed { .. }));
        assert!(observed.runs.lock().unwrap().is_empty());
        assert_eq!(actor.inner.outcomes.lock().unwrap().len(), 1);
        assert!(actor.snapshot().queue.is_empty());
        actor.cancel_existing();
        assert_eq!(actor.clear(), 0);
        assert!(events.is_empty());
        actor.close();
        task.await;
        assert!(matches!(
            events.try_recv().unwrap(),
            ActorEvent::Close { .. }
        ));
        assert!(events.is_empty());
    });
}

#[test]
fn preparation_panic_releases_successors() {
    smol::block_on(async {
        let mut backend = ScriptedBackend::new();
        backend.preparation = Some(Arc::new(|input, _| {
            assert_ne!(input.message, "panic");
            empty_snapshot()
        }));
        let (actor, task) = spawn(backend);
        let failed = actor
            .submit(
                input("panic"),
                None,
                "panic".into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        let next = actor
            .submit(input("next"), None, "next".into(), SubmitWhen::Queue.into())
            .unwrap();
        assert!(matches!(failed.wait().await, TurnOutcome::Failed { .. }));
        assert!(matches!(next.wait().await, TurnOutcome::Completed { .. }));
        assert_eq!(actor.inner.outcomes.lock().unwrap().len(), 2);
        actor.close();
        task.await;
    });
}

#[test]
fn close_settles_fifo() {
    smol::block_on(async {
        let (actor, task) = spawn(ScriptedBackend::new());
        actor
            .initialize_config(EffectiveAgentConfig::new(policy(false), AgentMode::Build))
            .unwrap();
        let first = actor.reserve_prepared_operation(None).unwrap();
        let turn = actor
            .submit(
                input("queued"),
                None,
                "queued".into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        let second = smol::spawn(
            actor
                .reserve_prepared_operation(None)
                .unwrap()
                .commit_when_ready(Some(ConfigChange::ToggleWorkflow)),
        );
        actor.close();
        assert!(matches!(first.wait_ready().await, Err(ActorError::Closed)));
        assert!(matches!(second.await, Err(ActorError::Closed)));
        assert!(matches!(turn.wait().await, TurnOutcome::Cancelled { .. }));
        assert!(!actor.effective_config().unwrap().workflow);
        task.await;
    });
}

#[test]
fn config_changes_compose_fifo() {
    smol::block_on(async {
        let (actor, task) = spawn(ScriptedBackend::new());
        actor
            .initialize_config(EffectiveAgentConfig::new(policy(false), AgentMode::Build))
            .unwrap();
        let first = actor.reserve_prepared_operation(None).unwrap();
        let second = actor.reserve_prepared_operation(None).unwrap();
        let second =
            smol::spawn(
                second.commit_when_ready(Some(ConfigChange::Mode {
                    mode: AgentMode::Plan("plan.md".into()),
                    mode_def: Some(
                        crate::modes::ModeRegistry::builtin()
                            .current(&AgentMode::Plan("plan.md".into())),
                    ),
                })),
            );
        first
            .commit_when_ready(Some(ConfigChange::Patch(ConfigPatch {
                workflow: Some(true),
                ..Default::default()
            })))
            .await
            .unwrap();
        let committed = second.await.unwrap().config;
        assert!(committed.config.workflow);
        assert_eq!(committed.config.mode, AgentMode::Plan("plan.md".into()));
        assert_eq!(committed.generation, 2);
        actor.close();
        task.await;
    });
}

#[test]
fn config_noop_preserves_generation() {
    smol::block_on(async {
        let (actor, task) = spawn(ScriptedBackend::new());
        actor
            .initialize_config(EffectiveAgentConfig::new(policy(false), AgentMode::Build))
            .unwrap();
        let reservation = actor.reserve_prepared_operation(None).unwrap();
        let committed = reservation
            .commit_when_ready(Some(ConfigChange::Patch(ConfigPatch::default())))
            .await;
        assert_eq!(committed.unwrap().config.generation, 0);
        actor.close();
        task.await;
    });
}

#[test]
fn settings_change_preserves_mode_definition() {
    smol::block_on(async {
        let (actor, task) = spawn(ScriptedBackend::new());
        let definition = crate::modes::ModeRegistry::builtin().current(&AgentMode::Build);
        actor
            .initialize_config(
                EffectiveAgentConfig::new(policy(false), AgentMode::Build)
                    .with_mode_def(Some(definition.clone())),
            )
            .unwrap();
        let change = actor.reserve_prepared_operation(None).unwrap();
        let committed = change
            .commit_when_ready(Some(ConfigChange::ToggleWorkflow))
            .await
            .unwrap();
        assert_eq!(committed.config.config.mode_def.as_ref(), Some(&definition));
        actor.close();
        task.await;
    });
}

#[test]
fn cancelled_preparation_does_not_block_successors() {
    smol::block_on(async {
        let (entered_tx, entered_rx) = flume::unbounded();
        let (release_tx, release_rx) = flume::bounded(1);
        let (successor_tx, successor_rx) = flume::bounded(1);
        let (release_successor_tx, release_successor_rx) = flume::bounded(1);
        let mut backend = ScriptedBackend::new();
        backend.preparation = Some(Arc::new(move |input, _| {
            if input.message == "blocked" {
                entered_tx.send(()).unwrap();
                release_rx.recv().unwrap();
            } else {
                successor_tx.send(()).unwrap();
                release_successor_rx.recv().unwrap();
            }
            crate::agent::TurnAdmissionSnapshot {
                mode_def: None,
                prompt_inputs: None,
                bindings: Arc::default(),
            }
        }));
        let (actor, task) = spawn(backend);
        actor
            .initialize_config(EffectiveAgentConfig::new(policy(false), AgentMode::Build))
            .unwrap();
        let blocked = actor
            .submit(
                input("blocked"),
                None,
                "blocked".into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        entered_rx.recv_async().await.unwrap();
        let config = smol::spawn(
            actor
                .reserve_prepared_operation(None)
                .unwrap()
                .commit_when_ready(Some(ConfigChange::ToggleWorkflow)),
        );
        actor.cancel_turn(blocked.turn_id()).unwrap();
        assert!(config.await.unwrap().config.config.workflow);
        let next = actor
            .submit(input("next"), None, "next".into(), SubmitWhen::Queue.into())
            .unwrap();
        successor_rx.recv_async().await.unwrap();
        let owner = actor.inner.state.lock().unwrap().preparing;
        let later = smol::spawn(
            actor
                .reserve_prepared_operation(None)
                .unwrap()
                .commit_when_ready(Some(ConfigChange::ToggleWorkflow)),
        );
        let stale_rx = actor
            .checkpoints()
            .signal(ActorCheckpoint::StalePreparation);
        release_tx.send(()).unwrap();
        stale_rx.recv_async().await.unwrap();
        assert_eq!(actor.inner.state.lock().unwrap().preparing, owner);
        assert!(actor.effective_config().unwrap().workflow);
        assert!(next.peek().is_none());
        release_successor_tx.send(()).unwrap();
        assert!(matches!(next.wait().await, TurnOutcome::Completed { .. }));
        assert!(!later.await.unwrap().config.config.workflow);
        assert!(matches!(
            blocked.wait().await,
            TurnOutcome::Cancelled { .. }
        ));
        assert_eq!(actor.inner.outcomes.lock().unwrap().len(), 2);
        actor.close();
        task.await;
    });
}

struct EchoBackend;

impl ProviderBackend for EchoBackend {
    fn prepare(
        &self,
        model: Model,
        _info: ModelInfo,
    ) -> BoxFuture<'static, Result<PreparedProvider, AgentError>> {
        Box::pin(async move {
            Ok(PreparedProvider {
                model,
                provider: provider::unconfigured(),
            })
        })
    }

    fn discover(
        &self,
        _refresh: bool,
    ) -> Option<BoxFuture<'static, Result<Vec<ModelInfo>, AgentError>>> {
        None
    }

    fn login(
        &self,
        _method: String,
        _config: Value,
        _ui: Arc<dyn InteractionService>,
    ) -> BoxFuture<'static, Result<Option<String>, AgentError>> {
        Box::pin(async { Ok(None) })
    }

    fn auth_status(
        &self,
        _config: Option<Value>,
    ) -> BoxFuture<'static, Result<AuthStatus, AgentError>> {
        Box::pin(async {
            Ok(AuthStatus {
                state: AuthState::Configured,
                detail: None,
            })
        })
    }

    fn logout(&self) -> Option<BoxFuture<'static, Result<(), AgentError>>> {
        None
    }
}

/// {DISCOVERED_MODEL_ID}, with a window no model built from a bare id has.
fn discovered_window() -> ModelInfo {
    ModelInfo {
        context_window: Some(DISCOVERED_WINDOW),
        ..ModelInfo::id_only(DISCOVERED_MODEL_ID.into())
    }
}

/// A registry whose provider lists only {model}.
fn discovery_registry(model: ModelInfo) -> ProviderRegistry {
    ProviderRegistry::new(
        vec![RegisteredProvider {
            id: DISCOVERY_PROVIDER.into(),
            display_name: DISCOVERY_PROVIDER.into(),
            models: vec![model],
            backend: Arc::new(EchoBackend),
            auth: AuthSpec::default(),
            docs: None,
        }],
        ModelTiers::default(),
    )
}

fn cold_model(model_id: &str) -> Model {
    let model = Model::from_info(
        DISCOVERY_PROVIDER,
        &ModelInfo::id_only(model_id.into()),
        &ModelTiers::default(),
    );
    assert_ne!(model.context_window, DISCOVERED_WINDOW);
    model
}

#[test]
fn refresh_queued_behind_a_patch_refreshes_the_patched_model() {
    smol::block_on(async {
        let providers = discovery_registry(discovered_window());
        let (actor, task) = spawn(ScriptedBackend::new());
        let config = EffectiveAgentConfig::new(policy(false), AgentMode::Build);
        let provider = Arc::clone(&config.provider);
        actor.initialize_config(config).unwrap();
        let patch = actor.reserve_prepared_operation(None).unwrap();
        patch
            .resolve(Some(ConfigChange::Patch(ConfigPatch {
                model: Some(PreparedProvider {
                    provider,
                    model: cold_model(DISCOVERED_MODEL_ID),
                }),
                ..Default::default()
            })))
            .unwrap();
        patch.wait_ready().await.unwrap();
        let refresh = actor.reserve_prepared_operation(None).unwrap();
        let refreshed = async {
            let predecessor = refresh.wait_predecessor().await.unwrap();
            let change = ConfigChange::rediscovered(&predecessor, &providers).await;
            refresh.commit_when_ready(change).await.unwrap()
        };
        let (refreshed, _) =
            futures_lite::future::zip(refreshed, async { patch.commit().unwrap() }).await;
        let committed = refreshed.config;
        assert_eq!(committed.config.model.context_window, DISCOVERED_WINDOW);
        actor.close();
        task.await;
    });
}

#[test_case(false, true ; "rediscovered_model_facts")]
#[test_case(true, false ; "a_change_by_the_user")]
fn only_a_change_by_the_user_separates_messages(by_user: bool, joins: bool) {
    smol::block_on(async {
        let gate = Gate::new();
        let backend = ScriptedBackend::gated(Arc::clone(&gate));
        let observed = Arc::clone(&backend.state);
        let (actor, task) = spawn(backend);
        let mut settings = policy(false);
        settings.model = cold_model(DISCOVERED_MODEL_ID);
        let config = EffectiveAgentConfig::new(settings, AgentMode::Build);
        actor.initialize_config(config.clone()).unwrap();
        let submit = |text: &str| {
            actor
                .submit(input(text), None, text.into(), Default::default())
                .unwrap()
        };
        let running = submit("running");
        until(|| observed.entered.load(Ordering::SeqCst) == 1).await;
        let change = if by_user {
            ConfigChange::ToggleWorkflow
        } else {
            ConfigChange::rediscovered(&config, &discovery_registry(discovered_window()))
                .await
                .unwrap()
        };
        let reserved = actor.reserve_prepared_operation(None).unwrap();
        if !by_user {
            reserved.mark_unasked().unwrap();
        }
        let meanwhile = submit("before it is committed");
        reserved.commit_when_ready(Some(change)).await.unwrap();
        let after = submit("after it");
        actor.push_compact(1, None).unwrap();
        let input = actor.input();
        // The scripted turn leaves its own message in the queue.
        assert_eq!(input.queue.len(), 4);
        assert_eq!(input.joined, if joins { 4 } else { 1 });
        gate.open();
        assert_eq!(meanwhile.turn_id() == running.turn_id(), joins);
        assert_eq!(after.turn_id() == running.turn_id(), joins);
        after.wait().await;
        actor.close();
        task.await;
    });
}

/// The refresh is reserved while the turn is still on its way to the runner.
#[test]
fn a_message_joins_a_waiting_turn_across_a_refresh() {
    smol::block_on(async {
        let gate = Gate::new();
        let (actor, task) = spawn(ScriptedBackend::gated(Arc::clone(&gate)));
        actor
            .initialize_config(EffectiveAgentConfig::new(policy(false), AgentMode::Build))
            .unwrap();
        let submit = |text: &str, when: SubmitWhen| {
            actor
                .submit(input(text), None, text.into(), when.into())
                .unwrap()
        };
        submit("running", SubmitWhen::Queue);
        let waiting = submit("waiting", SubmitWhen::Join);
        let refresh = actor.reserve_prepared_operation(None).unwrap();
        refresh.mark_unasked().unwrap();
        let joined = submit("behind the refresh", SubmitWhen::Join);
        assert_eq!(joined.turn_id(), waiting.turn_id());
        let change = actor.reserve_prepared_operation(None).unwrap();
        let separate = submit("behind a change", SubmitWhen::Join);
        assert_ne!(separate.turn_id(), waiting.turn_id());
        drop((refresh, change));
        gate.open();
        separate.wait().await;
        actor.close();
        task.await;
    });
}

#[test_case(DISCOVERED_MODEL_ID, Some(DISCOVERED_WINDOW) ; "discovered_window_refines_fallback")]
#[test_case(UNDISCOVERED_MODEL_ID, None ; "undiscovered_model_is_unchanged")]
fn rediscovered_refreshes_only_changed_models(model_id: &str, expected: Option<u32>) {
    let mut settings = policy(false);
    settings.model = cold_model(model_id);
    let config = EffectiveAgentConfig::new(settings, AgentMode::Build);

    let change = smol::block_on(ConfigChange::rediscovered(
        &config,
        &discovery_registry(discovered_window()),
    ));

    let window = change.map(|change| {
        let ConfigChange::Refresh {
            expected,
            replacement,
        } = change
        else {
            panic!("rediscovery must be a metadata refresh");
        };
        assert!(Arc::ptr_eq(&expected.provider, &config.provider));
        assert!(Arc::ptr_eq(&replacement.provider, &config.provider));
        assert_eq!(
            expected.model.id.to_string(),
            replacement.model.id.to_string()
        );
        replacement.model.context_window
    });
    assert_eq!(window, expected);
}

/// The prepared instance stays across a refresh, so what its requests need
/// has to arrive with the model.
#[test_case(|model| model.thinking_levels = None ; "thinking_levels")]
#[test_case(|model| model.provider_data = None ; "provider_data")]
fn rediscovered_refreshes_what_requests_carry(forget: fn(&mut Model)) {
    let info = ModelInfo {
        thinking_levels: Some(ThinkingLevels::default()),
        provider_data: Some(Value::from(DISCOVERED_WINDOW)),
        ..ModelInfo::id_only(DISCOVERED_MODEL_ID.into())
    };
    let providers = discovery_registry(info.clone());
    let discovered = Model::from_info(DISCOVERY_PROVIDER, &info, &ModelTiers::default());
    let mut settings = policy(false);
    settings.model = discovered.clone();
    forget(&mut settings.model);
    let config = EffectiveAgentConfig::new(settings, AgentMode::Build);

    let Some(ConfigChange::Refresh { replacement, .. }) =
        smol::block_on(ConfigChange::rediscovered(&config, &providers))
    else {
        panic!("the forgotten field must be refreshed");
    };
    assert_eq!(
        replacement.model.thinking_levels,
        discovered.thinking_levels
    );
    assert_eq!(replacement.model.provider_data, discovered.provider_data);
}

/// A session coordinator whose root's explicit choices save the defaults
/// of new sessions in `dir`.
fn saving_coordinator(dir: &StateDir) -> SessionCoordinatorHandle {
    let session_id = MakimaId::generate();
    let checkpoint: Arc<dyn CheckpointWriter<SessionCheckpoint>> = accept_all();
    let coordinator = SessionCoordinatorHandle::register(SessionCoordinatorParams {
        session_id,
        catalog: Default::default(),
        definitions: builtin_option_definitions(
            &ModelId::new("test", "model"),
            [ModelId::new("test", "model")],
            false,
            false,
            false,
            ThinkingConfig::Off,
        ),
        persisted_options: Default::default(),
        model_policy: Arc::default(),
        checkpoint,
        mailbox: SessionMailbox::new(session_id),
    })
    .unwrap();
    coordinator.save_defaults_in(dir);
    coordinator
}

fn thinking_config(thinking: ThinkingConfig) -> EffectiveAgentConfig {
    let mut settings = policy(false);
    settings.thinking = thinking;
    EffectiveAgentConfig::new(settings, AgentMode::Build)
}

#[test_case(false, true ; "published_session")]
#[test_case(true, false ; "session_replaced_before_the_save")]
fn a_choice_saves_only_while_its_session_is_published(replaced: bool, saved: bool) {
    smol::block_on(async {
        let directory = tempfile::TempDir::new().unwrap();
        let dir = StateDir::from_path(directory.path().to_path_buf());
        let coordinator = saving_coordinator(&dir);
        let choice = coordinator.order_default_choice().unwrap();
        if replaced {
            coordinator.close().await.unwrap();
        }
        choice.save(
            &thinking_config(ThinkingConfig::Effort(Effort::High)),
            false,
            true,
        );
        assert_eq!(
            DefaultsStore::shared(&dir).current().thinking.is_some(),
            saved
        );
        if !replaced {
            coordinator.close().await.unwrap();
        }
    });
}

#[test]
fn a_late_choice_never_overwrites_another_roots_newer_choice() {
    smol::block_on(async {
        let high = ThinkingConfig::Effort(Effort::High);
        let directory = tempfile::TempDir::new().unwrap();
        let dir = StateDir::from_path(directory.path().to_path_buf());
        let coordinator = saving_coordinator(&dir);
        let store = DefaultsStore::shared(&dir);
        let late = coordinator.order_default_choice().unwrap();
        assert!(store.record_ordered(store.next_sequence(), || true, None, Some(high.into())));
        late.save(
            &thinking_config(ThinkingConfig::Effort(Effort::Low)),
            false,
            true,
        );
        assert_eq!(store.current().thinking, Some(high.into()));
        coordinator.close().await.unwrap();
    });
}

#[test]
fn two_roots_choosing_a_model_and_a_thinking_level_both_reach_the_files() {
    smol::block_on(async {
        let directory = tempfile::TempDir::new().unwrap();
        let dir = StateDir::from_path(directory.path().to_path_buf());
        let high = ThinkingConfig::Effort(Effort::High);
        let model_root = saving_coordinator(&dir);
        let thinking_root = saving_coordinator(&dir);
        let model_choice = model_root.order_default_choice().unwrap();
        let thinking_choice = thinking_root.order_default_choice().unwrap();
        let changed_model = Model::from_id(ModelId::new("openai", "gpt-5"));
        let mut model_config = thinking_config(ThinkingConfig::Off);
        model_config.settings.model = changed_model.clone();
        thinking_choice.save(&thinking_config(high), false, true);
        model_choice.save(&model_config, true, false);
        let store = DefaultsStore::shared(&dir);
        store.persist().unwrap();
        assert_eq!(
            makima_storage::model::read_model(&dir),
            Some(changed_model.id.clone())
        );
        assert_eq!(
            makima_storage::sessions::read_prefs(&dir).default_thinking,
            Some(high.into())
        );
        model_root.close().await.unwrap();
        thinking_root.close().await.unwrap();
    });
}
