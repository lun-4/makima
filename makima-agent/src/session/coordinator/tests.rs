use super::*;
use crate::actor::{
    ActorBackend, ActorHistory, AdmissionPreparation, AgentContextSnapshot, BackendResult, WorkKind,
};
use crate::agent::{PromptSlotSource, TurnSetup};
use crate::context::root_context;
use crate::manager::{AgentLimits, AgentManagerHandle, ResidentInitialization};
use crate::modes::{ModeDef, ModeId};
use crate::session::defaults::saved_prefs;
use crate::test_util::HANG_GUARD;
use crate::test_util::MockBackend;
use crate::tools::{LocalTools, NullProvider, ToolRegistry};
use crate::{AgentInput, AgentMode, ModeRegistry, RunSettings, TurnContext};
use makima_domain::{ModelSelectionPatch, ModelSettingsPatch, ThinkingLevels};
use makima_providers::Effort;
use makima_providers::PreparedProvider;
use makima_providers::model::FastSupport;
use makima_providers::{Model, ThinkingSupport};
use makima_storage::StateDir;
use makima_storage::checkpoint::CheckpointAck;
use makima_storage::defaults::{DefaultsStore, SavedDefaults};
use makima_storage::model::read_model;
use makima_storage::sessions::read_prefs;
use std::sync::atomic::AtomicBool;
use std::sync::mpsc;
use std::thread;
use test_case::test_case;

/// Only guards against hangs; generous so a loaded runner cannot trip it.
const YOLO_PUBLICATION_TIMEOUT: &str =
    "YOLO publication or following policy commit did not complete";
const FAST_TOGGLE_TIMEOUT: &str = "pending fast toggle did not complete publication";
const OLD: &str = "ollama/old";
const NEW: &str = "ollama/new";
const FAILED: &str = "failed";
const LEASE_KEPT: &str = "a coordinator that ended keeps the option lease";
const CAPABLE_MODEL: &str = "anthropic/claude-opus-4-8";
const FAST_TIER_TARGET: &str = "openai/gpt-5";
const NO_THINKING_TARGET: &str = "ollama/llama3";
const HIGH: ThinkingConfig = ThinkingConfig::Effort(Effort::High);
const LOW: ThinkingConfig = ThinkingConfig::Effort(Effort::Low);
const RELOAD_INSTRUCTIONS: &str = "Use the reloaded root instructions.";

/// {spec} with the capabilities the tests give it: the capable model
/// has every one, the fast-tier target lacks fast mode, the rest lack
/// thinking and fast mode.
fn test_model(spec: &str) -> Model {
    let mut model = Model::from_id(ModelId::parse(spec).unwrap());
    if spec != CAPABLE_MODEL {
        model.fast_support = Some(FastSupport::Unsupported);
    }
    if spec != CAPABLE_MODEL && spec != FAST_TIER_TARGET {
        model.thinking_support = Some(ThinkingSupport::No);
        model.thinking_levels = Some(ThinkingLevels::default());
    }
    model
}
const CURRENT_MODEL: &str = "current/model";
const DISCOVERED_MODEL: &str = "other/model";
const THINKING_OFF: &str = "off";

impl SessionCoordinatorHandle {
    async fn barrier(&self) {
        let (reply, response) = flume::bounded(1);
        self.tx.try_send(Operation::Barrier(reply)).unwrap();
        response.recv_async().await.unwrap();
    }
}

pub(crate) fn bind_initializing_actor(
    coordinator: &SessionCoordinatorHandle,
    initialization: &ResidentInitialization,
    prepare_model: ModelPreparer,
    project_config: ConfigProjector,
) -> Result<(), ConfigChangeError> {
    coordinator.ensure_bindable()?;
    let manager = initialization.agent.manager();
    manager.validate_activation(&initialization.incarnation)?;
    if initialization.actor.agent_id() != initialization.agent.id()
        || initialization.incarnation.agent_id != initialization.agent.id()
        || initialization
            .actor
            .inner
            .journal_incarnation
            .as_ref()
            .is_none_or(|binding| {
                binding.agent != initialization.incarnation.agent_id
                    || binding.reservation != initialization.incarnation.reservation
            })
    {
        return Err(
            ActorError::InvalidConfig("initializing actor identity mismatch".into()).into(),
        );
    }
    let config = initialization.actor.config_snapshot().ok_or_else(|| {
        ActorError::InvalidConfig("actor configuration is not initialized".into())
    })?;
    coordinator.bind_actor_config(
        initialization.agent.clone(),
        config.config,
        prepare_model,
        project_config,
    )
}

fn projection_config(workflow: bool) -> Arc<EffectiveAgentConfig> {
    let mut config = EffectiveAgentConfig::new(
        RunSettings {
            provider: Arc::new(NullProvider),
            model: test_model(OLD),
            thinking: ThinkingConfig::Off,
            fast: false,
            workflow,
        },
        AgentMode::Build,
    );
    config.mode_def = Some(ModeDef::default_for(ModeId::parse("build")));
    config.context = AgentContextSnapshot::new(PathBuf::from("/project"));
    Arc::new(config)
}

struct ContextBackend(TurnSetup);

impl ActorBackend for ContextBackend {
    fn admission_preparation(&self) -> Option<AdmissionPreparation> {
        Some(self.0.clone().preparation())
    }

    fn run_turn<'a>(
        &'a mut self,
        _: ActorHistory<'a>,
        _: TurnContext,
        _: AgentInput,
        _: WorkKind,
    ) -> BoxFuture<'a, BackendResult> {
        Box::pin(async { unreachable!() })
    }

    fn run_compact<'a>(
        &'a mut self,
        _: ActorHistory<'a>,
        _: TurnContext,
        _: Option<&'a str>,
    ) -> BoxFuture<'a, BackendResult> {
        Box::pin(async { unreachable!() })
    }
}

struct PublicationGate {
    claimed: bool,
    reached: flume::Sender<()>,
    release: flume::Receiver<()>,
}

struct GatedWriter {
    writer: GuardedWriter,
    gate: Arc<Mutex<Option<PublicationGate>>>,
}

impl CheckpointWriter<SessionCheckpoint> for GatedWriter {
    fn checkpoint(&self, request: CheckpointRequest<SessionCheckpoint>) -> CheckpointFuture {
        self.writer.checkpoint(request)
    }
    fn checkpoint_guarded(
        &self,
        request: CheckpointRequest<SessionCheckpoint>,
        publication: CheckpointPublication,
        claim: CheckpointClaim,
    ) -> CheckpointFuture {
        let gate = self.gate.lock_unpoisoned().take();
        let session_id = request.session_id;
        let save = self.writer.checkpoint(request);
        Box::pin(async move {
            let claim = || {
                claim(&publication).map_err(|message| CheckpointError::Save {
                    session_id,
                    message,
                })
            };
            let claim_first = gate.as_ref().is_none_or(|gate| gate.claimed);
            if claim_first {
                claim()?;
            }
            if let Some(gate) = gate {
                gate.reached.send_async(()).await.unwrap();
                gate.release.recv_async().await.unwrap();
                if !claim_first {
                    claim()?;
                }
            }
            save.await
        })
    }
}

struct GuardedWriter {
    fail: bool,
    saved: Arc<Mutex<Vec<Arc<SessionCheckpoint>>>>,
}
impl CheckpointWriter<SessionCheckpoint> for GuardedWriter {
    fn checkpoint(&self, request: CheckpointRequest<SessionCheckpoint>) -> CheckpointFuture {
        self.checkpoint_guarded(
            request,
            CheckpointPublication::default(),
            Arc::new(|_| Ok(())),
        )
    }
    fn checkpoint_guarded(
        &self,
        request: CheckpointRequest<SessionCheckpoint>,
        publication: CheckpointPublication,
        claim: CheckpointClaim,
    ) -> CheckpointFuture {
        let fail = self.fail;
        let saved = Arc::clone(&self.saved);
        Box::pin(async move {
            if fail {
                return Err(CheckpointError::Save {
                    session_id: request.session_id,
                    message: Arc::from(FAILED),
                });
            }
            claim(&publication).map_err(|message| CheckpointError::Save {
                session_id: request.session_id,
                message,
            })?;
            let ack = CheckpointAck::for_request(&request);
            saved.lock_unpoisoned().push(request.snapshot);
            Ok(ack)
        })
    }
}

fn writer(fail: bool) -> Arc<dyn CheckpointWriter<SessionCheckpoint>> {
    Arc::new(GuardedWriter {
        fail,
        saved: Arc::default(),
    })
}
fn params(
    id: MakimaId,
    checkpoint: Arc<dyn CheckpointWriter<SessionCheckpoint>>,
) -> SessionCoordinatorParams {
    SessionCoordinatorParams {
        session_id: id,
        catalog: SessionOptionCatalog::default(),
        definitions: builtin_option_definitions(
            &ModelId::parse(OLD).unwrap(),
            [ModelId::parse(OLD).unwrap(), ModelId::parse(NEW).unwrap()],
            false,
            false,
            false,
            ThinkingConfig::Off,
        ),
        persisted_options: StoredOptions::default(),
        model_policy: Arc::new(ModelPolicy::default()),
        checkpoint,
        mailbox: SessionMailbox::new(id),
    }
}

fn bind(coordinator: &SessionCoordinatorHandle, installed: Arc<Mutex<Vec<String>>>) -> AgentRef {
    bind_config(coordinator, (*projection_config(false)).clone(), installed)
}

fn bind_test_permissions(coordinator: &SessionCoordinatorHandle, agent: &AgentRef) {
    let cwd = PathBuf::from("/project");
    let permissions = Arc::new(PermissionManager::new(
        Default::default(),
        cwd.clone(),
        makima_config::ProjectConfig::for_project(&cwd),
        Arc::default(),
    ));
    permissions
        .bind_journal(
            agent.manager().journal(),
            agent.actor().unwrap().inner.journal_incarnation.clone(),
        )
        .unwrap();
    coordinator.bind_permissions(permissions).unwrap();
}

fn bind_config(
    coordinator: &SessionCoordinatorHandle,
    config: EffectiveAgentConfig,
    installed: Arc<Mutex<Vec<String>>>,
) -> AgentRef {
    let manager = AgentManagerHandle::new(AgentLimits::default()).unwrap();
    let agent =
        smol::block_on(manager.create_root(Vec::new(), None, Box::new(MockBackend::STRICT)))
            .unwrap();
    agent.actor().unwrap().initialize_config(config).unwrap();
    bind_test_permissions(coordinator, &agent);
    coordinator
        .bind_actor(
            agent.clone(),
            Arc::new(|spec| {
                Box::pin(async move {
                    Ok(PreparedProvider {
                        provider: Arc::new(NullProvider),
                        model: test_model(&spec.to_string()),
                    })
                })
            }),
            Arc::new(move |commit| {
                installed
                    .lock_unpoisoned()
                    .push(commit.config.model.id.to_string())
            }),
        )
        .unwrap();
    agent
}

fn register(id: MakimaId) -> SessionCoordinatorHandle {
    register_with_catalog(id, writer(false), &SessionOptionCatalog::default())
}
fn register_with_catalog(
    id: MakimaId,
    checkpoint: Arc<dyn CheckpointWriter<SessionCheckpoint>>,
    catalog: &SessionOptionCatalog,
) -> SessionCoordinatorHandle {
    let mut params = params(id, checkpoint);
    params.catalog = catalog.clone();
    let coordinator = SessionCoordinatorHandle::register(params).unwrap();
    bind(&coordinator, Arc::default());
    coordinator
}

fn plugin_option(generation: u64, values: &[&str], initial: &str) -> SessionOptionDefinition {
    SessionOptionDefinition {
        id: Arc::from("test.choice"),
        owner: SessionOptionOwner::Plugin {
            plugin: Arc::from("test"),
            generation,
        },
        name: Arc::from("Choice"),
        description: Arc::from("Test choice"),
        category: SessionOptionCategory::Mode,
        values: values
            .iter()
            .map(|value| SessionOptionValue {
                value: Arc::from(*value),
                name: Arc::from(*value),
            })
            .collect::<Vec<_>>()
            .into(),
        free_value: None,
        initial_value: Arc::from(initial),
        persistent: true,
    }
}

#[test]
fn plugin_replacement_preserves_compatible_values_falls_back_and_unloads() {
    smol::block_on(async {
        let catalog = SessionOptionCatalog::default();
        let first = register_with_catalog(MakimaId::generate(), writer(false), &catalog);
        let second = register_with_catalog(MakimaId::generate(), writer(false), &catalog);
        catalog
            .replace_plugin_options("test", vec![plugin_option(1, &["a", "b"], "a")])
            .await
            .unwrap();
        first.set_option("test.choice", "b").await.unwrap();
        catalog
            .replace_plugin_options("test", vec![plugin_option(2, &["a", "b", "c"], "c")])
            .await
            .unwrap();
        let value = |coordinator: &SessionCoordinatorHandle| {
            coordinator
                .read()
                .options()
                .options
                .iter()
                .find(|option| option.definition.id.as_ref() == "test.choice")
                .unwrap()
                .current_value
                .to_string()
        };
        assert_eq!(value(&first), "b");
        assert_eq!(value(&second), "a");
        catalog
            .replace_plugin_options("test", vec![plugin_option(3, &["c"], "c")])
            .await
            .unwrap();
        assert_eq!(value(&first), "c");
        assert_eq!(value(&second), "c");
        catalog
            .replace_plugin_options("test", Vec::new())
            .await
            .unwrap();
        for coordinator in [&first, &second] {
            assert!(
                coordinator
                    .read()
                    .options()
                    .options
                    .iter()
                    .all(|option| option.definition.id.as_ref() != "test.choice")
            );
            coordinator.close().await.unwrap();
        }
    });
}

#[test]
fn option_and_catalog_commits_record_complete_values_and_deduplicate_metadata() {
    smol::block_on(async {
        const OPTION: &str = "test.choice";
        let catalog = SessionOptionCatalog::default();
        let coordinator = register_with_catalog(MakimaId::generate(), writer(false), &catalog);
        let agent = coordinator
            .read
            .binding
            .lock_unpoisoned()
            .as_ref()
            .unwrap()
            .agent
            .clone();
        let journal = agent.manager().journal();
        let mut definition = plugin_option(1, &["a", "b"], "a");
        definition.persistent = false;
        catalog
            .replace_plugin_options("test", vec![definition.clone()])
            .await
            .unwrap();
        coordinator.set_option(OPTION, "b").await.unwrap();
        coordinator
            .set_option(YOLO_OPTION_ID, ENABLED_VALUE)
            .await
            .unwrap();
        let before = journal.snapshot();
        let latest = before
            .state
            .iter()
            .rev()
            .find_map(|record| match &record.change {
                StateChange::Config(config) if record.agent == Some(agent.id()) => Some(config),
                _ => None,
            })
            .unwrap();
        assert_eq!(latest.options, coordinator.read().options().config_values());
        assert_eq!(latest.options.values[OPTION], "b");
        assert!(!latest.options.values.contains_key(YOLO_OPTION_ID));
        assert!(before.state.iter().any(|record| record.agent.is_none()
            && matches!(
                &record.change,
                StateChange::Rules {
                    yolo: Some(true),
                    ..
                }
            )));
        assert_eq!(latest.model, ModelId::parse(OLD).unwrap());
        assert_eq!(latest.cwd, "/project");
        coordinator.set_option(OPTION, "b").await.unwrap();
        definition.owner = SessionOptionOwner::Plugin {
            plugin: Arc::from("test"),
            generation: 2,
        };
        catalog
            .replace_plugin_options("test", vec![definition])
            .await
            .unwrap();
        assert_eq!(journal.snapshot().state, before.state);
        catalog
            .replace_plugin_options("test", Vec::new())
            .await
            .unwrap();
        let after = journal.snapshot();
        assert_eq!(after.state.iter().len(), before.state.iter().len() + 1);
        let StateChange::Config(config) = &after.state.iter().next_back().unwrap().change else {
            panic!("expected configuration record");
        };
        assert!(!config.options.values.contains_key(OPTION));
        assert!(!config.options.values.contains_key(YOLO_OPTION_ID));
        assert!(coordinator.read().options().enabled(YOLO_OPTION_ID));
        coordinator.close().await.unwrap();
    });
}

#[test]
fn yolo_publication_pins_committed_policy_without_waiting_for_unresolved_operation() {
    smol::block_on(futures_lite::future::or(
        async {
            let coordinator = register(MakimaId::generate());
            let agent = coordinator
                .read
                .binding
                .lock_unpoisoned()
                .as_ref()
                .unwrap()
                .agent
                .clone();
            let actor = agent.actor().unwrap();
            let pending = actor.reserve_prepared_operation(None).unwrap();
            coordinator
                .set_option(YOLO_OPTION_ID, ENABLED_VALUE)
                .await
                .unwrap();
            assert!(coordinator.read().options().enabled(YOLO_OPTION_ID));
            pending
                .commit_when_ready(Some(ConfigChange::ToggleWorkflow))
                .await
                .unwrap();
            let snapshot = agent.manager().journal().snapshot();
            let StateChange::Config(config) = &snapshot.state.iter().next_back().unwrap().change
            else {
                panic!("expected configuration record");
            };
            assert!(config.workflow);
            assert!(!config.options.values.contains_key(YOLO_OPTION_ID));
            assert!(coordinator.read().options().enabled(YOLO_OPTION_ID));
            coordinator.close().await.unwrap();
        },
        async {
            smol::Timer::after(HANG_GUARD).await;
            panic!("{YOLO_PUBLICATION_TIMEOUT}");
        },
    ));
}

#[test]
fn options_publication_blocks_later_direct_policy_commit_until_install() {
    smol::block_on(async {
        const OPTION: &str = "test.choice";
        let (reached, waiting) = flume::bounded(1);
        let (release, proceed) = flume::bounded(1);
        let gate = Arc::new(Mutex::new(None));
        let coordinator = SessionCoordinatorHandle::register(params(
            MakimaId::generate(),
            Arc::new(GatedWriter {
                writer: GuardedWriter {
                    fail: false,
                    saved: Arc::default(),
                },
                gate: Arc::clone(&gate),
            }),
        ))
        .unwrap();
        let agent = bind(&coordinator, Arc::default());
        coordinator
            .catalog
            .replace_plugin_options("test", vec![plugin_option(1, &["a", "b"], "a")])
            .await
            .unwrap();
        *gate.lock_unpoisoned() = Some(PublicationGate {
            claimed: true,
            reached,
            release: proceed,
        });
        let mutation = smol::spawn({
            let coordinator = coordinator.clone();
            async move { coordinator.set_option(OPTION, "b").await.unwrap() }
        });
        waiting.recv_async().await.unwrap();
        let actor = agent.actor().unwrap();
        let policy = actor.reserve_prepared_operation(None).unwrap();
        policy.resolve(Some(ConfigChange::ToggleWorkflow)).unwrap();
        let mut ready = Box::pin(policy.wait_ready());
        assert!(
            futures_lite::future::poll_once(ready.as_mut())
                .await
                .is_none()
        );
        release.send_async(()).await.unwrap();
        mutation.await;
        ready.await.unwrap();
        policy.commit().unwrap();
        let snapshot = agent.manager().journal().snapshot();
        let StateChange::Config(config) = &snapshot.state.iter().next_back().unwrap().change else {
            panic!("expected configuration record");
        };
        assert!(config.workflow);
        assert_eq!(config.options.values[OPTION], "b");
        coordinator.close().await.unwrap();
    });
}

#[test]
fn catalog_reports_busy_actor_by_session_and_other_session_can_change_options() {
    smol::block_on(async {
        let catalog = SessionOptionCatalog::default();
        let busy = register_with_catalog(MakimaId::generate(), writer(false), &catalog);
        let other = register_with_catalog(MakimaId::generate(), writer(false), &catalog);
        let binding = busy.actor_binding().unwrap();
        let actor = binding.agent.actor().unwrap();
        let publication = actor.reserve_config_publication().unwrap();
        let definitions = vec![plugin_option(1, &["a", "b"], "a")];
        assert!(matches!(
            catalog.replace_plugin_options("test", definitions.clone()).await,
            Err(SessionCoordinatorError::SessionBusy(id)) if id == busy.session_id()
        ));
        assert!(catalog.plugin_definitions("test").is_empty());
        assert!(
            other
                .set_option(YOLO_OPTION_ID, ENABLED_VALUE)
                .await
                .unwrap()
                .enabled(YOLO_OPTION_ID)
        );
        assert!(!busy.read().options().enabled(YOLO_OPTION_ID));
        drop(publication);
        assert_eq!(
            catalog
                .replace_plugin_options("test", definitions)
                .await
                .unwrap()
                .len(),
            2
        );
        busy.close().await.unwrap();
        other.close().await.unwrap();
    });
}

#[test]
fn plugin_replacement_rejects_reserved_options_without_partial_commit() {
    smol::block_on(async {
        let catalog = SessionOptionCatalog::default();
        let mut ids = [MakimaId::generate(), MakimaId::generate()];
        ids.sort_by_key(ToString::to_string);
        let first_saved = Arc::new(Mutex::new(Vec::new()));
        let second_saved = Arc::new(Mutex::new(Vec::new()));
        let first = register_with_catalog(
            ids[0],
            Arc::new(GuardedWriter {
                fail: false,
                saved: Arc::clone(&first_saved),
            }),
            &catalog,
        );
        let second = register_with_catalog(
            ids[1],
            Arc::new(GuardedWriter {
                fail: false,
                saved: Arc::clone(&second_saved),
            }),
            &catalog,
        );
        let initial = vec![plugin_option(1, &["a", "b"], "a")];
        catalog
            .replace_plugin_options("test", initial.clone())
            .await
            .unwrap();
        first.set_option("test.choice", "b").await.unwrap();
        let before_first = first.read().options();
        let before_second = second.read().options();
        let predecessor = second
            .read
            .binding
            .lock_unpoisoned()
            .as_ref()
            .unwrap()
            .agent
            .actor()
            .unwrap()
            .reserve_prepared_operation(None)
            .unwrap();
        let mut mutation = Box::pin(second.set_model(ModelSelectionPatch {
            settings: ModelSettingsPatch {
                fast: Some(false),
                ..Default::default()
            },
            ..Default::default()
        }));
        assert!(
            futures_lite::future::poll_once(mutation.as_mut())
                .await
                .is_none()
        );
        assert!(
            matches!(catalog.replace_plugin_options("test", vec![plugin_option(2, &["c"], "c")]).await, Err(SessionCoordinatorError::SessionBusy(busy)) if busy == ids[1])
        );
        assert_eq!(catalog.plugin_definitions("test"), initial);
        assert_eq!(first.read().options(), before_first);
        assert_eq!(second.read().options(), before_second);
        drop(predecessor);
        mutation.await.unwrap();
        catalog
            .replace_plugin_options("test", vec![plugin_option(2, &["c"], "c")])
            .await
            .unwrap();
        for close in [false, true] {
            let before_first = first.read().options();
            let before_second = second.read().options();
            let previous_definitions = catalog.plugin_definitions("test");
            let (started_tx, started_rx) = flume::bounded(1);
            let (release_tx, release_rx) = flume::bounded::<()>(1);
            let mut replace = Box::pin(catalog.replace_plugin_options_with_validator(
                "test",
                vec![plugin_option(3, &["d"], "d")],
                move |session_id, _, _| {
                    let started_tx = started_tx.clone();
                    let release_rx = release_rx.clone();
                    async move {
                        if session_id == ids[1] {
                            started_tx.send_async(()).await.unwrap();
                            release_rx.recv_async().await.unwrap();
                        }
                        Ok(())
                    }
                },
            ));
            futures_lite::future::or(
                async {
                    replace.as_mut().await.unwrap();
                    panic!("validator must remain gated")
                },
                async { started_rx.recv_async().await.unwrap() },
            )
            .await;
            for coordinator in [&first, &second] {
                assert!(matches!(
                    coordinator.read.options.try_reserve(None),
                    Err(SessionOptionError::Busy)
                ));
            }
            assert!(
                futures_lite::future::poll_once(first.set_model(ModelSelectionPatch {
                    settings: ModelSettingsPatch {
                        fast: Some(false),
                        ..Default::default()
                    },
                    ..Default::default()
                }))
                .await
                .is_none()
            );
            if close {
                let closed = first.request_close().unwrap();
                assert!(closed.is_empty());
                assert!(first.mailbox().is_ok());
                release_tx.send(()).unwrap();
                assert!(replace.await.is_err());
                closed.recv_async().await.unwrap();
            } else {
                drop(replace);
                first.barrier().await;
                first
                    .set_option(YOLO_OPTION_ID, DISABLED_VALUE)
                    .await
                    .unwrap();
            }
            assert_eq!(catalog.plugin_definitions("test"), previous_definitions);
            assert_eq!(
                first_saved.lock_unpoisoned().last().unwrap().options,
                before_first
            );
            drop(first.read.options.try_reserve(None).unwrap());
            second.barrier().await;
            assert_eq!(
                second_saved.lock_unpoisoned().last().unwrap().options,
                before_second
            );
            drop(second.read.options.try_reserve(None).unwrap());
            second
                .set_option(YOLO_OPTION_ID, DISABLED_VALUE)
                .await
                .unwrap();
        }
        second
            .set_option(YOLO_OPTION_ID, ENABLED_VALUE)
            .await
            .unwrap();
        second.close().await.unwrap();
    });
}

#[test_case::test_case(false; "successful_vote_after_cancel")]
#[test_case::test_case(true; "rejected_vote_after_cancel")]
fn dropped_catalog_caller_before_claim_aborts_without_publication(abort: bool) {
    smol::block_on(async {
        let mut ids = [MakimaId::generate(), MakimaId::generate()];
        ids.sort_by_key(ToString::to_string);
        let saved = Arc::new(Mutex::new(Vec::new()));
        let checkpoint: Arc<dyn CheckpointWriter<SessionCheckpoint>> = Arc::new(GuardedWriter {
            fail: false,
            saved: Arc::clone(&saved),
        });
        let catalog = SessionOptionCatalog::default();
        let first = register_with_catalog(ids[0], Arc::clone(&checkpoint), &catalog);
        let second = register_with_catalog(ids[1], checkpoint, &catalog);
        let before = first.read().options();
        let (gate_tx, gate_rx) = channel::unbounded();
        catalog
            .state
            .lock_unpoisoned()
            .sessions
            .get_mut(&ids[1])
            .unwrap()
            .tx = gate_tx;
        let replacement = smol::spawn({
            let catalog = catalog.clone();
            async move {
                catalog
                    .replace_plugin_options("test", vec![plugin_option(1, &["a"], "a")])
                    .await
            }
        });
        let Operation::PreparePluginOptions {
            plugin,
            definitions,
            reservation,
            prepared,
            decision,
        } = gate_rx.recv().await.unwrap()
        else {
            unreachable!();
        };
        let (forward, forwarded) = flume::unbounded();
        second
            .tx
            .try_send(Operation::PreparePluginOptions {
                plugin,
                definitions,
                reservation,
                prepared,
                decision: forwarded,
            })
            .unwrap();
        let PluginOptionDecision::Commit(reply) = decision.recv_async().await.unwrap() else {
            unreachable!();
        };
        let (ack, acknowledged) = flume::bounded(1);
        forward.send(PluginOptionDecision::Commit(ack)).unwrap();
        acknowledged.recv_async().await.unwrap().unwrap();
        assert_eq!(saved.lock_unpoisoned().len(), 0);
        for coordinator in [&first, &second] {
            for value in [ENABLED_VALUE, DISABLED_VALUE] {
                assert!(matches!(
                    coordinator.read.options.try_reserve(None),
                    Err(SessionOptionError::Busy)
                ));
                assert!(
                    futures_lite::future::poll_once(coordinator.set_option(YOLO_OPTION_ID, value))
                        .await
                        .is_none()
                );
            }
        }
        assert_eq!(saved.lock_unpoisoned().len(), 0);
        assert!(replacement.cancel().await.is_none());
        reply
            .send(if abort {
                Err(SessionCoordinatorError::StaleSession(ids[1]))
            } else {
                Ok(())
            })
            .ok();
        let final_decision = decision.recv_async().await.unwrap();
        let (ack, acknowledged) = flume::bounded(1);
        let reply = match final_decision {
            PluginOptionDecision::Complete(_) => unreachable!(),
            PluginOptionDecision::Abort(reply) => {
                forward.send(PluginOptionDecision::Abort(ack)).unwrap();
                reply
            }
            _ => unreachable!(),
        };
        acknowledged.recv_async().await.unwrap().unwrap();
        drop(first.read.options.try_reserve(None).unwrap());
        drop(second.read.options.try_reserve(None).unwrap());
        reply.send(Ok(())).unwrap();
        assert!(catalog.plugin_definitions("test").is_empty());
        assert_eq!(first.read().options(), before);
        assert_eq!(second.read().options(), before);
        assert_eq!(saved.lock_unpoisoned().len(), 0);
        first
            .set_option(YOLO_OPTION_ID, ENABLED_VALUE)
            .await
            .unwrap();
        assert_eq!(saved.lock_unpoisoned().len(), 1);
        first.close().await.unwrap();
        second.close().await.unwrap();
    });
}

#[test]
fn prepared_session_reconciles_plugin_replacement_before_activation() {
    smol::block_on(async {
        let catalog = SessionOptionCatalog::default();
        let id = MakimaId::generate();
        let mut session_params = params(id, writer(false));
        session_params.catalog = catalog.clone();
        let prepared = PreparedSessionCoordinator::new(session_params).unwrap();
        catalog
            .replace_plugin_options("test", vec![plugin_option(1, &["a"], "a")])
            .await
            .unwrap();
        let coordinator = prepared.activate().unwrap();
        assert!(
            coordinator
                .read()
                .options()
                .options
                .iter()
                .any(|option| option.definition.id.as_ref() == "test.choice"
                    && option.current_value.as_ref() == "a")
        );
        coordinator.close().await.unwrap();
    });
}

#[test]
fn replacement_reprepares_session_activated_during_validator() {
    smol::block_on(async {
        let catalog = SessionOptionCatalog::default();
        let id = MakimaId::generate();
        let current = register_with_catalog(id, writer(false), &catalog);
        let mut replacement_params = params(id, writer(false));
        replacement_params.catalog = catalog.clone();
        let replacement = PreparedSessionCoordinator::new(replacement_params).unwrap();
        let (started_tx, started_rx) = flume::bounded(1);
        let (release_tx, release_rx) = flume::bounded(1);
        let gate = Arc::new(AtomicBool::new(true));
        let replace = smol::spawn({
            let catalog = catalog.clone();
            async move {
                catalog
                    .replace_plugin_options_with_validator(
                        "test",
                        vec![plugin_option(1, &["a"], "a")],
                        move |_, _, _| {
                            let wait = gate.swap(false, Ordering::Relaxed);
                            let started_tx = started_tx.clone();
                            let release_rx = release_rx.clone();
                            async move {
                                if wait {
                                    started_tx.send_async(()).await.unwrap();
                                    release_rx.recv_async().await.unwrap();
                                }
                                Ok(())
                            }
                        },
                    )
                    .await
            }
        });
        started_rx.recv_async().await.unwrap();
        assert!(matches!(
            current.read.options.try_reserve(None),
            Err(SessionOptionError::Busy)
        ));
        let activated = replacement.activate_replacing(&current).unwrap();
        release_tx.send_async(()).await.unwrap();
        let committed = replace.await.unwrap();
        assert_eq!(committed.len(), 1);
        assert_eq!(committed[0].0, id);
        assert!(
            activated
                .read()
                .options()
                .options
                .iter()
                .any(|option| option.definition.id.as_ref() == "test.choice"
                    && option.current_value.as_ref() == "a")
        );
        assert!(
            matches!(current.set_option(YOLO_OPTION_ID, ENABLED_VALUE).await, Err(ConfigChangeError::Coordinator(SessionCoordinatorError::StaleSession(stale))) if stale == id)
        );
        activated.close().await.unwrap();
    });
}

#[test_case(false; "shared_journal")]
#[test_case(true; "independent_journals")]
fn catalog_installs_in_all_journals_even_when_a_receipt_fails(independent: bool) {
    smol::block_on(async {
        let catalog = SessionOptionCatalog::default();
        let saved = Arc::new(Mutex::new(Vec::new()));
        let fail = Arc::new(Mutex::new(false));
        let mut ids = [MakimaId::generate(), MakimaId::generate()];
        ids.sort_by_key(ToString::to_string);
        let first = register_with_catalog(
            ids[0],
            Arc::new(GuardedWriter {
                fail: false,
                saved: Arc::clone(&saved),
            }),
            &catalog,
        );
        let second = SessionCoordinatorHandle::register({
            let mut params = params(
                ids[1],
                Arc::new({
                    let fail = Arc::clone(&fail);
                    let saved = Arc::clone(&saved);
                    move |request: CheckpointRequest<SessionCheckpoint>| {
                        let rejected = *fail.lock_unpoisoned();
                        let saved = Arc::clone(&saved);
                        Box::pin(async move {
                            if rejected {
                                return Err(CheckpointError::Save {
                                    session_id: request.session_id,
                                    message: Arc::from(FAILED),
                                });
                            }
                            let ack = CheckpointAck::for_request(&request);
                            saved.lock_unpoisoned().push(request.snapshot);
                            Ok(ack)
                        }) as CheckpointFuture
                    }
                }),
            );
            params.catalog = catalog.clone();
            params
        })
        .unwrap();
        let root = first
            .read
            .binding
            .lock_unpoisoned()
            .as_ref()
            .unwrap()
            .agent
            .clone();
        let child = if independent {
            bind(&second, Arc::default())
        } else {
            let child = root
                .manager()
                .spawn_child_trusted_with_config(
                    &root,
                    (*projection_config(false)).clone(),
                    Default::default(),
                    Vec::new(),
                    None,
                    |_| Ok::<Box<dyn ActorBackend>, String>(Box::new(MockBackend::STRICT)),
                )
                .await
                .unwrap();
            second
                .bind_actor(
                    child.clone(),
                    Arc::new(|_| Box::pin(async { unreachable!() })),
                    Arc::new(|_| {}),
                )
                .unwrap();
            bind_test_permissions(&second, &child);
            child
        };
        catalog
            .replace_plugin_options("test", vec![plugin_option(1, &["a", "b"], "a")])
            .await
            .unwrap();
        if !independent {
            let saved = saved.lock_unpoisoned();
            let first = saved[0].journal.as_ref().unwrap();
            let second = saved[1].journal.as_ref().unwrap();
            assert_eq!(first.state, second.state);
            assert_eq!(first.seq, second.seq);
            for id in [root.id(), child.id()] {
                assert!(first.state.iter().any(|record| record.agent == Some(id) && matches!(&record.change, StateChange::Config(config) if config.options.values.get("test.choice").is_some_and(|value| value == "a"))));
            }
        }
        *fail.lock_unpoisoned() = true;
        let updated = vec![plugin_option(2, &["b"], "b")];
        assert!(matches!(
            catalog.replace_plugin_options("test", updated.clone()).await,
            Err(SessionCoordinatorError::OptionsInstalled(CheckpointError::Save { session_id, .. }))
                if session_id == ids[1]
        ));
        assert_eq!(catalog.plugin_definitions("test"), updated);
        assert_eq!(
            saved.lock_unpoisoned().last().unwrap().options,
            first.read().options()
        );
        for (coordinator, agent) in [(&first, &root), (&second, &child)] {
            let snapshot = agent.manager().journal().snapshot();
            let config = snapshot
                .state
                .iter()
                .rev()
                .find_map(|record| match &record.change {
                    StateChange::Config(config) if record.agent == Some(agent.id()) => Some(config),
                    _ => None,
                })
                .unwrap();
            assert_eq!(config.options.values["test.choice"], "b");
            assert_eq!(coordinator.read().options().values()["test.choice"], "b");
            drop(coordinator.read.options.try_reserve(None).unwrap());
            coordinator.close().await.unwrap();
        }
        root.close_subtree().unwrap();
        if independent {
            child.close_subtree().unwrap();
        }
    });
}

#[test]
fn catalog_projector_can_reenter_directory_catalog_and_options() {
    smol::block_on(async {
        let catalog = SessionOptionCatalog::default();
        let id = MakimaId::generate();
        let coordinator = register_with_catalog(id, writer(false), &catalog);
        let (projected, observed) = flume::bounded(1);
        coordinator
            .read
            .options
            .checkpoints
            .probe(OptionsCheckpoint::Published, {
                let catalog = catalog.clone();
                move || {
                    let resolved = SessionCoordinatorHandle::resolve(id).unwrap();
                    assert!(
                        resolved
                            .read()
                            .options()
                            .values()
                            .contains_key("test.choice")
                    );
                    assert_eq!(
                        catalog.plugin_definitions("test"),
                        vec![plugin_option(1, &["a"], "a")]
                    );
                    projected.send(()).unwrap();
                }
            });
        catalog
            .replace_plugin_options("test", vec![plugin_option(1, &["a"], "a")])
            .await
            .unwrap();
        observed.recv_async().await.unwrap();
        coordinator.close().await.unwrap();
    });
}

#[test]
fn catalog_caller_cancel_after_publication_claim_finishes_transaction() {
    smol::block_on(async {
        let catalog = SessionOptionCatalog::default();
        let id = MakimaId::generate();
        let saved = Arc::new(Mutex::new(Vec::new()));
        let (reached, waiting) = flume::bounded(1);
        let (release, proceed) = flume::bounded(1);
        let coordinator = register_with_catalog(
            id,
            Arc::new({
                let saved = Arc::clone(&saved);
                move |request: CheckpointRequest<SessionCheckpoint>| {
                    let reached = reached.clone();
                    let proceed = proceed.clone();
                    let saved = Arc::clone(&saved);
                    Box::pin(async move {
                        reached.send_async(()).await.unwrap();
                        proceed.recv_async().await.unwrap();
                        let ack = CheckpointAck::for_request(&request);
                        saved.lock_unpoisoned().push(request.snapshot);
                        Ok(ack)
                    }) as CheckpointFuture
                }
            }),
            &catalog,
        );
        let replacement = smol::spawn({
            let catalog = catalog.clone();
            async move {
                catalog
                    .replace_plugin_options("test", vec![plugin_option(1, &["a"], "a")])
                    .await
            }
        });
        waiting.recv_async().await.unwrap();
        assert_eq!(coordinator.read().options().values()["test.choice"], "a");
        assert_eq!(
            catalog.plugin_definitions("test"),
            vec![plugin_option(1, &["a"], "a")]
        );
        assert!(saved.lock_unpoisoned().is_empty());
        assert!(replacement.cancel().await.is_none());
        release.send_async(()).await.unwrap();
        coordinator.read().wait_unreserved().await;
        assert_eq!(coordinator.read().options().values()["test.choice"], "a");
        assert_eq!(
            catalog.plugin_definitions("test"),
            vec![plugin_option(1, &["a"], "a")]
        );
        assert_eq!(saved.lock_unpoisoned().len(), 1);
        coordinator.close().await.unwrap();
    });
}

#[test]
fn catalog_release_failure_after_install_does_not_rollback_committed_values() {
    smol::block_on(async {
        let catalog = SessionOptionCatalog::default();
        let id = MakimaId::generate();
        let coordinator = register_with_catalog(id, writer(false), &catalog);
        let agent = coordinator
            .read
            .binding
            .lock_unpoisoned()
            .as_ref()
            .unwrap()
            .agent
            .clone();
        let (gate, requests) = channel::unbounded();
        catalog
            .state
            .lock_unpoisoned()
            .sessions
            .get_mut(&id)
            .unwrap()
            .tx = gate;
        let replacement = smol::spawn({
            let catalog = catalog.clone();
            async move {
                catalog
                    .replace_plugin_options("test", vec![plugin_option(1, &["a"], "a")])
                    .await
            }
        });
        let Operation::PreparePluginOptions {
            plugin,
            definitions,
            reservation,
            prepared,
            decision,
        } = requests.recv().await.unwrap()
        else {
            unreachable!()
        };
        let (forward, forwarded) = flume::unbounded();
        coordinator
            .tx
            .try_send(Operation::PreparePluginOptions {
                plugin,
                definitions,
                reservation,
                prepared,
                decision: forwarded,
            })
            .unwrap();
        let PluginOptionDecision::Commit(reply) = decision.recv_async().await.unwrap() else {
            unreachable!()
        };
        let (ack, acknowledged) = flume::bounded(1);
        forward.send(PluginOptionDecision::Commit(ack)).unwrap();
        acknowledged.recv_async().await.unwrap().unwrap();
        reply.send(Ok(())).unwrap();
        let PluginOptionDecision::Complete(reply) = decision.recv_async().await.unwrap() else {
            unreachable!()
        };
        assert_eq!(coordinator.read().options().values()["test.choice"], "a");
        assert_eq!(
            catalog.plugin_definitions("test"),
            vec![plugin_option(1, &["a"], "a")]
        );
        let installed = agent.manager().journal().snapshot().state;
        drop(reply);
        assert!(replacement.await.is_ok());
        let (reply, response) = flume::bounded(1);
        forward.send(PluginOptionDecision::Complete(reply)).unwrap();
        response.recv_async().await.unwrap().unwrap();
        assert_eq!(agent.manager().journal().snapshot().state, installed);
        assert_eq!(coordinator.read().options().values()["test.choice"], "a");
        coordinator.close().await.unwrap();
    });
}

#[test]
fn coordinator_directory_owns_mailbox_routing_lifetime() {
    smol::block_on(async {
        let id = MakimaId::generate();
        let coordinator = register(id);
        let mailbox = coordinator.mailbox().unwrap();
        SessionMailbox::notify(id, "live".into(), false).unwrap();
        assert_eq!(mailbox.drain()[0].user_text(), Some("live"));
        assert!(
            matches!(SessionCoordinatorHandle::register(params(id, writer(false))), Err(SessionCoordinatorError::DuplicateSession(duplicate)) if duplicate == id)
        );
        coordinator.close().await.unwrap();
        assert!(SessionMailbox::notify(id, "late".into(), false).is_err());
        assert!(mailbox.drain().is_empty());
        assert!(
            matches!(coordinator.set_option(YOLO_OPTION_ID, ENABLED_VALUE).await, Err(ConfigChangeError::Coordinator(SessionCoordinatorError::StaleSession(stale))) if stale == id)
        );
    });
}

#[test_case(false; "published")]
#[test_case(true; "checkpoint_failure")]
fn model_settings_commit_atomically_with_one_checkpoint(fail: bool) {
    smol::block_on(async {
        let saved = Arc::new(Mutex::new(Vec::new()));
        let installed = Arc::new(Mutex::new(Vec::new()));
        let coordinator = SessionCoordinatorHandle::register(params(
            MakimaId::generate(),
            Arc::new(GuardedWriter {
                fail,
                saved: Arc::clone(&saved),
            }),
        ))
        .unwrap();
        let agent = bind(&coordinator, Arc::clone(&installed));
        let journal = agent.manager().journal();
        let before_journal = journal.snapshot().state;
        let before = coordinator.read().options();
        let result = coordinator
            .set_model(ModelSelectionPatch {
                model: ModelId::parse(NEW).unwrap().into(),
                settings: ModelSettingsPatch {
                    fast: Some(false),
                    thinking: Some(ThinkingConfig::Off),
                },
            })
            .await;
        if fail {
            assert!(result.is_err());
            assert_eq!(coordinator.read().options(), before);
            assert_eq!(
                agent
                    .effective_config()
                    .unwrap()
                    .unwrap()
                    .model
                    .id
                    .to_string(),
                OLD
            );
            assert!(installed.lock_unpoisoned().is_empty());
            assert!(saved.lock_unpoisoned().is_empty());
            assert_eq!(journal.snapshot().state, before_journal);
        } else {
            let options = result.unwrap();
            assert_eq!(coordinator.read().model().unwrap().to_string(), NEW);
            assert_eq!(
                agent
                    .effective_config()
                    .unwrap()
                    .unwrap()
                    .model
                    .id
                    .to_string(),
                NEW
            );
            assert_eq!(installed.lock_unpoisoned().as_slice(), &[NEW]);
            let saved = saved.lock_unpoisoned();
            assert_eq!(saved.len(), 1);
            assert_eq!(saved[0].options, options);
            assert!(saved[0].history.is_none());
            assert_eq!(saved[0].kind, SessionCheckpointKind::Config);
            let candidate = saved[0].journal.as_ref().unwrap();
            let installed = journal.snapshot();
            assert_eq!(candidate.state, installed.state);
            assert_eq!(
                installed.state.iter().len(),
                before_journal.iter().len() + 1
            );
            let StateChange::Config(config) = &installed.state.iter().next_back().unwrap().change
            else {
                panic!("expected configuration record");
            };
            assert_eq!(config.model, ModelId::parse(NEW).unwrap());
            assert_eq!(config.cwd, "/project");
            assert_eq!(config.options, options.config_values());
        }
        coordinator.close().await.unwrap();
    });
}

#[test_case(false; "unbound_checkpoint_writer")]
#[test_case(true; "bound_actor")]
fn persisted_history_saves_a_history_checkpoint(bound_actor: bool) {
    smol::block_on(async {
        let saved = Arc::new(Mutex::new(Vec::new()));
        let coordinator = SessionCoordinatorHandle::register(params(
            MakimaId::generate(),
            Arc::new(GuardedWriter {
                fail: false,
                saved: Arc::clone(&saved),
            }),
        ))
        .unwrap();
        if bound_actor {
            bind(&coordinator, Arc::default());
        }
        let mut history = HistorySnapshot::new(vec![Message::user("terminal".into())]);
        history.compacted = true;
        coordinator.persist_history(history.clone()).await.unwrap();
        {
            let saved = saved.lock_unpoisoned();
            assert_eq!(saved[0].kind, SessionCheckpointKind::History);
            let saved_history = saved[0].history.as_ref().unwrap();
            assert_eq!(saved_history.epoch, history.epoch);
            assert!(saved_history.compacted);
            assert!(saved[0].history_revision.is_some());
        }
        coordinator.close().await.unwrap();
    });
}

#[test_case(false; "revoked_before_claim")]
#[test_case(true; "revoked_after_claim")]
fn model_checkpoint_observes_authorized_publication_claim(claimed: bool) {
    smol::block_on(async {
        let saved = Arc::new(Mutex::new(Vec::new()));
        let installed = Arc::new(Mutex::new(Vec::new()));
        let (reached_tx, reached_rx) = flume::bounded(1);
        let (release_tx, release_rx) = flume::bounded(1);
        let coordinator = SessionCoordinatorHandle::register(params(
            MakimaId::generate(),
            Arc::new(GatedWriter {
                writer: GuardedWriter {
                    fail: false,
                    saved: Arc::clone(&saved),
                },
                gate: Arc::new(Mutex::new(Some(PublicationGate {
                    claimed,
                    reached: reached_tx,
                    release: release_rx,
                }))),
            }),
        ))
        .unwrap();
        let agent = bind(&coordinator, Arc::clone(&installed));
        let before = coordinator.read().options();
        let authority = Arc::new(Mutex::new(true));
        let captured_authority = Arc::clone(&authority);
        let claim: CheckpointClaim = Arc::new(move |publication| {
            let live = captured_authority.lock_unpoisoned();
            if !*live {
                publication.cancel();
                return Err(Arc::from(FAILED));
            }
            if publication.try_publish() {
                Ok(())
            } else {
                Err(Arc::from(FAILED))
            }
        });
        let operation = smol::spawn({
            let coordinator = coordinator.clone();
            async move {
                coordinator
                    .set_model_with_claim(
                        ModelSelectionPatch::from(ModelId::parse(NEW).unwrap()),
                        CheckpointPublication::default(),
                        claim,
                    )
                    .await
            }
        });
        reached_rx.recv_async().await.unwrap();
        assert_eq!(
            agent
                .effective_config()
                .unwrap()
                .unwrap()
                .model
                .id
                .to_string(),
            OLD
        );
        assert_eq!(
            agent
                .manager()
                .journal()
                .snapshot()
                .state
                .iter()
                .any(|record| {
                    matches!(&record.change, StateChange::Config(config) if config.model == ModelId::parse(NEW).unwrap())
                }),
            claimed
        );
        *authority.lock_unpoisoned() = false;
        release_tx.send_async(()).await.unwrap();
        assert_eq!(operation.await.is_ok(), claimed);
        assert_eq!(
            agent
                .effective_config()
                .unwrap()
                .unwrap()
                .model
                .id
                .to_string(),
            if claimed { NEW } else { OLD }
        );
        assert_eq!(
            coordinator.read().model().unwrap().to_string(),
            if claimed { NEW } else { OLD }
        );
        if claimed {
            let options = coordinator.read().options();
            assert!(options.version > before.version);
            let saved = saved.lock_unpoisoned();
            assert_eq!(saved.len(), 1);
            assert_eq!(saved[0].options, options);
            assert_eq!(
                saved[0]
                    .config
                    .as_ref()
                    .unwrap()
                    .config
                    .model
                    .id
                    .to_string(),
                NEW
            );
            assert_eq!(installed.lock_unpoisoned().as_slice(), &[NEW]);
        } else {
            assert_eq!(coordinator.read().options(), before);
            assert!(saved.lock_unpoisoned().is_empty());
            assert!(installed.lock_unpoisoned().is_empty());
        }
        drop(coordinator.read.options.try_reserve(None).unwrap());
        coordinator.close().await.unwrap();
    });
}

#[test]
fn option_set_waits_for_the_lease_instead_of_failing_busy() {
    smol::block_on(async {
        let saved = Arc::new(Mutex::new(Vec::new()));
        let coordinator = SessionCoordinatorHandle::register(params(
            MakimaId::generate(),
            Arc::new(GuardedWriter {
                fail: false,
                saved: Arc::clone(&saved),
            }),
        ))
        .unwrap();
        let _agent = bind(&coordinator, Arc::new(Mutex::new(Vec::new())));
        let lease = coordinator.reserve_options().unwrap();
        let mut set = std::pin::pin!(coordinator.set_option(YOLO_OPTION_ID, ENABLED_VALUE));
        assert!(futures_lite::future::poll_once(&mut set).await.is_none());
        drop(lease);
        set.await.unwrap();
        assert!(coordinator.read().options().options.iter().any(|option| {
            option.definition.id.as_ref() == YOLO_OPTION_ID
                && option.current_value.as_ref() == ENABLED_VALUE
        }));
        coordinator.close().await.unwrap();
    });
}

#[test]
fn revoked_model_preparation_does_not_install_or_checkpoint() {
    smol::block_on(async {
        let saved = Arc::new(Mutex::new(Vec::new()));
        let installed = Arc::new(Mutex::new(Vec::new()));
        let coordinator = SessionCoordinatorHandle::register(params(
            MakimaId::generate(),
            Arc::new(GuardedWriter {
                fail: false,
                saved: Arc::clone(&saved),
            }),
        ))
        .unwrap();
        let agent = bind(&coordinator, Arc::clone(&installed));
        let publication = CheckpointPublication::default();
        let (started_tx, started_rx) = flume::bounded(1);
        let (release_tx, release_rx) = flume::bounded(1);
        coordinator
            .read
            .binding
            .lock_unpoisoned()
            .as_mut()
            .unwrap()
            .prepare_model = Arc::new(move |spec| {
            let started_tx = started_tx.clone();
            let release_rx = release_rx.clone();
            Box::pin(async move {
                started_tx.send_async(()).await.unwrap();
                release_rx.recv_async().await.unwrap();
                Ok(PreparedProvider {
                    provider: Arc::new(NullProvider),
                    model: test_model(&spec.to_string()),
                })
            })
        });
        let before = coordinator.read().options();
        let operation = smol::spawn({
            let coordinator = coordinator.clone();
            let publication = publication.clone();
            async move {
                coordinator
                    .set_model_with_claim(
                        ModelSelectionPatch::from(ModelId::parse(NEW).unwrap()),
                        publication,
                        publication_claim(),
                    )
                    .await
            }
        });
        started_rx.recv_async().await.unwrap();
        assert!(
            futures_lite::future::poll_once(coordinator.set_option(YOLO_OPTION_ID, ENABLED_VALUE))
                .await
                .is_none()
        );
        publication.cancel();
        release_tx.send_async(()).await.unwrap();
        assert!(operation.await.is_err());
        assert_eq!(coordinator.read().options(), before);
        assert_eq!(
            agent
                .effective_config()
                .unwrap()
                .unwrap()
                .model
                .id
                .to_string(),
            OLD
        );
        assert!(saved.lock_unpoisoned().is_empty());
        assert!(installed.lock_unpoisoned().is_empty());
        coordinator
            .set_option(YOLO_OPTION_ID, ENABLED_VALUE)
            .await
            .unwrap();
        coordinator.close().await.unwrap();
    });
}

#[test_case(false, false; "reload_commits")]
#[test_case(true, false; "reload_checkpoint_fails")]
#[test_case(false, true; "reload_cancelled_before_claim")]
fn context_reload_installs_at_authorized_admission(fail: bool, cancel: bool) {
    smol::block_on(async {
        let saved = Arc::new(Mutex::new(Vec::new()));
        let (reached, waiting) = flume::bounded(1);
        let (release, proceed) = flume::bounded(1);
        let coordinator = SessionCoordinatorHandle::register(params(
            MakimaId::generate(),
            Arc::new(GatedWriter {
                writer: GuardedWriter {
                    fail,
                    saved: Arc::clone(&saved),
                },
                gate: Arc::new(Mutex::new(Some(PublicationGate {
                    claimed: false,
                    reached,
                    release: proceed,
                }))),
            }),
        ))
        .unwrap();
        let directory = tempfile::tempdir().unwrap();
        smol::fs::write(directory.path().join("AGENTS.md"), RELOAD_INSTRUCTIONS)
            .await
            .unwrap();
        let mut config = (*projection_config(false)).clone();
        config.context = AgentContextSnapshot::new(directory.path().to_path_buf());
        let setup = TurnSetup {
            registry: Arc::new(ToolRegistry::new()),
            local_tools: LocalTools::default(),
            mcp: None,
            slots: PromptSlotSource::default(),
            modes: Arc::new(ModeRegistry::builtin()),
            instructions: true,
        };
        let manager = AgentManagerHandle::new(AgentLimits::default()).unwrap();
        let agent = manager
            .create_root(Vec::new(), None, Box::new(ContextBackend(setup)))
            .await
            .unwrap();
        let actor = agent.actor().unwrap();
        actor.initialize_config(config).unwrap();
        bind_test_permissions(&coordinator, &agent);
        coordinator
            .bind_actor(
                agent.clone(),
                Arc::new(|_| Box::pin(async { unreachable!() })),
                Arc::new(|_| {}),
            )
            .unwrap();
        let journal = manager.journal();
        let access = journal.state_access(agent.id(), None);
        let before = journal.snapshot();
        let options = coordinator.read().options();
        let generation = actor.config_snapshot().unwrap().generation;
        let reload = smol::spawn({
            let coordinator = coordinator.clone();
            async move { coordinator.reload_context().await }
        });
        waiting.recv_async().await.unwrap();
        assert_eq!(journal.snapshot().state, before.state);
        assert!(root_context(&access).unwrap().is_none());
        if cancel {
            reload.cancel().await;
            release.send_async(()).await.unwrap();
            let barrier = actor.reserve_prepared_operation(None).unwrap();
            barrier.wait_predecessor().await.unwrap();
        } else {
            release.send_async(()).await.unwrap();
            let result = reload.await;
            assert_eq!(result.is_err(), fail);
        }
        assert_eq!(actor.config_snapshot().unwrap().generation, generation);
        if cancel {
            assert_eq!(journal.snapshot().state, before.state);
            assert_eq!(coordinator.read().options(), options);
            assert!(root_context(&access).unwrap().is_none());
            assert!(saved.lock_unpoisoned().is_empty());
        } else if fail {
            assert!(root_context(&access).unwrap().is_some());
            assert!(journal.snapshot().revision > before.revision);
            assert!(saved.lock_unpoisoned().is_empty());
        } else {
            assert!(root_context(&access).unwrap().is_some());
            let saved = saved.lock_unpoisoned();
            assert_eq!(saved.len(), 1);
            assert!(
                saved[0]
                    .journal
                    .as_ref()
                    .unwrap()
                    .state
                    .iter()
                    .any(|record| { matches!(&record.change, StateChange::Context { .. }) })
            );
        }
        coordinator.close().await.unwrap();
    });
}

struct ContextReloadFixture {
    coordinator: SessionCoordinatorHandle,
    agent: AgentRef,
    directory: tempfile::TempDir,
    saved: Arc<Mutex<Vec<Arc<SessionCheckpoint>>>>,
}

impl ContextReloadFixture {
    const INSTRUCTIONS_FILE: &str = "AGENTS.md";

    async fn new() -> Self {
        let saved = Arc::new(Mutex::new(Vec::new()));
        let coordinator = SessionCoordinatorHandle::register(params(
            MakimaId::generate(),
            Arc::new(GuardedWriter {
                fail: false,
                saved: Arc::clone(&saved),
            }),
        ))
        .unwrap();
        let directory = tempfile::tempdir().unwrap();
        smol::fs::write(
            directory
                .path()
                .join(ContextReloadFixture::INSTRUCTIONS_FILE),
            RELOAD_INSTRUCTIONS,
        )
        .await
        .unwrap();
        let mut config = (*projection_config(false)).clone();
        config.context = AgentContextSnapshot::new(directory.path().to_path_buf());
        let setup = TurnSetup {
            registry: Arc::new(ToolRegistry::new()),
            local_tools: LocalTools::default(),
            mcp: None,
            slots: PromptSlotSource::default(),
            modes: Arc::new(ModeRegistry::builtin()),
            instructions: true,
        };
        let manager = AgentManagerHandle::new(AgentLimits::default()).unwrap();
        let agent = manager
            .create_root(Vec::new(), None, Box::new(ContextBackend(setup)))
            .await
            .unwrap();
        agent.actor().unwrap().initialize_config(config).unwrap();
        bind_test_permissions(&coordinator, &agent);
        coordinator
            .bind_actor(
                agent.clone(),
                Arc::new(|_| Box::pin(async { unreachable!() })),
                Arc::new(|_| {}),
            )
            .unwrap();
        Self {
            coordinator,
            agent,
            directory,
            saved,
        }
    }
}

#[test_case(false; "supplied_publication_cancelled")]
#[test_case(true; "unpolled_ticket_dropped")]
fn context_reload_ticket_retirement_has_no_side_effects(drop_ticket: bool) {
    smol::block_on(async {
        let fixture = ContextReloadFixture::new().await;
        let actor = fixture.agent.actor().unwrap();
        let journal = fixture.agent.manager().journal();
        let before = journal.snapshot();
        let options = fixture.coordinator.read().options();
        let generation = actor.config_snapshot().unwrap().generation;
        let access = journal.state_access(fixture.agent.id(), None);
        let publication = CheckpointPublication::default();
        let ticket = fixture
            .coordinator
            .reserve_context_reload_for_actor(
                actor.clone(),
                || Ok(()),
                publication.clone(),
                publication_claim(),
            )
            .unwrap();
        if drop_ticket {
            drop(ticket);
        } else {
            assert!(publication.cancel());
            assert!(ticket.commit().await.is_err());
        }
        assert!(publication.is_cancelled());
        assert_eq!(journal.snapshot().state, before.state);
        assert_eq!(fixture.coordinator.read().options(), options);
        assert_eq!(actor.config_snapshot().unwrap().generation, generation);
        assert!(root_context(&access).unwrap().is_none());
        assert!(fixture.saved.lock_unpoisoned().is_empty());
        let barrier = actor.reserve_prepared_operation(None).unwrap();
        barrier.wait_predecessor().await.unwrap();
        drop(barrier);
        actor.shutdown();
        fixture.coordinator.close().await.unwrap();
    });
}

#[test]
fn context_reload_ticket_revalidates_after_busy_option_lease() {
    smol::block_on(async {
        let fixture = ContextReloadFixture::new().await;
        let actor = fixture.agent.actor().unwrap();
        let journal = fixture.agent.manager().journal();
        let before = journal.snapshot();
        let held = fixture.coordinator.reserve_options().unwrap();
        let valid = Arc::new(AtomicBool::new(true));
        let (checked, checks) = flume::unbounded();
        let publication = CheckpointPublication::default();
        let ticket = fixture
            .coordinator
            .reserve_context_reload_for_actor(
                actor.clone(),
                {
                    let valid = Arc::clone(&valid);
                    move || {
                        let admitted = valid.load(Ordering::SeqCst);
                        checked.send(()).unwrap();
                        if admitted {
                            Ok(())
                        } else {
                            Err(ActorError::PolicyCancelled.into())
                        }
                    }
                },
                publication.clone(),
                publication_claim(),
            )
            .unwrap();
        while checks.try_recv().is_ok() {}
        let commit = smol::spawn(async move { ticket.commit().await });
        checks.recv_async().await.unwrap();
        checks.recv_async().await.unwrap();
        valid.store(false, Ordering::SeqCst);
        drop(held);
        actor.inner.policy_changed.notify(usize::MAX);
        assert!(commit.await.is_err());
        assert!(publication.is_cancelled());
        assert_eq!(journal.snapshot().state, before.state);
        assert!(fixture.saved.lock_unpoisoned().is_empty());
        actor.shutdown();
        fixture.coordinator.close().await.unwrap();
    });
}

#[test]
fn context_reload_ticket_uses_supplied_publication_claim() {
    smol::block_on(async {
        let fixture = ContextReloadFixture::new().await;
        let actor = fixture.agent.actor().unwrap();
        let publication = CheckpointPublication::default();
        let claimed = Arc::new(AtomicBool::new(false));
        let claim: CheckpointClaim = {
            let expected = publication.clone();
            let claimed = Arc::clone(&claimed);
            Arc::new(move |received| {
                assert!(!claimed.swap(true, Ordering::SeqCst));
                assert!(received.same_request(&expected));
                if !received.try_publish() {
                    return Err(Arc::from(CheckpointFailure::Cancelled));
                }
                Ok(())
            })
        };
        fixture
            .coordinator
            .reserve_context_reload_for_actor(actor.clone(), || Ok(()), publication.clone(), claim)
            .unwrap()
            .commit()
            .await
            .unwrap();
        assert!(claimed.load(Ordering::SeqCst));
        assert!(!publication.is_cancelled());
        assert!(!publication.cancel());
        assert_eq!(fixture.saved.lock_unpoisoned().len(), 1);
        let access = fixture
            .agent
            .manager()
            .journal()
            .state_access(fixture.agent.id(), None);
        assert!(root_context(&access).unwrap().is_some());
        actor.shutdown();
        fixture.coordinator.close().await.unwrap();
    });
}

#[test_case(false; "uninitialized_other_root")]
#[test_case(true; "recorded_other_root")]
fn ensure_root_context_rejects_other_actor_before_read_or_initialization(recorded: bool) {
    smol::block_on(async {
        let fixture = ContextReloadFixture::new().await;
        let other = ContextReloadFixture::new().await;
        if recorded {
            fixture
                .coordinator
                .ensure_root_context_for_actor(&fixture.agent.actor().unwrap())
                .await
                .unwrap();
        }
        let journal = fixture.agent.manager().journal();
        let other_journal = other.agent.manager().journal();
        let before = journal.snapshot();
        let other_before = other_journal.snapshot();
        let checkpoints = fixture.saved.lock_unpoisoned().len();
        let result = fixture
            .coordinator
            .ensure_root_context_for_actor(&other.agent.actor().unwrap())
            .await;
        assert!(matches!(
            result,
            Err(ConfigChangeError::Actor(ActorError::PolicyCancelled))
        ));
        assert_eq!(journal.snapshot().state, before.state);
        assert_eq!(other_journal.snapshot().state, other_before.state);
        assert_eq!(fixture.saved.lock_unpoisoned().len(), checkpoints);
        assert!(other.saved.lock_unpoisoned().is_empty());
        fixture.agent.actor().unwrap().shutdown();
        other.agent.actor().unwrap().shutdown();
        fixture.coordinator.close().await.unwrap();
        other.coordinator.close().await.unwrap();
    });
}

#[test]
fn context_reload_ticket_rejects_mismatched_actor() {
    smol::block_on(async {
        let fixture = ContextReloadFixture::new().await;
        let other = ContextReloadFixture::new().await;
        let journal = fixture.agent.manager().journal();
        let other_journal = other.agent.manager().journal();
        let before = journal.snapshot();
        let other_before = other_journal.snapshot();
        let publication = CheckpointPublication::default();
        let result = fixture.coordinator.reserve_context_reload_for_actor(
            other.agent.actor().unwrap(),
            || Ok(()),
            publication.clone(),
            publication_claim(),
        );
        assert!(result.is_err());
        assert!(publication.is_cancelled());
        assert_eq!(journal.snapshot().state, before.state);
        assert_eq!(other_journal.snapshot().state, other_before.state);
        assert!(fixture.saved.lock_unpoisoned().is_empty());
        assert!(other.saved.lock_unpoisoned().is_empty());
        fixture.agent.actor().unwrap().shutdown();
        other.agent.actor().unwrap().shutdown();
        fixture.coordinator.close().await.unwrap();
        other.coordinator.close().await.unwrap();
    });
}

#[test]
fn ensure_root_context_initializes_before_first_turn_and_reuses_recorded_context() {
    use crate::actor::ActorStatus;

    const CHANGED_INSTRUCTIONS: &str = "Do not adopt these instructions during startup reuse.";
    smol::block_on(async {
        let fixture = ContextReloadFixture::new().await;
        let actor = fixture.agent.actor().unwrap();
        let journal = fixture.agent.manager().journal();
        let access = journal.state_access(fixture.agent.id(), None);
        let generation = actor.config_snapshot().unwrap().generation;
        assert!(root_context(&access).unwrap().is_none());
        assert!(actor.latest_ticket().is_none());
        let initialized = fixture
            .coordinator
            .ensure_root_context_for_actor(&actor)
            .await
            .unwrap();
        assert!(initialized.instructions.text.contains(RELOAD_INSTRUCTIONS));
        assert_eq!(
            root_context(&access).unwrap().unwrap().instructions.text,
            initialized.instructions.text
        );
        let recorded = journal.snapshot();
        {
            let saved = fixture.saved.lock_unpoisoned();
            assert_eq!(saved.len(), 1);
            assert_eq!(saved[0].journal.as_ref().unwrap().state, recorded.state);
        }
        smol::fs::write(
            fixture
                .directory
                .path()
                .join(ContextReloadFixture::INSTRUCTIONS_FILE),
            CHANGED_INSTRUCTIONS,
        )
        .await
        .unwrap();
        let reused = fixture
            .coordinator
            .ensure_root_context_for_actor(&actor)
            .await
            .unwrap();
        assert_eq!(reused.instructions.text, initialized.instructions.text);
        assert!(!reused.instructions.text.contains(CHANGED_INSTRUCTIONS));
        assert_eq!(journal.snapshot().state, recorded.state);
        assert_eq!(journal.snapshot().revision, recorded.revision);
        assert_eq!(fixture.saved.lock_unpoisoned().len(), 1);
        let snapshot = actor.snapshot();
        assert_eq!(snapshot.status, ActorStatus::Idle);
        assert!(snapshot.active_turn.is_none());
        assert_eq!(snapshot.queued, 0);
        assert!(actor.latest_ticket().is_none());
        assert_eq!(actor.config_snapshot().unwrap().generation, generation);
        actor.shutdown();
        fixture.coordinator.close().await.unwrap();
    });
}

#[test]
fn concurrent_missing_root_context_ensures_share_first_initialization() {
    const LOCAL_INSTRUCTIONS_FILE: &str = "AGENTS.local.md";
    const LOCAL_INSTRUCTIONS: &str = "Do not collect this source in the queued startup ensure.";
    smol::block_on(async {
        let fixture = ContextReloadFixture::new().await;
        let actor = fixture.agent.actor().unwrap();
        let journal = fixture.agent.manager().journal();
        let access = journal.state_access(fixture.agent.id(), None);
        let (reached, waiting) = flume::bounded(1);
        let (release, proceed) = flume::bounded(1);
        fixture
            .coordinator
            .rebind_checkpoint_writer(Arc::new(GatedWriter {
                writer: GuardedWriter {
                    fail: false,
                    saved: Arc::clone(&fixture.saved),
                },
                gate: Arc::new(Mutex::new(Some(PublicationGate {
                    claimed: false,
                    reached,
                    release: proceed,
                }))),
            }))
            .unwrap();
        let first = smol::spawn({
            let coordinator = fixture.coordinator.clone();
            let actor = actor.clone();
            async move { coordinator.ensure_root_context_for_actor(&actor).await }
        });
        waiting.recv_async().await.unwrap();
        assert!(root_context(&access).unwrap().is_none());
        let mut second = Box::pin(fixture.coordinator.ensure_root_context_for_actor(&actor));
        assert!(
            futures_lite::future::poll_once(second.as_mut())
                .await
                .is_none()
        );
        assert!(!actor.inner.config_waiters.lock_unpoisoned().is_empty());
        smol::fs::write(
            fixture.directory.path().join(LOCAL_INSTRUCTIONS_FILE),
            LOCAL_INSTRUCTIONS,
        )
        .await
        .unwrap();
        release.send_async(()).await.unwrap();
        let initialized = first.await.unwrap();
        let recorded = journal.snapshot();
        let reused = second.await.unwrap();
        assert!(initialized.instructions.text.contains(RELOAD_INSTRUCTIONS));
        assert_eq!(reused.instructions.text, initialized.instructions.text);
        assert!(!reused.instructions.text.contains(LOCAL_INSTRUCTIONS));
        assert!(!reused.instructions.sources.iter().any(|source| {
            source
                .path
                .file_name()
                .is_some_and(|name| name == LOCAL_INSTRUCTIONS_FILE)
        }));
        assert_eq!(journal.snapshot().state, recorded.state);
        assert_eq!(journal.snapshot().revision, recorded.revision);
        assert_eq!(fixture.saved.lock_unpoisoned().len(), 1);
        assert!(actor.latest_ticket().is_none());
        assert!(actor.inner.config_waiters.lock_unpoisoned().is_empty());
        actor.shutdown();
        fixture.coordinator.close().await.unwrap();
    });
}

#[test]
fn ensure_root_context_checkpoint_failure_retains_admitted_initialization() {
    use crate::actor::ActorStatus;

    smol::block_on(async {
        let fixture = ContextReloadFixture::new().await;
        let actor = fixture.agent.actor().unwrap();
        let journal = fixture.agent.manager().journal();
        let access = journal.state_access(fixture.agent.id(), None);
        let before = journal.snapshot();
        let options = fixture.coordinator.read().options();
        let generation = actor.config_snapshot().unwrap().generation;
        let (reached, waiting) = flume::bounded(1);
        let (release, proceed) = flume::bounded(1);
        fixture
            .coordinator
            .rebind_checkpoint_writer(Arc::new(GatedWriter {
                writer: GuardedWriter {
                    fail: true,
                    saved: Arc::clone(&fixture.saved),
                },
                gate: Arc::new(Mutex::new(Some(PublicationGate {
                    claimed: false,
                    reached,
                    release: proceed,
                }))),
            }))
            .unwrap();
        let ensure = smol::spawn({
            let coordinator = fixture.coordinator.clone();
            let actor = actor.clone();
            async move { coordinator.ensure_root_context_for_actor(&actor).await }
        });
        waiting.recv_async().await.unwrap();
        assert!(root_context(&access).unwrap().is_none());
        assert_eq!(journal.snapshot().state, before.state);
        assert!(fixture.saved.lock_unpoisoned().is_empty());
        assert_eq!(actor.snapshot().status, ActorStatus::Idle);
        assert!(actor.latest_ticket().is_none());
        release.send_async(()).await.unwrap();
        assert!(ensure.await.is_err());
        assert!(root_context(&access).unwrap().is_some());
        assert!(journal.snapshot().revision > before.revision);
        assert_eq!(fixture.coordinator.read().options(), options);
        assert!(fixture.saved.lock_unpoisoned().is_empty());
        assert_eq!(actor.snapshot().status, ActorStatus::Idle);
        assert!(actor.latest_ticket().is_none());
        assert_eq!(actor.config_snapshot().unwrap().generation, generation);
        fixture
            .coordinator
            .rebind_checkpoint_writer(Arc::new(GuardedWriter {
                fail: false,
                saved: Arc::clone(&fixture.saved),
            }))
            .unwrap();
        let initialized = fixture
            .coordinator
            .ensure_root_context_for_actor(&actor)
            .await
            .unwrap();
        assert!(initialized.instructions.text.contains(RELOAD_INSTRUCTIONS));
        assert!(root_context(&access).unwrap().is_some());
        assert!(fixture.saved.lock_unpoisoned().is_empty());
        assert!(actor.latest_ticket().is_none());
        actor.shutdown();
        fixture.coordinator.close().await.unwrap();
    });
}

#[test_case(false; "directory_published")]
#[test_case(true; "directory_checkpoint_failed")]
fn directory_checkpoint_failure_preserves_runtime(fail: bool) {
    smol::block_on(async {
        let saved = Arc::new(Mutex::new(Vec::new()));
        let installed = Arc::new(Mutex::new(Vec::new()));
        let coordinator = SessionCoordinatorHandle::register(params(
            MakimaId::generate(),
            Arc::new(GuardedWriter {
                fail,
                saved: Arc::clone(&saved),
            }),
        ))
        .unwrap();
        let agent = bind(&coordinator, Arc::clone(&installed));
        let directory = tempfile::tempdir().unwrap();
        let canonical = smol::fs::canonicalize(directory.path()).await.unwrap();
        let before = coordinator.read().cwd().unwrap();
        let before_options = coordinator.read().options();
        let result = coordinator
            .change_directory(directory.path().to_path_buf())
            .await;
        if fail {
            assert!(result.is_err());
            assert_eq!(coordinator.read().cwd().unwrap(), before);
            assert_eq!(
                agent.effective_config().unwrap().unwrap().context.cwd(),
                before
            );
            assert_eq!(coordinator.read().options(), before_options);
            assert!(installed.lock_unpoisoned().is_empty());
            assert!(saved.lock_unpoisoned().is_empty());
        } else {
            assert_eq!(result.unwrap(), canonical);
            assert_eq!(coordinator.read().cwd().unwrap(), canonical);
            assert_eq!(
                agent.effective_config().unwrap().unwrap().context.cwd(),
                canonical
            );
            assert_eq!(
                saved.lock_unpoisoned()[0]
                    .config
                    .as_ref()
                    .unwrap()
                    .config
                    .context
                    .cwd(),
                canonical
            );
            assert_eq!(installed.lock_unpoisoned().len(), 1);
            coordinator
                .change_directory(PathBuf::from("."))
                .await
                .unwrap();
            assert_eq!(coordinator.read().cwd().unwrap(), canonical);
        }
        coordinator.close().await.unwrap();
    });
}

#[test_case(false; "committed")]
#[test_case(true; "save_failed")]
fn fast_toggle_cancels_pending_wish_at_the_durable_commit_boundary(fail: bool) {
    smol::block_on(futures_lite::future::or(
        async {
            const MODEL: &str = "provider/pending";
            let saved = Arc::new(Mutex::new(Vec::new()));
            let (reached, waiting) = flume::bounded(1);
            let (release, proceed) = flume::bounded(1);
            let coordinator = SessionCoordinatorHandle::register(params(
                MakimaId::generate(),
                Arc::new(GatedWriter {
                    writer: GuardedWriter {
                        fail,
                        saved: Arc::clone(&saved),
                    },
                    gate: Arc::new(Mutex::new(Some(PublicationGate {
                        claimed: true,
                        reached,
                        release: proceed,
                    }))),
                }),
            ))
            .unwrap();
            let mut config = (*projection_config(false)).clone();
            config.settings.model = Model::from_id(ModelId::parse(MODEL).unwrap());
            config.settings.model.fast_support = Some(FastSupport::Pending);
            let agent = bind_config(&coordinator, config, Arc::default());
            let journal = agent.manager().journal();
            let mut options = coordinator.read().options().config_values();
            options.pending_fast_model = Some(ModelId::parse(MODEL).unwrap());
            journal
                .record_config(
                    agent.id(),
                    0,
                    stored_agent_config(
                        &agent.effective_config().unwrap().unwrap(),
                        options.clone(),
                    )
                    .unwrap(),
                    Some(options),
                )
                .unwrap();
            let before = journal.snapshot().state;
            let toggle = smol::spawn({
                let coordinator = coordinator.clone();
                async move { coordinator.toggle_boolean_option(FAST_OPTION_ID).await }
            });
            waiting.recv_async().await.unwrap();
            assert!(!agent.effective_config().unwrap().unwrap().fast);
            assert_eq!(coordinator.read().options().pending_fast_model(), None);
            assert!(journal.snapshot().revision > 0);
            release.send_async(()).await.unwrap();
            let result = toggle.await;
            if fail {
                assert!(result.is_err());
                assert_eq!(coordinator.read().options().pending_fast_model(), None);
                assert_eq!(
                    journal.snapshot().state.iter().len(),
                    before.iter().len() + 1
                );
                assert!(!agent.effective_config().unwrap().unwrap().fast);
                assert!(saved.lock_unpoisoned().is_empty());
            } else {
                let (enabled, snapshot) = result.unwrap();
                assert!(!enabled);
                assert!(snapshot.pending_fast_model().is_none());
                assert!(!agent.effective_config().unwrap().unwrap().fast);
                let after = journal.snapshot();
                assert_eq!(after.state.iter().len(), before.iter().len() + 1);
                let StateChange::Config(config) = &after.state.iter().next_back().unwrap().change
                else {
                    panic!("expected configuration record")
                };
                assert!(!config.fast);
                assert!(config.options.pending_fast_model.is_none());
                assert!(
                    saved.lock_unpoisoned()[0]
                        .options
                        .pending_fast_model()
                        .is_none()
                );
            }
            coordinator.close().await.unwrap();
        },
        async {
            smol::Timer::after(HANG_GUARD).await;
            panic!("{FAST_TOGGLE_TIMEOUT}");
        },
    ));
}

#[test_case(false; "saved")]
#[test_case(true; "save_failed")]
fn explicit_fast_off_consumes_pending_intent_only_after_successful_publication(fail: bool) {
    smol::block_on(async {
        const MODEL: &str = "provider/pending";
        let saved = Arc::new(Mutex::new(Vec::new()));
        let mut parameters = params(
            MakimaId::generate(),
            Arc::new(GuardedWriter {
                fail,
                saved: Arc::clone(&saved),
            }),
        );
        parameters.persisted_options.pending_fast_model = Some(ModelId::parse(MODEL).unwrap());
        let coordinator = SessionCoordinatorHandle::register(parameters).unwrap();
        let mut config = (*projection_config(false)).clone();
        config.settings.model = Model::from_id(ModelId::parse(MODEL).unwrap());
        config.settings.model.fast_support = Some(FastSupport::Pending);
        let agent = bind_config(&coordinator, config, Arc::default());
        let journal = agent.manager().journal();
        let options = coordinator.read.options.snapshot().config_values();
        let initial =
            stored_agent_config(&agent.effective_config().unwrap().unwrap(), options.clone())
                .unwrap();
        journal
            .record_config(agent.id(), 0, initial, Some(options))
            .unwrap();
        let before = journal.snapshot();
        let result = coordinator.set_option(FAST_OPTION_ID, DISABLED_VALUE).await;
        if fail {
            assert!(result.is_err());
            assert_eq!(
                coordinator.read().options().pending_fast_model(),
                Some(&ModelId::parse(MODEL).unwrap())
            );
            assert_eq!(journal.snapshot().state, before.state);
            assert!(saved.lock_unpoisoned().is_empty());
        } else {
            assert!(result.unwrap().pending_fast_model().is_none());
            let snapshot = journal.snapshot();
            let StateChange::Config(config) = &snapshot.state.iter().next_back().unwrap().change
            else {
                panic!("expected configuration record")
            };
            assert!(!config.fast);
            assert!(config.options.pending_fast_model.is_none());
            assert_eq!(snapshot.state.iter().len(), before.state.iter().len() + 1);
            assert!(
                saved.lock_unpoisoned()[0]
                    .options
                    .pending_fast_model()
                    .is_none()
            );
        }
        coordinator.close().await.unwrap();
    });
}

#[test_case(false, false; "set_dropped_before_claim")]
#[test_case(true, false; "set_dropped_after_claim")]
#[test_case(false, true; "toggle_dropped_before_claim")]
#[test_case(true, true; "toggle_dropped_after_claim")]
fn dropped_option_waiter_observes_publication_claim(claimed: bool, toggle: bool) {
    smol::block_on(async {
        let saved = Arc::new(Mutex::new(Vec::new()));
        let (reached, waiting) = flume::bounded(1);
        let (release, proceed) = flume::bounded(1);
        let coordinator = SessionCoordinatorHandle::register(params(
            MakimaId::generate(),
            Arc::new(GatedWriter {
                writer: GuardedWriter {
                    fail: false,
                    saved: Arc::clone(&saved),
                },
                gate: Arc::new(Mutex::new(Some(PublicationGate {
                    claimed,
                    reached,
                    release: proceed,
                }))),
            }),
        ))
        .unwrap();
        let agent = bind(&coordinator, Arc::default());
        let actor = agent.actor().unwrap();
        let permissions = coordinator.permissions().unwrap();
        let before = coordinator.read().options();
        let journal = agent.manager().journal();
        let previous = journal.snapshot();
        let pending = actor.reserve_prepared_operation(None).unwrap();
        let mut operation = Box::pin(async {
            if toggle {
                coordinator
                    .toggle_yolo_for_actor_with_claim(
                        actor.clone(),
                        || Ok(()),
                        CheckpointPublication::default(),
                        publication_claim(),
                    )
                    .await
                    .map(|(_, options)| options)
            } else {
                coordinator.set_option(YOLO_OPTION_ID, ENABLED_VALUE).await
            }
        });
        assert!(
            futures_lite::future::poll_once(operation.as_mut())
                .await
                .is_none()
        );
        waiting.recv_async().await.unwrap();
        assert_eq!(permissions.is_yolo(), claimed);
        assert_eq!(
            coordinator.read().options().enabled(YOLO_OPTION_ID),
            claimed
        );
        if !claimed {
            assert_eq!(coordinator.read().options().version, before.version);
        }
        drop(operation);
        release.send_async(()).await.unwrap();
        coordinator.barrier().await;
        assert!(Arc::ptr_eq(
            &permissions,
            &coordinator.permissions().unwrap()
        ));
        assert_eq!(permissions.is_yolo(), claimed);
        assert_eq!(
            coordinator.read().options().enabled(YOLO_OPTION_ID),
            claimed
        );
        assert_eq!(saved.lock_unpoisoned().len(), usize::from(claimed));
        if claimed {
            assert!(journal.snapshot().state.iter().any(|record| matches!(
                record.change,
                StateChange::Rules {
                    yolo: Some(true),
                    ..
                }
            )));
            assert!(coordinator.read().options().version > before.version);
        } else {
            assert_eq!(journal.snapshot().state, previous.state);
            assert_eq!(coordinator.read().options().version, before.version);
        }
        pending
            .commit_when_ready(Some(ConfigChange::ToggleWorkflow))
            .await
            .unwrap();
        assert!(actor.effective_config().unwrap().workflow);
        coordinator.close().await.unwrap();
        agent.close_subtree().unwrap();
    });
}

#[test_case(false, false; "lease_then_cancel")]
#[test_case(false, true; "lease_then_publish")]
#[test_case(true, false; "idle_then_cancel")]
#[test_case(true, true; "idle_then_publish")]
fn queued_option_setter_keeps_supplied_publication_fence(idle: bool, publish: bool) {
    smol::block_on(async {
        let saved = Arc::new(Mutex::new(Vec::new()));
        let coordinator = SessionCoordinatorHandle::register(params(
            MakimaId::generate(),
            Arc::new(GuardedWriter {
                fail: false,
                saved: Arc::clone(&saved),
            }),
        ))
        .unwrap();
        let agent = bind(&coordinator, Arc::default());
        let lease = (!idle).then(|| coordinator.reserve_options().unwrap());
        let guard = idle.then(|| agent.actor().unwrap().prepare_idle().unwrap());
        let publication = CheckpointPublication::default();
        let mut operation = Box::pin(coordinator.set_option_if_version_with_claim(
            WORKFLOW_OPTION_ID,
            ENABLED_VALUE,
            None,
            publication.clone(),
            publication_claim(),
        ));
        assert!(
            futures_lite::future::poll_once(operation.as_mut())
                .await
                .is_none()
        );
        assert!(!publication.is_cancelled());
        if !publish {
            publication.cancel();
        }
        drop(lease);
        drop(guard);
        assert_eq!(operation.await.is_ok(), publish);
        assert_eq!(agent.effective_config().unwrap().unwrap().workflow, publish);
        assert_eq!(
            coordinator.read().options().enabled(WORKFLOW_OPTION_ID),
            publish
        );
        assert_eq!(saved.lock_unpoisoned().len(), usize::from(publish));
        coordinator.close().await.unwrap();
        agent.close_subtree().unwrap();
    });
}

#[test_case(false, YOLO_OPTION_ID; "rules_cancelled_before_claim")]
#[test_case(true, YOLO_OPTION_ID; "rules_cancelled_after_claim")]
#[test_case(false, WORKFLOW_OPTION_ID; "config_cancelled_before_claim")]
#[test_case(true, WORKFLOW_OPTION_ID; "config_cancelled_after_claim")]
fn option_setter_preserves_supplied_publication_claim(claimed: bool, id: &str) {
    smol::block_on(async {
        let saved = Arc::new(Mutex::new(Vec::new()));
        let (reached, waiting) = flume::bounded(1);
        let (release, proceed) = flume::bounded(1);
        let coordinator = SessionCoordinatorHandle::register(params(
            MakimaId::generate(),
            Arc::new(GatedWriter {
                writer: GuardedWriter {
                    fail: false,
                    saved: Arc::clone(&saved),
                },
                gate: Arc::new(Mutex::new(Some(PublicationGate {
                    claimed,
                    reached,
                    release: proceed,
                }))),
            }),
        ))
        .unwrap();
        let agent = bind(&coordinator, Arc::default());
        let before = coordinator.read().options();
        let publication = CheckpointPublication::default();
        let (trigger, invocation) = CancelToken::new();
        let _registration = invocation.register_publication(&publication);
        let claim: CheckpointClaim = Arc::new(move |publication| {
            if invocation.claim_publication(publication) {
                Ok(())
            } else {
                Err(Arc::from(CheckpointFailure::Cancelled))
            }
        });
        let operation = smol::spawn({
            let coordinator = coordinator.clone();
            let id: Arc<str> = Arc::from(id);
            async move {
                coordinator
                    .set_option_if_version_with_claim(
                        id,
                        ENABLED_VALUE,
                        Some(before.version),
                        publication,
                        claim,
                    )
                    .await
            }
        });
        futures_lite::future::or(async { waiting.recv_async().await.unwrap() }, async {
            smol::Timer::after(HANG_GUARD).await;
            panic!("{YOLO_PUBLICATION_TIMEOUT}");
        })
        .await;
        trigger.cancel();
        release.send_async(()).await.unwrap();
        assert_eq!(operation.await.is_ok(), claimed);
        assert_eq!(coordinator.read().options().enabled(id), claimed);
        assert_eq!(saved.lock_unpoisoned().len(), usize::from(claimed));
        assert_eq!(
            agent.effective_config().unwrap().unwrap().workflow,
            claimed && id == WORKFLOW_OPTION_ID
        );
        assert_eq!(
            coordinator.permissions().unwrap().is_yolo(),
            claimed && id == YOLO_OPTION_ID
        );
        coordinator.close().await.unwrap();
        agent.close_subtree().unwrap();
    });
}

#[test_case(false, false; "actor_closed_before_claim")]
#[test_case(true, false; "actor_closed_after_claim")]
#[test_case(false, true; "incarnation_detached_before_claim")]
#[test_case(true, true; "incarnation_detached_after_claim")]
fn yolo_publication_fences_target_without_claim_validation(claimed: bool, detach: bool) {
    smol::block_on(async {
        let saved = Arc::new(Mutex::new(Vec::new()));
        let (reached, waiting) = flume::bounded(1);
        let (release, proceed) = flume::bounded(1);
        let coordinator = SessionCoordinatorHandle::register(params(
            MakimaId::generate(),
            Arc::new(GatedWriter {
                writer: GuardedWriter {
                    fail: false,
                    saved: Arc::clone(&saved),
                },
                gate: Arc::new(Mutex::new(Some(PublicationGate {
                    claimed,
                    reached,
                    release: proceed,
                }))),
            }),
        ))
        .unwrap();
        let agent = bind(&coordinator, Arc::default());
        let actor = agent.actor().unwrap();
        let permissions = coordinator.permissions().unwrap();
        let validating = Arc::new(AtomicBool::new(true));
        let operation = smol::spawn({
            let coordinator = coordinator.clone();
            let actor = actor.clone();
            let validating = Arc::clone(&validating);
            async move {
                coordinator
                    .toggle_yolo_for_actor_with_claim(
                        actor,
                        move || {
                            assert!(validating.load(Ordering::SeqCst));
                            Ok(())
                        },
                        CheckpointPublication::default(),
                        publication_claim(),
                    )
                    .await
            }
        });
        waiting.recv_async().await.unwrap();
        validating.store(false, Ordering::SeqCst);
        if detach {
            agent
                .manager()
                .detach_incarnation(&agent.incarnation().unwrap())
                .unwrap();
        } else {
            actor.close();
        }
        release.send_async(()).await.unwrap();
        assert_eq!(operation.await.is_ok(), claimed);
        coordinator.barrier().await;
        assert_eq!(permissions.is_yolo(), claimed);
        assert_eq!(saved.lock_unpoisoned().len(), usize::from(claimed));
        assert_eq!(
            coordinator.read().options().enabled(YOLO_OPTION_ID),
            claimed
        );
        coordinator.close().await.unwrap();
    });
}

#[test_case(false; "published")]
#[test_case(true; "disk_failed")]
fn nonpersistent_yolo_toggle_installs_only_after_publication_claim(fail: bool) {
    smol::block_on(futures_lite::future::or(
        async {
            let saved = Arc::new(Mutex::new(Vec::new()));
            let coordinator = SessionCoordinatorHandle::register(params(
                MakimaId::generate(),
                Arc::new(GuardedWriter {
                    fail,
                    saved: Arc::clone(&saved),
                }),
            ))
            .unwrap();
            let journal = Arc::new(SessionJournal::nonpersistent());
            let manager =
                AgentManagerHandle::new_with_journal(Default::default(), Arc::clone(&journal))
                    .unwrap();
            let root = manager
                .create_root_with_config(
                    Some((*projection_config(false)).clone()),
                    Vec::new(),
                    None,
                    |_| Ok::<Box<dyn ActorBackend>, String>(Box::new(MockBackend::STRICT)),
                )
                .await
                .unwrap();
            assert!(root.actor().unwrap().inner.journal.is_none());
            let cwd = PathBuf::from("/project");
            let permissions = Arc::new(PermissionManager::new(
                makima_config::PermissionsConfig {
                    yolo: true,
                    ..Default::default()
                },
                cwd.clone(),
                makima_config::ProjectConfig::for_project(&cwd),
                Arc::default(),
            ));
            permissions
                .bind_journal(Arc::clone(&journal), Some(journal.incarnation(root.id())))
                .unwrap();
            coordinator
                .bind_permissions(Arc::clone(&permissions))
                .unwrap();
            coordinator
                .bind_actor(
                    root.clone(),
                    Arc::new(|_| Box::pin(async { unreachable!() })),
                    Arc::new(|_| {}),
                )
                .unwrap();
            assert!(!coordinator.read.options.snapshot().enabled(YOLO_OPTION_ID));
            assert!(coordinator.read().options().enabled(YOLO_OPTION_ID));
            let result = coordinator
                .toggle_yolo_for_actor_with_claim(
                    root.actor().unwrap(),
                    || Ok(()),
                    CheckpointPublication::default(),
                    publication_claim(),
                )
                .await;
            if fail {
                assert!(result.is_err());
                assert!(permissions.is_yolo());
                assert_eq!(permissions.snapshot().yolo, None);
                assert!(saved.lock_unpoisoned().is_empty());
            } else {
                let (enabled, snapshot) = result.unwrap();
                assert!(!enabled);
                assert!(!snapshot.enabled(YOLO_OPTION_ID));
                assert!(!permissions.is_yolo());
                assert_eq!(permissions.snapshot().yolo, Some(false));
                coordinator
                    .set_option(YOLO_OPTION_ID, ENABLED_VALUE)
                    .await
                    .unwrap();
                assert!(permissions.is_yolo());
                assert_eq!(permissions.snapshot().yolo, Some(true));
            }
            coordinator.close().await.unwrap();
            root.close_subtree().unwrap();
        },
        async {
            smol::Timer::after(HANG_GUARD).await;
            panic!("{YOLO_PUBLICATION_TIMEOUT}");
        },
    ));
}

#[test_case(true; "enabled_seed")]
#[test_case(false; "disabled_seed")]
fn explicit_yolo_matching_invocation_seed_survives_restart(seed: bool) {
    smol::block_on(async {
        let saved = Arc::new(Mutex::new(Vec::new()));
        let mut parameters = params(
            MakimaId::generate(),
            Arc::new(GuardedWriter {
                fail: false,
                saved: Arc::clone(&saved),
            }),
        );
        parameters.definitions = builtin_option_definitions(
            &ModelId::parse(OLD).unwrap(),
            [ModelId::parse(OLD).unwrap()],
            seed,
            false,
            false,
            ThinkingConfig::Off,
        );
        let coordinator = SessionCoordinatorHandle::register(parameters).unwrap();
        let manager = AgentManagerHandle::new(Default::default()).unwrap();
        let agent = manager
            .create_root_with_config(
                Some((*projection_config(false)).clone()),
                Vec::new(),
                None,
                |_| Ok::<Box<dyn ActorBackend>, String>(Box::new(MockBackend::STRICT)),
            )
            .await
            .unwrap();
        let cwd = PathBuf::from("/project");
        let permissions = Arc::new(PermissionManager::new(
            makima_config::PermissionsConfig {
                yolo: seed,
                ..Default::default()
            },
            cwd.clone(),
            makima_config::ProjectConfig::for_project(&cwd),
            Arc::default(),
        ));
        permissions
            .bind_journal(
                manager.journal(),
                agent.actor().unwrap().inner.journal_incarnation.clone(),
            )
            .unwrap();
        coordinator
            .bind_permissions(Arc::clone(&permissions))
            .unwrap();
        coordinator
            .bind_actor(
                agent,
                Arc::new(|_| Box::pin(async { unreachable!() })),
                Arc::new(|_| {}),
            )
            .unwrap();
        assert_eq!(permissions.is_yolo(), seed);
        assert_eq!(permissions.snapshot().yolo, None);
        let value = if seed { ENABLED_VALUE } else { DISABLED_VALUE };
        coordinator.set_option(YOLO_OPTION_ID, value).await.unwrap();
        assert_eq!(permissions.snapshot().yolo, Some(seed));
        let published = saved
            .lock_unpoisoned()
            .last()
            .unwrap()
            .journal
            .clone()
            .unwrap();
        let folded = published.fold().unwrap();
        let rules = &folded.scopes[&None];
        assert_eq!(rules.yolo, Some(seed));
        let restarted = PermissionManager::new(
            Default::default(),
            cwd.clone(),
            makima_config::ProjectConfig::for_project(&cwd),
            Arc::default(),
        );
        assert!(!restarted.is_yolo());
        restarted.restore(PermissionSnapshot::from_stored(&rules.rules, rules.yolo).unwrap());
        assert_eq!(restarted.is_yolo(), seed);
        assert_eq!(restarted.snapshot().yolo, Some(seed));
        let before = manager.journal().snapshot().state;
        coordinator.set_option(YOLO_OPTION_ID, value).await.unwrap();
        assert_eq!(manager.journal().snapshot().state, before);
        assert_eq!(saved.lock_unpoisoned().len(), 1);
        coordinator.close().await.unwrap();
        manager
            .lookup(manager.root_id().unwrap())
            .unwrap()
            .close_subtree()
            .unwrap();
    });
}

#[test_case(false; "published")]
#[test_case(true; "disk_failed")]
fn yolo_publication_records_only_session_rules_and_preserves_permission_grants(fail: bool) {
    smol::block_on(async {
        let saved = Arc::new(Mutex::new(Vec::new()));
        let coordinator = SessionCoordinatorHandle::register(params(
            MakimaId::generate(),
            Arc::new(GuardedWriter {
                fail,
                saved: Arc::clone(&saved),
            }),
        ))
        .unwrap();
        let agent = bind(&coordinator, Arc::default());
        let permissions = coordinator
            .read
            .permissions
            .lock_unpoisoned()
            .clone()
            .unwrap();
        let rule = makima_config::PermissionRule {
            tool: makima_config::ToolKey::parse("read").unwrap(),
            scope: Some("/allowed".into()),
            effect: makima_config::Effect::Allow,
        };
        permissions.add_session_rule(rule);
        let options = coordinator.read().options().config_values();
        let config =
            stored_agent_config(&agent.effective_config().unwrap().unwrap(), options.clone())
                .unwrap();
        let journal = agent.manager().journal();
        journal
            .record_config(agent.id(), 0, config, Some(options))
            .unwrap();
        let before = journal.snapshot();
        let result = coordinator.set_option(YOLO_OPTION_ID, ENABLED_VALUE).await;
        if fail {
            assert!(result.is_err());
            assert!(!permissions.is_yolo());
            assert_eq!(journal.snapshot().state, before.state);
            assert!(saved.lock_unpoisoned().is_empty());
        } else {
            result.unwrap();
            assert!(permissions.is_yolo());
            let after = journal.snapshot();
            assert_eq!(after.state.iter().len(), before.state.iter().len() + 1);
            let last = after.state.iter().next_back().unwrap();
            assert!(last.agent.is_none());
            let StateChange::Rules { rules, yolo } = &last.change else {
                panic!("expected session rules")
            };
            assert_eq!(*yolo, Some(true));
            assert_eq!(rules.len(), 1);
            assert_eq!(rules[0].scope.as_deref(), Some("/allowed"));
            assert_eq!(
                saved.lock_unpoisoned()[0].journal.as_ref().unwrap().state,
                after.state
            );
            coordinator
                .set_option(YOLO_OPTION_ID, ENABLED_VALUE)
                .await
                .unwrap();
            assert_eq!(journal.snapshot().state, after.state);
        }
        assert_eq!(permissions.snapshot().rules.len(), 1);
        coordinator.close().await.unwrap();
    });
}

#[test]
fn committed_projection_preserves_yolo_plugin_values_and_catalog() {
    smol::block_on(async {
        let catalog = SessionOptionCatalog::default();
        let coordinator = register_with_catalog(MakimaId::generate(), writer(false), &catalog);
        catalog
            .replace_plugin_options("test", vec![plugin_option(1, &["a", "b"], "a")])
            .await
            .unwrap();
        coordinator
            .set_option(YOLO_OPTION_ID, ENABLED_VALUE)
            .await
            .unwrap();
        coordinator.set_option("test.choice", "b").await.unwrap();
        let before = coordinator.read().options();
        let after = coordinator
            .set_model(ModelSelectionPatch::from(ModelId::parse(NEW).unwrap()))
            .await
            .unwrap();
        for id in [YOLO_OPTION_ID, "test.choice"] {
            assert_eq!(
                before
                    .options
                    .iter()
                    .find(|option| option.definition.id.as_ref() == id),
                after
                    .options
                    .iter()
                    .find(|option| option.definition.id.as_ref() == id)
            );
        }
        assert_eq!(
            catalog.plugin_definitions("test"),
            vec![plugin_option(1, &["a", "b"], "a")]
        );
        coordinator.close().await.unwrap();
    });
}

#[test]
fn two_sessions_serialize_without_value_leakage() {
    smol::block_on(async {
        let first = register(MakimaId::generate());
        let second = register(MakimaId::generate());
        let before = first.read().options();
        let committed = first
            .set_option_if_version(WORKFLOW_OPTION_ID, ENABLED_VALUE, Some(before.version))
            .await
            .unwrap();
        assert!(committed.version > before.version);
        assert!(
            first
                .set_option_if_version(WORKFLOW_OPTION_ID, DISABLED_VALUE, Some(before.version))
                .await
                .is_err()
        );
        assert_eq!(first.read().options(), committed);
        assert_eq!(
            second
                .read()
                .options()
                .options
                .iter()
                .find(|option| option.definition.id.as_ref() == WORKFLOW_OPTION_ID)
                .unwrap()
                .current_value
                .as_ref(),
            DISABLED_VALUE
        );
        assert!(
            first
                .read
                .binding
                .lock_unpoisoned()
                .as_ref()
                .unwrap()
                .agent
                .effective_config()
                .unwrap()
                .unwrap()
                .workflow
        );
        assert!(
            !second
                .read
                .binding
                .lock_unpoisoned()
                .as_ref()
                .unwrap()
                .agent
                .effective_config()
                .unwrap()
                .unwrap()
                .workflow
        );
        first.close().await.unwrap();
        second.close().await.unwrap();
    });
}

#[test_case(FAST_TIER_TARGET, FAST_OPTION_ID, DISABLED_VALUE, false; "model_change_disables_fast")]
#[test_case(NO_THINKING_TARGET, THINKING_OPTION_ID, THINKING_OFF, false; "model_change_disables_thinking")]
#[test_case(FAST_TIER_TARGET, FAST_OPTION_ID, DISABLED_VALUE, true; "selection_disables_fast")]
#[test_case(NO_THINKING_TARGET, THINKING_OPTION_ID, THINKING_OFF, true; "selection_disables_thinking")]
fn model_change_clamps_unsupported_settings(
    target: &str,
    id: &str,
    expected: &str,
    structured: bool,
) {
    smol::block_on(async {
        let mut params = params(MakimaId::generate(), writer(false));
        params.definitions = builtin_option_definitions(
            &ModelId::parse(CAPABLE_MODEL).unwrap(),
            [ModelId::parse(CAPABLE_MODEL).unwrap()],
            false,
            true,
            false,
            ThinkingConfig::Effort(Effort::High),
        );
        let coordinator = SessionCoordinatorHandle::register(params).unwrap();
        let mut config = (*projection_config(false)).clone();
        config.settings.model = test_model(CAPABLE_MODEL);
        config.settings.fast = true;
        config.settings.thinking = ThinkingConfig::Effort(Effort::High);
        let agent = bind_config(&coordinator, config, Arc::default());
        let before = coordinator.read().options();
        let after = if structured {
            coordinator
                .set_model(ModelSelectionPatch::from(ModelId::parse(target).unwrap()))
                .await
        } else {
            coordinator.set_option(MODEL_OPTION_ID, target).await
        }
        .unwrap();
        assert_eq!(after.version, before.version + 1);
        let value = |id: &str| {
            after
                .options
                .iter()
                .find(|option| option.definition.id.as_ref() == id)
                .unwrap()
        };
        assert_eq!(value(MODEL_OPTION_ID).current_value.as_ref(), target);
        assert!(value(MODEL_OPTION_ID).definition.accepts(target));
        assert_eq!(value(id).current_value.as_ref(), expected);
        let settings = agent.effective_config().unwrap().unwrap();
        if id == FAST_OPTION_ID {
            assert!(!settings.fast);
        } else {
            assert_eq!(settings.thinking, ThinkingConfig::Off);
            assert!(
                value(id)
                    .definition
                    .values
                    .iter()
                    .all(|value| value.value.as_ref() == THINKING_OFF)
            );
        }
        coordinator.close().await.unwrap();
    });
}

#[test_case(THINKING_OPTION_ID, "high", true; "listed_thinking_effort")]
#[test_case(THINKING_OPTION_ID, "8192", true; "thinking_budget_outside_value_list")]
#[test_case(THINKING_OPTION_ID, "deeply", false; "unknown_thinking_value")]
#[test_case(MODEL_OPTION_ID, CURRENT_MODEL, true; "current_model_missing_from_discovery")]
fn builtin_definitions_accept_values(id: &str, value: &str, accepted: bool) {
    let definitions = builtin_option_definitions(
        &ModelId::parse(CURRENT_MODEL).unwrap(),
        [ModelId::parse(DISCOVERED_MODEL).unwrap()],
        false,
        false,
        false,
        ThinkingConfig::Off,
    );
    let definition = definitions
        .iter()
        .find(|definition| definition.id.as_ref() == id)
        .unwrap();
    assert_eq!(definition.accepts(value), accepted);
}

#[test_case(FAST_OPTION_ID, ENABLED_VALUE; "unsupported_fast")]
#[test_case(THINKING_OPTION_ID, "high"; "unsupported_thinking")]
fn model_settings_reject_unsupported_values(id: &str, value: &str) {
    smol::block_on(async {
        let coordinator = register(MakimaId::generate());
        let before = coordinator.read().options();
        assert!(coordinator.set_option(id, value).await.is_err());
        assert_eq!(coordinator.read().options(), before);
        assert_eq!(coordinator.read().model().unwrap().to_string(), OLD);
        drop(
            coordinator
                .reserve_transaction(CheckpointPublication::default())
                .unwrap(),
        );
        coordinator.close().await.unwrap();
    });
}

#[test_case::test_case(true; "idle_guard")]
#[test_case::test_case(false; "session_lease")]
fn queued_model_changes_wait_for_the_holder_and_apply_in_order(idle_guard: bool) {
    smol::block_on(async {
        let coordinator =
            SessionCoordinatorHandle::register(params(MakimaId::generate(), writer(false)))
                .unwrap();
        let installed = Arc::new(Mutex::new(Vec::new()));
        let agent = bind(&coordinator, Arc::clone(&installed));
        let guard = idle_guard.then(|| agent.actor().unwrap().prepare_idle().unwrap());
        let lease = (!idle_guard).then(|| {
            coordinator
                .reserve_transaction(CheckpointPublication::default())
                .unwrap()
        });
        let mut first = Box::pin(
            coordinator.set_model(ModelSelectionPatch::from(ModelId::parse(NEW).unwrap())),
        );
        let mut second = Box::pin(
            coordinator.set_model(ModelSelectionPatch::from(ModelId::parse(OLD).unwrap())),
        );
        assert!(futures_lite::future::poll_once(&mut first).await.is_none());
        assert!(futures_lite::future::poll_once(&mut second).await.is_none());
        drop((guard, lease));
        let (first, second) = futures_lite::future::zip(first, second).await;
        first.unwrap();
        second.unwrap();
        assert_eq!(installed.lock_unpoisoned().as_slice(), &[NEW, OLD]);
        assert_eq!(coordinator.read().model().unwrap().to_string(), OLD);
        coordinator.close().await.unwrap();
    });
}

fn option_value(coordinator: &SessionCoordinatorHandle, id: &str) -> Arc<str> {
    coordinator
        .read()
        .options()
        .options
        .iter()
        .find(|option| option.definition.id.as_ref() == id)
        .map(|option| Arc::clone(&option.current_value))
        .unwrap()
}

#[test_case::test_case(WORKFLOW_OPTION_ID; "workflow")]
#[test_case::test_case(YOLO_OPTION_ID; "yolo")]
fn queued_toggles_apply_to_the_state_they_land_on(id: &str) {
    smol::block_on(async {
        let coordinator =
            SessionCoordinatorHandle::register(params(MakimaId::generate(), writer(false)))
                .unwrap();
        let agent = bind(&coordinator, Arc::new(Mutex::new(Vec::new())));
        let initial = option_value(&coordinator, id);
        let guard = agent.actor().unwrap().prepare_idle().unwrap();
        let mut model = Box::pin(
            coordinator.set_model(ModelSelectionPatch::from(ModelId::parse(NEW).unwrap())),
        );
        let mut first = Box::pin(coordinator.toggle_boolean_option(id));
        let mut second = Box::pin(coordinator.toggle_boolean_option(id));
        assert!(futures_lite::future::poll_once(&mut model).await.is_none());
        assert!(futures_lite::future::poll_once(&mut first).await.is_none());
        assert!(futures_lite::future::poll_once(&mut second).await.is_none());
        drop(guard);
        let (model, (first, second)) =
            futures_lite::future::zip(model, futures_lite::future::zip(first, second)).await;
        model.unwrap();
        let (first, _) = first.unwrap();
        let (second, _) = second.unwrap();
        assert_ne!(first, second);
        assert_eq!(option_value(&coordinator, id), initial);
        coordinator.close().await.unwrap();
    });
}

#[test]
fn fenced_set_that_waits_applies_after_the_holder_commits() {
    smol::block_on(async {
        let coordinator =
            SessionCoordinatorHandle::register(params(MakimaId::generate(), writer(false)))
                .unwrap();
        let agent = bind(&coordinator, Arc::new(Mutex::new(Vec::new())));
        let guard = agent.actor().unwrap().prepare_idle().unwrap();
        let version = coordinator.read().options().version;
        let mut model = Box::pin(
            coordinator.set_model(ModelSelectionPatch::from(ModelId::parse(NEW).unwrap())),
        );
        let mut set = Box::pin(coordinator.set_option_if_version(
            WORKFLOW_OPTION_ID,
            ENABLED_VALUE,
            Some(version),
        ));
        assert!(futures_lite::future::poll_once(&mut model).await.is_none());
        assert!(futures_lite::future::poll_once(&mut set).await.is_none());
        drop(guard);
        let (model, set) = futures_lite::future::zip(model, set).await;
        model.unwrap();
        set.unwrap();
        assert_eq!(
            option_value(&coordinator, WORKFLOW_OPTION_ID).as_ref(),
            ENABLED_VALUE
        );
        coordinator.close().await.unwrap();
    });
}

#[test]
fn queued_model_change_fails_when_the_target_closes() {
    smol::block_on(async {
        let coordinator =
            SessionCoordinatorHandle::register(params(MakimaId::generate(), writer(false)))
                .unwrap();
        let installed = Arc::new(Mutex::new(Vec::new()));
        let agent = bind(&coordinator, Arc::clone(&installed));
        let _guard = agent.actor().unwrap().prepare_idle().unwrap();
        let mut change = Box::pin(
            coordinator.set_model(ModelSelectionPatch::from(ModelId::parse(NEW).unwrap())),
        );
        assert!(futures_lite::future::poll_once(&mut change).await.is_none());
        agent.close_subtree().unwrap();
        assert!(change.await.is_err());
        assert!(installed.lock_unpoisoned().is_empty());
    });
}

#[derive(Clone, Copy)]
enum WaitingChange {
    DiscoveredModels,
    YoloSet,
    YoloCommand,
}

impl WaitingChange {
    async fn run(
        self,
        coordinator: &SessionCoordinatorHandle,
        agent: &AgentRef,
    ) -> Result<(), ConfigChangeError> {
        match self {
            Self::DiscoveredModels => coordinator.update_model_values(Vec::new).await.map(drop),
            Self::YoloSet => {
                let set = coordinator.set_option(YOLO_OPTION_ID, ENABLED_VALUE);
                set.await.map(drop)
            }
            Self::YoloCommand => {
                let toggle = coordinator.toggle_yolo_for_actor_with_claim(
                    agent.actor()?,
                    || Ok(()),
                    CheckpointPublication::default(),
                    publication_claim(),
                );
                toggle.await.map(drop)
            }
        }
    }
}

/// The holder of the lease can be a task that needs the very thread the
/// waiting change is polled on. Here it is the test, which goes on only once
/// the poll returns.
#[test_case(WaitingChange::DiscoveredModels, false; "discovered_models")]
#[test_case(WaitingChange::YoloSet, false; "yolo_set")]
#[test_case(WaitingChange::YoloCommand, false; "yolo_command")]
#[test_case(WaitingChange::DiscoveredModels, true; "discovered_models_of_a_reopened_session")]
#[test_case(WaitingChange::YoloSet, true; "yolo_set_of_a_reopened_session")]
#[test_case(WaitingChange::YoloCommand, true; "yolo_command_of_a_reopened_session")]
fn a_waiting_change_gives_its_thread_back_when_the_session_closes(
    change: WaitingChange,
    reopened: bool,
) {
    let (running, ended) = mpsc::channel::<()>();
    let executor = thread::spawn(move || {
        let _running = running;
        smol::block_on(async {
            let id = MakimaId::generate();
            let coordinator =
                SessionCoordinatorHandle::register(params(id, writer(false))).unwrap();
            let agent = bind(&coordinator, Arc::default());
            let lease = coordinator.reserve_options().unwrap();
            let ahead = QueuedChange::enqueue(agent.actor().unwrap());
            let mut waiting = std::pin::pin!(change.run(&coordinator, &agent));
            assert!(
                futures_lite::future::poll_once(&mut waiting)
                    .await
                    .is_none()
            );

            coordinator.retire();
            let _successor = reopened
                .then(|| SessionCoordinatorHandle::register(params(id, writer(false))).unwrap());
            drop(ahead);

            assert_eq!(
                futures_lite::future::poll_once(&mut waiting).await,
                Some(Err(SessionCoordinatorError::StaleSession(id).into()))
            );
            drop(lease);
        });
    });
    assert_ne!(
        ended.recv_timeout(HANG_GUARD),
        Err(mpsc::RecvTimeoutError::Timeout),
        "the waiting change kept its thread"
    );
    executor.join().unwrap();
}

/// The change holds the lease when the session closes, and is sent only once
/// the coordinator has emptied its queue.
#[test]
fn a_change_sent_after_the_last_look_at_the_queue_is_answered() {
    let id = MakimaId::generate();
    let coordinator = SessionCoordinatorHandle::register(params(id, writer(false))).unwrap();
    let (emptied, end) = coordinator
        .read
        .options
        .checkpoints
        .pause(OptionsCheckpoint::QueueEmptied);
    let (answered, answer) = mpsc::channel();
    let sender = coordinator.clone();
    thread::spawn(move || {
        let mut change = std::pin::pin!(sender.update_model_values(|| {
            sender.retire();
            emptied.recv().unwrap();
            Vec::new()
        }));
        let sent = smol::block_on(futures_lite::future::poll_once(&mut change));
        drop(end);
        let result = sent.unwrap_or_else(|| smol::block_on(change));
        let _ = answered.send(result.map(drop));
    });

    assert_eq!(
        answer.recv_timeout(HANG_GUARD),
        Ok(Err(SessionCoordinatorError::StaleSession(id).into()))
    );
    assert!(coordinator.reserve_options().is_ok(), "{LEASE_KEPT}");
}

/// Queues an operation that panics once the returned sender is dropped.
fn queue_a_panic(coordinator: &SessionCoordinatorHandle) -> mpsc::Sender<()> {
    let agent = coordinator.actor_binding().unwrap().agent;
    let (go, wait) = mpsc::channel();
    let wait = Mutex::new(wait);
    let (reply, _response) = flume::bounded(1);
    let panicking = Operation::ToggleYolo {
        actor: agent.actor().unwrap(),
        validate: Arc::new(move || {
            let _ = wait.lock_unpoisoned().recv();
            panic!("{FAILED}")
        }),
        publication: CheckpointPublication::default(),
        claim: publication_claim(),
        reservation: coordinator.reserve_options().unwrap(),
        reply,
    };
    assert!(coordinator.tx.try_send(panicking).is_ok());
    go
}

#[test]
fn a_close_queued_behind_an_operation_that_panics_is_answered() {
    let coordinator = register(MakimaId::generate());
    let go = queue_a_panic(&coordinator);
    let closed = coordinator.request_close().unwrap();

    drop(go);

    assert_eq!(closed.recv_timeout(HANG_GUARD), Ok(()));
    assert!(coordinator.reserve_options().is_ok(), "{LEASE_KEPT}");
}

#[test]
fn a_coordinator_that_panics_leaves_no_session_behind() {
    let catalog = SessionOptionCatalog::default();
    let id = MakimaId::generate();
    let broken = register_with_catalog(id, writer(false), &catalog);
    let healthy = register_with_catalog(MakimaId::generate(), writer(false), &catalog);
    let go = queue_a_panic(&broken);
    let closed = broken.request_close().unwrap();
    drop(go);
    closed.recv_timeout(HANG_GUARD).unwrap();

    let options = vec![plugin_option(1, &["a"], "a")];
    let replaced = smol::block_on(catalog.replace_plugin_options("test", options)).unwrap();
    let changed: Vec<_> = replaced.into_iter().map(|(session, _)| session).collect();
    assert_eq!(changed, [healthy.session_id()]);

    let mut again = params(id, writer(false));
    again.catalog = catalog;
    assert!(SessionCoordinatorHandle::register(again).is_ok());
}

/// Sends another operation when the one that owns it is answered and dropped.
struct SendsWhenDropped {
    tx: Sender<Operation>,
    refused: Arc<AtomicBool>,
}

impl Drop for SendsWhenDropped {
    fn drop(&mut self) {
        let (reply, _response) = flume::bounded(1);
        let sent = self.tx.try_send(Operation::Close { reply });
        self.refused.store(sent.is_err(), Ordering::SeqCst);
    }
}

#[test]
fn a_queue_that_is_being_emptied_takes_no_more_operations() {
    let prepared =
        PreparedSessionCoordinator::new(params(MakimaId::generate(), writer(false))).unwrap();
    let PreparedSessionCoordinator { handle, rx, .. } = prepared;
    let refused = Arc::new(AtomicBool::new(false));
    let late = SendsWhenDropped {
        tx: handle.tx.clone(),
        refused: Arc::clone(&refused),
    };
    let (reply, _response) = flume::bounded(1);
    let queued = Operation::SetOption {
        actor: None,
        id: YOLO_OPTION_ID.into(),
        value: ENABLED_VALUE.into(),
        reservation: handle.reserve_options().unwrap(),
        publication: CheckpointPublication::default(),
        claim: Arc::new(move |_| {
            let _ = &late;
            Ok(())
        }),
        reply,
    };
    assert!(handle.tx.try_send(queued).is_ok());

    drop(OperationQueue {
        handle: &handle,
        rx,
    });

    assert!(refused.load(Ordering::SeqCst));
}

#[test]
fn discovered_models_wait_for_a_held_change_instead_of_being_dropped() {
    smol::block_on(async {
        let coordinator =
            SessionCoordinatorHandle::register(params(MakimaId::generate(), writer(false)))
                .unwrap();
        let _agent = bind(&coordinator, Arc::new(Mutex::new(Vec::new())));
        let lease = coordinator
            .reserve_transaction(CheckpointPublication::default())
            .unwrap();
        let read = AtomicBool::new(false);
        let mut update = Box::pin(coordinator.update_model_values(|| {
            read.store(true, Ordering::SeqCst);
            vec![ModelId::parse(DISCOVERED_MODEL).unwrap()]
        }));
        assert!(futures_lite::future::poll_once(&mut update).await.is_none());
        assert!(
            !read.load(Ordering::SeqCst),
            "a list read before its turn can be stale by then"
        );
        drop(lease);
        let snapshot = update.await.unwrap();
        let definition = snapshot
            .options
            .iter()
            .find(|option| option.definition.id.as_ref() == MODEL_OPTION_ID)
            .unwrap();
        assert!(definition.definition.accepts(DISCOVERED_MODEL));
        coordinator.close().await.unwrap();
    });
}

#[test]
fn model_discovery_checkpoint_failure_preserves_definition() {
    smol::block_on(async {
        let coordinator =
            SessionCoordinatorHandle::register(params(MakimaId::generate(), writer(true))).unwrap();
        let before = coordinator.read().options();
        assert!(
            coordinator
                .update_model_values(|| vec![ModelId::new("ollama", "discovered")])
                .await
                .is_err()
        );
        assert_eq!(coordinator.read().options(), before);
        coordinator.close().await.unwrap();
    });
}

/// A root on `CAPABLE_MODEL` at `thinking`, whose session is published with
/// `storage` for the defaults of new sessions.
fn published_root(
    storage: &StateDir,
    thinking: ThinkingConfig,
) -> (SessionCoordinatorHandle, AgentRef) {
    let mut params = params(MakimaId::generate(), writer(false));
    params.definitions = builtin_option_definitions(
        &ModelId::parse(CAPABLE_MODEL).unwrap(),
        [ModelId::parse(CAPABLE_MODEL).unwrap()],
        false,
        false,
        false,
        thinking,
    );
    let coordinator = SessionCoordinatorHandle::register(params).unwrap();
    let mut config = (*projection_config(false)).clone();
    config.settings.model = test_model(CAPABLE_MODEL);
    config.settings.thinking = thinking;
    let agent = bind_config(&coordinator, config, Arc::default());
    coordinator.save_defaults_in(storage);
    (coordinator, agent)
}

fn committed(agent: &AgentRef) -> Arc<EffectiveAgentConfig> {
    agent.actor().unwrap().effective_config().unwrap()
}

async fn commit_root(agent: &AgentRef, change: ConfigChange) {
    agent
        .actor()
        .unwrap()
        .reserve_prepared_operation(None)
        .unwrap()
        .commit_when_ready(Some(change))
        .await
        .unwrap();
}

fn prepared(spec: &str) -> PreparedProvider {
    PreparedProvider {
        provider: Arc::new(NullProvider),
        model: test_model(spec),
    }
}

fn refresh_to_no_thinking(config: &EffectiveAgentConfig) -> ConfigChange {
    let mut model = config.model.clone();
    model.thinking_support = Some(ThinkingSupport::No);
    ConfigChange::Refresh {
        expected: PreparedProvider {
            provider: Arc::clone(&config.provider),
            model: config.model.clone(),
        },
        replacement: PreparedProvider {
            provider: Arc::clone(&config.provider),
            model,
        },
    }
}

fn empty_patch(_: &EffectiveAgentConfig) -> ConfigChange {
    ConfigChange::Patch(ConfigPatch::default())
}

fn model_and_thinking_patch(_: &EffectiveAgentConfig) -> ConfigChange {
    ConfigChange::Patch(ConfigPatch {
        model: Some(prepared(FAST_TIER_TARGET)),
        thinking: Some(LOW),
        ..Default::default()
    })
}

fn on_disk(storage: &StateDir) -> SavedDefaults {
    SavedDefaults {
        model: read_model(storage),
        thinking: read_prefs(storage).default_thinking,
    }
}

#[test]
fn explicit_root_choices_save_the_new_session_defaults() {
    smol::block_on(async {
        let directory = tempfile::tempdir().unwrap();
        let storage = StateDir::from_path(directory.path().to_path_buf());
        let store = DefaultsStore::shared(&storage);
        let (coordinator, _root) = published_root(&storage, ThinkingConfig::Off);
        assert_eq!(store.current(), SavedDefaults::default());
        coordinator
            .set_option(THINKING_OPTION_ID, "high")
            .await
            .unwrap();
        assert_eq!(
            store.current(),
            SavedDefaults {
                model: Some(ModelId::parse(CAPABLE_MODEL).unwrap()),
                thinking: Some(HIGH.into()),
            }
        );
        coordinator
            .set_model(ModelSelectionPatch::from(
                ModelId::parse(FAST_TIER_TARGET).unwrap(),
            ))
            .await
            .unwrap();
        assert_eq!(
            store.current().model,
            Some(ModelId::parse(FAST_TIER_TARGET).unwrap())
        );
        smol::unblock({
            let store = Arc::clone(&store);
            move || store.persist()
        })
        .await
        .unwrap();
        assert_eq!(on_disk(&storage), store.current());
        coordinator.close().await.unwrap();
    });
}

#[test_case(refresh_to_no_thinking; "metadata_refresh")]
#[test_case(empty_patch; "an_empty_patch")]
#[test_case(model_and_thinking_patch; "a_model_and_thinking_patch")]
fn automatic_root_commits_save_nothing(change: fn(&EffectiveAgentConfig) -> ConfigChange) {
    smol::block_on(async {
        let directory = tempfile::tempdir().unwrap();
        let storage = StateDir::from_path(directory.path().to_path_buf());
        let store = DefaultsStore::shared(&storage);
        let (coordinator, root) = published_root(&storage, HIGH);
        commit_root(&root, change(&committed(&root))).await;
        assert_eq!(store.current(), SavedDefaults::default());
        store.persist().unwrap();
        assert_eq!(on_disk(&storage), SavedDefaults::default());
        coordinator.close().await.unwrap();
    });
}

#[test_case(FAST_TIER_TARGET; "unknown_thinking_support")]
#[test_case(NO_THINKING_TARGET; "no_thinking_support")]
fn a_model_only_choice_leaves_the_saved_thinking(target: &str) {
    smol::block_on(async {
        let directory = tempfile::tempdir().unwrap();
        let storage = StateDir::from_path(directory.path().to_path_buf());
        let store = DefaultsStore::shared(&storage);
        let (coordinator, _root) = published_root(&storage, ThinkingConfig::Off);
        coordinator
            .set_option(THINKING_OPTION_ID, "high")
            .await
            .unwrap();
        coordinator
            .set_model(ModelSelectionPatch::from(ModelId::parse(target).unwrap()))
            .await
            .unwrap();
        assert_eq!(
            store.current(),
            SavedDefaults {
                model: Some(ModelId::parse(target).unwrap()),
                thinking: Some(HIGH.into()),
            }
        );
        coordinator.close().await.unwrap();
    });
}

#[test]
fn reselecting_the_current_thinking_saves_it() {
    smol::block_on(async {
        let directory = tempfile::tempdir().unwrap();
        let storage = StateDir::from_path(directory.path().to_path_buf());
        let store = DefaultsStore::shared(&storage);
        let (coordinator, root) = published_root(&storage, HIGH);
        coordinator
            .set_option(THINKING_OPTION_ID, "high")
            .await
            .unwrap();
        assert_eq!(committed(&root).thinking, HIGH);
        assert_eq!(store.current().thinking, Some(HIGH.into()));
        coordinator.close().await.unwrap();
    });
}

#[test]
fn a_choice_ordered_before_another_roots_newer_choice_is_dropped() {
    smol::block_on(async {
        let directory = tempfile::tempdir().unwrap();
        let storage = StateDir::from_path(directory.path().to_path_buf());
        let store = DefaultsStore::shared(&storage);
        let (first, first_root) = published_root(&storage, HIGH);
        let (second, _second_root) = published_root(&storage, ThinkingConfig::Off);
        let late = first.order_default_choice().unwrap();
        second.set_option(THINKING_OPTION_ID, "low").await.unwrap();
        late.save(&committed(&first_root), false, true);
        assert_eq!(store.current().thinking, Some(LOW.into()));
        first.close().await.unwrap();
        second.close().await.unwrap();
    });
}

#[test]
fn a_retired_root_cannot_overwrite_the_next_roots_defaults() {
    smol::block_on(async {
        let directory = tempfile::tempdir().unwrap();
        let storage = StateDir::from_path(directory.path().to_path_buf());
        let store = DefaultsStore::shared(&storage);
        let (older, older_root) = published_root(&storage, ThinkingConfig::Off);
        older.set_option(THINKING_OPTION_ID, "high").await.unwrap();
        assert_eq!(saved_prefs(&storage).default_thinking, Some(HIGH.into()));
        let late = older.order_default_choice().unwrap();
        let (newer, _newer_root) = published_root(&storage, ThinkingConfig::Off);
        older.retire();
        assert!(older.order_default_choice().is_none());
        commit_root(
            &older_root,
            model_and_thinking_patch(&committed(&older_root)),
        )
        .await;
        late.save(&committed(&older_root), true, true);
        let saved = SavedDefaults {
            model: Some(ModelId::parse(CAPABLE_MODEL).unwrap()),
            thinking: Some(HIGH.into()),
        };
        assert_eq!(store.current(), saved);
        store.persist().unwrap();
        assert_eq!(on_disk(&storage), saved);
        newer.close().await.unwrap();
    });
}
