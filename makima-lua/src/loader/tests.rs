use super::*;
use crate::BarSpanKind;
use crate::api::agent::create_agent_table;
use crate::api::keymap::Bound;
use crate::api::util::command::BuiltinAction;
use crate::api::util::command::WinCommand;
use crate::api::util::ctx::LuaCtx;
use crate::bundle::BUNDLE;
use crate::orchestration::{OrchestrationServices, TrustedTarget};
use crate::runtime::bind_plugin_owner;
use crate::test_support::{PluginHostTestExt, on_worker, run_command};
use crossterm::event::{KeyCode, KeyModifiers};
use futures_lite::future::poll_once;
use makima_agent::paths::home_path;
use makima_agent::permissions::PermissionManager;
use makima_agent::prompt::{PromptSource, ResolvedSlots};
use makima_agent::session::coordinator::{
    SessionCheckpoint, SessionCoordinatorError, SessionCoordinatorHandle, SessionCoordinatorParams,
    builtin_option_definitions,
};
use makima_agent::session::options::{ENABLED_VALUE, YOLO_OPTION_ID};
use makima_agent::template::Vars;
use makima_agent::test_util::MockBackend;
use makima_agent::tools::hook::{Authority, HookCall, HookStage, OUTPUT_TEXT, Verdict};
use makima_agent::tools::test_support::stub_ctx_with_session;
use makima_agent::tools::{CallOrigin, ToolContext, ToolOutputMode, ToolRegistry};
use makima_agent::{
    ActorBackend, AgentId, AgentManagerHandle, AgentMode, EffectiveAgentConfig, RunSettings,
    SessionMailbox,
};
use makima_domain::ModelId;
use makima_domain::id::MakimaId;
use makima_providers::PreparedProvider;
use makima_storage::checkpoint::{
    CheckpointAck, CheckpointClaim, CheckpointError, CheckpointFuture, CheckpointRequest,
    CheckpointWriter, ClaimingWriter,
};
use makima_storage::session_state::{StateChange, StoredOptions};
use std::collections::BTreeMap;
use std::future::Future;
use std::thread;
use std::time::Instant;
use test_case::test_case;

use crate::test_support::HANG_GUARD;

mod prompt_templates;

const USER: &str = GLOBAL_INIT_OWNER;
const PROJECT: &str = PROJECT_INIT_OWNER;
const BUNDLED: &str = "bundled";
const LUA_NIL: &str = "nil";
const TODO_PLUGIN: &str =
    r#"makima.keymap.set("n", "<C-t>", function() end, { name = "todo_toggle" })"#;
const REJECTED_LOAD: &str = "reject tool";
const OPTION_OWNER: &str = "option_invocation";
const USAGE_PROVIDER: &str = "provider:1:0";
const TOP_LEVEL_ONLY_ERR: &str = "may only be called at the top level during plugin load";
const OLD_REFERENCE: &str = "@old:x";
const LUA_ANSWER: &str = "answered by the Lua thread";
const CONTENT_REQUIRED_ERR: &str = "'content' is required";
const CONTENT_EMPTY_ERR: &str = "'content' must not be empty";
const EMPTY_PROMPT_TABLE_ERR: &str = "no sequence entries";
const RESERVED_SLOT_ERR: &str = "takes no contributions";
const EMPTY_SLOT_ERR: &str = "'slot' must not be empty";
const MISMATCHED_CONTENT: &str = "contribution without a matching slot";
const PROMPTS_PLUGIN: &str = "prompts";
const SYSTEM: &str = "system";
const RESEARCH: &str = "research";
const GENERAL: &str = "general";
const TEMPLATES: [&str; 3] = [SYSTEM, RESEARCH, GENERAL];
const TOOL_USAGE: &str = "tool_usage";
const CONVENTIONS: &str = "conventions";
const EFFICIENT_TOOLS: &str = "efficient_tools";
const IDENTITY: &str = "identity";
const TONE: &str = "tone";
const OPTION_CHECKPOINT_TIMEOUT: &str = "session option checkpoint did not complete";
const OPTION_SET_SOURCE: &str = r#"
        local reference = assert(makima.agent.root(ctx))
        local agent = assert(makima.agent.get(ctx, reference))
        return agent:set_option(ctx, "yolo", "enabled")
    "#;

struct OptionTarget(TrustedTarget);

impl OrchestrationServices for OptionTarget {
    fn resolve_target(
        &self,
        _: Option<&makima_commands::CommandInvocation>,
    ) -> Result<Option<TrustedTarget>, String> {
        Ok(Some(self.0.clone()))
    }

    fn template(&self, target: &AgentRef) -> Result<ToolContext, String> {
        assert!(target.same_manager(&self.0.target));
        Ok(self.0.template.clone())
    }
}

struct OptionCheckpointGate {
    reached: flume::Sender<CheckpointPublication>,
    release: flume::Receiver<()>,
    claim_first: bool,
}

struct StagedOptionCheckpoint {
    gate: Mutex<Option<OptionCheckpointGate>>,
    durable: Arc<Mutex<Option<Arc<SessionCheckpoint>>>>,
}

impl CheckpointWriter<SessionCheckpoint> for StagedOptionCheckpoint {
    fn checkpoint(&self, request: CheckpointRequest<SessionCheckpoint>) -> CheckpointFuture {
        let durable = self.durable.clone();
        Box::pin(async move {
            let ack = CheckpointAck::for_request(&request);
            *durable.lock().unwrap() = Some(request.snapshot);
            Ok(ack)
        })
    }

    fn checkpoint_guarded(
        &self,
        request: CheckpointRequest<SessionCheckpoint>,
        publication: CheckpointPublication,
        claim: CheckpointClaim,
    ) -> CheckpointFuture {
        let gate = self.gate.lock().unwrap().take();
        let durable = self.durable.clone();
        Box::pin(async move {
            let claim_first = gate.as_ref().is_none_or(|gate| gate.claim_first);
            let publish = || {
                claim(&publication).map_err(|message| CheckpointError::Save {
                    session_id: request.session_id,
                    message,
                })
            };
            if claim_first {
                publish()?;
            }
            if let Some(gate) = gate {
                gate.reached.send(publication.clone()).unwrap();
                gate.release.recv_async().await.unwrap();
            }
            if !claim_first {
                publish()?;
            }
            let ack = CheckpointAck::for_request(&request);
            *durable.lock().unwrap() = Some(request.snapshot);
            Ok(ack)
        })
    }
}

async fn option_target(coordinator: &SessionCoordinatorHandle) -> TrustedTarget {
    let mut template =
        stub_ctx_with_session(&AgentMode::Build, None, None, coordinator.session_id());
    template.permissions = Arc::new(PermissionManager::new(
        Default::default(),
        template.cwd.clone(),
        ProjectConfig::for_project(&template.cwd),
        Arc::default(),
    ));
    let config = EffectiveAgentConfig::new(
        RunSettings {
            provider: template.provider.clone(),
            model: (*template.model).clone(),
            thinking: template.opts.thinking,
            fast: false,
            workflow: false,
        },
        AgentMode::Build,
    )
    .with_mode_def(Some(template.modes.current(&AgentMode::Build)));
    let manager = AgentManagerHandle::new(Default::default()).unwrap();
    let target = manager
        .create_root_with_config(Some(config), Vec::new(), None, |_| {
            Ok::<Box<dyn ActorBackend>, String>(Box::new(MockBackend::STRICT))
        })
        .await
        .unwrap();
    template
        .permissions
        .bind_journal(manager.journal(), None)
        .unwrap();
    coordinator
        .bind_permissions(template.permissions.clone())
        .unwrap();
    let provider = template.provider.clone();
    let model = (*template.model).clone();
    coordinator
        .bind_actor(
            target.clone(),
            Arc::new(move |_| {
                let prepared = PreparedProvider {
                    model: model.clone(),
                    provider: provider.clone(),
                };
                Box::pin(async move { Ok(prepared) })
            }),
            Arc::new(|_| {}),
        )
        .unwrap();
    TrustedTarget { target, template }
}

struct FakeCommandHost;

impl makima_commands::CommandHost for FakeCommandHost {
    fn request(
        &self,
        _request: makima_commands::HostRequest,
    ) -> makima_commands::CommandFuture<
        Result<makima_commands::HostResponse, makima_commands::CommandError>,
    > {
        Box::pin(async { Ok(makima_commands::HostResponse::Completed) })
    }
}

/// Waits on registry changes, not a poll, until {done} holds for the
/// commands {host}'s plugins have published.
fn wait_for_commands(
    host: &PluginHost,
    what: &str,
    done: impl Fn(&makima_commands::RegistrySnapshot) -> bool,
) {
    let subscription = host.command_registry().subscribe();
    smol::block_on(async {
        let mut generation = subscription.generation();
        while !done(&command_snapshot(host)) {
            generation = futures_lite::future::or(subscription.changed(generation), async {
                smol::Timer::after(HANG_GUARD).await;
                panic!("{what}")
            })
            .await;
        }
    });
}

/// Runs a timer set to fire after every 1ms timer the tests arm, so once it
/// has fired, any of theirs that was still live has fired too.
fn wait_for_later_timer(host: &PluginHost) {
    host.load_source(
        "later_timer",
        r#"
            makima.timer.set(0.005, function()
                makima.api.register_command({
                    name = "/later-timer-fired",
                    description = "later timer",
                    tui_only = false,
                    handler = function() end,
                })
            end)
        "#,
    )
    .unwrap();
    wait_for_commands(host, "later timer did not fire", |snapshot| {
        snapshot
            .commands()
            .iter()
            .any(|command| command.spec().name.as_ref() == "/later-timer-fired")
    });
}

fn command_snapshot(host: &PluginHost) -> makima_commands::RegistrySnapshot {
    let registry = host.command_registry();
    let target = registry.bind_target(
        makima_commands::TargetCapabilities::ALL,
        Arc::new(FakeCommandHost),
    );
    registry.snapshot_for(&target).unwrap()
}

fn test_coordinator(catalog: SessionOptionCatalog) -> SessionCoordinatorHandle {
    test_coordinator_with_options(catalog, Default::default())
}

fn test_coordinator_with_options(
    catalog: SessionOptionCatalog,
    persisted_options: BTreeMap<String, String>,
) -> SessionCoordinatorHandle {
    let checkpoint: Arc<dyn CheckpointWriter<SessionCheckpoint>> = ClaimingWriter::accept_all();
    test_coordinator_with_checkpoint(catalog, persisted_options, checkpoint)
}

fn test_coordinator_with_checkpoint(
    catalog: SessionOptionCatalog,
    persisted_options: BTreeMap<String, String>,
    checkpoint: Arc<dyn CheckpointWriter<SessionCheckpoint>>,
) -> SessionCoordinatorHandle {
    let id = MakimaId::generate();
    SessionCoordinatorHandle::register(SessionCoordinatorParams {
        session_id: id,
        catalog,
        definitions: builtin_option_definitions(
            &ModelId::new("test", "model"),
            [ModelId::new("test", "model")],
            false,
            false,
            false,
            makima_agent::ThinkingConfig::Off,
        ),
        persisted_options: StoredOptions {
            values: persisted_options,
            pending_fast_model: None,
        },
        model_policy: Arc::default(),
        checkpoint,
        mailbox: SessionMailbox::new(id),
    })
    .unwrap()
}

/// jit=true is exercised by the whole integration suite
/// (`tests/plugin_host/` boots hosts via `new`); only the O1
/// interpreter path needs its own coverage.
#[test]
fn with_jit_off_loads_builtins_and_registers_tools() {
    let reg = Arc::new(ToolRegistry::new());
    let mut host = PluginHost::with_jit(BUNDLE, Arc::clone(&reg), false, HostUi::Frontend).unwrap();
    host.load_builtins(&PluginsConfig::from_plugins(HashMap::new()))
        .unwrap();
    assert!(reg.has("glob"));
}

#[test]
fn global_and_project_init_session_options_coexist_with_stable_owners() {
    const GLOBAL_SOURCE: &str = r#"
            makima.api.register_session_option({
                id = "makima_init.global.choice",
                name = "Global choice",
                description = "Global init choice",
                category = "mode",
                values = { { value = "on", name = "On" } },
                initial_value = "on",
            })
        "#;
    const PROJECT_SOURCE: &str = r#"
            makima.api.register_session_option({
                id = "makima_init.project.choice",
                name = "Project choice",
                description = "Project init choice",
                category = "mode",
                values = { { value = "on", name = "On" } },
                initial_value = "on",
            })
        "#;

    smol::block_on(async {
        let host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
        host.send_run_init_lua_as(
            GLOBAL_SOURCE.to_owned(),
            "global/init.lua".to_owned(),
            Arc::from(GLOBAL_INIT_OWNER),
            None,
        )
        .unwrap();
        host.send_run_init_lua_as(
            PROJECT_SOURCE.to_owned(),
            "project/init.lua".to_owned(),
            Arc::from(PROJECT_INIT_OWNER),
            None,
        )
        .unwrap();
        let error = host
            .send_run_init_lua_as(
                "error('broken')".to_owned(),
                "global/init.lua".to_owned(),
                Arc::from(GLOBAL_INIT_OWNER),
                None,
            )
            .unwrap_err();
        assert!(matches!(
            error,
            PluginError::Lua { plugin, .. } if plugin == "global/init.lua"
        ));
        let coordinator = test_coordinator(host.event_handle().session_option_catalog());
        let snapshot = coordinator.read().options();

        for (id, expected_owner) in [
            ("makima_init.global.choice", GLOBAL_INIT_OWNER),
            ("makima_init.project.choice", PROJECT_INIT_OWNER),
        ] {
            let option = snapshot
                .options
                .iter()
                .find(|option| option.definition.id.as_ref() == id)
                .unwrap();
            assert!(matches!(
                &option.definition.owner,
                makima_agent::session::options::SessionOptionOwner::Plugin { plugin, .. }
                    if plugin.as_ref() == expected_owner
            ));
        }

        coordinator.close().await.unwrap();
    });
}

/// The second call sends `Shutdown` on a sender that is already
/// disconnected; it must swallow that error and keep rejecting work.
#[test]
fn session_option_load_reload_failure_and_unload_are_transactional() {
    const SOURCE: &str = r#"
            makima.api.register_session_option({
                id = "choice.value",
                name = "Choice",
                description = "Test choice",
                category = "mode",
                values = {
                    { value = "a", name = "A" },
                    { value = "b", name = "B" },
                },
                initial_value = "a",
                persistent = true,
            })
        "#;
    smol::block_on(async {
        let host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
        host.load_source("choice", SOURCE).unwrap();
        let coordinator = test_coordinator(host.event_handle().session_option_catalog());
        coordinator.set_option("choice.value", "b").await.unwrap();

        host.load_source("choice", SOURCE).unwrap();
        let current = || {
            coordinator
                .read()
                .options()
                .options
                .iter()
                .find(|option| option.definition.id.as_ref() == "choice.value")
                .unwrap()
                .current_value
                .to_string()
        };
        let generation = || {
            coordinator
                .read()
                .options()
                .options
                .iter()
                .find_map(|option| match &option.definition.owner {
                    makima_agent::session::options::SessionOptionOwner::Plugin {
                        plugin,
                        generation,
                    } if plugin.as_ref() == "choice" => Some(*generation),
                    _ => None,
                })
                .unwrap()
        };
        assert_eq!(current(), "b");
        let before_unload = generation();

        assert!(
            host.load_source(
                "choice",
                "makima.api.register_session_option({ id = 'bad' })"
            )
            .is_err()
        );
        assert_eq!(current(), "b");

        host.unload("choice").unwrap();
        assert!(
            coordinator
                .read()
                .options()
                .options
                .iter()
                .all(|option| option.definition.id.as_ref() != "choice.value")
        );
        host.load_source("choice", SOURCE).unwrap();
        assert!(generation() > before_unload);
        host.unload("choice").unwrap();
        coordinator.close().await.unwrap();
    });
}

#[test]
fn tool_conflict_preserves_plugin_catalog_and_commands() {
    const ORIGINAL: &str = r#"
            makima.api.register_tool({
                name = "original_tool",
                description = "Original tool",
                schema = { type = "object", properties = {}, additionalProperties = false },
                handler = function() return "ok" end,
            })
            makima.api.register_command({
                name = "/original",
                description = "Original command",
                tui_only = false,
                handler = function() end,
            })
            makima.api.register_session_option({
                id = "choice.original",
                name = "Original option",
                description = "Original option",
                category = "mode",
                values = {{ value = "on", name = "On" }},
                initial_value = "on",
            })
        "#;
    const CANDIDATE: &str = r#"
            makima.api.register_tool({
                name = "shared_tool",
                description = "Conflicting tool",
                schema = { type = "object", properties = {}, additionalProperties = false },
                handler = function() return "ok" end,
            })
            makima.api.register_command({
                name = "/candidate",
                description = "Candidate command",
                tui_only = false,
                handler = function() end,
            })
            makima.api.register_session_option({
                id = "choice.candidate",
                name = "Candidate option",
                description = "Candidate option",
                category = "mode",
                values = {{ value = "on", name = "On" }},
                initial_value = "on",
            })
        "#;
    smol::block_on(async {
        let registry = Arc::new(ToolRegistry::new());
        let host = PluginHost::new(BUNDLE, Arc::clone(&registry)).unwrap();
        host.load_source("choice", ORIGINAL).unwrap();
        host.load_source(
            "other",
            r#"
                makima.api.register_tool({
                    name = "shared_tool",
                    description = "Shared tool",
                    schema = { type = "object", properties = {}, additionalProperties = false },
                    handler = function() return "ok" end,
                })
                "#,
        )
        .unwrap();
        let coordinator = test_coordinator(host.event_handle().session_option_catalog());

        assert!(matches!(
            host.load_source("choice", CANDIDATE),
            Err(PluginError::NameConflict { .. })
        ));
        assert!(registry.has("original_tool"));
        assert!(registry.has("shared_tool"));
        let commands = command_snapshot(&host);
        assert!(
            commands
                .commands()
                .iter()
                .any(|command| command.spec().name.as_ref() == "/original")
        );
        assert!(
            commands
                .commands()
                .iter()
                .all(|command| command.spec().name.as_ref() != "/candidate")
        );
        assert!(
            coordinator
                .read()
                .options()
                .options
                .iter()
                .any(|option| option.definition.id.as_ref() == "choice.original")
        );
        assert!(
            coordinator
                .read()
                .options()
                .options
                .iter()
                .all(|option| option.definition.id.as_ref() != "choice.candidate")
        );
        coordinator.close().await.unwrap();
    });
}

async fn option_checkpoint_bound<T>(future: impl Future<Output = T>) -> T {
    futures_lite::future::race(future, async {
        smol::Timer::after(HANG_GUARD).await;
        panic!("{OPTION_CHECKPOINT_TIMEOUT}");
    })
    .await
}

fn staged_option_coordinator(
    catalog: SessionOptionCatalog,
    claim_first: bool,
) -> (
    SessionCoordinatorHandle,
    Arc<StagedOptionCheckpoint>,
    flume::Receiver<CheckpointPublication>,
    flume::Sender<()>,
) {
    let (reached, entered) = flume::bounded(1);
    let (release, released) = flume::bounded(1);
    let writer = Arc::new(StagedOptionCheckpoint {
        gate: Mutex::new(Some(OptionCheckpointGate {
            reached,
            release: released,
            claim_first,
        })),
        durable: Arc::default(),
    });
    let coordinator = test_coordinator_with_checkpoint(catalog, BTreeMap::new(), writer.clone());
    (coordinator, writer, entered, release)
}

fn assert_option_publication(
    coordinator: &SessionCoordinatorHandle,
    target: &TrustedTarget,
    writer: &StagedOptionCheckpoint,
    published: bool,
) {
    assert_eq!(
        coordinator.read().options().enabled(YOLO_OPTION_ID),
        published
    );
    assert_eq!(
        target.template.permissions.snapshot().yolo,
        published.then_some(true)
    );
    let journal = target.target.manager().journal().snapshot();
    assert_eq!(
        journal.state.iter().any(|record| matches!(
            record.change,
            StateChange::Rules {
                yolo: Some(true),
                ..
            }
        )),
        published,
    );
    let durable = writer.durable.lock().unwrap();
    assert_eq!(
        durable
            .as_ref()
            .is_some_and(|checkpoint| checkpoint.options.enabled(YOLO_OPTION_ID)),
        published
    );
}

#[test_case(false, false, false; "cancel_before_claim")]
#[test_case(true, false, false; "unload_before_claim")]
#[test_case(false, true, false; "cancel_after_claim")]
#[test_case(true, true, false; "unload_after_claim")]
#[test_case(false, false, true; "origin_child_detached_before_claim")]
#[test_case(false, true, true; "origin_child_detached_after_claim")]
fn agent_set_option_keeps_invocation_publication_owner(
    unload: bool,
    claim_first: bool,
    detach_origin: bool,
) {
    smol::block_on(async {
        let host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
        host.load_source(OPTION_OWNER, "").unwrap();
        let handle = host.event_handle();
        let (coordinator, writer, entered, release) =
            staged_option_coordinator(handle.session_option_catalog(), claim_first);
        let target = option_target(&coordinator).await;
        handle.install_orchestration_services(Arc::new(OptionTarget(target.clone())));
        let (trigger, cancel) = CancelToken::new();
        let (owner_tx, owner_rx) = flume::bounded(1);
        let (result_tx, result_rx) = flume::bounded(1);
        let invocation_target = if detach_origin {
            let config = target.target.effective_config().unwrap().unwrap();
            let child = target
                .target
                .manager()
                .spawn_child_trusted_with_config(
                    &target.target,
                    (*config).clone(),
                    Default::default(),
                    Vec::new(),
                    None,
                    |_| Ok::<Box<dyn ActorBackend>, String>(Box::new(MockBackend::STRICT)),
                )
                .await
                .unwrap();
            TrustedTarget {
                target: child,
                template: target.template.clone(),
            }
        } else {
            target.clone()
        };
        let origin = invocation_target.target.clone();
        handle
            .lanes
            .tx
            .send(Request::Provider {
                cancel,
                job: Box::new(move |lua| {
                    Box::pin(async move {
                        let owner =
                            crate::orchestration::plugin_authority(&lua, Arc::from(OPTION_OWNER));
                        bind_plugin_owner(&lua, Arc::from(OPTION_OWNER), owner.clone()).unwrap();
                        owner_tx.send(owner).unwrap();
                        let ctx = LuaCtx::trusted_context(
                            &lua,
                            invocation_target,
                            Arc::from(OPTION_OWNER),
                        );
                        let env = lua.create_table().unwrap();
                        let makima = lua.create_table().unwrap();
                        makima
                            .set("agent", create_agent_table(&lua).unwrap())
                            .unwrap();
                        env.set("makima", makima).unwrap();
                        env.set("ctx", ctx).unwrap();
                        env.set_metatable(Some({
                            let metatable = lua.create_table().unwrap();
                            metatable.set("__index", lua.globals()).unwrap();
                            metatable
                        }))
                        .unwrap();
                        let result = lua
                            .load(OPTION_SET_SOURCE)
                            .set_environment(env)
                            .eval_async::<(Option<bool>, Option<String>)>()
                            .await;
                        let _ = result_tx.send(result);
                    })
                }),
            })
            .unwrap();
        let owner = option_checkpoint_bound(owner_rx.recv_async())
            .await
            .unwrap();
        let publication = option_checkpoint_bound(futures_lite::future::race(
            async { entered.recv_async().await.unwrap() },
            async {
                let result = result_rx.recv_async().await;
                panic!("session option invocation exited before checkpoint: {result:?}");
            },
        ))
        .await;
        if detach_origin {
            let incarnation = origin.incarnation().unwrap();
            origin.manager().detach_incarnation(&incarnation).unwrap();
            assert!(
                origin
                    .manager()
                    .actor_for_incarnation(&incarnation)
                    .is_err()
            );
            assert_eq!(publication.is_cancelled(), !claim_first);
            release.send(()).unwrap();
        } else if unload {
            let (reply, unloaded) = flume::bounded(1);
            handle
                .lanes
                .tx
                .send(Request::ClearPlugin {
                    plugin: Arc::from(OPTION_OWNER),
                    reply,
                })
                .unwrap();
            option_checkpoint_bound(async {
                while owner.is_alive() {
                    smol::future::yield_now().await;
                }
                if !claim_first {
                    publication.cancelled().await;
                }
            })
            .await;
            let error = option_checkpoint_bound(unloaded.recv_async())
                .await
                .unwrap()
                .unwrap_err();
            let PluginError::Unload { plugin, error } = error else {
                panic!("expected transactional session option unload failure");
            };
            assert_eq!(plugin, OPTION_OWNER);
            assert_eq!(
                error,
                SessionCoordinatorError::SessionBusy(coordinator.session_id()).to_string(),
            );
            assert!(!owner.is_alive());
            assert_eq!(publication.is_cancelled(), !claim_first);
            release.send(()).unwrap();
        } else {
            trigger.cancel();
            assert_eq!(publication.is_cancelled(), !claim_first);
            release.send(()).unwrap();
        }
        option_checkpoint_bound(coordinator.read().wait_unreserved()).await;
        host.drain_tasks_for_test();
        if unload || detach_origin {
            let result = option_checkpoint_bound(result_rx.recv_async())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(result.0, claim_first.then_some(true));
            assert_eq!(result.1.is_some(), !claim_first);
        }
        assert_option_publication(&coordinator, &target, &writer, claim_first);
        if unload {
            host.unload(OPTION_OWNER).unwrap();
            assert_option_publication(&coordinator, &target, &writer, claim_first);
        }
        coordinator.close().await.unwrap();
        target.target.manager().shutdown(HANG_GUARD).await;
    });
}

#[test_case(false; "drop_before_claim")]
#[test_case(true; "drop_after_claim")]
fn dropped_event_handle_option_request_preserves_publication_order(claim_first: bool) {
    smol::block_on(async {
        let host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
        let handle = host.event_handle();
        let (coordinator, writer, entered, release) =
            staged_option_coordinator(handle.session_option_catalog(), claim_first);
        let target = option_target(&coordinator).await;
        let mut request =
            Box::pin(handle.set_session_option(coordinator.clone(), YOLO_OPTION_ID, ENABLED_VALUE));
        assert!(poll_once(&mut request).await.is_none());
        let publication = option_checkpoint_bound(entered.recv_async()).await.unwrap();
        drop(request);
        assert_eq!(publication.is_cancelled(), !claim_first);
        release.send(()).unwrap();
        option_checkpoint_bound(coordinator.read().wait_unreserved()).await;
        host.drain_tasks_for_test();
        assert_option_publication(&coordinator, &target, &writer, claim_first);
        coordinator.close().await.unwrap();
        target.target.manager().shutdown(HANG_GUARD).await;
    });
}

#[test]
fn dropped_event_handle_option_request_cancels_before_runtime_dispatch() {
    smol::block_on(async {
        let (tx, rx) = flume::unbounded();
        let handle = crate::test_support::hostless_handle(tx, flume::unbounded().0);
        let coordinator = test_coordinator(SessionOptionCatalog::default());
        let mut request =
            Box::pin(handle.set_session_option(coordinator.clone(), YOLO_OPTION_ID, ENABLED_VALUE));
        assert!(poll_once(&mut request).await.is_none());
        drop(request);
        let Request::SetSessionOption {
            publication,
            cancel,
            ..
        } = rx.recv().unwrap()
        else {
            panic!("expected a session option request");
        };
        assert!(publication.is_cancelled());
        assert!(!cancel.claim_publication(&publication));
        assert!(!coordinator.read().options().enabled(YOLO_OPTION_ID));
        coordinator.close().await.unwrap();
    });
}

#[test]
fn event_handle_validates_and_commits_session_option() {
    const SOURCE: &str = r#"
            makima.api.register_session_option({
                id = "choice.value",
                name = "Choice",
                description = "Test choice",
                category = "mode",
                values = {
                    { value = "a", name = "A" },
                    { value = "b", name = "B" },
                },
                initial_value = "a",
                validate = function(value) return value == "b", "expected b" end,
            })
        "#;

    smol::block_on(async {
        let host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
        host.load_source("choice", SOURCE).unwrap();
        let handle = host.event_handle();
        let coordinator = test_coordinator(handle.session_option_catalog());

        let snapshot = handle
            .set_session_option(coordinator.clone(), "choice.value", "b")
            .await
            .unwrap();

        assert_eq!(
            snapshot
                .options
                .iter()
                .find(|option| option.definition.id.as_ref() == "choice.value")
                .unwrap()
                .current_value
                .as_ref(),
            "b"
        );
        coordinator.close().await.unwrap();
    });
}

#[test_case(false; "unload_receipt_failure")]
#[test_case(true; "load_and_unload_receipt_failures")]
fn unload_failure_clears_generic_state_and_can_retry_session_options(fail_load: bool) {
    const SAVE_FAILURE: &str = "deterministic option save failure";
    const VALIDATION_FAILURE: &str = "validator remains active";
    const SOURCE: &str = r#"
            makima.api.register_tool({
                name = "choice_tool",
                description = "Test tool",
                schema = { type = "object", properties = {}, additionalProperties = false },
                handler = function() return "ok" end,
            })
            makima.api.register_session_option({
                id = "choice.value",
                name = "Choice",
                description = "Test choice",
                category = "mode",
                values = {
                    { value = "a", name = "A" },
                    { value = "b", name = "B" },
                },
                initial_value = "a",
                validate = function(value)
                    if value == "b" then return false, "validator remains active" end
                    return true
                end,
            })
        "#;
    smol::block_on(async {
        let registry = Arc::new(ToolRegistry::new());
        let host = PluginHost::new(BUNDLE, Arc::clone(&registry)).unwrap();
        let fail = Arc::new(AtomicBool::new(fail_load));
        let (saved, receipts) = flume::unbounded();
        let checkpoint: Arc<dyn CheckpointWriter<SessionCheckpoint>> = {
            let fail = Arc::clone(&fail);
            Arc::new(move |request: CheckpointRequest<SessionCheckpoint>| {
                let fail = Arc::clone(&fail);
                let saved = saved.clone();
                Box::pin(async move {
                    if fail.load(Ordering::Relaxed) {
                        Err(CheckpointError::Save {
                            session_id: request.session_id,
                            message: Arc::from(SAVE_FAILURE),
                        })
                    } else {
                        saved
                            .send(CheckpointAck::for_request(&request))
                            .map_err(|_| CheckpointError::Closed(request.session_id))?;
                        Ok(CheckpointAck::for_request(&request))
                    }
                }) as CheckpointFuture
            })
        };
        let coordinator = test_coordinator_with_checkpoint(
            host.event_handle().session_option_catalog(),
            Default::default(),
            checkpoint,
        );
        host.load_source("choice", SOURCE).unwrap();
        assert!(registry.has("choice_tool"));
        assert_eq!(receipts.try_recv().is_err(), fail_load);
        let rejected = host
            .event_handle()
            .set_session_option(coordinator.clone(), "choice.value", "b")
            .await
            .unwrap_err();
        assert!(rejected.to_string().contains(VALIDATION_FAILURE));
        assert!(
            coordinator
                .read()
                .options()
                .options
                .iter()
                .any(|option| option.definition.id.as_ref() == "choice.value")
        );
        fail.store(true, Ordering::Relaxed);
        let error = host.unload("choice").unwrap_err();
        assert!(matches!(error, PluginError::Unload { error, .. } if error.contains(SAVE_FAILURE)));
        assert!(!registry.has("choice_tool"));
        assert!(
            coordinator
                .read()
                .options()
                .options
                .iter()
                .all(|option| option.definition.id.as_ref() != "choice.value")
        );
        fail.store(false, Ordering::Relaxed);
        host.unload("choice").unwrap();
        assert_eq!(
            receipts.try_recv().unwrap().session_id,
            coordinator.session_id()
        );
        coordinator.close().await.unwrap();
    });
}

#[test]
fn independent_plugin_hosts_do_not_share_session_option_catalogs() {
    const FIRST: &str = r#"
            makima.api.register_session_option({
                id = "choice.value",
                name = "Choice",
                description = "First choice",
                category = "mode",
                values = {{ value = "a", name = "A" }},
                initial_value = "a",
            })
        "#;
    const SECOND: &str = r#"
            makima.api.register_session_option({
                id = "choice.value",
                name = "Choice",
                description = "Second choice",
                category = "mode",
                values = {{ value = "b", name = "B" }},
                initial_value = "b",
            })
        "#;
    smol::block_on(async {
        let first_host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
        let second_host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
        first_host.load_source("choice", FIRST).unwrap();
        second_host.load_source("choice", SECOND).unwrap();

        let first = test_coordinator(first_host.event_handle().session_option_catalog());
        let second = test_coordinator(second_host.event_handle().session_option_catalog());
        let option = |coordinator: &SessionCoordinatorHandle| {
            coordinator
                .read()
                .options()
                .options
                .iter()
                .find(|option| option.definition.id.as_ref() == "choice.value")
                .cloned()
                .unwrap()
        };
        assert_eq!(option(&first).current_value.as_ref(), "a");
        assert_eq!(
            option(&first).definition.description.as_ref(),
            "First choice"
        );
        assert_eq!(option(&second).current_value.as_ref(), "b");
        assert_eq!(
            option(&second).definition.description.as_ref(),
            "Second choice"
        );

        first.close().await.unwrap();
        second.close().await.unwrap();
    });
}

#[test]
fn bash_auto_mode_persisted_value_wins_over_plugin_default() {
    smol::block_on(async {
        let host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
        let source = BUNDLE.file("bash", PLUGIN_INIT).unwrap();
        let mut opts = serde_json::Map::new();
        opts.insert("auto_mode".to_string(), serde_json::json!(true));
        host.load_source_with_opts("bash", source, opts).unwrap();

        let coordinator = test_coordinator_with_options(
            host.event_handle().session_option_catalog(),
            BTreeMap::from([("bash.auto_mode".to_string(), "disabled".to_string())]),
        );
        let option = coordinator
            .read()
            .options()
            .options
            .iter()
            .find(|option| option.definition.id.as_ref() == "bash.auto_mode")
            .cloned()
            .unwrap();
        assert_eq!(option.current_value.as_ref(), "disabled");
        coordinator.close().await.unwrap();
    });
}

#[test]
fn begin_shutdown_rejects_later_loads_and_is_idempotent() {
    let mut host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
    host.begin_shutdown();
    assert!(host.load_source("late", "return {}").is_err());
    host.begin_shutdown();
    assert!(host.load_source("later", "return {}").is_err());
}

/// Regression for the exit drain in `runtime::spawn`. An `EventHandle`
/// clone keeps queued requests alive after the Lua thread exits, and
/// dispatch prefers the priority lane, so a bulk request queued behind
/// `Shutdown` is never served. Without the drain its reply sender lives
/// forever and `collect_prompt_slots` blocks; with it, the call falls
/// back to defaults right away.
#[test]
fn live_event_handle_does_not_hang_after_begin_shutdown() {
    let mut host = prompt_host();
    host.load_source(
        "hinted",
        r#"makima.api.register_prompt_hint({ slot = "tool_usage", content = "live" })"#,
    )
    .unwrap();
    let handle = host.event_handle();
    host.begin_shutdown();

    let slots = handle.collect_prompt_slots();
    assert!(
        contents(&slots, SYSTEM, TOOL_USAGE).is_empty(),
        "dead host must yield defaults, not real slots"
    );

    drop(host);
    let slots = handle.collect_prompt_slots();
    assert!(contents(&slots, SYSTEM, TOOL_USAGE).is_empty());
}

/// A host with the bundled prompt templates, which hints need to land in.
fn prompt_host() -> PluginHost {
    let host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
    let source = BUNDLE.file(PROMPTS_PLUGIN, PLUGIN_INIT).unwrap();
    host.load_source(PROMPTS_PLUGIN, source).unwrap();
    host
}

/// Load `src` as one plugin beside the bundled templates, collect resolved slots.
/// Panics on failure; use `load_err` to inspect errors.
fn slots_from(plugin: &str, src: &str) -> (PluginHost, ResolvedSlots) {
    let host = prompt_host();
    host.load_source(plugin, src).unwrap();
    let slots = host.event_handle().collect_prompt_slots();
    (host, slots)
}

fn contents<'a>(slots: &'a ResolvedSlots, template: &str, slot: &str) -> Vec<&'a str> {
    slots
        .get(template, slot)
        .iter()
        .map(|e| e.content.as_str())
        .collect()
}

#[test_case("/memory")]
#[test_case("/goal")]
#[test_case("/usage")]
fn builtin_registers_command(command: &str) {
    let reg = Arc::new(ToolRegistry::new());
    let host = PluginHost::with_all_builtins(BUNDLE, Arc::clone(&reg)).unwrap();
    let snap = command_snapshot(&host);
    let found = snap
        .commands()
        .iter()
        .any(|c| c.spec().name.as_ref() == command);
    assert!(
        found,
        "Expected {command} command, found: {:?}",
        snap.commands()
            .iter()
            .map(|c| c.spec().name.as_ref())
            .collect::<Vec<_>>()
    );
}

#[test]
fn plugin_replacement_changes_tool_binding() {
    let registry = Arc::new(ToolRegistry::new());
    let mut host = PluginHost::new(BUNDLE, Arc::clone(&registry)).unwrap();
    let names = [
        "read",
        "glob",
        "grep",
        "index",
        "webfetch",
        "websearch",
        "skill",
        "todo_write",
        "question",
        "plan_submit_tool",
        "task",
    ];
    host.load_builtins(&PluginsConfig {
        enabled: true,
        names: names.iter().map(|name| (*name).into()).collect(),
        opts: HashMap::new(),
    })
    .unwrap();
    let original = registry.get("read").unwrap();
    let unchanged = registry.get("glob").unwrap();
    host.load_source(
            "read",
            r#"makima.api.register_tool({name = "read", description = "probe", schema = {type = "object", properties = {}}, handler = function() return "ok" end})"#,
        )
        .unwrap();
    assert!(!Arc::ptr_eq(
        &original.tool,
        &registry.get("read").unwrap().tool
    ));
    assert!(Arc::ptr_eq(
        &unchanged.tool,
        &registry.get("glob").unwrap().tool
    ));
}

#[test]
fn command_argument_requests_keep_only_latest_pending() {
    let (tx, rx) = flume::unbounded();
    let handle = crate::test_support::hostless_handle(tx.clone(), tx);
    let request = |arg: &str| {
        handle.collect_command_argument_items(
            CommandArgumentContext {
                command: Arc::from("/deploy"),
                plugin: Arc::from("deploy"),
                args: format!("/deploy {arg}"),
                arg: arg.to_string(),
                index: 0,
                mode: "build".to_string(),
                session: 1,
                generation: 1,
                command_generation: 0,
                argument_name: None,
                argument_kind: None,
                preceding_arguments: Arc::from([]),
            },
            makima_agent::CancelToken::none(),
        )
    };

    let first_reply = request("a").unwrap();
    let stale_reply = request("ab").unwrap();
    let latest_reply = request("abc").unwrap();
    let active = match rx.recv().unwrap() {
        Request::CollectCommandArgumentItems(work) => work,
        _ => panic!("expected command argument request"),
    };
    active.finish(|request| {
        let _ = request.reply.send(Vec::new());
    });
    let pending = match rx.recv().unwrap() {
        Request::CollectCommandArgumentItems(work) => work,
        _ => panic!("expected command argument request"),
    };
    assert_eq!(pending.value().context.arg, "abc");
    pending.finish(|request| {
        let _ = request.reply.send(Vec::new());
    });

    assert!(first_reply.recv().is_err());
    assert!(stale_reply.recv().is_err());
    assert_eq!(latest_reply.recv().unwrap(), Vec::new());
    assert!(rx.try_recv().is_err());
}

#[test]
fn splash_requests_coalesce_across_handle_clones() {
    let (tx, rx) = flume::unbounded();
    let handle = crate::test_support::hostless_handle(tx.clone(), tx);
    let clone = handle.clone();
    let request = |width| {
        let (reply, wake) = flume::bounded(1);
        (
            SplashFrameRequest {
                width,
                height: 5,
                elapsed_secs: 1.0,
                fade: 0.0,
                reply,
            },
            wake,
        )
    };
    let (first, first_wake) = request(10);
    let (stale, stale_wake) = request(20);
    let (latest, latest_wake) = request(30);

    assert!(handle.lanes.splash_frames.submit(first));
    assert!(clone.lanes.splash_frames.submit(stale));
    assert!(handle.lanes.splash_frames.submit(latest));
    let active = match rx.recv().unwrap() {
        Request::SplashFrame(work) => work,
        _ => panic!("expected splash frame"),
    };
    active.finish(|request| {
        let _ = request.reply.send(None);
    });
    let pending = match rx.recv().unwrap() {
        Request::SplashFrame(work) => work,
        _ => panic!("expected splash frame"),
    };
    assert_eq!(pending.value().width, 30);
    pending.finish(|request| {
        let _ = request.reply.send(None);
    });

    assert!(first_wake.recv().is_err());
    assert!(stale_wake.recv().is_err());
    assert!(latest_wake.recv().unwrap().is_none());
    assert!(rx.try_recv().is_err());
}

#[test]
fn splash_pull_wakes_unknown_when_transport_closes() {
    let (tx, rx) = flume::unbounded();
    let handle = crate::test_support::hostless_handle(tx.clone(), tx);
    let pull = thread::spawn(move || handle.splash_pull(10, 5, 1.0, 0.0));
    let work = match rx.recv().unwrap() {
        Request::SplashFrame(work) => work,
        _ => panic!("expected splash frame"),
    };

    drop(work);
    assert!(matches!(pull.join().unwrap(), SplashPull::Unknown));
}

#[test]
fn multiple_plugins_register_independent_commands() {
    let reg = Arc::new(ToolRegistry::new());
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
    host.load_source(
        "plugin_a",
        r#"
            makima.api.register_command({
                name = "/alpha",
                description = "from a",
                tui_only = false,
                handler = function() end,
            })
            "#,
    )
    .unwrap();
    host.load_source(
        "plugin_b",
        r#"
            makima.api.register_command({
                name = "/beta",
                description = "from b",
                tui_only = false,
                handler = function() end,
            })
            "#,
    )
    .unwrap();

    let snap = command_snapshot(&host);
    assert_eq!(snap.commands().len(), 2);
    let names: Vec<&str> = snap
        .commands()
        .iter()
        .map(|c| c.spec().name.as_ref())
        .collect();
    assert!(names.contains(&"/alpha"));
    assert!(names.contains(&"/beta"));
}

#[test]
fn register_command_adds_missing_leading_slash() {
    let host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
    host.load_source(
        "noslash",
        r#"
            makima.api.register_command({
                name = "hello",
                description = "no slash",
                tui_only = false,
                handler = function() end,
            })
            "#,
    )
    .unwrap();

    let snap = command_snapshot(&host);
    assert_eq!(snap.commands().len(), 1);
    assert_eq!(snap.commands()[0].spec().name.as_ref(), "/hello");
}

#[test]
fn provider_usage_publication_updates_mirror_before_callback_and_unload_cleans_it() {
    use crate::{ProviderUsageSnapshot, UiAction};

    let host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
    host.load_source(
        "usage_observer",
        r#"
            makima.usage.on_change(function(snapshot)
                local current = makima.usage.get()
                if current.provider_id == snapshot.provider_id
                    and current.status == snapshot.status then
                    makima.notify("usage:" .. current.status)
                end
            end)
            "#,
    )
    .unwrap();
    let handle = host.event_handle();
    let actions = host.ui_action_rx();
    let snapshot = ProviderUsageSnapshot {
        provider_id: "anthropic".into(),
        provider: "Anthropic".into(),
        model: "claude-sonnet-4-5".into(),
        status: "unsupported".into(),
        limits: Vec::new(),
        plan: None,
        error: None,
    };

    assert!(
        handle.provider_usage_changed(snapshot.clone(), Some(crate::ProviderUsageInvalidation(1)),)
    );
    assert!(matches!(
        actions.recv_timeout(HANG_GUARD),
        Ok(UiAction::Notice { text: message, .. }) if message == "usage:unsupported"
    ));
    assert!(matches!(
        actions.recv_timeout(HANG_GUARD),
        Ok(UiAction::ProviderUsageAck(crate::ProviderUsageAck {
            invalidation: crate::ProviderUsageInvalidation(1),
            ..
        }))
    ));

    host.unload("usage_observer").unwrap();
    assert!(handle.provider_usage_changed(snapshot, Some(crate::ProviderUsageInvalidation(2)),));
    assert!(
        matches!(
            actions.recv_timeout(HANG_GUARD),
            Ok(UiAction::ProviderUsageAck(crate::ProviderUsageAck {
                invalidation: crate::ProviderUsageInvalidation(2),
                ..
            }))
        ),
        "post-unload invalidation must ack without a Flash from the unloaded callback"
    );
}

/// The host hides provider-scoped bar items from a provider change until the
/// snapshot is acknowledged. Every session reports changes into one channel,
/// so one can arrive while the focused provider, and its figures, stay.
#[test_case(USAGE_PROVIDER, "5h30%" ; "same_provider_keeps_its_figures")]
#[test_case("provider:2:0", "5h30%" ; "new_instance_keeps_the_figures")]
#[test_case("other:2:0", "" ; "other_provider_clears_them")]
fn usage_figures_survive_only_a_refresh_of_their_provider(provider_id: &str, expected: &str) {
    use crate::{ProviderUsageInvalidation, ProviderUsageLimit, ProviderUsageWindow, UiAction};

    const INVALIDATION: ProviderUsageInvalidation = ProviderUsageInvalidation(1);

    let mut host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
    host.load_builtins(&PluginsConfig {
        enabled: true,
        names: vec!["usage".into()],
        opts: HashMap::new(),
    })
    .unwrap();
    let handle = host.event_handle();
    let actions = host.ui_action_rx();
    let wait_for = |wanted: fn(&UiAction) -> bool| {
        while !wanted(&actions.recv_timeout(HANG_GUARD).expect("UI action")) {}
    };
    let snapshot = |provider_id: &str, status: &str, limits| crate::ProviderUsageSnapshot {
        provider_id: provider_id.into(),
        provider: "Provider".into(),
        model: "model".into(),
        status: status.into(),
        limits,
        plan: None,
        error: None,
    };
    handle.fire_autocmd("SessionFocusChanged", serde_json::json!({}));
    wait_for(|action| matches!(action, UiAction::UsageFetch { .. }));

    let limit = ProviderUsageLimit {
        window: ProviderUsageWindow::Hours { value: 5 },
        percentage: Some(30),
        reset_at_ms: None,
        detail: None,
        ui_shortname_hint: None,
    };
    handle.provider_usage_changed(snapshot(USAGE_PROVIDER, "ready", vec![limit]), None);
    handle.provider_usage_changed(
        snapshot(provider_id, "loading", Vec::new()),
        Some(INVALIDATION),
    );
    wait_for(
        |action| matches!(action, UiAction::ProviderUsageAck(ack) if ack.invalidation == INVALIDATION),
    );

    let shown: String = host
        .bar_reader()
        .load_full()
        .items
        .iter()
        .flat_map(|entry| &entry.item.content)
        .filter_map(|span| match &span.kind {
            BarSpanKind::Text(text) => Some(text.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(shown, expected);
}

/// End-to-end: a plugin registers a keymap override, the override is published
/// to the snapshot, EventHandle::run_keybind_callback dispatches the request,
/// the runtime resolves the Function by id from the registry, and the callback
/// executes with an observable side effect. This is the load-bearing path the
/// dispatch reorder and the dead-host fallback rest on; unit tests only cover
/// the layers in isolation.
#[test]
fn keybind_callback_runs_end_to_end() {
    let host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
    host.load_source(
        "kb",
        r#"
            makima.keymap.set("n", "<C-g>", function()
                makima.api.register_command({
                    name = "/fired",
                    description = "callback ran",
                    tui_only = false,
                    handler = function() end,
                })
            end, { desc = "test override" })
            "#,
    )
    .unwrap();

    let snap = host.keymap_reader().load();
    assert_eq!(snap.entries.len(), 1, "override published to snapshot");
    let entry = &snap.entries[0];
    assert_eq!(entry.desc, "test override");
    assert!(
        command_snapshot(&host).commands().is_empty(),
        "callback has not fired yet"
    );

    let handle = host.event_handle();
    handle.run_keybind_callback(entry.id, None);

    wait_for_commands(&host, "keybind callback did not fire", |snapshot| {
        snapshot
            .commands()
            .iter()
            .any(|c| c.spec().name.as_ref() == "/fired")
    });
}

#[test]
fn slots_prompts_and_status_hints_replace_transactionally() {
    const OLD: &str = r#"
            makima.api.declare_slot("transaction.slot", function() return "old slot" end)
            makima.api.set_prompt({ slot = "identity", content = function() return "old prompt" end })
            makima.ui.set_status_hint({ { "o", "old hint" } })
        "#;
    const FAILED: &str = r#"
            makima.api.declare_slot("transaction.slot", function() return "candidate slot" end)
            makima.api.set_prompt({ slot = "identity", content = function() return "candidate prompt" end })
            makima.ui.set_status_hint({ { "c", "candidate hint" } })
            error("reject candidate")
        "#;

    let host = prompt_host();
    host.load_source("transaction", OLD).unwrap();
    assert!(host.load_source("transaction", FAILED).is_err());

    let slots = host.event_handle().collect_prompt_slots();
    assert_eq!(contents(&slots, SYSTEM, IDENTITY), ["old prompt"]);
    let hints = host.hint_reader().load_full();
    assert_eq!(hints.entries.len(), 1);
    assert_eq!(hints.entries[0].1, vec![("o".into(), "old hint".into())]);

    host.load_source("transaction", "return true").unwrap();
    let slots = host.event_handle().collect_prompt_slots();
    assert!(contents(&slots, SYSTEM, IDENTITY).is_empty());
    assert!(host.hint_reader().load_full().entries.is_empty());
}

#[test]
fn keymap_deletion_is_transactional_across_owners() {
    const BINDING: &str = r#"
            makima.keymap.set("n", "<C-p>", function() end, { desc = "bundled mapping" })
        "#;
    const FAILED_DELETE: &str = r#"
            makima.keymap.del("n", "<C-p>")
            error("reject deletion")
        "#;

    let host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
    host.load_source("sessions", BINDING).unwrap();
    assert_eq!(
        host.keymap_reader().load().entries[0].plugin.as_ref(),
        "sessions"
    );

    assert!(host.load_source("user", FAILED_DELETE).is_err());
    let keymaps = host.keymap_reader().load();
    assert_eq!(keymaps.entries.len(), 1);
    assert_eq!(keymaps.entries[0].plugin.as_ref(), "sessions");
    drop(keymaps);

    host.load_source("user", r#"makima.keymap.del("n", "<C-p>")"#)
        .unwrap();
    assert!(host.keymap_reader().load().entries.is_empty());
}

/// {key} as a Lua literal.
fn lua_key(key: Option<&str>) -> String {
    key.map_or_else(|| LUA_NIL.to_owned(), |key| format!("{key:?}"))
}

/// Loads {plugins} in order, then asserts in another plugin that
/// `makima.keymap.chord(action)` is {expected}, or nil.
fn chord_after_all(plugins: &[(&str, &str)], action: &str, expected: Option<&str>) -> PluginHost {
    let host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
    for (name, source) in plugins {
        host.load_source(name, source).unwrap();
    }
    let expected = lua_key(expected);
    host.load_source(
        "probe",
        &format!(
            r#"local key = makima.keymap.chord("{action}")
            assert(key == {expected}, tostring(key))"#
        ),
    )
    .unwrap();
    host
}

/// Loads {init} as the user's `init.lua`, then asserts the key of {action}.
fn chord_after(init: &str, action: &str, expected: Option<&str>) -> PluginHost {
    chord_after_all(&[(USER, init)], action, expected)
}

#[test_case("", "copy_prompt", Some("Ctrl+Y") ; "default")]
#[test_case(r#"makima.keymap.set("n", "<M-c>", "copy_prompt")"#, "copy_prompt", Some("Alt+C") ; "moved")]
#[test_case(r#"makima.keymap.set("n", "<C-y>", function() end)"#, "copy_prompt", None ; "replaced")]
#[test_case(r#"makima.keymap.del("n", "<C-S-y>")"#, "cut_prompt", None ; "released")]
#[test_case(r#"makima.keymap.set("n", "<C-t>", function() end, { name = "todo_toggle" })"#, "todo_toggle", Some("Ctrl+T") ; "named_keymap")]
#[test_case("", "no_such_action", None ; "unknown")]
fn chord_names_the_key_of_an_action(init: &str, action: &str, expected: Option<&str>) {
    chord_after(init, action, expected);
}

#[test]
fn a_keymap_to_an_action_moves_it_off_its_default_key() {
    let host = chord_after(
        r#"makima.keymap.set("n", "<M-c>", "copy_prompt")"#,
        "copy_prompt",
        Some("Alt+C"),
    );
    let keymaps = host.keymap_reader().load();
    assert_eq!(
        keymaps.bound(KeyCode::Char('c'), KeyModifiers::ALT),
        Some(Bound::Action(BuiltinAction::CopyPrompt))
    );
    assert_eq!(
        keymaps.bound(KeyCode::Char('y'), KeyModifiers::CONTROL),
        None
    );
}

#[test_case("plan_toggle", None ; "the_default")]
#[test_case("todo_toggle", None ; "the_bundled_function")]
fn del_once_from_init_lua_frees_a_key_of_both(action: &str, expected: Option<&str>) {
    let user = r#"makima.keymap.del("n", "<C-t>")"#;
    chord_after_all(&[(USER, user), (BUNDLED, TODO_PLUGIN)], action, expected);
}

#[test_case("plan_toggle", Some("Ctrl+T") ; "the_default")]
#[test_case("todo_toggle", None ; "the_bundled_function")]
fn init_lua_keeps_only_the_default_on_a_key(action: &str, expected: Option<&str>) {
    let user = r#"makima.keymap.set("n", "<C-t>", "plan_toggle")"#;
    chord_after_all(&[(USER, user), (BUNDLED, TODO_PLUGIN)], action, expected);
}

#[test_case(r#"makima.keymap.set("n", "<M-d>", "copy_prompt")"#, "copy_prompt", Some("Alt+D") ; "a_move_over_another_owner")]
#[test_case(r#"makima.keymap.del("n", "<C-S-y>")"#, "cut_prompt", None ; "a_deletion")]
fn chord_is_final_while_a_plugin_loads(project: &str, action: &str, expected: Option<&str>) {
    let global = r#"makima.keymap.set("n", "<M-c>", "copy_prompt")"#;
    let expected = lua_key(expected);
    let project = format!(
        r#"{project}
        local key = makima.keymap.chord("{action}")
        assert(key == {expected}, tostring(key))"#
    );
    let host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
    host.load_source(USER, global).unwrap();
    host.load_source(PROJECT, &project).unwrap();
}

#[test]
fn init_lua_moves_a_plugin_function_that_loads_after_it() {
    let user = r#"makima.keymap.set("n", "<M-j>", "todo_toggle")"#;
    chord_after_all(
        &[(USER, user), (BUNDLED, TODO_PLUGIN)],
        "todo_toggle",
        Some("Alt+J"),
    );
}

#[test]
fn a_bundled_key_does_not_take_back_what_init_lua_moved() {
    let user = r#"makima.keymap.set("n", "<F5>", "copy_prompt")"#;
    let bundled = r#"makima.keymap.set("n", "<F5>", function() end)"#;
    chord_after_all(
        &[(USER, user), (BUNDLED, bundled)],
        "copy_prompt",
        Some("F5"),
    );
}

#[test]
fn chord_sees_what_the_loading_plugin_bound() {
    let user = r#"makima.keymap.set("n", "<M-c>", "copy_prompt")
        assert(makima.keymap.chord("copy_prompt") == "Alt+C")"#;
    chord_after_all(&[(USER, user)], "copy_prompt", Some("Alt+C"));
}

#[test]
fn a_keymap_may_not_take_the_name_of_a_built_in_action() {
    let host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
    let source = r#"makima.keymap.set("n", "<M-c>", function() end, { name = "copy_prompt" })"#;
    assert!(host.load_source(USER, source).is_err());
}

#[test]
fn a_keymap_to_a_name_nobody_defined_loads_and_waits() {
    let host = chord_after(
        r#"makima.keymap.set("n", "<M-c>", "copy_everything")"#,
        "copy_everything",
        None,
    );
    assert!(host.keymap_reader().load().entries.is_empty());
}

#[test]
fn a_name_nobody_defined_is_warned_of_once_plugins_loaded() {
    const TYPO: &str = "todo_togle";
    let host = chord_after(
        &format!(r#"makima.keymap.set("n", "<M-j>", "{TYPO}")"#),
        TYPO,
        None,
    );
    let actions = host.ui_action_rx();
    host.event_handle()
        .fire_autocmd(PLUGINS_LOADED_EVENT, serde_json::json!({}));
    loop {
        if let UiAction::Notice { text, .. } = actions.recv_timeout(HANG_GUARD).expect("notice") {
            assert!(text.contains(TYPO), "{text}");
            break;
        }
    }
}

#[test]
fn command_and_keymap_replacement_is_transactional() {
    const OLD: &str = r#"
            makima.api.register_command({
                name = "/choice",
                description = "old command",
                tui_only = false,
                handler = function() end,
            })
            makima.keymap.set("n", "<C-g>", function()
                makima.api.register_command({
                    name = "/old_callback",
                    description = "old callback",
                    tui_only = false,
                    handler = function() end,
                })
            end, { desc = "old keymap" })
        "#;
    const FAILED: &str = r#"
            makima.api.register_command({
                name = "/choice",
                description = "candidate command",
                tui_only = false,
                handler = function() end,
            })
            makima.keymap.set("n", "<C-g>", function() error("candidate callback") end,
                { desc = "candidate keymap" })
            error("reject candidate")
        "#;

    let host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
    host.load_source("transaction", OLD).unwrap();
    assert!(host.load_source("transaction", FAILED).is_err());

    let commands = command_snapshot(&host);
    assert!(
        commands
            .commands()
            .iter()
            .any(|command| command.spec().name.as_ref() == "/choice")
    );
    let keymaps = host.keymap_reader().load();
    assert_eq!(keymaps.entries.len(), 1);
    assert_eq!(keymaps.entries[0].desc, "old keymap");
    host.event_handle()
        .run_keybind_callback(keymaps.entries[0].id, None);

    wait_for_commands(&host, "old keymap callback was lost", |snapshot| {
        snapshot
            .commands()
            .iter()
            .any(|command| command.spec().name.as_ref() == "/old_callback")
    });

    host.load_source("transaction", "return true").unwrap();
    assert!(
        command_snapshot(&host)
            .commands()
            .iter()
            .all(|command| command.spec().name.as_ref() != "/choice")
    );
    assert!(host.keymap_reader().load().entries.is_empty());
}

#[test]
fn autocmd_failed_replacement_keeps_old_listener() {
    const OLD: &str = r#"
            makima.api.create_autocmd("Replacement", { callback = function()
                makima.api.register_command({
                    name = "/old-fired",
                    description = "old",
                    tui_only = false,
                    handler = function() end,
                })
            end })
        "#;
    const FAILED: &str = r#"
            makima.api.create_autocmd("Replacement", { callback = function()
                makima.api.register_command({
                    name = "/new-fired",
                    description = "new",
                    tui_only = false,
                    handler = function() end,
                })
            end })
            error("reject replacement")
        "#;

    let host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
    host.load_source("replacement", OLD).unwrap();
    assert!(host.load_source("replacement", FAILED).is_err());
    host.event_handle()
        .fire_autocmd("Replacement", serde_json::json!({}));

    wait_for_commands(&host, "old autocmd listener was lost", |snapshot| {
        snapshot
            .commands()
            .iter()
            .any(|command| command.spec().name.as_ref() == "/old-fired")
    });
    assert!(
        command_snapshot(&host)
            .commands()
            .iter()
            .all(|command| command.spec().name.as_ref() != "/new-fired")
    );
}

#[test]
fn autocmd_successful_replacement_omits_old_listener_and_keeps_others() {
    const LISTENER: &str = r#"
            makima.api.create_autocmd("Replacement", { callback = function()
                makima.api.register_command({
                    name = "/retained-fired",
                    description = "retained",
                    tui_only = false,
                    handler = function() end,
                })
            end })
        "#;
    const OLD: &str = r#"
            makima.api.create_autocmd("Replacement", { callback = function()
                makima.api.register_command({
                    name = "/omitted-fired",
                    description = "omitted",
                    tui_only = false,
                    handler = function() end,
                })
            end })
        "#;

    let host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
    host.load_source("retained", LISTENER).unwrap();
    host.load_source("replacement", OLD).unwrap();
    host.load_source("replacement", "return true").unwrap();
    host.event_handle()
        .fire_autocmd("Replacement", serde_json::json!({}));

    wait_for_commands(&host, "retained autocmd listener was lost", |snapshot| {
        snapshot
            .commands()
            .iter()
            .any(|command| command.spec().name.as_ref() == "/retained-fired")
    });
    assert!(
        command_snapshot(&host)
            .commands()
            .iter()
            .all(|command| command.spec().name.as_ref() != "/omitted-fired")
    );
}

#[test_case("handler", true)]
#[test_case("header", true)]
#[test_case("restore", true)]
#[test_case("start", true)]
#[test_case("permission_scopes", true)]
#[test_case("mutable_path", true)]
#[test_case("describe", true)]
#[test_case("lifecycle", true)]
#[test_case("handler", false ; "handler of a replaced copy")]
fn a_tool_that_goes_releases_its_callbacks(callback: &str, fails: bool) {
    let host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
    let actions = host.ui_action_rx();
    let source = format!(
        r#"
        local win
        win = makima.ui.open_win(makima.ui.buf(), {{}})
        local spec = {{
            name = "leaving_tool",
            description = "Leaving tool",
            schema = {{ type = "object", properties = {{}}, additionalProperties = false }},
            enabled_by_default = false,
            handler = function() end,
        }}
        spec.{callback} = function() win:set_cursor(2) end
        makima.api.register_tool(spec)
        if {fails} then error("{REJECTED_LOAD}") end
        "#
    );
    let loaded = host.load_source("tool_callbacks", &source);
    if fails {
        let error = loaded.unwrap_err();
        assert!(error.to_string().contains(REJECTED_LOAD), "{error}");
    } else {
        loaded.unwrap();
    }
    let window = loop {
        if let UiAction::OpenWin { cmd_rx, .. } = actions.recv_timeout(HANG_GUARD).unwrap() {
            break cmd_rx;
        }
    };
    if !fails {
        host.collect_garbage_for_test().unwrap();
        assert!(window.is_empty(), "the live {callback} holds the window");
        host.load_source("tool_callbacks", "").unwrap();
    }
    host.collect_garbage_for_test().unwrap();
    assert!(
        matches!(window.try_recv(), Ok(WinCommand::Close)),
        "{callback} was released and collected"
    );
}

#[test]
fn timer_failed_load_never_fires_candidate_callback() {
    let host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
    assert!(
        host.load_source(
            "timer_replacement",
            r#"
                    makima.timer.set(0.001, function()
                        makima.api.register_command({
                            name = "/candidate-timer-fired",
                            description = "candidate",
                            tui_only = false,
                            handler = function() end,
                        })
                    end)
                    error("reject timer")
                "#,
        )
        .is_err()
    );
    wait_for_later_timer(&host);
    assert!(
        command_snapshot(&host)
            .commands()
            .iter()
            .all(|command| command.spec().name.as_ref() != "/candidate-timer-fired")
    );
}

#[test]
fn committed_timer_keeps_id_and_successful_omission_stops_it() {
    let host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
    host.load_source(
        "timer_replacement",
        r#"
                local count = 0
                makima.timer.set(0.001, function(id)
                    count = count + 1
                    makima.api.register_command({
                        name = "/committed-timer-" .. tostring(count),
                        description = "committed timer",
                        tui_only = false,
                        handler = function() end,
                    })
                    makima.timer.del(id)
                end)
            "#,
    )
    .unwrap();
    wait_for_commands(&host, "committed timer did not fire", |snapshot| {
        !snapshot
            .commands()
            .iter()
            .all(|command| command.spec().name.as_ref() != "/committed-timer-1")
    });
    wait_for_later_timer(&host);
    assert!(
        command_snapshot(&host)
            .commands()
            .iter()
            .all(|command| command.spec().name.as_ref() != "/committed-timer-2"),
        "callback timer id did not stop the committed timer"
    );

    host.load_source("timer_replacement", "return true")
        .unwrap();
    assert!(
        command_snapshot(&host)
            .commands()
            .iter()
            .all(|command| !command.spec().name.starts_with("/committed-timer-"))
    );
}

#[test_case("register_prompt_hint", r#"{ slot = "tool_usage", content = "late" }"#)]
#[test_case("set_prompt", r#"{ slot = "identity", content = "late" }"#)]
#[test_case("register_prompt_template", r#"{ name = "late", text = "late" }"#)]
#[test_case("register_prompt_text", r#"{ name = "environment", text = "late" }"#)]
#[test_case(
    "register_options",
    r#"{ enabled = { default = true, desc = "Enabled" } }"#
)]
#[test_case(
        "register_session_option",
        r#"{ id = "late.value", name = "Late", description = "Late", category = "mode", values = {{ value = "a", name = "A" }}, initial_value = "a" }"#
    )]
fn load_only_registration_apis_reject_runtime_calls(api: &str, spec: &str) {
    let host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
    host.load_source(
        "late",
        &format!(
            r#"makima.api.register_command({{
                    name = "/late",
                    description = "late registration",
                    tui_only = false,
                    handler = function() makima.api.{api}({spec}) end,
                }})"#
        ),
    )
    .unwrap();

    let result = run_command(&host.command_registry(), "/late", 0, None)
        .recv()
        .unwrap();
    let error = result.unwrap_err();
    assert!(
        error.contains(&format!("{api} {TOP_LEVEL_ONLY_ERR}")),
        "{error}"
    );
}

#[test]
fn complete_plugin_replacement_is_transactional() {
    const OLD: &str = r#"
            makima.api.register_command({ name = "/old", description = "old", tui_only = false, handler = function() end })
            makima.keymap.set("n", "<C-o>", function() makima.api.register_command({ name = "/old-key", description = "old", tui_only = false, handler = function() end }) end, { desc = "old key" })
            makima.store.register("transaction", "old", { value = "old" })
            makima.api.register_options({ old = { type = "string", desc = "old" } })
            makima.api.register_completion_source("old", { get_items = function() return {{ label = "old", kind = "old", insertion = "@old:x" }} end })
            makima.api.register_expander("old", function(ref) return "<old:" .. ref.value .. ">", nil end)
            makima.api.declare_slot("transaction.slot", function() return "old slot" end)
            makima.api.set_prompt({ slot = "identity", content = function() return "old prompt" end })
            makima.ui.set_status_hint({ { "o", "old hint" } })
            makima.api.create_autocmd("TransactionProbe", { callback = function()
                local entries = makima.store.collect("transaction")
                if entries.old then makima.api.register_command({ name = "/old-store", description = "old", tui_only = false, handler = function() end }) end
                if entries.candidate then makima.api.register_command({ name = "/candidate-store", description = "candidate", tui_only = false, handler = function() end }) end
            end })
            makima.timer.set(0.001, function(id)
                makima.api.register_command({ name = "/old-timer", description = "old", tui_only = false, handler = function() end })
                makima.timer.del(id)
            end)
            makima.api.register_session_option({ id = "transaction.old", name = "Old", description = "old", category = "mode", values = {{ value = "yes", name = "Yes" }}, initial_value = "yes", persistent = true })
        "#;
    const FAILED: &str = r#"
            makima.api.register_command({ name = "/candidate", description = "candidate", tui_only = false, handler = function() end })
            makima.keymap.set("n", "<C-o>", function() makima.api.register_command({ name = "/candidate-key", description = "candidate", tui_only = false, handler = function() end }) end, { desc = "candidate key" })
            makima.store.register("transaction", "candidate", { value = "candidate" })
            makima.api.register_options({ candidate = { type = "string", desc = "candidate" } })
            makima.api.register_completion_source("candidate", { get_items = function() return {{ label = "candidate", kind = "candidate", insertion = "@candidate:x" }} end })
            makima.api.register_expander("candidate", function(ref) return "<candidate:" .. ref.value .. ">", nil end)
            makima.api.declare_slot("transaction.slot", function() return "candidate slot" end)
            makima.api.set_prompt({ slot = "identity", content = function() return "candidate prompt" end })
            makima.ui.set_status_hint({ { "c", "candidate hint" } })
            makima.api.create_autocmd("TransactionProbe", { callback = function() makima.api.register_command({ name = "/candidate-autocmd", description = "candidate", tui_only = false, handler = function() end }) end })
            makima.timer.set(0.001, function() makima.api.register_command({ name = "/candidate-timer", description = "candidate", tui_only = false, handler = function() end }) end)
            makima.api.register_session_option({ id = "transaction.candidate", name = "Candidate", description = "candidate", category = "mode", values = {{ value = "no", name = "No" }}, initial_value = "no", persistent = true })
            error("reject candidate")
        "#;

    smol::block_on(async {
        let host = prompt_host();
        host.load_source("transaction", OLD).unwrap();
        assert!(host.load_source("transaction", FAILED).is_err());

        let commands = command_snapshot(&host);
        assert!(
            commands
                .commands()
                .iter()
                .any(|c| c.spec().name.as_ref() == "/old")
        );
        assert!(
            commands
                .commands()
                .iter()
                .all(|c| c.spec().name.as_ref() != "/candidate")
        );
        let keymaps = host.keymap_reader().load();
        assert_eq!(keymaps.entries[0].desc, "old key");
        let slots = host.event_handle().collect_prompt_slots();
        assert_eq!(contents(&slots, SYSTEM, IDENTITY), ["old prompt"]);
        assert_eq!(
            host.hint_reader().load_full().entries[0].1,
            vec![("o".into(), "old hint".into())]
        );
        let handle = host.event_handle();
        assert_eq!(
            handle.collect_completion_items(&CompletionCtx::default())[0].label,
            "old"
        );
        assert_eq!(
            handle
                .expand_references(OLD_REFERENCE, InputSurface::Prompt)
                .unwrap(),
            "<old:x>"
        );
        handle.fire_autocmd("TransactionProbe", serde_json::json!({}));
        wait_for_commands(&host, "old callbacks did not fire", |snapshot| {
            snapshot.commands().iter().any(|c| {
                c.spec().name.as_ref() == "/old-store" || c.spec().name.as_ref() == "/old-timer"
            })
        });
        let commands = command_snapshot(&host);
        assert!(
            commands
                .commands()
                .iter()
                .all(|c| !c.spec().name.starts_with("/candidate-"))
        );
        assert!(
            commands
                .commands()
                .iter()
                .all(|c| c.spec().name.as_ref() != "/candidate-store")
        );
        let options = host.plugin_options().unwrap();
        assert!(
            options[&Arc::from("transaction")]
                .iter()
                .any(|s| s.name == "old")
        );
        let coordinator = test_coordinator(host.event_handle().session_option_catalog());
        assert!(
            coordinator
                .read()
                .options()
                .options
                .iter()
                .any(|o| o.definition.id.as_ref() == "transaction.old")
        );
        coordinator.close().await.unwrap();

        host.load_source("transaction", "return true").unwrap();
        assert!(
            command_snapshot(&host)
                .commands()
                .iter()
                .all(|c| c.spec().name.as_ref() != "/old")
        );
        assert!(host.keymap_reader().load().entries.is_empty());
        assert!(
            contents(
                &host.event_handle().collect_prompt_slots(),
                SYSTEM,
                IDENTITY
            )
            .is_empty()
        );
        assert!(host.hint_reader().load_full().entries.is_empty());
        assert!(
            host.event_handle()
                .collect_completion_items(&CompletionCtx::default())
                .iter()
                .all(|i| i.label != "old")
        );
        assert_eq!(
            host.event_handle()
                .expand_references(OLD_REFERENCE, InputSurface::Prompt)
                .unwrap(),
            OLD_REFERENCE
        );
        assert!(
            !host
                .plugin_options()
                .unwrap()
                .contains_key(&Arc::from("transaction"))
        );
    });
}

#[test]
fn options_and_completion_replacement_is_transactional() {
    let host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
    host.load_source(
        "transaction",
        r#"
            makima.api.register_options({ old = { type = "string", desc = "old" } })
            makima.api.register_completion_source("old", { get_items = function() return {} end })
            makima.api.register_expander("old", function() return "old", nil end)
        "#,
    )
    .unwrap();
    assert!(
        host.load_source(
            "transaction",
            r#"
            makima.api.register_options({ bad = { type = "string", desc = "bad" } })
            makima.api.register_completion_source("bad", { get_items = function() return {} end })
            error("reject")
        "#
        )
        .is_err()
    );
    assert!(
        host.plugin_options().unwrap()[&Arc::from("transaction")]
            .iter()
            .any(|s| s.name == "old")
    );
    assert!(
        host.event_handle()
            .expand_references(OLD_REFERENCE, InputSurface::Prompt)
            .is_ok()
    );
    host.load_source(
        "transaction",
        r#"
            makima.api.register_options({ new = { type = "string", desc = "new" } })
            makima.api.register_completion_source("new", { get_items = function() return {} end })
        "#,
    )
    .unwrap();
    let options = host.plugin_options().unwrap();
    assert!(
        options[&Arc::from("transaction")]
            .iter()
            .all(|s| s.name == "new")
    );
    assert!(
        host.event_handle()
            .expand_references(OLD_REFERENCE, InputSurface::Prompt)
            .unwrap()
            .contains(OLD_REFERENCE)
    );
}

/// The Lua thread may be busy with the request of another agent, so a prompt
/// waits for it only when an expander can have something to say.
#[test_case("fix the loader", false; "plain_text")]
#[test_case("mail a@b.c, then @", false; "no_complete_reference")]
#[test_case(OLD_REFERENCE, true; "reference")]
fn expansion_asks_the_lua_thread_only_for_references(text: &str, asks: bool) {
    let (tx, rx) = flume::unbounded();
    let handle = crate::test_support::hostless_handle(tx.clone(), tx);
    thread::spawn(move || {
        for request in rx.iter() {
            if let Request::ExpandReferences { reply, .. } = request {
                reply(Ok(LUA_ANSWER.into()));
            }
        }
    });
    let expected = if asks { LUA_ANSWER } else { text };
    assert_eq!(
        handle
            .expand_references(text, InputSurface::Prompt)
            .unwrap(),
        expected
    );
}

/// The message is all that a user has to find the mistake, so it names files that
/// can be opened.
#[test_case(
    "\n\nmakima.api.set_slot('tool.bash.output', function(prev, out)\n  local stats\n  stats.lines = #out.text\nend)",
    "({init}:3) raised an error on line 5: attempt to index nil"
    ; "in_init_lua"
)]
#[test_case(
    "local redact = require('redact')\nmakima.api.set_slot('tool.bash.output', function(prev, out)\n  out.text = redact.clean(out.text)\n  return prev(out)\nend)",
    "({init}:2) raised an error on line 4 of {module}: attempt to index nil"
    ; "in_a_helper_of_a_module"
)]
#[test_case(
    "makima.api.set_slot('tool.bash.output', require('redact').layer)",
    "({module}:6) raised an error on line 7"
    ; "in_a_layer_of_a_module"
)]
fn a_held_back_output_names_the_files_of_the_user(init: &str, expected: &str) {
    const MODULE: &str = "local M = {}\nfunction M.clean(text)\n  local none\n  return none[text]\nend\nfunction M.layer(prev, out)\n  error(out.text)\nend\nreturn M";
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path().canonicalize().unwrap();
    fs::create_dir(dir.join("lua")).unwrap();
    fs::write(dir.join("lua/redact.lua"), MODULE).unwrap();
    fs::write(dir.join(PLUGIN_INIT), init).unwrap();
    let registry = Arc::new(ToolRegistry::new());
    let host = PluginHost::new(BUNDLE, Arc::clone(&registry)).unwrap();
    host.load_init_files_from_dirs(InitFiles::Global, [dir.clone()], &mut Vec::new())
        .unwrap();
    let hook = registry.hook().unwrap();
    let call = HookCall {
        tool: "bash",
        tool_id: "t1",
        session_id: None,
        agent: None,
        origin: CallOrigin::Model,
        output_mode: ToolOutputMode::Compact,
        authority: Authority::Unbounded,
        cancel: &CancelToken::none(),
        deadline: Instant::now() + HANG_GUARD,
        promised: &[],
    };
    let output = json!({ OUTPUT_TEXT: "hunter2" });

    let verdict = smol::block_on(hook.run(HookStage::Output, output, &call));

    let Verdict::Broken(reason) = verdict else {
        panic!("{verdict:?}");
    };
    let expected = expected
        .replace("{init}", &home_path(&dir.join(PLUGIN_INIT)))
        .replace("{module}", &home_path(&dir.join("lua/redact.lua")));
    assert!(reason.contains(&expected), "{reason}\n{expected}");
    assert!(!reason.contains("hunter2"), "{reason}");
}

/// `load_init_files_or_skip` is the single seam every entry point
/// (TUI, index, acp, prompt) uses to honor `--no-plugins`. Verify both
/// halves: the flag skips a broken init.lua, and absence runs it (so
/// the skip path is not a tautology that hides a regression in the
/// unconditional loader).
#[test]
fn load_init_files_or_skip_respects_flag() {
    let dir = tempfile::tempdir().unwrap();
    fs::create_dir_all(dir.path().join(".makima")).unwrap();
    fs::write(
        dir.path().join(".makima/init.lua"),
        "error('broken init lua must not run')",
    )
    .unwrap();

    let host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
    let mut warnings = Vec::new();
    let project_config = ProjectConfig::for_project(dir.path());

    let skipped = host
        .load_init_files_or_skip(true, &project_config, &mut warnings)
        .expect("no-plugins skips broken init.lua");
    assert!(
        skipped.is_none(),
        "--no-plugins must skip user init.lua entirely"
    );

    let ran = host.load_init_files_or_skip(false, &project_config, &mut warnings);
    assert!(
        ran.is_err(),
        "without --no-plugins the broken init.lua must surface as an error"
    );
}

#[test]
fn callback_string_lands_in_targeted_prompt_only() {
    let (_host, slots) = slots_from(
        "cb",
        r#"
            makima.api.register_prompt_hint({
                slot = "tool_usage",
                prompt = "general",
                content = function() return "from_cb" end,
            })
            "#,
    );
    assert_eq!(contents(&slots, GENERAL, TOOL_USAGE), ["from_cb"]);
    assert!(contents(&slots, SYSTEM, TOOL_USAGE).is_empty());
}

/// A hint callback that fails keeps what it last gave, where one that
/// answers `nil` gives nothing.
#[test]
fn a_failing_hint_callback_keeps_its_last_answer() {
    const GIVEN: &str = "given before it failed";
    let (host, slots) = slots_from(
        "flaky",
        &format!(
            r#"
            local calls = 0
            makima.api.register_prompt_hint({{
                slot = "tool_usage",
                content = function()
                    calls = calls + 1
                    if calls == 1 then return {GIVEN:?} end
                    if calls == 2 then error("flaky") end
                    if calls == 3 then return nil end
                    error("flaky again")
                end,
            }})
            "#
        ),
    );
    assert_eq!(contents(&slots, SYSTEM, TOOL_USAGE), [GIVEN]);
    let failed = host.event_handle().collect_prompt_slots();
    assert_eq!(contents(&failed, SYSTEM, TOOL_USAGE), [GIVEN]);
    assert!(failed.fully_observed());
    let nil = host.event_handle().collect_prompt_slots();
    assert!(contents(&nil, SYSTEM, TOOL_USAGE).is_empty());
    let failed_after_nil = host.event_handle().collect_prompt_slots();
    assert!(contents(&failed_after_nil, SYSTEM, TOOL_USAGE).is_empty());
}

/// A load of a plugin starts without what the callbacks of an earlier
/// one answered, and a callback that fails before it ever answered leaves
/// the slots not fully observed, so a session keeps what it recorded.
#[test_case(true; "loaded_over_the_old_one")]
#[test_case(false; "loaded_after_an_unload")]
fn a_new_load_keeps_no_answer_of_the_old_one(over: bool) {
    const PLUGIN: &str = "reloaded";
    const GIVEN: &str = "given by the first load";
    let host = prompt_host();
    let hint = |content: &str| {
        format!(
            r#"makima.api.register_prompt_hint({{ slot = "tool_usage", content = function() {content} end }})"#
        )
    };
    host.load_source(PLUGIN, &hint(&format!("return {GIVEN:?}")))
        .unwrap();
    let answered = host.event_handle().collect_prompt_slots();
    assert_eq!(contents(&answered, SYSTEM, TOOL_USAGE), [GIVEN]);
    assert!(answered.fully_observed());
    if !over {
        host.unload(PLUGIN).unwrap();
    }
    host.load_source(PLUGIN, &hint("error('broken')")).unwrap();
    let failed = host.event_handle().collect_prompt_slots();
    assert!(contents(&failed, SYSTEM, TOOL_USAGE).is_empty());
    assert!(!failed.fully_observed());
}

#[test]
fn callback_returning_nil_contributes_nothing() {
    let (_host, slots) = slots_from(
        "nil_cb",
        r#"
            makima.api.register_prompt_hint({
                slot = "tool_usage",
                content = function() return nil end,
            })
            "#,
    );
    assert!(contents(&slots, SYSTEM, TOOL_USAGE).is_empty());
}

/// A callback that answers `nil` is observed with nothing, and one that
/// fails before it ever answered is unanswered; either keeps its identity.
#[test_case("nil", true; "nil_result")]
#[test_case("42", false; "non_string_result")]
#[test_case("error('missing callback result')", false; "callback_failure")]
fn prompt_observation_identity_survives_missing_results_and_reload(missing: &str, answers: bool) {
    const PLUGIN: &str = "observed";
    const FIRST: &str = "first";
    const SECOND: &str = "second";
    let host = prompt_host();
    let source = |value: &str, extra: &str| {
        format!(
            r#"
            {extra}
            makima.api.register_prompt_hint({{
                slot = "tool_usage", name = "first", prompt = {{ "system", "general", "system" }},
                content = function() return {value} end,
            }})
            makima.api.register_prompt_hint({{
                slot = "tool_usage", name = "second", prompt = "system", content = "second",
            }})
        "#
        )
    };
    let seen = |slots: &ResolvedSlots| {
        let mut seen = slots.unanswered().to_vec();
        seen.extend(slots.sources().iter().cloned());
        seen
    };
    host.load_source(PLUGIN, &source(missing, "")).unwrap();
    let absent = host.event_handle().collect_prompt_slots();
    assert_eq!(contents(&absent, SYSTEM, TOOL_USAGE), [SECOND]);
    assert_eq!(absent.fully_observed(), answers);
    let observations = seen(&absent);
    assert_eq!(observations.len(), 3);
    assert_eq!(observations[0].content, None);
    assert_eq!(observations[1].content, None);
    assert_eq!(observations[2].content.as_deref(), Some(SECOND));
    assert_eq!(*observations[0].template, *GENERAL);
    assert_eq!(*observations[1].template, *SYSTEM);
    let key = |entry: &PromptSource| (entry.plugin.clone(), entry.slot.clone(), entry.name.clone());
    assert_eq!(key(&observations[0]), key(&observations[1]));
    assert_ne!(key(&observations[0]), key(&observations[2]));
    let keys: Vec<_> = observations.iter().map(key).collect();
    host.load_source(PLUGIN, &source(&format!("{FIRST:?}"), ""))
        .unwrap();
    let present = host.event_handle().collect_prompt_slots();
    assert_eq!(contents(&present, SYSTEM, TOOL_USAGE), [FIRST, SECOND]);
    assert_eq!(present.sources().iter().map(key).collect::<Vec<_>>(), keys);
    host.load_source(
        PLUGIN,
        &source(
            missing,
            r#"makima.api.set_prompt({ slot = "tone", content = "unrelated" })"#,
        ),
    )
    .unwrap();
    let missing_again = host.event_handle().collect_prompt_slots();
    assert_eq!(
        seen(&missing_again)
            .iter()
            .filter(|entry| *entry.slot == *TOOL_USAGE)
            .map(key)
            .collect::<Vec<_>>(),
        keys
    );
    host.unload(PLUGIN).unwrap();
    assert!(
        host.event_handle()
            .collect_prompt_slots()
            .sources()
            .is_empty()
    );
}

#[test]
fn prompt_observations_preserve_registration_order_and_evaluate_callback_once() {
    const PLUGIN: &str = "ordered";
    let host = prompt_host();
    let source = |reverse: bool| {
        format!(
            r#"
            local calls = 0
            makima.api.register_prompt_hint({{
                slot = "tool_usage", content = function()
                    calls = calls + 1
                    return tostring(calls)
                end,
            }})
            makima.api.register_prompt_hint({{
                slot = "conventions", name = {first:?}, prompt = "system", content = {first:?},
            }})
            makima.api.register_prompt_hint({{
                slot = "conventions", name = {last:?}, prompt = "system", content = {last:?},
            }})
        "#,
            first = if reverse { "last" } else { "first" },
            last = if reverse { "first" } else { "last" },
        )
    };
    host.load_source(PLUGIN, &source(false)).unwrap();
    let initial = host.event_handle().collect_prompt_slots();
    for prompt in TEMPLATES {
        assert_eq!(initial.get(prompt, TOOL_USAGE)[0].content, "1");
    }
    assert_eq!(contents(&initial, SYSTEM, CONVENTIONS), ["first", "last"]);
    let next = host.event_handle().collect_prompt_slots();
    for prompt in TEMPLATES {
        assert_eq!(next.get(prompt, TOOL_USAGE)[0].content, "2");
    }
    let initial_keys: Vec<_> = initial
        .sources()
        .iter()
        .filter(|entry| *entry.slot == *CONVENTIONS)
        .map(|entry| (entry.name.clone(), entry.content.clone()))
        .collect();
    host.load_source(PLUGIN, &source(true)).unwrap();
    let reordered = host.event_handle().collect_prompt_slots();
    let reordered_keys: Vec<_> = reordered
        .sources()
        .iter()
        .filter(|entry| *entry.slot == *CONVENTIONS)
        .map(|entry| (entry.name.clone(), entry.content.clone()))
        .collect();
    assert_eq!(
        reordered_keys,
        initial_keys.into_iter().rev().collect::<Vec<_>>()
    );
    assert_eq!(contents(&reordered, SYSTEM, CONVENTIONS), ["last", "first"]);
}

#[test]
fn prompt_first_missing_then_successful_is_recorded_and_survives_restore() {
    use makima_agent::context::{ContextBinding, ContextPolicy, root_context};
    use makima_agent::journal::{JournalCommit, SessionJournal};
    use makima_agent::{AgentLimits, AgentManagerHandle, Instructions, ToolOutput};
    use makima_providers::{Message, TokenUsage};
    use makima_storage::sessions::Session;

    const PLUGIN: &str = "first_prompt";
    const CONTENT: &str = "first successful prompt contribution";
    const CHANGED: &str = "later unaccepted prompt contribution";
    let host = prompt_host();
    let manager = AgentManagerHandle::new(AgentLimits::default()).unwrap();
    let root = smol::block_on(manager.create_root(Vec::new(), None, Box::new(MockBackend::STRICT)))
        .unwrap();
    let source = |value: &str| {
        format!(
            r#"
            makima.api.register_prompt_hint({{
                slot = "tool_usage", prompt = "system", content = function() return {value} end,
            }})
        "#
        )
    };
    let prepare = || {
        ContextBinding::capture(root.state_access())
            .unwrap()
            .prepare(
                &Instructions::default(),
                &host.event_handle().collect_prompt_slots(),
                true,
                ContextPolicy::Admission,
            )
            .unwrap()
    };
    let commit = |update| {
        manager
            .journal()
            .commit(JournalCommit {
                context_updates: vec![update],
                ..Default::default()
            })
            .unwrap()
    };
    host.load_source(PLUGIN, &source("nil")).unwrap();
    let (missing, update) = prepare();
    assert!(missing.slots.get(SYSTEM, TOOL_USAGE).is_empty());
    commit(update);
    host.load_source(PLUGIN, &source(&format!("{CONTENT:?}")))
        .unwrap();
    let (present, update) = prepare();
    assert_eq!(contents(&present.slots, SYSTEM, TOOL_USAGE), [CONTENT]);
    commit(update);
    let snapshot = manager.journal().snapshot();
    let mut stored =
        Session::<Message, TokenUsage, ToolOutput>::new(ModelId::new("test", "context"), "/");
    snapshot.apply_to(&mut stored).unwrap();
    let restored_journal = Arc::new(SessionJournal::from_session(&stored).unwrap());
    let restored_histories = restored_journal.checkpoint_snapshot().unwrap().histories;
    let restored = AgentManagerHandle::restore_graph(
        AgentLimits::default(),
        restored_journal,
        stored.latest_state().unwrap(),
        restored_histories,
    )
    .unwrap();
    let recorded = root_context(&restored.root().unwrap().state_access())
        .unwrap()
        .unwrap();
    assert_eq!(contents(&recorded.slots, SYSTEM, TOOL_USAGE), [CONTENT]);
    host.load_source(PLUGIN, &source(&format!("{CHANGED:?}")))
        .unwrap();
    let (unchanged, _) = ContextBinding::capture(restored.root().unwrap().state_access())
        .unwrap()
        .prepare(
            &Instructions::default(),
            &host.event_handle().collect_prompt_slots(),
            true,
            ContextPolicy::Admission,
        )
        .unwrap();
    assert_eq!(contents(&unchanged.slots, SYSTEM, TOOL_USAGE), [CONTENT]);
}

/// A hint with no `prompt` is a default: it lands on every prompt that has the slot.
#[test]
fn static_no_prompt_lands_on_all_prompts_with_slot() {
    let (_host, slots) = slots_from(
        "static_hint",
        r#"
            makima.api.register_prompt_hint({
                slot = "efficient_tools",
                content = "index",
            })
            "#,
    );
    for pid in TEMPLATES {
        assert_eq!(contents(&slots, pid, EFFICIENT_TOOLS), ["index"]);
    }
}

/// `conventions` lives on system and general but not research, so a default
/// hint follows the slot and skips research.
#[test]
fn default_hint_skips_prompts_lacking_the_slot() {
    let (_host, slots) = slots_from(
        "conv",
        r#"
            makima.api.register_prompt_hint({
                slot = "conventions",
                content = "follow conventions",
            })
            "#,
    );
    for pid in [SYSTEM, GENERAL] {
        assert_eq!(contents(&slots, pid, CONVENTIONS), ["follow conventions"]);
    }
    assert!(contents(&slots, RESEARCH, CONVENTIONS).is_empty());
}

#[test]
fn prompt_list_targets_each_listed_prompt() {
    const CONTENT: &str = "shared";
    let (_host, slots) = slots_from(
        "list",
        r#"
            makima.api.register_prompt_hint({
                slot = "tool_usage",
                prompt = { "system", "research" },
                content = "shared",
            })
            "#,
    );
    assert_eq!(contents(&slots, SYSTEM, TOOL_USAGE), [CONTENT]);
    assert_eq!(contents(&slots, RESEARCH, TOOL_USAGE), [CONTENT]);
    assert!(contents(&slots, GENERAL, TOOL_USAGE).is_empty());
}

#[test]
fn multiple_plugins_sorted_by_plugin_name() {
    let host = prompt_host();
    for plugin in ["zzz", "aaa"] {
        host.load_source(
            plugin,
            r#"
                makima.api.register_prompt_hint({ slot = "tool_usage", content = "from_PLUGIN" })
                "#
            .replace("PLUGIN", plugin)
            .as_str(),
        )
        .unwrap();
    }
    let slots = host.event_handle().collect_prompt_slots();
    assert_eq!(
        contents(&slots, SYSTEM, TOOL_USAGE),
        ["from_aaa", "from_zzz"],
        "entries must be ordered by plugin name"
    );
}

/// One plugin can register several hints; unloading it clears all of them.
#[test]
fn unload_clears_all_hints_from_plugin() {
    let host = prompt_host();
    host.load_source(
            "multi",
            r#"
            makima.api.register_prompt_hint({ slot = "tool_usage", prompt = "system", content = "usage" })
            makima.api.register_prompt_hint({ slot = "conventions", prompt = "system", content = "conv" })
            "#,
        )
        .unwrap();
    let handle = host.event_handle();

    let slots = handle.collect_prompt_slots();
    assert_eq!(contents(&slots, SYSTEM, TOOL_USAGE), ["usage"]);
    assert_eq!(contents(&slots, SYSTEM, CONVENTIONS), ["conv"]);

    host.unload("multi").unwrap();
    let slots = handle.collect_prompt_slots();
    assert!(contents(&slots, SYSTEM, TOOL_USAGE).is_empty());
    assert!(contents(&slots, SYSTEM, CONVENTIONS).is_empty());
}

#[test_case(r#"{ slot = "tool_usage" }"# ; "missing_content")]
#[test_case(r#"{ content = "x" }"# ; "missing_slot")]
#[test_case(r#"{ slot = "tool_usage", content = 42 }"# ; "content_wrong_type")]
#[test_case(r#"{ slot = "tool_usage", content = "x", prompt = 42 }"# ; "prompt_wrong_type")]
#[test_case(r#"{ slot = "tool_usage", content = "x", name = "" }"# ; "empty_name")]
#[test_case(r#"{ slot = "tool_usage", content = "x", name = 42 }"# ; "name_wrong_type")]
fn invalid_hint_spec_is_rejected(spec: &str) {
    let host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
    let src = format!("makima.api.register_prompt_hint({spec})");
    assert!(host.load_source("bad", &src).is_err());
}

#[test_case("", ["#0", "#1"]; "unnamed_hints_use_ordinals")]
#[test_case(r#"name = "rule", "#, []; "duplicate_explicit_names_are_rejected")]
fn aggregate_hint_registrations<const N: usize>(name: &str, expected: [&str; N]) {
    const DUPLICATE: &str = "duplicate prompt hint name";
    let host = prompt_host();
    let source = format!(
        r#"
            makima.api.register_prompt_hint({{ {name} slot = "tool_usage", prompt = "system", content = "first" }})
            makima.api.register_prompt_hint({{ {name} slot = "tool_usage", prompt = "general", content = function() return "second" end }})
            "#
    );
    let loaded = host.load_source("hints", &source);
    if expected.is_empty() {
        assert!(loaded.unwrap_err().to_string().contains(DUPLICATE));
    } else {
        loaded.unwrap();
        let slots = host.event_handle().collect_prompt_slots();
        assert_eq!(
            slots
                .sources()
                .iter()
                .map(|source| source.name.as_ref())
                .collect::<Vec<_>>(),
            expected
        );
    }
}

#[test]
fn setting_the_same_singleton_slot_replaces_the_previous_source() {
    let (_host, slots) = slots_from(
        "singleton",
        r#"
            makima.api.set_prompt({ slot = "identity", content = function() error("replaced") end })
            makima.api.set_prompt({ slot = "identity", content = "replacement" })
            "#,
    );
    assert_eq!(contents(&slots, SYSTEM, IDENTITY), ["replacement"]);
    assert_eq!(slots.sources().len(), 1);
    assert_eq!(slots.sources()[0].name.as_ref(), "default");
}

#[test]
fn identity_slot_lands_on_system_only() {
    let (_host, slots) = slots_from(
        "id",
        r#"
            makima.api.set_prompt({
                slot = "identity",
                content = "Custom identity",
            })
            "#,
    );
    assert_eq!(contents(&slots, SYSTEM, IDENTITY), ["Custom identity"]);
    assert!(contents(&slots, RESEARCH, IDENTITY).is_empty());
    assert!(contents(&slots, GENERAL, IDENTITY).is_empty());
}

#[test]
fn tone_slot_lands_on_system_only() {
    let (_host, slots) = slots_from(
        "tone",
        r#"
            makima.api.set_prompt({
                slot = "tone",
                content = "Custom tone",
            })
            "#,
    );
    assert_eq!(contents(&slots, SYSTEM, TONE), ["Custom tone"]);
    assert!(contents(&slots, RESEARCH, TONE).is_empty());
    assert!(contents(&slots, GENERAL, TONE).is_empty());
}

#[test]
fn singleton_last_wins_across_plugins() {
    let host = prompt_host();
    host.load_source(
        "aaa",
        r#"makima.api.set_prompt({ slot = "identity", content = "AAA" })"#,
    )
    .unwrap();
    host.load_source(
        "zzz",
        r#"makima.api.set_prompt({ slot = "identity", content = "ZZZ" })"#,
    )
    .unwrap();
    let slots = host.event_handle().collect_prompt_slots();
    let entries = slots.get(SYSTEM, IDENTITY);
    assert_eq!(entries.len(), 2);
    assert_eq!(entries.last().unwrap().content, "ZZZ");
}

#[test]
fn set_prompt_explicit_system_prompt() {
    let (_host, slots) = slots_from(
        "setter",
        r#"
            makima.api.set_prompt({
                slot = "identity",
                prompt = "system",
                content = "Explicit identity",
            })
            "#,
    );
    assert_eq!(contents(&slots, SYSTEM, IDENTITY), ["Explicit identity"]);
}

#[test]
fn prompt_field_targets_specific_prompt() {
    let (_host, slots) = slots_from(
        "targeter",
        r#"
            makima.api.register_prompt_hint({
                slot = "tool_usage",
                prompt = "general",
                content = "General hint",
            })
            "#,
    );
    assert_eq!(contents(&slots, GENERAL, TOOL_USAGE), ["General hint"]);
    assert!(contents(&slots, SYSTEM, TOOL_USAGE).is_empty());
}

#[test]
fn set_prompt_and_register_prompt_hint_coexist() {
    let host = prompt_host();
    host.load_source(
        "hint",
        r#"makima.api.register_prompt_hint({ slot = "tool_usage", content = "HINT" })"#,
    )
    .unwrap();
    host.load_source(
        "setter",
        r#"makima.api.set_prompt({ slot = "identity", content = "SET" })"#,
    )
    .unwrap();
    let slots = host.event_handle().collect_prompt_slots();
    assert_eq!(contents(&slots, SYSTEM, TOOL_USAGE), ["HINT"]);
    assert_eq!(contents(&slots, SYSTEM, IDENTITY), ["SET"]);
}

#[test_case(r#"makima.api.set_prompt({ slot = "identity" })"#, CONTENT_REQUIRED_ERR ; "content_required")]
#[test_case(r#"makima.api.set_prompt({ slot = "identity", content = "" })"#, CONTENT_EMPTY_ERR ; "content_empty")]
#[test_case(r#"makima.api.set_prompt({ slot = "identity", prompt = {}, content = "x" })"#, EMPTY_PROMPT_TABLE_ERR ; "empty_prompt_table")]
#[test_case(r#"makima.api.set_prompt({ slot = "instructions", content = "x" })"#, RESERVED_SLOT_ERR ; "set_prompt_instructions_slot")]
#[test_case(r#"makima.api.register_prompt_hint({ slot = "instructions", content = "x" })"#, RESERVED_SLOT_ERR ; "register_prompt_hint_instructions_slot")]
#[test_case(r#"makima.api.register_prompt_hint({ slot = "", content = "x" })"#, EMPTY_SLOT_ERR ; "empty_slot")]
fn invalid_prompt_registration_is_rejected(source: &str, expected: &str) {
    let host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
    let err = host.load_source("bad", source).unwrap_err().to_string();
    assert!(err.contains(expected), "{err}");
}

/// A template may register after its hints, so a hint whose slot no template
/// has with its kind loads, and lands nowhere.
#[test_case(r#"makima.api.register_prompt_hint({ slot = "nonexistent", content = CONTENT })"# ; "unknown_slot")]
#[test_case(r#"makima.api.register_prompt_hint({ slot = "tool_usage", prompt = "nope", content = CONTENT })"# ; "unknown_prompt")]
#[test_case(r#"makima.api.set_prompt({ slot = "identity", prompt = "nope", content = CONTENT })"# ; "set_prompt_unknown_prompt")]
#[test_case(r#"makima.api.set_prompt({ slot = "tool_usage", content = CONTENT })"# ; "set_prompt_on_many_slot")]
#[test_case(r#"makima.api.register_prompt_hint({ slot = "identity", content = CONTENT })"# ; "hint_on_single_slot")]
#[test_case(r#"makima.api.set_prompt({ slot = "identity", prompt = "research", content = CONTENT })"# ; "set_prompt_template_without_slot")]
#[test_case(r#"makima.api.register_prompt_hint({ slot = "after_instructions", prompt = "research", content = CONTENT })"# ; "hint_template_without_slot")]
fn prompt_registration_without_matching_slot_reaches_no_template(source: &str) {
    const PLUGIN: &str = "unmatched";
    let source = source.replace("CONTENT", &format!("{MISMATCHED_CONTENT:?}"));
    let (_host, slots) = slots_from(PLUGIN, &source);
    assert!(
        slots
            .sources()
            .iter()
            .all(|source| *source.plugin != *PLUGIN)
    );
    for template in TEMPLATES {
        let prompt = slots.assemble(template, "", &Vars::new()).unwrap();
        assert!(!prompt.contains(MISMATCHED_CONTENT), "{template}: {prompt}");
    }
}

#[test]
fn set_prompt_with_callback() {
    let (_host, slots) = slots_from(
        "setter_cb",
        r#"
            makima.api.set_prompt({
                slot = "identity",
                content = function() return "Dyn identity" end,
            })
            "#,
    );
    assert_eq!(contents(&slots, SYSTEM, IDENTITY), ["Dyn identity"]);
}

/// Sends an event of its agent when the VM closes, which is after the host
/// has drained its queues.
struct SendsLate(EventHandle, AgentRef);

impl Drop for SendsLate {
    fn drop(&mut self) {
        self.0
            .fire_agent_autocmd("SentLate", self.1.clone(), serde_json::json!({}));
    }
}

#[test]
fn an_event_sent_while_the_host_stops_does_not_keep_its_agent() {
    let manager = AgentManagerHandle::new(Default::default()).unwrap();
    let host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
    let handle = host.event_handle();
    let late = SendsLate(handle.clone(), manager.reference(AgentId::generate()));
    on_worker(&host.inner.lanes.tx, |lua, _| {
        lua.set_app_data(late);
        Box::pin(std::future::ready(()))
    })
    .unwrap();
    drop(host);

    let session = manager.downgrade();
    drop(manager);
    assert!(session.upgrade().is_none());
    assert!(handle.is_disconnected());
}
